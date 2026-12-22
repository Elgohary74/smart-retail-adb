"""Simplified educational Raft consensus and replicated state machine over SmartRetailDB."""
from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from .node import DatabaseNode
from .protocol import DistributedError, NodeUnavailableError, NotLeaderError, RPCMessage
from .transport import Transport


@dataclass(frozen=True)
class RaftLogEntry:
    """One 1-indexed entry in the replicated Raft log."""

    term: int
    index: int
    command: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {"term": self.term, "index": self.index, "command": self.command}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RaftLogEntry":
        return cls(term=int(data["term"]), index=int(data["index"]), command=dict(data["command"]))


class RaftNode:
    """Raft replica storing persistent state in raft_state.json and applying to DatabaseNode."""

    def __init__(
        self,
        node_id: str,
        peer_ids: Sequence[str],
        db_node: DatabaseNode,
        transport: Transport,
    ) -> None:
        self.node_id = node_id
        self.peer_ids: tuple[str, ...] = tuple(p for p in peer_ids if p != node_id)
        self.db_node = db_node
        self.transport = transport
        self.state_path = Path(db_node.data_dir) / "raft_state.json"
        self._lock = threading.RLock()

        # Persistent Raft state
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[RaftLogEntry] = []

        # Volatile state
        self.role: str = "follower"
        self.leader_id: str | None = None
        self.commit_index: int = 0
        self.last_applied: int = 0

        # Leader volatile state
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self._load_state()
        self.db_node.register_handler("raft_request_vote", self.handle_request_vote)
        self.db_node.register_handler("raft_append_entries", self.handle_append_entries)

    @property
    def total_nodes(self) -> int:
        return len(self.peer_ids) + 1

    @property
    def majority(self) -> int:
        return self.total_nodes // 2 + 1

    def _last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def _last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _term_at(self, index: int) -> int:
        if index == 0:
            return 0
        if index < 0 or index > len(self.log):
            return -1
        return self.log[index - 1].term

    def _save_state(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        temp = self.state_path.with_suffix(".tmp")
        data = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "last_applied": self.last_applied,
            "log": [e.to_dict() for e in self.log],
        }
        temp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        temp.replace(self.state_path)

    def _load_state(self) -> None:
        if not self.state_path.exists():
            return
        data = json.loads(self.state_path.read_text(encoding="utf-8"))
        self.current_term = int(data.get("current_term", 0))
        self.voted_for = data.get("voted_for")
        self.last_applied = int(data.get("last_applied", 0))
        self.commit_index = self.last_applied
        self.log = [RaftLogEntry.from_dict(item) for item in data.get("log", [])]

    def _become_follower(self, term: int, leader_id: str | None = None) -> None:
        self.current_term = term
        self.voted_for = None
        self.role = "follower"
        self.leader_id = leader_id
        self._save_state()

    def _is_log_up_to_date(self, last_index: int, last_term: int) -> bool:
        my_term = self._last_log_term()
        if last_term != my_term:
            return last_term > my_term
        return last_index >= self._last_log_index()

    def _apply_committed(self) -> list[Any]:
        results: list[Any] = []
        applied_any = False
        while self.last_applied < self.commit_index and self.last_applied < len(self.log):
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            results.append(self._apply_command(entry.command))
            applied_any = True
        if applied_any:
            self._save_state()
        return results

    def _apply_command(self, command: dict[str, Any]) -> Any:
        op = command["op"]
        if op == "create_table":
            return self.db_node._handle_create_table(command)
        if op == "create_index":
            return self.db_node._handle_create_index(command)
        if op == "insert":
            return self.db_node._handle_insert(command)
        if op == "update":
            return self.db_node._handle_update(command)
        if op == "delete":
            return self.db_node._handle_delete(command)
        if op in {"vector_add", "vector_delete"}:
            handler = self.db_node._handlers.get(op)
            if handler is None:
                raise DistributedError(f"Handler for Raft command {op!r} is not registered on {self.node_id!r}")
            return handler(command)
        raise DistributedError(f"Unsupported Raft command op {op!r}")

    # -- RPC handlers ------------------------------------------------------
    def handle_request_vote(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            term = int(payload["term"])
            candidate_id = str(payload["candidate_id"])
            last_log_index = int(payload["last_log_index"])
            last_log_term = int(payload["last_log_term"])

            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            if term > self.current_term:
                self._become_follower(term)

            can_vote = self.voted_for is None or self.voted_for == candidate_id
            if can_vote and self._is_log_up_to_date(last_log_index, last_log_term):
                self.voted_for = candidate_id
                self._save_state()
                return {"term": self.current_term, "vote_granted": True}
            return {"term": self.current_term, "vote_granted": False}

    def handle_append_entries(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            term = int(payload["term"])
            leader_id = str(payload["leader_id"])
            prev_log_index = int(payload["prev_log_index"])
            prev_log_term = int(payload["prev_log_term"])
            entries = [RaftLogEntry.from_dict(e) for e in payload.get("entries", [])]
            leader_commit = int(payload.get("leader_commit", 0))

            if term < self.current_term:
                return {"term": self.current_term, "success": False, "match_index": self._last_log_index()}

            if term > self.current_term or self.role != "follower":
                self._become_follower(term, leader_id=leader_id)
            else:
                self.leader_id = leader_id

            if prev_log_index > 0 and self._term_at(prev_log_index) != prev_log_term:
                return {"term": self.current_term, "success": False, "match_index": self._last_log_index()}

            changed = False
            for entry in entries:
                if entry.index <= len(self.log):
                    if self.log[entry.index - 1].term != entry.term:
                        self.log = self.log[: entry.index - 1]
                        self.log.append(entry)
                        changed = True
                else:
                    self.log.append(entry)
                    changed = True
            if changed:
                self._save_state()

            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self._last_log_index())
                self._apply_committed()

            return {"term": self.current_term, "success": True, "match_index": self._last_log_index()}

    # -- active operations -------------------------------------------------
    def start_election(self) -> bool:
        """Request votes from peers; become leader if a majority grants votes."""
        with self._lock:
            if not self.db_node.running:
                return False
            self.current_term += 1
            self.role = "candidate"
            self.voted_for = self.node_id
            self.leader_id = None
            self._save_state()
            term = self.current_term
            last_idx = self._last_log_index()
            last_term = self._last_log_term()

        votes = 1
        for peer_id in self.peer_ids:
            try:
                resp = self.transport.send(
                    peer_id,
                    RPCMessage(
                        action="raft_request_vote",
                        sender=self.node_id,
                        payload={
                            "term": term,
                            "candidate_id": self.node_id,
                            "last_log_index": last_idx,
                            "last_log_term": last_term,
                        },
                    ),
                )
            except NodeUnavailableError:
                continue
            if not resp.ok:
                continue
            peer_term = int(resp.data["term"])
            if peer_term > self.current_term:
                with self._lock:
                    self._become_follower(peer_term)
                return False
            if resp.data.get("vote_granted"):
                votes += 1

        with self._lock:
            if self.role == "candidate" and self.current_term == term and votes >= self.majority:
                self.role = "leader"
                self.leader_id = self.node_id
                next_idx = self._last_log_index() + 1
                self.next_index = {p: next_idx for p in self.peer_ids}
                self.match_index = {p: 0 for p in self.peer_ids}
                return True
            if self.role == "candidate":
                self.role = "follower"
            return False

    def replicate_to_peers(self) -> int:
        """Push missing log entries (or heartbeats) to peers; returns ack count incl. self."""
        with self._lock:
            if self.role != "leader":
                raise NotLeaderError(f"Node {self.node_id!r} is not the leader", leader_id=self.leader_id)
            term = self.current_term
            commit_idx = self.commit_index

        acks = 1
        for peer_id in self.peer_ids:
            with self._lock:
                next_idx = self.next_index.get(peer_id, self._last_log_index() + 1)
            while next_idx >= 1:
                with self._lock:
                    prev_idx = next_idx - 1
                    prev_term = self._term_at(prev_idx)
                    entries = [e.to_dict() for e in self.log[prev_idx:]]
                try:
                    resp = self.transport.send(
                        peer_id,
                        RPCMessage(
                            action="raft_append_entries",
                            sender=self.node_id,
                            payload={
                                "term": term,
                                "leader_id": self.node_id,
                                "prev_log_index": prev_idx,
                                "prev_log_term": prev_term,
                                "entries": entries,
                                "leader_commit": commit_idx,
                            },
                        ),
                    )
                except NodeUnavailableError:
                    break
                if not resp.ok:
                    break
                peer_term = int(resp.data["term"])
                if peer_term > self.current_term:
                    with self._lock:
                        self._become_follower(peer_term)
                    return acks
                if resp.data.get("success"):
                    match_idx = int(resp.data["match_index"])
                    with self._lock:
                        self.match_index[peer_id] = match_idx
                        self.next_index[peer_id] = match_idx + 1
                    acks += 1
                    break
                next_idx = max(1, next_idx - 1)
                with self._lock:
                    self.next_index[peer_id] = next_idx
        return acks

    def _advance_commit_index(self) -> bool:
        """Advance commit_index on leader for current-term entries stored on a majority."""
        if self.role != "leader":
            return False
        advanced = False
        for idx in range(len(self.log), self.commit_index, -1):
            if self.log[idx - 1].term != self.current_term:
                continue
            replicated = 1 + sum(1 for p in self.peer_ids if self.match_index.get(p, 0) >= idx)
            if replicated >= self.majority:
                self.commit_index = idx
                self._apply_committed()
                advanced = True
                break
        return advanced

    def heartbeat(self) -> int:
        acks = self.replicate_to_peers()
        with self._lock:
            advanced = self._advance_commit_index()
        if advanced:
            self.replicate_to_peers()
        return acks

    def propose(self, command: dict[str, Any]) -> dict[str, Any]:
        """Append a command on the leader, replicate to quorum, commit, and apply."""
        with self._lock:
            if not self.db_node.running:
                raise NodeUnavailableError(f"Node {self.node_id!r} is stopped")
            if self.role != "leader":
                raise NotLeaderError(f"Node {self.node_id!r} is not the leader", leader_id=self.leader_id)
            entry = RaftLogEntry(term=self.current_term, index=len(self.log) + 1, command=dict(command))
            self.log.append(entry)
            self._save_state()

        self.replicate_to_peers()

        with self._lock:
            # Commit only when a majority holds this entry from the current term.
            if self.role != "leader":
                raise NotLeaderError(f"Node {self.node_id!r} lost leadership", leader_id=self.leader_id)
            replicated = 1 + sum(1 for p in self.peer_ids if self.match_index.get(p, 0) >= entry.index)
            if replicated < self.majority:
                raise DistributedError(
                    f"Quorum unavailable: entry {entry.index} replicated to {replicated}/{self.total_nodes} nodes"
                )
            self.commit_index = entry.index
            results = self._apply_committed()

        # Propagate updated commit_index so followers apply the committed entry too.
        self.replicate_to_peers()
        return {"index": entry.index, "term": entry.term, "replicated": replicated, "result": results[-1] if results else None}

    def restart(self) -> None:
        """Reload persistent Raft log/term and reopen the underlying SmartRetailDB."""
        with self._lock:
            self.db_node.restart()
            self.role = "follower"
            self.leader_id = None
            self._load_state()


class RaftCluster:
    """Convenience coordinator for a local Raft replication group."""

    def __init__(self, nodes: Sequence[RaftNode]) -> None:
        self.nodes: dict[str, RaftNode] = {n.node_id: n for n in nodes}

    def leader(self) -> RaftNode | None:
        leaders = [n for n in self.nodes.values() if n.role == "leader" and n.db_node.running]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term)

    def elect_leader(self, candidate_id: str | None = None) -> RaftNode:
        order = [self.nodes[candidate_id]] if candidate_id else list(self.nodes.values())
        for node in order:
            if node.db_node.running and node.start_election():
                node.heartbeat()
                return node
        raise DistributedError("No node could win a majority election")

    def submit(self, command: dict[str, Any]) -> dict[str, Any]:
        leader = self.leader()
        if leader is None:
            raise NotLeaderError("No active Raft leader")
        return leader.propose(command)

    def sync_all(self) -> None:
        leader = self.leader()
        if leader is not None:
            leader.heartbeat()
