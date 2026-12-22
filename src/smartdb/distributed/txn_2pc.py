"""Two-Phase Commit (2PC) coordinator and participant with persistent crash-recovery logs."""
from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from ..txn.errors import SimulatedCrash
from .node import DatabaseNode
from .protocol import DistributedTxnError, NodeUnavailableError, RPCMessage
from .sharding import ShardedCluster


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    temp.replace(path)


def _op_lock_key(op: dict[str, Any]) -> tuple[str, str, str] | None:
    table = op.get("table")
    key_field = op.get("key_field")
    key_value = op.get("key_value")
    if key_field is None and "record" in op:
        for candidate in ("product_id", "customer_id", "order_id", "id"):
            if candidate in op["record"]:
                key_field = candidate
                key_value = op["record"][candidate]
                break
    if table and key_field is not None:
        return (str(table), str(key_field), str(key_value))
    return None


@dataclass
class DistributedTxnResult:
    """Outcome summary returned by TwoPhaseCommitCoordinator.execute()/recover()."""

    tx_id: str
    state: str
    participants: list[str]
    error: str | None = None
    pending_participants: list[str] = field(default_factory=list)


class TwoPhaseParticipant:
    """Participant handler attached to a DatabaseNode for 2PC prepare/commit/abort."""

    def __init__(self, db_node: DatabaseNode) -> None:
        self.db_node = db_node
        self.log_path = Path(db_node.data_dir) / "2pc_participant.json"
        self._lock = threading.RLock()
        self.txns: dict[str, dict[str, Any]] = {}
        self.reload()
        self.db_node.register_handler("2pc_prepare", self.handle_prepare)
        self.db_node.register_handler("2pc_commit", self.handle_commit)
        self.db_node.register_handler("2pc_abort", self.handle_abort)

    def reload(self) -> None:
        with self._lock:
            if self.log_path.exists():
                self.txns = json.loads(self.log_path.read_text(encoding="utf-8"))
            else:
                self.txns = {}

    def _save(self) -> None:
        _atomic_write_json(self.log_path, self.txns)

    def _locked_keys(self, exclude_tx_id: str) -> set[tuple[str, str, str]]:
        keys: set[tuple[str, str, str]] = set()
        for tid, entry in self.txns.items():
            if tid == exclude_tx_id or entry["state"] != "PREPARED":
                continue
            for op in entry["operations"]:
                lk = _op_lock_key(op)
                if lk is not None:
                    keys.add(lk)
        return keys

    def _validate_op(self, op: dict[str, Any]) -> str | None:
        db = self.db_node._require_db()
        kind = op.get("op")
        table_name = op.get("table")
        if kind not in {"insert", "update", "delete"}:
            return f"Unsupported 2PC op {kind!r}"
        if table_name not in db.list_tables():
            return f"Unknown table {table_name!r}"
        if kind == "insert":
            try:
                db.get_schema(table_name).validate_record(op["record"])
            except Exception as exc:
                return f"Invalid insert record: {exc}"
        elif kind in {"update", "delete"}:
            if "key_field" not in op or "key_value" not in op:
                return f"{kind} requires key_field and key_value"
        if op.get("fail_prepare"):
            return str(op.get("fail_reason", "Simulated prepare rejection"))
        return None

    def handle_prepare(self, payload: dict[str, Any]) -> dict[str, Any]:
        tx_id = str(payload["tx_id"])
        ops = list(payload.get("operations", []))
        with self._lock:
            existing = self.txns.get(tx_id)
            if existing is not None:
                if existing["state"] in {"PREPARED", "COMMITTED"}:
                    return {"tx_id": tx_id, "vote": "VOTE_COMMIT"}
                return {"tx_id": tx_id, "vote": "VOTE_ABORT", "reason": f"Already {existing['state']}"}

            locked = self._locked_keys(tx_id)
            for op in ops:
                err = self._validate_op(op)
                if err is not None:
                    self.txns[tx_id] = {"state": "ABORTED", "operations": []}
                    self._save()
                    return {"tx_id": tx_id, "vote": "VOTE_ABORT", "reason": err}
                lk = _op_lock_key(op)
                if lk is not None and lk in locked:
                    self.txns[tx_id] = {"state": "ABORTED", "operations": []}
                    self._save()
                    return {"tx_id": tx_id, "vote": "VOTE_ABORT", "reason": f"Conflict on {lk}"}

            self.txns[tx_id] = {"state": "PREPARED", "operations": ops}
            self._save()
            return {"tx_id": tx_id, "vote": "VOTE_COMMIT"}

    def handle_commit(self, payload: dict[str, Any]) -> dict[str, Any]:
        tx_id = str(payload["tx_id"])
        with self._lock:
            entry = self.txns.get(tx_id)
            if entry is None:
                raise DistributedTxnError(f"Unknown prepared transaction {tx_id!r}")
            if entry["state"] == "COMMITTED":
                return {"tx_id": tx_id, "state": "COMMITTED"}
            if entry["state"] != "PREPARED":
                raise DistributedTxnError(f"Cannot commit transaction {tx_id!r} in state {entry['state']}")

            db = self.db_node._require_db()
            with db.begin() as tx:
                for op in entry["operations"]:
                    kind = op["op"]
                    table_name = op["table"]
                    if kind == "insert":
                        tx.insert(table_name, dict(op["record"]))
                    elif kind == "update":
                        for loc, rec in tx.find(table_name):
                            if rec.get(op["key_field"]) == op["key_value"]:
                                merged = dict(rec)
                                merged.update(op["updates"])
                                tx.update(table_name, loc, merged)
                    elif kind == "delete":
                        for loc, rec in tx.find(table_name):
                            if rec.get(op["key_field"]) == op["key_value"]:
                                tx.delete(table_name, loc)
            entry["state"] = "COMMITTED"
            entry["operations"] = []
            self._save()
            return {"tx_id": tx_id, "state": "COMMITTED"}

    def handle_abort(self, payload: dict[str, Any]) -> dict[str, Any]:
        tx_id = str(payload["tx_id"])
        with self._lock:
            entry = self.txns.get(tx_id)
            if entry is not None and entry["state"] == "COMMITTED":
                raise DistributedTxnError(f"Cannot abort already committed transaction {tx_id!r}")
            self.txns[tx_id] = {"state": "ABORTED", "operations": []}
            self._save()
            return {"tx_id": tx_id, "state": "ABORTED"}


class TwoPhaseCommitCoordinator:
    """Coordinator driving 2PC across shards in a ShardedCluster."""

    def __init__(
        self,
        cluster: ShardedCluster,
        log_dir: str | Path,
        timeout: float = 1.0,
        max_retries: int = 2,
    ) -> None:
        self.cluster = cluster
        self.log_path = Path(log_dir) / "2pc_coordinator.json"
        self.timeout = timeout
        self.max_retries = max(0, max_retries)
        self._lock = threading.RLock()
        self.log: dict[str, dict[str, Any]] = {}
        self.reload()

    def reload(self) -> None:
        with self._lock:
            if self.log_path.exists():
                self.log = json.loads(self.log_path.read_text(encoding="utf-8"))
            else:
                self.log = {}

    def _save(self) -> None:
        _atomic_write_json(self.log_path, self.log)

    def _send_with_retry(self, node_id: str, action: str, payload: dict[str, Any]) -> Any:
        last_exc: Exception | None = None
        for _ in range(self.max_retries + 1):
            try:
                resp = self.cluster.transport.send(
                    node_id,
                    RPCMessage(action=action, payload=payload, sender="coordinator"),
                    timeout=self.timeout,
                )
                if not resp.ok:
                    raise DistributedTxnError(f"{action} failed on {node_id!r}: {resp.error}")
                return resp.data
            except NodeUnavailableError as exc:
                last_exc = exc
        assert last_exc is not None
        raise last_exc

    def _broadcast_decision(self, tx_id: str, participants: list[str], action: str) -> list[str]:
        pending: list[str] = []
        for node_id in participants:
            try:
                self._send_with_retry(node_id, action, {"tx_id": tx_id})
            except NodeUnavailableError:
                pending.append(node_id)
        return pending

    def execute(
        self,
        operations_by_shard: dict[str, list[dict[str, Any]]],
        *,
        tx_id: str | None = None,
        crash_point: str | None = None,
    ) -> DistributedTxnResult:
        if not operations_by_shard:
            raise DistributedTxnError("Distributed transaction has no operations")
        tid = tx_id or f"tx-{uuid4().hex[:10]}"
        participants = sorted(operations_by_shard.keys())

        with self._lock:
            self.log[tid] = {"state": "INIT", "participants": participants}
            self._save()

        # Phase 1: Prepare
        abort_reason: str | None = None
        for node_id in participants:
            try:
                reply = self._send_with_retry(
                    node_id,
                    "2pc_prepare",
                    {"tx_id": tid, "operations": operations_by_shard[node_id]},
                )
                if reply.get("vote") != "VOTE_COMMIT":
                    abort_reason = f"{node_id} voted abort: {reply.get('reason')}"
                    break
            except (NodeUnavailableError, DistributedTxnError) as exc:
                abort_reason = f"{node_id} prepare failed: {exc}"
                break

        if crash_point == "before_decision":
            raise SimulatedCrash("Coordinator crashed before recording commit/abort decision")

        # Phase 2: Decision
        if abort_reason is not None:
            with self._lock:
                self.log[tid]["state"] = "ABORTING"
                self._save()
            pending = self._broadcast_decision(tid, participants, "2pc_abort")
            with self._lock:
                if not pending:
                    self.log[tid]["state"] = "ABORTED"
                self._save()
            return DistributedTxnResult(
                tx_id=tid,
                state="ABORTED" if not pending else "ABORTING",
                participants=participants,
                error=abort_reason,
                pending_participants=pending,
            )

        with self._lock:
            self.log[tid]["state"] = "COMMITTING"
            self._save()

        if crash_point == "after_commit_decision":
            raise SimulatedCrash("Coordinator crashed after logging COMMITTING decision")

        pending = self._broadcast_decision(tid, participants, "2pc_commit")
        with self._lock:
            if not pending:
                self.log[tid]["state"] = "COMMITTED"
            self._save()
        return DistributedTxnResult(
            tx_id=tid,
            state="COMMITTED" if not pending else "COMMITTING",
            participants=participants,
            pending_participants=pending,
        )

    def recover(self) -> list[DistributedTxnResult]:
        """Resolve all in-flight transactions from the persistent coordinator log."""
        self.reload()
        results: list[DistributedTxnResult] = []
        for tid, entry in list(self.log.items()):
            state = entry["state"]
            participants = list(entry["participants"])
            if state in {"COMMITTED", "ABORTED"}:
                continue
            if state == "COMMITTING":
                pending = self._broadcast_decision(tid, participants, "2pc_commit")
                final_state = "COMMITTED" if not pending else "COMMITTING"
            else:  # INIT or ABORTING -> abort presumed
                pending = self._broadcast_decision(tid, participants, "2pc_abort")
                final_state = "ABORTED" if not pending else "ABORTING"
            with self._lock:
                self.log[tid]["state"] = final_state
                self._save()
            results.append(
                DistributedTxnResult(
                    tx_id=tid,
                    state=final_state,
                    participants=participants,
                    pending_participants=pending,
                )
            )
        return results
