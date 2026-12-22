"""Lock manager with Shared (S) / Exclusive (X) locks and wait-for-graph deadlock detection.

Compatibility matrix::

    Held \\ Req |  S  |  X
    -----------+-----+-----
         S     | Yes |  No
         X     |  No |  No

Strict 2PL: transactions acquire locks before accessing resources and release
all locks at commit or rollback via ``release_all(xid)``.

Deadlock detection: whenever a transaction must wait, we add edges
``waiter -> holders`` to a wait-for graph and run DFS for cycles. If a cycle
exists, the **youngest** transaction (largest ``xid``) in the cycle is chosen
as the victim and receives ``DeadlockError``.
"""
from __future__ import annotations

import enum
import threading
import time
from typing import Any

from .errors import DeadlockError, LockTimeoutError

ResourceKey = tuple[Any, ...]


class LockMode(str, enum.Enum):
    S = "S"
    X = "X"


def _compatible(held_mode: LockMode, req_mode: LockMode) -> bool:
    return held_mode is LockMode.S and req_mode is LockMode.S


class _LockEntry:
    def __init__(self) -> None:
        self.holders: dict[int, LockMode] = {}  # xid -> mode
        self.waiters: list[tuple[int, LockMode]] = []  # FIFO queue

    def can_grant(self, xid: int, mode: LockMode) -> bool:
        # Check compatibility with all OTHER holders.
        for other_xid, held_mode in self.holders.items():
            if other_xid != xid and not _compatible(held_mode, mode):
                return False
        # Upgrade requests (already holding S, requesting X) bypass non-upgrade waiters
        # so they do not starve behind new S waiters.
        if xid in self.holders:
            return True
        # FIFO fairness: if another waiter is ahead of us in the queue, wait.
        for waiter_xid, _ in self.waiters:
            if waiter_xid == xid:
                return True
            return False
        return True

    def conflicting_holders(self, xid: int, mode: LockMode) -> set[int]:
        return {
            other_xid
            for other_xid, held_mode in self.holders.items()
            if other_xid != xid and not _compatible(held_mode, mode)
        }


class LockManager:
    """Thread-safe lock table with wait-for-graph deadlock detection."""

    def __init__(self, default_timeout: float = 5.0):
        self.default_timeout = default_timeout
        self._cond = threading.Condition()
        self._locks: dict[ResourceKey, _LockEntry] = {}
        self._held_by: dict[int, set[ResourceKey]] = {}
        self._waiting_on: dict[int, tuple[ResourceKey, LockMode]] = {}
        self._victims: set[int] = set()
        self.deadlocks_detected = 0

    def acquire(
        self,
        xid: int,
        resource: ResourceKey,
        mode: LockMode,
        timeout: float | None = None,
    ) -> None:
        wait_limit = self.default_timeout if timeout is None else timeout
        deadline = time.monotonic() + wait_limit

        with self._cond:
            entry = self._locks.setdefault(resource, _LockEntry())
            # Re-entrant fast path: already holds equal or stronger lock.
            current = entry.holders.get(xid)
            if current is LockMode.X or (current is LockMode.S and mode is LockMode.S):
                return

            if entry.can_grant(xid, mode):
                entry.holders[xid] = mode
                self._held_by.setdefault(xid, set()).add(resource)
                return

            # Must wait: register in FIFO queue and check wait-for graph for cycles.
            wait_item = (xid, mode)
            entry.waiters.append(wait_item)
            self._waiting_on[xid] = (resource, mode)
            try:
                while True:
                    if xid in self._victims:
                        self._victims.discard(xid)
                        raise DeadlockError(
                            f"Transaction {xid} aborted as deadlock victim on {resource}"
                        )

                    if entry.can_grant(xid, mode):
                        entry.waiters.remove(wait_item)
                        self._waiting_on.pop(xid, None)
                        entry.holders[xid] = mode
                        self._held_by.setdefault(xid, set()).add(resource)
                        return

                    cycle = self._find_cycle(xid)
                    if cycle:
                        self.deadlocks_detected += 1
                        victim = max(cycle)  # youngest transaction in the cycle
                        if victim == xid:
                            raise DeadlockError(
                                f"Deadlock detected involving transactions {sorted(cycle)}; "
                                f"aborting youngest txn {victim}"
                            )
                        self._victims.add(victim)
                        self._cond.notify_all()

                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise LockTimeoutError(
                            f"Transaction {xid} timed out waiting for {mode.value} lock on {resource}"
                        )
                    self._cond.wait(timeout=min(remaining, 0.05))
            except BaseException:
                if wait_item in entry.waiters:
                    entry.waiters.remove(wait_item)
                self._waiting_on.pop(xid, None)
                self._victims.discard(xid)
                self._cleanup_entry(resource)
                self._cond.notify_all()
                raise

    def release_all(self, xid: int) -> None:
        """Release every lock held by ``xid`` and wake waiting transactions."""
        with self._cond:
            resources = self._held_by.pop(xid, set())
            for resource in resources:
                entry = self._locks.get(resource)
                if entry is not None:
                    entry.holders.pop(xid, None)
                    self._cleanup_entry(resource)
            self._waiting_on.pop(xid, None)
            self._victims.discard(xid)
            self._cond.notify_all()

    def held_locks(self, xid: int) -> dict[ResourceKey, LockMode]:
        with self._cond:
            result: dict[ResourceKey, LockMode] = {}
            for res in self._held_by.get(xid, set()):
                entry = self._locks.get(res)
                if entry and xid in entry.holders:
                    result[res] = entry.holders[xid]
            return result

    def wait_for_graph(self) -> dict[int, set[int]]:
        """Snapshot of the current wait-for graph: ``waiter_xid -> {blocker_xids}``."""
        with self._cond:
            return self._build_wait_for_graph()

    def _cleanup_entry(self, resource: ResourceKey) -> None:
        entry = self._locks.get(resource)
        if entry is not None and not entry.holders and not entry.waiters:
            del self._locks[resource]

    def _build_wait_for_graph(self) -> dict[int, set[int]]:
        graph: dict[int, set[int]] = {}
        for waiter_xid, (resource, mode) in self._waiting_on.items():
            entry = self._locks.get(resource)
            if entry is None:
                continue
            blockers = entry.conflicting_holders(waiter_xid, mode)
            # Also blocked by earlier waiters in the same FIFO queue (for upgrades/fairness).
            for queued_xid, _ in entry.waiters:
                if queued_xid == waiter_xid:
                    break
                if queued_xid != waiter_xid:
                    blockers.add(queued_xid)
            if blockers:
                graph[waiter_xid] = blockers
        return graph

    def _find_cycle(self, start: int) -> list[int] | None:
        graph = self._build_wait_for_graph()
        visited: set[int] = set()
        path: list[int] = []
        in_path: dict[int, int] = {}

        def dfs(node: int) -> list[int] | None:
            visited.add(node)
            in_path[node] = len(path)
            path.append(node)
            for nxt in graph.get(node, ()):
                if nxt in in_path:
                    return path[in_path[nxt]:]
                if nxt not in visited:
                    found = dfs(nxt)
                    if found is not None:
                        return found
            path.pop()
            del in_path[node]
            return None

        return dfs(start)
