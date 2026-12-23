"""Transaction manager: BEGIN / COMMIT / ROLLBACK, write sets and MVCC visibility."""
from __future__ import annotations

import enum
import threading
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from ..interfaces import RecordNotFoundError, ValidationError
from ..query import bind_parameters, evaluate_where, parse_select
from . import recovery
from . import wal as walmod
from .errors import DeadlockError, SimulatedCrash, TransactionStateError, WriteConflictError
from .lock_manager import LockManager, LockMode, ResourceKey
from .versions import Snapshot, VersionStore
from .wal import WriteAheadLog

if TYPE_CHECKING:  # pragma: no cover
    from ..engine import SmartRetailDB

Locator = tuple[int, int]


class Isolation(str, enum.Enum):
    READ_COMMITTED = "READ COMMITTED"
    REPEATABLE_READ = "REPEATABLE READ"
    SERIALIZABLE = "SERIALIZABLE"

    @classmethod
    def parse(cls, value: "Isolation | str") -> "Isolation":
        if isinstance(value, Isolation):
            return value
        normalized = str(value).upper().replace("_", " ").strip()
        for level in cls:
            if level.value == normalized:
                return level
        raise ValidationError(f"Unknown isolation level {value!r}")


class TxnState(str, enum.Enum):
    ACTIVE = "ACTIVE"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


class Transaction:
    """One unit of work. Use it from a single thread.

    State machine::

        ACTIVE --commit()--> COMMITTED
        ACTIVE --rollback()/error--> ABORTED
    """

    def __init__(self, manager: "TransactionManager", xid: int, isolation: Isolation):
        self.manager = manager
        self.xid = xid
        self.isolation = isolation
        self.thread_id = threading.get_ident()
        self.state = TxnState.ACTIVE
        # Undo information, newest last: (kind, table, locator, prev_lsn) where kind
        # is "insert" or "delete" and prev_lsn is the transaction's previous log record.
        self.write_set: list[tuple[str, str, Locator, int]] = []
        self.began = False  # BEGIN is logged lazily, at the first write
        self.last_lsn = 0
        self.last_prev = 0
        self.snapshot: Snapshot = manager.take_snapshot(xid)

    # -- helpers -----------------------------------------------------------
    def _require_active(self) -> None:
        if self.state is not TxnState.ACTIVE:
            raise TransactionStateError(f"Transaction {self.xid} is {self.state.value}")

    def _statement_snapshot(self) -> Snapshot:
        """READ COMMITTED refreshes its snapshot for every statement."""
        if self.isolation is Isolation.READ_COMMITTED:
            self.snapshot = self.manager.take_snapshot(self.xid)
        return self.snapshot

    def _guard(self):
        """Run a statement; any failure other than a user error keeps the txn open."""
        return self.manager.db._latch

    # -- reads -------------------------------------------------------------
    def get(self, table: str, locator: Locator) -> dict[str, Any]:
        self._require_active()
        if self.isolation is Isolation.SERIALIZABLE:
            self.manager.acquire_lock(self, ("table", table), LockMode.S)
        with self._guard():
            snap = self._statement_snapshot()
            loc = (int(locator[0]), int(locator[1]))
            record = self.manager.visible_record(table, loc, snap)
            if record is None:
                raise RecordNotFoundError(f"Record {loc} is not visible in table {table!r}")
            return record

    def find(
        self,
        table: str,
        where: str | None = None,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[tuple[Locator, dict[str, Any]]]:
        """Return ``[(locator, record)]`` of rows visible to this transaction."""
        self._require_active()
        if self.isolation is Isolation.SERIALIZABLE:
            self.manager.acquire_lock(self, ("table", table), LockMode.S)
        with self._guard():
            snap = self._statement_snapshot()
            return self.manager.visible_rows(table, where, params, snap)

    def scan(self, table: str) -> list[dict[str, Any]]:
        return [record for _, record in self.find(table)]

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        vectorized: bool = False,
        batch_size: int = 256,
        join_algorithm: str = "auto",
    ) -> list[dict[str, Any]]:
        """Execute a SQL-like SELECT / JOIN query under this transaction's snapshot."""
        self._require_active()
        return self.manager.db.execute(
            sql,
            params,
            vectorized=vectorized,
            batch_size=batch_size,
            join_algorithm=join_algorithm,
            txn=self,
        )

    def execute_result(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        vectorized: bool = False,
        batch_size: int = 256,
        join_algorithm: str = "auto",
    ):
        """Execute a SELECT / JOIN query under this transaction and return a QueryResult."""
        self._require_active()
        return self.manager.db.execute_result(
            sql,
            params,
            vectorized=vectorized,
            batch_size=batch_size,
            join_algorithm=join_algorithm,
            txn=self,
        )

    def execute_optimized(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 256,
        force_plan: str | None = None,
    ):
        """Run a cost-based optimized query under this transaction's snapshot."""
        self._require_active()
        return self.manager.db.execute_optimized(
            sql,
            params,
            batch_size=batch_size,
            force_plan=force_plan,
            txn=self,
        )

    # -- writes ------------------------------------------------------------
    def insert(self, table: str, record: dict[str, Any]) -> Locator:
        self._require_active()
        if self.isolation is Isolation.SERIALIZABLE:
            self.manager.acquire_lock(self, ("table", table), LockMode.X)
        with self._guard():
            return self.manager.write_insert(self, table, record)

    def delete(self, table: str, locator: Locator) -> None:
        self._require_active()
        loc = (int(locator[0]), int(locator[1]))
        if self.isolation is Isolation.SERIALIZABLE:
            self.manager.acquire_lock(self, ("table", table), LockMode.X)
        self.manager.acquire_lock(self, ("row", table, loc), LockMode.X)
        with self._guard():
            self.manager.write_delete(self, table, loc)

    def update(self, table: str, locator: Locator, record: dict[str, Any]) -> Locator:
        """Replace a row: the old version is closed and a new version is inserted."""
        self._require_active()
        loc = (int(locator[0]), int(locator[1]))
        if self.isolation is Isolation.SERIALIZABLE:
            self.manager.acquire_lock(self, ("table", table), LockMode.X)
        self.manager.acquire_lock(self, ("row", table, loc), LockMode.X)
        with self._guard():
            self.manager.write_delete(self, table, loc)
            return self.manager.write_insert(self, table, record)

    def update_where(
        self,
        table: str,
        where: str | None,
        params: Sequence[Any] | Mapping[str, Any] | None,
        changes: dict[str, Any],
    ) -> int:
        """Apply ``changes`` to every visible row matching ``where``; returns the row count."""
        rows = self.find(table, where, params)
        for locator, record in rows:
            self.update(table, locator, {**record, **changes})
        return len(rows)

    def delete_where(
        self, table: str, where: str | None, params: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> int:
        rows = self.find(table, where, params)
        for locator, _ in rows:
            self.delete(table, locator)
        return len(rows)

    # -- end of transaction ---------------------------------------------------
    def commit(self) -> None:
        self._require_active()
        with self._guard():
            self.manager.finish_commit(self)

    def rollback(self) -> None:
        if self.state is TxnState.ABORTED:
            return
        self._require_active()
        with self._guard():
            self.manager.finish_rollback(self)

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.state is not TxnState.ACTIVE:
            return
        if exc_type is None:
            self.commit()
        else:
            self.rollback()


class TransactionManager:
    """Owns transaction ids, version metadata and the active-transaction table."""

    def __init__(
        self,
        db: "SmartRetailDB",
        *,
        wal_sync: bool = True,
        crash_points: set[str] | None = None,
    ):
        self.db = db
        self._closed = False
        self.versions = VersionStore()
        self.next_xid = 1
        self.commit_seq = 0  # number of commits so far
        self.commit_order: dict[int, int] = {}  # xid -> commit sequence number
        self.active: dict[int, Transaction] = {}
        self.locks = LockManager()
        # Write-ahead logging and recovery (see recovery.py).
        self.wal = WriteAheadLog(db.directory / "wal.log", sync=wal_sync)
        self.meta_path = db.directory / "txn_meta.json"
        self.crash_points: set[str] = set(crash_points) if crash_points else set()
        self.last_recovery: dict[str, Any] = {}
        db.pool.before_write = self.wal.flush  # the write-ahead rule
        try:
            recovery.recover(self)
        except SimulatedCrash:
            self.wal.abandon()
            raise

    # -- lifecycle -----------------------------------------------------------
    def begin(self, isolation: Isolation | str = Isolation.REPEATABLE_READ) -> Transaction:
        level = Isolation.parse(isolation)
        with self.db._latch:
            xid = self.next_xid
            self.next_xid += 1
            txn = Transaction(self, xid, level)
            self.active[xid] = txn
            return txn

    def take_snapshot(self, xid: int) -> Snapshot:
        return Snapshot(seq=self.commit_seq, xid=xid)

    def snapshot_for(self, txn: Transaction | None) -> Snapshot:
        """Return the MVCC snapshot for ``txn`` (or a committed-only snapshot if ``None``)."""
        if txn is None:
            return self.take_snapshot(0)
        return txn._statement_snapshot()

    # -- logging helpers --------------------------------------------------------
    def crash(self, point: str) -> None:
        """Crash-injection hook: raises ``SimulatedCrash`` if ``point`` is armed."""
        if point in self.crash_points:
            raise SimulatedCrash(point)

    def log(self, txn: Transaction, rtype: str, **fields: Any) -> int:
        """Append a log record for ``txn`` (BEGIN is written before its first record)."""
        if not txn.began:
            txn.last_lsn = self.wal.append({"type": walmod.BEGIN, "xid": txn.xid, "prev": 0})
            txn.began = True
        lsn = self.wal.append({"type": rtype, "xid": txn.xid, "prev": txn.last_lsn, **fields})
        txn.last_prev = txn.last_lsn  # the record before this one (undo chain)
        txn.last_lsn = lsn
        return lsn

    def checkpoint(self) -> int:
        return recovery.checkpoint(self)

    def acquire_lock(self, txn: Transaction, resource: ResourceKey, mode: LockMode) -> None:
        """Acquire a lock under strict 2PL. Auto-aborts ``txn`` if chosen as deadlock victim."""
        # Avoid self-blocking when two transactions are interleaved on the same thread.
        if resource[0] == "row":
            cur_tid = threading.get_ident()
            for other_xid, other_txn in list(self.active.items()):
                if other_xid != txn.xid and other_txn.thread_id == cur_tid:
                    if resource in self.locks.held_locks(other_xid):
                        raise WriteConflictError(
                            f"Row {resource[2]} of {resource[1]!r} is locked by transaction {other_xid}"
                        )
        try:
            self.locks.acquire(txn.xid, resource, mode)
        except DeadlockError:
            txn.rollback()
            raise

    def finish_commit(self, txn: Transaction) -> None:
        if txn.began:  # read-only transactions write nothing to the log
            self.crash("before_commit_record")
            self.log(txn, walmod.COMMIT)
            self.crash("after_commit_record_unflushed")
            self.wal.flush()  # force-log-at-commit: the transaction is durable from here
            self.crash("after_commit_before_data_flush")
        self.commit_seq += 1
        self.commit_order[txn.xid] = self.commit_seq
        self.active.pop(txn.xid, None)
        txn.state = TxnState.COMMITTED
        txn.write_set.clear()
        self.locks.release_all(txn.xid)

    def finish_rollback(self, txn: Transaction) -> None:
        """Undo the write set newest-first so the logical state is restored."""
        if txn.began:
            self.log(txn, walmod.ABORT)
        for kind, table, locator, prev in reversed(txn.write_set):
            self.undo_operation(kind, table, locator)
            if txn.began:
                action = "undo_insert" if kind == "insert" else "undo_delete"
                self.log(txn, walmod.CLR, action=action, table=table, loc=list(locator), undo_next=prev)
        if txn.began:
            self.log(txn, walmod.END)
        txn.write_set.clear()
        self.active.pop(txn.xid, None)
        txn.state = TxnState.ABORTED
        self.locks.release_all(txn.xid)

    def undo_operation(self, kind: str, table: str, locator: Locator) -> None:
        if kind == "insert":
            self.versions.remove(table, locator)
            try:
                self.db.delete(table, locator)  # also removes index entries
            except RecordNotFoundError:
                pass
        else:  # "delete" -> reopen the old version
            self.versions.clear_xmax(table, locator)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for txn in list(self.active.values()):
            txn.rollback()
        self.wal.flush()
        self.db.pool.flush()
        recovery._save_meta(self, checkpoint_lsn=self.wal.flushed_lsn)
        self.wal.close()

    def abandon(self) -> None:
        """Simulate an abrupt crash: drop unflushed WAL tail without rolling back."""
        self._closed = True
        self.active.clear()
        self.wal.abandon()

    # -- version cleanup -----------------------------------------------------
    def oldest_snapshot_seq(self) -> int:
        """Smallest commit sequence any running transaction may still need.

        READ COMMITTED takes a fresh snapshot per statement, so it never pins
        old versions between statements.
        """
        seqs = [
            txn.snapshot.seq
            for txn in self.active.values()
            if txn.isolation is not Isolation.READ_COMMITTED
        ]
        return min(seqs + [self.commit_seq])

    def vacuum(self) -> int:
        """Physically remove versions no active or future snapshot can see.

        A version is *dead* when its ``xmax`` committed at or before the oldest
        snapshot still in use. Returns the number of removed versions.
        """
        with self.db._latch:
            horizon = self.oldest_snapshot_seq()
            dead = []
            for (table, locator), (xmin, xmax) in self.versions.items():
                if xmax and xmax not in self.active and self.commit_order.get(xmax, 0) <= horizon:
                    dead.append((table, locator))
            for table, locator in dead:
                self.versions.remove(table, locator)
                try:
                    self.db.delete(table, locator)
                except RecordNotFoundError:
                    pass
            # Commit numbers at or below the horizon are visible to every snapshot.
            for xid in [x for x, seq in self.commit_order.items() if seq <= horizon]:
                del self.commit_order[xid]
            return len(dead)

    # -- visibility ----------------------------------------------------------
    def _xid_visible(self, snap: Snapshot, xid: int) -> bool:
        """Is the effect of transaction ``xid`` visible under ``snap``?"""
        if xid == 0 or xid == snap.xid:
            return True
        if xid in self.active:
            return False  # uncommitted: no dirty reads
        return self.commit_order.get(xid, 0) <= snap.seq

    def is_visible(self, table: str, locator: Locator, snap: Snapshot) -> bool:
        xmin, xmax = self.versions.get(table, locator)
        if not self._xid_visible(snap, xmin):
            return False
        return not (xmax and self._xid_visible(snap, xmax))

    def visible_record(self, table: str, locator: Locator, snap: Snapshot) -> dict[str, Any] | None:
        if not self.is_visible(table, locator, snap):
            return None
        try:
            return self.db.tables[table].get_record(locator)
        except (KeyError, IndexError):
            return None

    def visible_rows(
        self,
        table: str,
        where: str | None,
        params: Sequence[Any] | Mapping[str, Any] | None,
        snap: Snapshot,
    ) -> list[tuple[Locator, dict[str, Any]]]:
        storage = self.db._get_table(self.db._normal_name(table))
        expr = None
        if where is not None:
            query = bind_parameters(parse_select(f"SELECT * FROM {table} WHERE {where}"), params)
            expr = query.where
            self.db._validate_query_columns(storage, query)
        rows = []
        for locator, record in storage.iter_records():
            if self.is_visible(table, locator, snap) and evaluate_where(expr, record):
                rows.append((locator, record))
        return rows

    # -- writes --------------------------------------------------------------
    def write_insert(self, txn: Transaction, table: str, record: dict[str, Any]) -> Locator:
        self.db._get_table(self.db._normal_name(table))
        locator = self.db.insert(table, record)  # validates, writes page + indexes
        self.versions.add_insert(table, locator, txn.xid)
        record_as_stored = self.db.tables[table].get_record(locator)
        self.log(txn, walmod.INSERT, table=table, loc=list(locator), rec=record_as_stored)
        txn.write_set.append(("insert", table, locator, txn.last_prev))
        return locator

    def write_delete(self, txn: Transaction, table: str, locator: Locator) -> None:
        self.db._get_table(self.db._normal_name(table))
        snap = txn.snapshot if txn.isolation is not Isolation.READ_COMMITTED else self.take_snapshot(txn.xid)
        if self.visible_record(table, locator, snap) is None:
            raise RecordNotFoundError(f"Record {locator} is not visible in table {table!r}")
        _, xmax = self.versions.get(table, locator)
        if xmax and xmax != txn.xid:
            raise WriteConflictError(
                f"Row {locator} of {table!r} was changed by transaction {xmax}"
            )
        self.versions.set_xmax(table, locator, txn.xid)
        self.log(txn, walmod.DELETE, table=table, loc=list(locator))
        txn.write_set.append(("delete", table, locator, txn.last_prev))
