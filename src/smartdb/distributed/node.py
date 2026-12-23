"""DatabaseNode wrapping a local SmartRetailDB instance behind an RPC interface."""
from __future__ import annotations

import threading
from pathlib import Path
from typing import Any, Callable

from ..engine import SmartRetailDB
from ..storage.schema import Column, TableSchema
from .protocol import NodeConfig, NodeUnavailableError, RPCMessage, RPCResponse
from .transport import Transport

RPCHandler = Callable[[dict[str, Any]], Any]


class DatabaseNode:
    """Single node in a distributed SmartDB cluster reusing SmartRetailDB."""

    def __init__(self, config: NodeConfig, transport: Transport | None = None) -> None:
        self.config = config
        self.node_id = config.node_id
        self.data_dir = Path(config.data_dir)
        self.transport = transport
        self.db: SmartRetailDB | None = None
        self.running = False
        self._lock = threading.RLock()
        self._handlers: dict[str, RPCHandler] = {}
        self._register_default_handlers()

    def _register_default_handlers(self) -> None:
        self.register_handler("ping", lambda payload: {"node_id": self.node_id, "role": self.config.role})
        self.register_handler("status", self._handle_status)
        self.register_handler("create_table", self._handle_create_table)
        self.register_handler("create_index", self._handle_create_index)
        self.register_handler("insert", self._handle_insert)
        self.register_handler("scan", self._handle_scan)
        self.register_handler("execute", self._handle_execute)
        self.register_handler("update", self._handle_update)
        self.register_handler("delete", self._handle_delete)

    def register_handler(self, action: str, handler: RPCHandler) -> None:
        """Attach an RPC action handler (used by Raft, 2PC, and vector search)."""
        self._handlers[action] = handler

    def start(self) -> None:
        with self._lock:
            if self.running and self.db is not None:
                return
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self.db = SmartRetailDB(self.data_dir)
            self.running = True

    def stop(self) -> None:
        with self._lock:
            self.running = False
            if self.db is not None:
                self.db.close()
                self.db = None

    def restart(self) -> None:
        """Close and reopen the underlying SmartRetailDB to verify disk persistence."""
        with self._lock:
            self.stop()
            self.start()

    def _require_db(self) -> SmartRetailDB:
        if not self.running or self.db is None:
            raise NodeUnavailableError(f"Node {self.node_id!r} is stopped")
        return self.db

    def handle_rpc(self, message: RPCMessage) -> RPCResponse:
        with self._lock:
            if not self.running or self.db is None:
                return RPCResponse(
                    ok=False,
                    error=f"Node {self.node_id!r} is stopped",
                    error_type="NodeUnavailableError",
                )
            handler = self._handlers.get(message.action)
            if handler is None:
                return RPCResponse(
                    ok=False,
                    error=f"Unknown RPC action {message.action!r}",
                    error_type="DistributedError",
                )
            try:
                result = handler(message.payload)
                return RPCResponse(ok=True, data=result)
            except Exception as exc:
                return RPCResponse(ok=False, error=str(exc), error_type=type(exc).__name__)

    # -- default storage handlers -----------------------------------------
    def _handle_status(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        return {
            "node_id": self.node_id,
            "role": self.config.role,
            "running": self.running,
            "tables": db.list_tables(),
            "data_dir": str(self.data_dir),
        }

    def _handle_create_table(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        name = payload["table"]
        raw_fields = payload["fields"]
        if isinstance(raw_fields, list) and raw_fields:
            if isinstance(raw_fields[0], dict):
                fields: Any = TableSchema([Column.from_dict(c) for c in raw_fields])
            elif isinstance(raw_fields[0], (list, tuple)):
                fields = [tuple(c) for c in raw_fields]
            else:
                fields = raw_fields
        else:
            fields = raw_fields
        layout = payload.get("layout", "row")
        if name not in db.list_tables():
            db.create_table(name, fields, layout=layout)
        return {"table": name, "created": True}

    def _handle_create_index(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        table_name = payload["table"]
        field = payload["field"]
        kind = db.create_index(
            table_name,
            field,
            index_type=payload.get("index_type", "auto"),
            reads=int(payload.get("reads", 100)),
            writes=int(payload.get("writes", 10)),
        )
        return {"table": table_name, "field": field, "kind": kind}

    def _handle_insert(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        locator = db.insert(payload["table"], payload["record"])
        return {"locator": list(locator)}

    def _handle_execute(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        db = self._require_db()
        return db.execute(
            payload["sql"],
            payload.get("params"),
            vectorized=bool(payload.get("vectorized", False)),
            batch_size=int(payload.get("batch_size", 256)),
            join_algorithm=payload.get("join_algorithm", "auto"),
        )

    def _handle_scan(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        db = self._require_db()
        table_name = payload["table"]
        table = db._get_table(table_name)
        key_field = payload.get("key_field")
        key_value = payload.get("key_value")
        use_mvcc = len(db.txn.versions) > 0
        snap = db.txn.snapshot_for(None) if use_mvcc else None
        rows: list[dict[str, Any]] = []

        if (
            key_field is not None
            and key_value is not None
            and db.index_manager.has_index(table_name, key_field)
        ):
            locators = db.index_manager.search(table_name, key_field, key_value) or []
            seen: set[tuple[int, int]] = set()
            for loc in locators:
                loc_key = (int(loc[0]), int(loc[1]))
                if loc_key in seen:
                    continue
                seen.add(loc_key)
                if use_mvcc and not db.txn.is_visible(table_name, loc_key, snap):  # type: ignore[arg-type]
                    continue
                record = db._safe_get_record(table, loc_key)
                if record is not None and record.get(key_field) == key_value:
                    rows.append(dict(record))
            return rows

        for loc, record in table.iter_records():
            if use_mvcc and not db.txn.is_visible(table_name, loc, snap):  # type: ignore[arg-type]
                continue
            if key_field is not None and record.get(key_field) != key_value:
                continue
            rows.append(dict(record))
        return rows

    def _handle_update(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        table_name = payload["table"]
        key_field = payload["key_field"]
        key_value = payload["key_value"]
        updates = payload["updates"]
        updated = 0
        if len(db.txn.versions) > 0:
            with db.begin() as tx:
                for loc, record in tx.find(table_name):
                    if record.get(key_field) == key_value:
                        merged = dict(record)
                        merged.update(updates)
                        tx.update(table_name, loc, merged)
                        updated += 1
            return {"updated": updated}
        table = db._get_table(table_name)
        for loc, record in list(table.iter_records()):
            if record.get(key_field) == key_value:
                merged = dict(record)
                merged.update(updates)
                db.update(table_name, loc, merged)
                updated += 1
        return {"updated": updated}

    def _handle_delete(self, payload: dict[str, Any]) -> dict[str, Any]:
        db = self._require_db()
        table_name = payload["table"]
        key_field = payload["key_field"]
        key_value = payload["key_value"]
        deleted = 0
        if len(db.txn.versions) > 0:
            with db.begin() as tx:
                for loc, record in tx.find(table_name):
                    if record.get(key_field) == key_value:
                        tx.delete(table_name, loc)
                        deleted += 1
            return {"deleted": deleted}
        table = db._get_table(table_name)
        for loc, record in list(table.iter_records()):
            if record.get(key_field) == key_value:
                db.delete(table_name, loc)
                deleted += 1
        return {"deleted": deleted}
