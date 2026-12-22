"""Deterministic hash-based data sharding and query routing."""
from __future__ import annotations

import hashlib
from typing import Any, Mapping, Sequence

from ..storage.schema import ColumnSpec, TableSchema
from .node import DatabaseNode
from .protocol import NodeUnavailableError, RPCMessage, ShardNotFoundError
from .transport import Transport

DEFAULT_SHARD_KEYS: dict[str, str] = {
    "Products": "product_id",
    "Customers": "customer_id",
    "Orders": "order_id",
    "OrderItems": "order_id",
    "Inventory": "product_id",
}


class ShardRouter:
    """Maps (table, key) deterministically to a shard index and node_id using SHA-256."""

    def __init__(self, node_ids: Sequence[str]) -> None:
        if not node_ids:
            raise ShardNotFoundError("ShardRouter requires at least one node_id")
        if len(set(node_ids)) != len(node_ids):
            raise ShardNotFoundError("ShardRouter node_ids must be unique")
        self.node_ids: tuple[str, ...] = tuple(node_ids)

    @property
    def num_shards(self) -> int:
        return len(self.node_ids)

    def shard_id_for(self, table: str, key: Any) -> int:
        if key is None:
            raise ShardNotFoundError(f"Shard key cannot be None for table {table!r}")
        digest = hashlib.sha256(f"{table}:{key}".encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % len(self.node_ids)

    def node_for_shard(self, shard_id: int) -> str:
        if shard_id < 0 or shard_id >= len(self.node_ids):
            raise ShardNotFoundError(f"Unknown shard id {shard_id!r}")
        return self.node_ids[shard_id]

    def node_for(self, table: str, key: Any) -> str:
        return self.node_for_shard(self.shard_id_for(table, key))


class ShardedCluster:
    """Routes reads and writes across a static set of sharded DatabaseNodes."""

    def __init__(
        self,
        nodes: Mapping[str, DatabaseNode],
        transport: Transport,
        shard_keys: dict[str, str] | None = None,
    ) -> None:
        if not nodes:
            raise ShardNotFoundError("ShardedCluster requires at least one node")
        self.nodes: dict[str, DatabaseNode] = dict(nodes)
        self.transport = transport
        self.router = ShardRouter(list(self.nodes.keys()))
        self.shard_keys: dict[str, str] = dict(DEFAULT_SHARD_KEYS)
        if shard_keys:
            self.shard_keys.update(shard_keys)

    def _shard_key_for(self, table: str) -> str:
        key = self.shard_keys.get(table)
        if not key:
            raise ShardNotFoundError(f"No shard key configured for table {table!r}")
        return key

    def _send(self, node_id: str, action: str, payload: dict[str, Any]) -> Any:
        if node_id not in self.nodes:
            raise ShardNotFoundError(f"Unknown shard node {node_id!r}")
        resp = self.transport.send(node_id, RPCMessage(action=action, payload=payload))
        if not resp.ok:
            if resp.error_type == "NodeUnavailableError":
                raise NodeUnavailableError(resp.error or f"Node {node_id!r} unavailable")
            raise RuntimeError(f"RPC {action!r} failed on {node_id!r}: {resp.error}")
        return resp.data

    def create_table(
        self,
        name: str,
        fields: TableSchema | Sequence[ColumnSpec],
        shard_key: str | None = None,
        layout: str = "row",
    ) -> None:
        if shard_key is not None:
            self.shard_keys[name] = shard_key
        else:
            self._shard_key_for(name)
        schema = fields if isinstance(fields, TableSchema) else TableSchema.from_spec(fields)
        payload = {"table": name, "fields": schema.to_dict(), "layout": layout}
        for node_id in self.router.node_ids:
            self._send(node_id, "create_table", payload)

    def insert(self, table: str, record: dict[str, Any]) -> str:
        key_field = self._shard_key_for(table)
        if key_field not in record:
            raise ShardNotFoundError(f"Missing shard key {key_field!r} in record for {table!r}")
        node_id = self.router.node_for(table, record[key_field])
        self._send(node_id, "insert", {"table": table, "record": record})
        return node_id

    def get(self, table: str, key_value: Any) -> list[dict[str, Any]]:
        key_field = self._shard_key_for(table)
        node_id = self.router.node_for(table, key_value)
        return self._send(node_id, "scan", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
        })

    def update(self, table: str, key_value: Any, updates: dict[str, Any]) -> int:
        key_field = self._shard_key_for(table)
        node_id = self.router.node_for(table, key_value)
        data = self._send(node_id, "update", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
            "updates": updates,
        })
        return int(data["updated"])

    def delete(self, table: str, key_value: Any) -> int:
        key_field = self._shard_key_for(table)
        node_id = self.router.node_for(table, key_value)
        data = self._send(node_id, "delete", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
        })
        return int(data["deleted"])

    def scan(self, table: str, allow_partial: bool = False) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for node_id in self.router.node_ids:
            try:
                rows.extend(self._send(node_id, "scan", {"table": table}))
            except NodeUnavailableError:
                if not allow_partial:
                    raise
        return rows
