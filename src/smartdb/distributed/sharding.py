"""Deterministic hash-based data sharding and query routing."""
from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from ..storage.schema import ColumnSpec, TableSchema
from .node import DatabaseNode
from .protocol import NodeUnavailableError, RPCMessage, ShardNotFoundError
from .transport import Transport

if TYPE_CHECKING:  # pragma: no cover
    from .raft import RaftCluster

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
    """Routes reads and writes across static single-node or Raft-replicated shards."""

    def __init__(
        self,
        nodes: Mapping[str, DatabaseNode],
        transport: Transport,
        shard_keys: dict[str, str] | None = None,
        raft_groups: Mapping[str, "RaftCluster"] | None = None,
    ) -> None:
        self.nodes: dict[str, DatabaseNode] = dict(nodes)
        self.raft_groups: dict[str, "RaftCluster"] = dict(raft_groups or {})
        shard_ids = list(self.nodes.keys()) if self.nodes else list(self.raft_groups.keys())
        if not shard_ids:
            raise ShardNotFoundError("ShardedCluster requires at least one node or raft group")
        self.transport = transport
        self.router = ShardRouter(shard_ids)
        self.shard_keys: dict[str, str] = dict(DEFAULT_SHARD_KEYS)
        if shard_keys:
            self.shard_keys.update(shard_keys)

    def all_nodes(self) -> list[DatabaseNode]:
        """Return all unique DatabaseNodes across direct shards and Raft groups."""
        seen: dict[str, DatabaseNode] = {}
        for node in self.nodes.values():
            seen[node.node_id] = node
        for group in self.raft_groups.values():
            for rnode in group.nodes.values():
                seen[rnode.db_node.node_id] = rnode.db_node
        return list(seen.values())

    def target_node_id(self, shard_id: str) -> str:
        """Resolve a shard id to the node id that currently serves it."""
        if shard_id in self.raft_groups:
            leader = self.raft_groups[shard_id].leader()
            if leader is None:
                raise NodeUnavailableError(f"No active Raft leader for shard {shard_id!r}")
            return leader.node_id
        if shard_id not in self.nodes:
            raise ShardNotFoundError(f"Unknown shard node {shard_id!r}")
        return shard_id

    def _shard_key_for(self, table: str) -> str:
        key = self.shard_keys.get(table)
        if not key:
            raise ShardNotFoundError(f"No shard key configured for table {table!r}")
        return key

    def _send_node(self, node_id: str, action: str, payload: dict[str, Any]) -> Any:
        resp = self.transport.send(node_id, RPCMessage(action=action, payload=payload))
        if not resp.ok:
            if resp.error_type == "NodeUnavailableError":
                raise NodeUnavailableError(resp.error or f"Node {node_id!r} unavailable")
            raise RuntimeError(f"RPC {action!r} failed on {node_id!r}: {resp.error}")
        return resp.data

    def _send(self, node_id: str, action: str, payload: dict[str, Any]) -> Any:
        if node_id not in self.nodes:
            raise ShardNotFoundError(f"Unknown shard node {node_id!r}")
        return self._send_node(node_id, action, payload)

    def _write_shard(self, shard_id: str, action: str, payload: dict[str, Any]) -> Any:
        if shard_id in self.raft_groups:
            return self.raft_groups[shard_id].submit({"op": action, **payload})["result"]
        return self._send(shard_id, action, payload)

    def _read_shard(self, shard_id: str, action: str, payload: dict[str, Any]) -> Any:
        node_id = self.target_node_id(shard_id)
        return self._send_node(node_id, action, payload)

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
        for shard_id in self.router.node_ids:
            self._write_shard(shard_id, "create_table", payload)

    def create_index(
        self,
        table: str,
        field: str,
        index_type: str = "auto",
        reads: int = 100,
        writes: int = 10,
    ) -> None:
        payload = {
            "table": table,
            "field": field,
            "index_type": index_type,
            "reads": reads,
            "writes": writes,
        }
        for shard_id in self.router.node_ids:
            self._write_shard(shard_id, "create_index", payload)

    def insert(self, table: str, record: dict[str, Any]) -> str:
        key_field = self._shard_key_for(table)
        if key_field not in record:
            raise ShardNotFoundError(f"Missing shard key {key_field!r} in record for {table!r}")
        shard_id = self.router.node_for(table, record[key_field])
        self._write_shard(shard_id, "insert", {"table": table, "record": record})
        return shard_id

    def get(self, table: str, key_value: Any) -> list[dict[str, Any]]:
        key_field = self._shard_key_for(table)
        shard_id = self.router.node_for(table, key_value)
        return self._read_shard(shard_id, "scan", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
        })

    def update(self, table: str, key_value: Any, updates: dict[str, Any]) -> int:
        key_field = self._shard_key_for(table)
        shard_id = self.router.node_for(table, key_value)
        data = self._write_shard(shard_id, "update", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
            "updates": updates,
        })
        return int(data["updated"])

    def delete(self, table: str, key_value: Any) -> int:
        key_field = self._shard_key_for(table)
        shard_id = self.router.node_for(table, key_value)
        data = self._write_shard(shard_id, "delete", {
            "table": table,
            "key_field": key_field,
            "key_value": key_value,
        })
        return int(data["deleted"])

    def scan(self, table: str, allow_partial: bool = False) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for shard_id in self.router.node_ids:
            try:
                rows.extend(self._read_shard(shard_id, "scan", {"table": table}))
            except NodeUnavailableError:
                if not allow_partial:
                    raise
        return rows

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        shard_key_value: Any = None,
        table: str | None = None,
        allow_partial: bool = False,
    ) -> list[dict[str, Any]]:
        """Execute a SQL SELECT/JOIN on one shard (when routed) or across all shards."""
        payload = {"sql": sql, "params": params}
        if shard_key_value is not None and table is not None:
            shard_id = self.router.node_for(table, shard_key_value)
            return list(self._read_shard(shard_id, "execute", payload))
        rows: list[dict[str, Any]] = []
        for shard_id in self.router.node_ids:
            try:
                rows.extend(self._read_shard(shard_id, "execute", payload))
            except NodeUnavailableError:
                if not allow_partial:
                    raise
        return rows
