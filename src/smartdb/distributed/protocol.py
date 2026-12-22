"""Shared message formats, cluster config, and exceptions for distributed SmartDB."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from ..interfaces import SmartDBError


class DistributedError(SmartDBError):
    """Base error for distributed database operations."""


class NodeUnavailableError(DistributedError):
    """Raised when a target node is stopped, unreachable, or partitioned."""


class ShardNotFoundError(DistributedError):
    """Raised when a shard key, shard id, or table shard mapping is missing."""


class NotLeaderError(DistributedError):
    """Raised when a write is sent to a Raft node that is not the leader."""

    def __init__(self, message: str, leader_id: str | None = None):
        super().__init__(message)
        self.leader_id = leader_id


class DistributedTxnError(DistributedError):
    """Raised when a distributed transaction fails or cannot reach a decision."""


@dataclass(frozen=True)
class NodeConfig:
    """Identity, network address, role, and local storage directory for one node."""

    node_id: str
    host: str = "127.0.0.1"
    port: int = 0
    data_dir: str | Path = "."
    role: str = "storage"

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "data_dir": str(self.data_dir),
            "role": self.role,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "NodeConfig":
        return cls(
            node_id=data["node_id"],
            host=data.get("host", "127.0.0.1"),
            port=int(data.get("port", 0)),
            data_dir=data.get("data_dir", "."),
            role=data.get("role", "storage"),
        )


@dataclass
class ClusterConfig:
    """Static membership configuration for a local multi-node SmartDB cluster."""

    nodes: list[NodeConfig]
    shard_count: int | None = None

    def __post_init__(self) -> None:
        if not self.nodes:
            raise DistributedError("Cluster must contain at least one node")
        ids = [n.node_id for n in self.nodes]
        if len(set(ids)) != len(ids):
            raise DistributedError("Cluster node_ids must be unique")
        if self.shard_count is None:
            self.shard_count = len(self.nodes)

    def get_node(self, node_id: str) -> NodeConfig:
        for node in self.nodes:
            if node.node_id == node_id:
                return node
        raise NodeUnavailableError(f"Unknown node {node_id!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "nodes": [n.to_dict() for n in self.nodes],
            "shard_count": self.shard_count,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ClusterConfig":
        return cls(
            nodes=[NodeConfig.from_dict(item) for item in data["nodes"]],
            shard_count=data.get("shard_count"),
        )


@dataclass
class RPCMessage:
    """JSON-serializable request sent between clients and database nodes."""

    action: str
    payload: dict[str, Any] = field(default_factory=dict)
    sender: str = "client"
    request_id: str = field(default_factory=lambda: uuid4().hex[:12])

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "payload": self.payload,
            "sender": self.sender,
            "request_id": self.request_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RPCMessage":
        return cls(
            action=str(data["action"]),
            payload=dict(data.get("payload") or {}),
            sender=str(data.get("sender", "client")),
            request_id=str(data.get("request_id", uuid4().hex[:12])),
        )


@dataclass
class RPCResponse:
    """JSON-serializable response returned by a database node."""

    ok: bool
    data: Any = None
    error: str | None = None
    error_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "data": self.data,
            "error": self.error,
            "error_type": self.error_type,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RPCResponse":
        return cls(
            ok=bool(data["ok"]),
            data=data.get("data"),
            error=data.get("error"),
            error_type=data.get("error_type"),
        )
