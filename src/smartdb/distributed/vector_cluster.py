"""Distributed exact top-k vector search over sharded SmartDB nodes."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from ..interfaces import ValidationError
from ..vector import (
    VectorSearchResult,
    VectorStore,
    sort_key_for_metric,
    validate_metric,
    validate_vector,
)
from .protocol import NodeUnavailableError, RPCMessage
from .sharding import ShardedCluster


@dataclass(frozen=True)
class DistributedSearchResult:
    """Merged global top-k results plus shard availability metadata."""

    results: list[VectorSearchResult]
    queried_shards: list[str]
    failed_shards: list[str]
    is_partial: bool


def merge_top_k(
    shard_results: Sequence[Sequence[VectorSearchResult]],
    k: int,
    metric: str = "cosine",
) -> list[VectorSearchResult]:
    """Merge local top-k candidate lists, deduplicating record_ids and breaking ties."""
    norm_metric = validate_metric(metric)
    if k < 0:
        raise ValidationError(f"k must be non-negative, got {k}")
    if k == 0:
        return []

    best_by_id: dict[str, VectorSearchResult] = {}
    for candidates in shard_results:
        for item in candidates:
            existing = best_by_id.get(item.record_id)
            if existing is None:
                best_by_id[item.record_id] = item
                continue
            is_better = (
                item.score > existing.score if norm_metric == "cosine" else item.score < existing.score
            )
            if is_better:
                best_by_id[item.record_id] = item

    merged = list(best_by_id.values())
    merged.sort(key=sort_key_for_metric(norm_metric))
    return merged[:k]


class DistributedVectorStore:
    """Shards fixed-dimensional vectors across a ShardedCluster and merges local top-k."""

    def __init__(self, cluster: ShardedCluster, table_name: str, dim: int) -> None:
        if dim <= 0:
            raise ValidationError(f"Vector dimensionality must be positive, got {dim}")
        self.cluster = cluster
        self.table_name = table_name
        self.dim = dim
        self._register_handlers()

    def _register_handlers(self) -> None:
        for node in self.cluster.nodes.values():
            def _make_store(n=node) -> VectorStore:
                return VectorStore(n._require_db(), self.table_name, self.dim)

            node.register_handler(
                "vector_add",
                lambda payload, make=_make_store: (
                    make().add(payload["record_id"], payload["vector"], payload.get("metadata"))
                    or {"ok": True}
                ),
            )
            node.register_handler(
                "vector_delete",
                lambda payload, make=_make_store: {"deleted": make().delete(payload["record_id"])},
            )
            node.register_handler(
                "vector_search",
                lambda payload, make=_make_store: [
                    r.to_dict()
                    for r in make().search(
                        payload["query"],
                        k=int(payload["k"]),
                        metric=payload.get("metric", "cosine"),
                    )
                ],
            )
            # Ensure the vector table exists on every currently running shard.
            if node.running and node.db is not None:
                _make_store()

    def _send(self, node_id: str, action: str, payload: dict[str, Any]) -> Any:
        resp = self.cluster.transport.send(node_id, RPCMessage(action=action, payload=payload))
        if not resp.ok:
            if resp.error_type == "NodeUnavailableError":
                raise NodeUnavailableError(resp.error or f"Node {node_id!r} unavailable")
            raise RuntimeError(f"RPC {action!r} failed on {node_id!r}: {resp.error}")
        return resp.data

    def add(
        self,
        record_id: str,
        vector: Sequence[float],
        metadata: dict[str, Any] | None = None,
    ) -> str:
        rid = str(record_id)
        if not rid:
            raise ValidationError("record_id must be non-empty")
        vec = validate_vector(vector, self.dim)
        node_id = self.cluster.router.node_for(self.table_name, rid)
        self._send(node_id, "vector_add", {"record_id": rid, "vector": vec, "metadata": metadata})
        return node_id

    def delete(self, record_id: str) -> bool:
        rid = str(record_id)
        node_id = self.cluster.router.node_for(self.table_name, rid)
        data = self._send(node_id, "vector_delete", {"record_id": rid})
        return bool(data["deleted"])

    def search(
        self,
        query: Sequence[float],
        k: int,
        metric: str = "cosine",
        allow_partial: bool = False,
    ) -> DistributedSearchResult:
        norm_metric = validate_metric(metric)
        if k < 0:
            raise ValidationError(f"k must be non-negative, got {k}")
        q = validate_vector(query, self.dim)

        queried: list[str] = []
        failed: list[str] = []
        candidates: list[list[VectorSearchResult]] = []

        for node_id in self.cluster.router.node_ids:
            try:
                raw = self._send(
                    node_id,
                    "vector_search",
                    {"query": q, "k": k, "metric": norm_metric},
                )
                queried.append(node_id)
                candidates.append([VectorSearchResult.from_dict(item) for item in raw])
            except NodeUnavailableError:
                if not allow_partial:
                    raise
                failed.append(node_id)

        merged = merge_top_k(candidates, k=k, metric=norm_metric)
        return DistributedSearchResult(
            results=merged,
            queried_shards=queried,
            failed_shards=failed,
            is_partial=bool(failed),
        )
