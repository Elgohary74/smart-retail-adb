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
from .protocol import NodeUnavailableError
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
        for node in self.cluster.all_nodes():
            def _make_store(payload: dict[str, Any], n=node) -> VectorStore:
                table = str(payload.get("table", self.table_name))
                dim = int(payload.get("dim", self.dim))
                return VectorStore(n._require_db(), table, dim)

            node.register_handler(
                "vector_add",
                lambda payload, make=_make_store: (
                    make(payload).add(payload["record_id"], payload["vector"], payload.get("metadata"))
                    or {"ok": True}
                ),
            )
            node.register_handler(
                "vector_delete",
                lambda payload, make=_make_store: {"deleted": make(payload).delete(payload["record_id"])},
            )
            node.register_handler(
                "vector_get",
                lambda payload, make=_make_store: {"record": make(payload).get(payload["record_id"])},
            )
            node.register_handler(
                "vector_count",
                lambda payload, make=_make_store: {"count": make(payload).count()},
            )
            node.register_handler(
                "vector_search",
                lambda payload, make=_make_store: [
                    r.to_dict()
                    for r in make(payload).search(
                        payload["query"],
                        k=int(payload["k"]),
                        metric=payload.get("metric", "cosine"),
                    )
                ],
            )
            # Ensure the vector table exists on every currently running node.
            if node.running and node.db is not None:
                VectorStore(node._require_db(), self.table_name, self.dim)

    def _base_payload(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"table": self.table_name, "dim": self.dim}
        if extra:
            payload.update(extra)
        return payload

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
        shard_id = self.cluster.router.node_for(self.table_name, rid)
        self.cluster._write_shard(
            shard_id,
            "vector_add",
            self._base_payload({"record_id": rid, "vector": vec, "metadata": metadata}),
        )
        return shard_id

    def get(self, record_id: str) -> dict[str, Any] | None:
        rid = str(record_id)
        shard_id = self.cluster.router.node_for(self.table_name, rid)
        data = self.cluster._read_shard(
            shard_id,
            "vector_get",
            self._base_payload({"record_id": rid}),
        )
        return data.get("record")

    def delete(self, record_id: str) -> bool:
        rid = str(record_id)
        shard_id = self.cluster.router.node_for(self.table_name, rid)
        data = self.cluster._write_shard(
            shard_id,
            "vector_delete",
            self._base_payload({"record_id": rid}),
        )
        return bool(data["deleted"])

    def count(self, allow_partial: bool = False) -> int:
        total = 0
        for shard_id in self.cluster.router.node_ids:
            try:
                data = self.cluster._read_shard(shard_id, "vector_count", self._base_payload())
                total += int(data["count"])
            except NodeUnavailableError:
                if not allow_partial:
                    raise
        return total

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

        for shard_id in self.cluster.router.node_ids:
            try:
                raw = self.cluster._read_shard(
                    shard_id,
                    "vector_search",
                    self._base_payload({"query": q, "k": k, "metric": norm_metric}),
                )
                queried.append(shard_id)
                candidates.append([VectorSearchResult.from_dict(item) for item in raw])
            except NodeUnavailableError:
                if not allow_partial:
                    raise
                failed.append(shard_id)

        merged = merge_top_k(candidates, k=k, metric=norm_metric)
        return DistributedSearchResult(
            results=merged,
            queried_shards=queried,
            failed_shards=failed,
            is_partial=bool(failed),
        )
