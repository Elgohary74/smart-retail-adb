"""Fixed-dimensional vector storage and exact top-k similarity search over SmartRetailDB."""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Sequence

from .engine import SmartRetailDB
from .interfaces import ValidationError
from .query import bind_parameters, evaluate_where, parse_select

VALID_METRICS = frozenset({"cosine", "euclidean"})


@dataclass(frozen=True)
class VectorSearchResult:
    """One ranked match returned by exact top-k vector search."""

    record_id: str
    score: float
    metadata: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"record_id": self.record_id, "score": self.score, "metadata": self.metadata}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "VectorSearchResult":
        return cls(
            record_id=str(data["record_id"]),
            score=float(data["score"]),
            metadata=data.get("metadata"),
        )


def validate_vector(vector: Sequence[float], dim: int) -> list[float]:
    """Validate fixed length and finite numeric entries; return a list of floats."""
    if dim <= 0:
        raise ValidationError(f"Vector dimensionality must be positive, got {dim}")
    if not isinstance(vector, (list, tuple)):
        raise ValidationError("Vector must be a list or tuple of numbers")
    if len(vector) != dim:
        raise ValidationError(f"Expected vector of length {dim}, got {len(vector)}")
    out: list[float] = []
    for i, val in enumerate(vector):
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise ValidationError(f"Vector element {i} must be numeric, got {type(val).__name__}")
        fval = float(val)
        if not math.isfinite(fval):
            raise ValidationError(f"Vector element {i} must be finite, got {val!r}")
        out.append(fval)
    return out


def validate_metric(metric: str) -> str:
    norm = metric.lower().strip()
    if norm not in VALID_METRICS:
        raise ValidationError(f"Unsupported metric {metric!r}; expected one of {sorted(VALID_METRICS)}")
    return norm


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    """Cosine similarity in [-1, 1] (higher is closer). Zero vectors return 0.0."""
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (math.sqrt(norm_a) * math.sqrt(norm_b))


def euclidean_distance(a: Sequence[float], b: Sequence[float]) -> float:
    """Euclidean (L2) distance >= 0 (lower is closer)."""
    return math.sqrt(sum((x - y) * (x - y) for x, y in zip(a, b)))


def score_vector(a: Sequence[float], b: Sequence[float], metric: str) -> float:
    return cosine_similarity(a, b) if metric == "cosine" else euclidean_distance(a, b)


def sort_key_for_metric(metric: str):
    """Deterministic tie-breaking: higher cosine / lower euclidean, then record_id asc."""
    if metric == "cosine":
        return lambda item: (-item.score, item.record_id)
    return lambda item: (item.score, item.record_id)


def full_scan_reference(
    records: Sequence[tuple[str, Sequence[float]]],
    query: Sequence[float],
    k: int,
    metric: str = "cosine",
) -> list[VectorSearchResult]:
    """Pure-Python exact full-scan baseline for correctness verification."""
    norm_metric = validate_metric(metric)
    if k < 0:
        raise ValidationError(f"k must be non-negative, got {k}")
    q = validate_vector(query, len(query))
    if k == 0 or not records:
        return []
    scored: list[VectorSearchResult] = []
    for record_id, vec in records:
        v = validate_vector(vec, len(q))
        scored.append(VectorSearchResult(record_id=str(record_id), score=score_vector(q, v, norm_metric)))
    scored.sort(key=sort_key_for_metric(norm_metric))
    return scored[:k]


class VectorStore:
    """Stores fixed-dimensional vectors inside a SmartRetailDB table and runs exact top-k search."""

    def __init__(self, db: SmartRetailDB, table_name: str, dim: int) -> None:
        if dim <= 0:
            raise ValidationError(f"Vector dimensionality must be positive, got {dim}")
        self.db = db
        self.table_name = table_name
        self.dim = dim
        if table_name not in db.list_tables():
            db.create_table(
                table_name,
                [("id", "STR", False), ("vector", "ANY", False), ("metadata", "ANY", True)],
                layout="row",
            )

    def _iter_visible(self, txn: Any = None):
        table = self.db._get_table(self.table_name)
        use_mvcc = len(self.db.txn.versions) > 0
        snap = self.db.txn.snapshot_for(txn) if use_mvcc else None
        for loc, rec in table.iter_records():
            if use_mvcc and not self.db.txn.is_visible(self.table_name, loc, snap):  # type: ignore[arg-type]
                continue
            yield loc, rec

    def _find_locator(self, record_id: str, txn: Any = None) -> tuple[int, int] | None:
        for loc, rec in self._iter_visible(txn):
            if rec["id"] == record_id:
                return loc
        return None

    def add(self, record_id: str, vector: Sequence[float], metadata: dict[str, Any] | None = None) -> None:
        """Insert or update (upsert) a vector record in the custom engine."""
        rid = str(record_id)
        if not rid:
            raise ValidationError("record_id must be non-empty")
        vec = validate_vector(vector, self.dim)
        row = {"id": rid, "vector": vec, "metadata": metadata}
        if len(self.db.txn.versions) > 0:
            with self.db.begin() as tx:
                loc = self._find_locator(rid, txn=tx)
                if loc is not None:
                    tx.update(self.table_name, loc, row)
                else:
                    tx.insert(self.table_name, row)
            return
        loc = self._find_locator(rid)
        if loc is not None:
            self.db.update(self.table_name, loc, row)
        else:
            self.db.insert(self.table_name, row)

    def get(self, record_id: str, *, txn: Any = None) -> dict[str, Any] | None:
        rid = str(record_id)
        for _, rec in self._iter_visible(txn):
            if rec["id"] == rid:
                return dict(rec)
        return None

    def delete(self, record_id: str) -> bool:
        rid = str(record_id)
        if len(self.db.txn.versions) > 0:
            with self.db.begin() as tx:
                loc = self._find_locator(rid, txn=tx)
                if loc is None:
                    return False
                tx.delete(self.table_name, loc)
            return True
        loc = self._find_locator(rid)
        if loc is None:
            return False
        self.db.delete(self.table_name, loc)
        return True

    def count(self, *, txn: Any = None) -> int:
        return sum(1 for _ in self._iter_visible(txn))

    def search(
        self,
        query: Sequence[float],
        k: int,
        metric: str = "cosine",
        *,
        where: str | None = None,
        params: Any = None,
        txn: Any = None,
    ) -> list[VectorSearchResult]:
        """Exact top-k similarity search with optional SQL-like WHERE metadata filtering."""
        norm_metric = validate_metric(metric)
        if k < 0:
            raise ValidationError(f"k must be non-negative, got {k}")
        q = validate_vector(query, self.dim)
        if k == 0:
            return []
        where_expr = None
        if where is not None:
            where_expr = bind_parameters(
                parse_select(f"SELECT * FROM {self.table_name} WHERE {where}"),
                params,
            ).where
        results: list[VectorSearchResult] = []
        for _, rec in self._iter_visible(txn):
            meta = rec.get("metadata")
            if where_expr is not None and not evaluate_where(where_expr, meta or {}):
                continue
            vec = validate_vector(rec["vector"], self.dim)
            results.append(
                VectorSearchResult(
                    record_id=str(rec["id"]),
                    score=score_vector(q, vec, norm_metric),
                    metadata=meta,
                )
            )
        results.sort(key=sort_key_for_metric(norm_metric))
        return results[:k]
