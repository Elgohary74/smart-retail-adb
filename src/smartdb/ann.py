"""Bonus M7: deterministic text embeddings, IVF-Flat ANN index, and Recall@k (Issue #25)."""
from __future__ import annotations

import hashlib
import json
import math
import random
import re
import time
from pathlib import Path
from typing import Any, Sequence

from .interfaces import ValidationError
from .query import bind_parameters, evaluate_where, parse_select
from .vector import (
    VectorSearchResult,
    VectorStore,
    score_vector,
    sort_key_for_metric,
    validate_metric,
    validate_vector,
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    tmp.replace(path)


def recall_at_k(
    approx: Sequence[VectorSearchResult],
    exact: Sequence[VectorSearchResult],
    k: int,
) -> float:
    """Compute Recall@k comparing approximate results against an exact baseline."""
    if k <= 0 or not exact:
        return 1.0
    exact_ids = {r.record_id for r in exact[:k]}
    approx_ids = {r.record_id for r in approx[:k]}
    return len(exact_ids & approx_ids) / len(exact_ids)


class HashTextEmbedder:
    """Deterministic zero-dependency text embedder using hashed word + char n-grams.

    Produces L2-normalized fixed-dimensional float vectors and records model metadata
    so embedding generation time can be measured separately from vector search time.
    """

    def __init__(
        self,
        dim: int = 32,
        *,
        ngram_range: tuple[int, int] = (2, 4),
        model_name: str = "smartdb-char-ngram-hash-v1",
    ) -> None:
        if dim <= 0:
            raise ValidationError(f"Embedding dimensionality must be positive, got {dim}")
        min_n, max_n = ngram_range
        if min_n <= 0 or max_n < min_n:
            raise ValidationError(f"Invalid ngram_range {ngram_range!r}")
        self.dim = dim
        self.ngram_range = (min_n, max_n)
        self.model_name = model_name

    def _features(self, text: str) -> list[str]:
        tokens = _TOKEN_RE.findall(text.lower())
        feats: list[str] = [f"w:{tok}" for tok in tokens]
        min_n, max_n = self.ngram_range
        for tok in tokens:
            padded = f"<{tok}>"
            for n in range(min_n, max_n + 1):
                if len(padded) >= n:
                    for i in range(len(padded) - n + 1):
                        feats.append(f"c:{padded[i : i + n]}")
        return feats

    def embed(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        for feat in self._features(text):
            digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            val = int.from_bytes(digest, "big")
            bucket = val % self.dim
            sign = 1.0 if (val & (1 << 63)) else -1.0
            vec[bucket] += sign
        norm = math.sqrt(sum(x * x for x in vec))
        if norm > 0.0:
            vec = [x / norm for x in vec]
        return vec

    def embed_record(
        self,
        record_id: str,
        text: str,
        metadata: dict[str, Any] | None = None,
    ) -> tuple[list[float], dict[str, Any]]:
        enriched = dict(metadata) if metadata else {}
        enriched["embedding_model"] = self.model_name
        enriched["embedding_dim"] = self.dim
        enriched["source_id"] = str(record_id)
        return self.embed(text), enriched

    def embed_batch(self, texts: Sequence[str]) -> tuple[list[list[float]], float]:
        """Embed multiple texts and return (vectors, elapsed_seconds)."""
        start = time.perf_counter()
        vectors = [self.embed(t) for t in texts]
        return vectors, time.perf_counter() - start


class IVFIndex:
    """Inverted File (IVF-Flat) ANN index integrated with VectorStore and SmartRetailDB.

    Partitions stored vectors into ``n_lists`` clusters using deterministic Lloyd k-means.
    At query time, scores only the vectors inside the ``n_probe`` nearest clusters,
    optionally applying SQL-like ``WHERE`` metadata filters.
    """

    def __init__(
        self,
        store: VectorStore,
        *,
        n_lists: int = 16,
        max_iter: int = 10,
        seed: int = 42,
        metric: str = "cosine",
    ) -> None:
        if n_lists < 1:
            raise ValidationError(f"n_lists must be at least 1, got {n_lists}")
        if max_iter < 1:
            raise ValidationError(f"max_iter must be at least 1, got {max_iter}")
        self.store = store
        self.db = store.db
        self.dim = store.dim
        self.n_lists = n_lists
        self.max_iter = max_iter
        self.seed = seed
        self.metric = validate_metric(metric)
        self.index_path = store.db.directory / f"ivf_{store.table_name}.json"

        self.centroids: list[list[float]] = []
        self.lists: dict[int, list[str]] = {}
        self._id_to_cluster: dict[str, int] = {}
        self._vectors: dict[str, tuple[list[float], dict[str, Any] | None]] = {}
        self._load_if_exists()

    def _hydrate_vectors(self) -> None:
        self._vectors = {}
        for _, rec in self.store._iter_visible():
            self._vectors[str(rec["id"])] = (validate_vector(rec["vector"], self.dim), rec.get("metadata"))

    def _nearest_cluster(self, vec: Sequence[float], metric: str | None = None) -> int:
        m = metric or self.metric
        best_cid = 0
        best_score = score_vector(vec, self.centroids[0], m)
        for cid in range(1, len(self.centroids)):
            s = score_vector(vec, self.centroids[cid], m)
            if (m == "cosine" and s > best_score) or (m == "euclidean" and s < best_score):
                best_score = s
                best_cid = cid
        return best_cid

    def _mean_vector(self, vecs: Sequence[Sequence[float]]) -> list[float]:
        n = len(vecs)
        mean = [0.0] * self.dim
        for v in vecs:
            for i in range(self.dim):
                mean[i] += v[i]
        return [x / n for x in mean]

    def _save(self) -> None:
        payload = {
            "table_name": self.store.table_name,
            "dim": self.dim,
            "metric": self.metric,
            "n_lists": self.n_lists,
            "seed": self.seed,
            "centroids": self.centroids,
            "lists": {str(cid): ids for cid, ids in self.lists.items()},
        }
        _atomic_write_json(self.index_path, payload)

    def _load_if_exists(self) -> None:
        if not self.index_path.exists():
            return
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if data.get("dim") != self.dim or data.get("metric") != self.metric:
            return
        self.centroids = [[float(x) for x in c] for c in data.get("centroids", [])]
        raw_lists = data.get("lists", {})
        self.lists = {int(k): [str(rid) for rid in v] for k, v in raw_lists.items()}
        self._id_to_cluster = {}
        for cid, ids in self.lists.items():
            for rid in ids:
                self._id_to_cluster[rid] = cid
        if self.centroids:
            self._hydrate_vectors()

    def index_size_bytes(self) -> int:
        return self.index_path.stat().st_size if self.index_path.exists() else 0

    def build(self) -> dict[str, Any]:
        """Build or rebuild the IVF centroids and inverted lists from live stored vectors."""
        t0 = time.perf_counter()
        self._hydrate_vectors()
        ids = sorted(self._vectors.keys())
        self.centroids = []
        self.lists = {}
        self._id_to_cluster = {}

        if not ids:
            self._save()
            return {
                "n_vectors": 0,
                "n_lists": 0,
                "build_ms": round((time.perf_counter() - t0) * 1000.0, 4),
                "index_size_bytes": self.index_size_bytes(),
            }

        k_lists = min(self.n_lists, len(ids))
        rng = random.Random(self.seed)
        init_ids = rng.sample(ids, k_lists)
        self.centroids = [list(self._vectors[rid][0]) for rid in init_ids]

        assignments: dict[str, int] = {}
        for _ in range(self.max_iter):
            new_assignments: dict[str, int] = {}
            buckets: list[list[list[float]]] = [[] for _ in range(k_lists)]
            for rid in ids:
                vec = self._vectors[rid][0]
                cid = self._nearest_cluster(vec)
                new_assignments[rid] = cid
                buckets[cid].append(vec)
            changed = new_assignments != assignments
            assignments = new_assignments
            for cid in range(k_lists):
                if buckets[cid]:
                    self.centroids[cid] = self._mean_vector(buckets[cid])
            if not changed:
                break

        self.lists = {cid: [] for cid in range(k_lists)}
        for rid, cid in assignments.items():
            self.lists[cid].append(rid)
            self._id_to_cluster[rid] = cid
        self._save()

        return {
            "n_vectors": len(ids),
            "n_lists": k_lists,
            "build_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            "index_size_bytes": self.index_size_bytes(),
        }

    def rebuild(self) -> dict[str, Any]:
        """Rebuild index completely from current live rows in VectorStore."""
        return self.build()

    def add(
        self,
        record_id: str,
        vector: Sequence[float],
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Persist a vector in VectorStore and update the IVF inverted list in place."""
        rid = str(record_id)
        vec = validate_vector(vector, self.dim)
        self.store.add(rid, vec, metadata)
        if not self.centroids:
            self.build()
            return
        old_cid = self._id_to_cluster.pop(rid, None)
        if old_cid is not None and old_cid in self.lists:
            self.lists[old_cid] = [x for x in self.lists[old_cid] if x != rid]
        new_cid = self._nearest_cluster(vec)
        self.lists.setdefault(new_cid, []).append(rid)
        self._id_to_cluster[rid] = new_cid
        self._vectors[rid] = (vec, metadata)
        self._save()

    def delete(self, record_id: str) -> bool:
        """Delete a vector from VectorStore and remove it from its inverted list."""
        rid = str(record_id)
        deleted = self.store.delete(rid)
        if not deleted:
            return False
        old_cid = self._id_to_cluster.pop(rid, None)
        if old_cid is not None and old_cid in self.lists:
            self.lists[old_cid] = [x for x in self.lists[old_cid] if x != rid]
        self._vectors.pop(rid, None)
        self._save()
        return True

    def search(
        self,
        query: Sequence[float],
        k: int,
        *,
        n_probe: int = 4,
        metric: str | None = None,
        where: str | None = None,
        params: Any = None,
    ) -> list[VectorSearchResult]:
        """Approximate top-k search probing ``n_probe`` nearest centroids with optional WHERE filter."""
        if k < 0:
            raise ValidationError(f"k must be non-negative, got {k}")
        if n_probe < 1:
            raise ValidationError(f"n_probe must be at least 1, got {n_probe}")
        norm_metric = validate_metric(metric or self.metric)
        q = validate_vector(query, self.dim)
        if k == 0:
            return []
        if not self.centroids:
            self.build()
        if not self.centroids:
            return []

        where_expr = None
        if where is not None:
            where_expr = bind_parameters(
                parse_select(f"SELECT * FROM {self.store.table_name} WHERE {where}"),
                params,
            ).where

        # Rank centroids and probe the top n_probe inverted lists
        centroid_scores = [
            (cid, score_vector(q, c, norm_metric)) for cid, c in enumerate(self.centroids)
        ]
        if norm_metric == "cosine":
            centroid_scores.sort(key=lambda item: (-item[1], item[0]))
        else:
            centroid_scores.sort(key=lambda item: (item[1], item[0]))
        probed = [cid for cid, _ in centroid_scores[: min(n_probe, len(self.centroids))]]

        results: list[VectorSearchResult] = []
        for cid in probed:
            for rid in self.lists.get(cid, ()):
                entry = self._vectors.get(rid)
                if entry is None:
                    continue
                vec, meta = entry
                if where_expr is not None and not evaluate_where(where_expr, meta or {}):
                    continue
                results.append(
                    VectorSearchResult(
                        record_id=rid,
                        score=score_vector(q, vec, norm_metric),
                        metadata=meta,
                    )
                )
        results.sort(key=sort_key_for_metric(norm_metric))
        return results[:k]
