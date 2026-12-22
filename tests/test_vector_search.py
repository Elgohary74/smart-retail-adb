"""Tests for exact top-k vector storage and similarity search (Issue #17)."""
from __future__ import annotations

import math
import random
import tempfile
import unittest
from pathlib import Path

from smartdb import (
    SmartRetailDB,
    ValidationError,
    VectorStore,
    cosine_similarity,
    euclidean_distance,
    full_scan_reference,
)


class VectorSearchTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_dir = Path(self.tmp.name) / "vdb"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_persistence_upsert_and_delete(self) -> None:
        with SmartRetailDB(self.db_dir) as db:
            store = VectorStore(db, "ProductVecs", dim=3)
            store.add("p1", [1.0, 0.0, 0.0], {"name": "A"})
            store.add("p2", [0.0, 1.0, 0.0], {"name": "B"})
            store.add("p1", [0.5, 0.5, 0.0], {"name": "A2"})  # upsert
            self.assertEqual(store.count(), 2)
            self.assertEqual(store.get("p1")["metadata"], {"name": "A2"})  # type: ignore[index]
            self.assertTrue(store.delete("p2"))
            self.assertFalse(store.delete("missing"))

        with SmartRetailDB(self.db_dir) as db:
            store = VectorStore(db, "ProductVecs", dim=3)
            self.assertEqual(store.count(), 1)
            res = store.search([1.0, 1.0, 0.0], k=1, metric="cosine")
            self.assertEqual(res[0].record_id, "p1")
            self.assertAlmostEqual(res[0].score, 1.0, places=6)

    def test_validation_zero_vectors_and_ties(self) -> None:
        with SmartRetailDB(self.db_dir) as db:
            with self.assertRaises(ValidationError):
                VectorStore(db, "Bad", dim=0)
            store = VectorStore(db, "Vecs", dim=2)
            for bad in ([1.0], [1.0, float("nan")], [1.0, float("inf")], [True, 0.0], ["a", 1.0]):
                with self.assertRaises(ValidationError):
                    store.add("x", bad)  # type: ignore[arg-type]
            with self.assertRaises(ValidationError):
                store.search([1.0, 0.0], k=-1)
            with self.assertRaises(ValidationError):
                store.search([1.0, 0.0], k=1, metric="manhattan")

            # Zero vector rule + deterministic tie-breaking by record_id asc.
            store.add("b", [1.0, 0.0])
            store.add("a", [1.0, 0.0])
            store.add("z", [0.0, 0.0])
            self.assertEqual(cosine_similarity([0.0, 0.0], [1.0, 0.0]), 0.0)
            self.assertAlmostEqual(euclidean_distance([0.0, 0.0], [3.0, 4.0]), 5.0)
            top = store.search([1.0, 0.0], k=3, metric="cosine")
            self.assertEqual([r.record_id for r in top], ["a", "b", "z"])

    def test_matches_full_scan_reference_both_metrics(self) -> None:
        rng = random.Random(42)
        records = [(f"item-{i:03d}", [rng.uniform(-1, 1) for _ in range(8)]) for i in range(60)]
        query = [rng.uniform(-1, 1) for _ in range(8)]
        with SmartRetailDB(self.db_dir) as db:
            store = VectorStore(db, "Embeddings", dim=8)
            for rid, vec in records:
                store.add(rid, vec)
            for metric in ("cosine", "euclidean"):
                for k in (0, 1, 5, 10, 100):
                    actual = store.search(query, k=k, metric=metric)
                    expected = full_scan_reference(records, query, k=k, metric=metric)
                    self.assertEqual([r.record_id for r in actual], [r.record_id for r in expected])
                    for a, e in zip(actual, expected):
                        self.assertTrue(math.isclose(a.score, e.score, rel_tol=1e-9, abs_tol=1e-9))


if __name__ == "__main__":
    unittest.main()
