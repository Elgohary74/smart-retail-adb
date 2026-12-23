"""Tests for Bonus M7: HashTextEmbedder, IVFIndex ANN, hybrid SQL filtering, and Recall@k (#25)."""
from __future__ import annotations

import math
import random
import tempfile
import unittest
from pathlib import Path

from smartdb import (
    HashTextEmbedder,
    IVFIndex,
    SmartRetailDB,
    ValidationError,
    VectorStore,
    recall_at_k,
)


def _clustered_data(seed: int = 42, n_clusters: int = 8, per_cluster: int = 15, dim: int = 12):
    rng = random.Random(seed)
    centers = [[rng.uniform(-1.0, 1.0) for _ in range(dim)] for _ in range(n_clusters)]
    rows = []
    cats = ("Electronics", "Accessories", "Home", "Office")
    for c_idx, center in enumerate(centers):
        for j in range(per_cluster):
            rid = f"p-{c_idx}-{j}"
            vec = [x + rng.gauss(0.0, 0.08) for x in center]
            norm = math.sqrt(sum(v * v for v in vec)) or 1.0
            vec = [v / norm for v in vec]
            meta = {"category": cats[c_idx % len(cats)], "price": float(20 + (j * 15))}
            rows.append((rid, vec, meta))
    return rows


class TestANNSearch(unittest.TestCase):
    def test_hash_text_embedder_determinism_metadata_and_timing(self) -> None:
        embedder = HashTextEmbedder(dim=24)
        v1 = embedder.embed("Wireless mechanical keyboard with RGB backlight")
        v2 = embedder.embed("Wireless mechanical keyboard with RGB backlight")
        self.assertEqual(len(v1), 24)
        self.assertEqual(v1, v2)
        self.assertAlmostEqual(math.sqrt(sum(x * x for x in v1)), 1.0, places=6)

        vec, meta = embedder.embed_record("p1", "Gaming mouse", {"category": "Accessories"})
        self.assertEqual(len(vec), 24)
        self.assertEqual(meta["embedding_model"], embedder.model_name)
        self.assertEqual(meta["embedding_dim"], 24)
        self.assertEqual(meta["source_id"], "p1")
        self.assertEqual(meta["category"], "Accessories")

        batch, elapsed = embedder.embed_batch(["Keyboard", "Mouse", "Monitor"])
        self.assertEqual(len(batch), 3)
        self.assertGreaterEqual(elapsed, 0.0)

    def test_ivf_matches_exact_when_probing_all_lists_and_recall_improves(self) -> None:
        rows = _clustered_data(seed=7, n_clusters=8, per_cluster=15, dim=12)
        for metric in ("cosine", "euclidean"):
            with self.subTest(metric=metric), tempfile.TemporaryDirectory() as tmp:
                with SmartRetailDB(Path(tmp) / "db") as db:
                    ivf = db.ann_index("Vecs", dim=12, n_lists=8, metric=metric, seed=42)
                    for rid, vec, meta in rows:
                        ivf.store.add(rid, vec, meta)
                    info = ivf.build()
                    self.assertEqual(info["n_vectors"], len(rows))
                    self.assertEqual(info["n_lists"], 8)
                    self.assertGreater(info["index_size_bytes"], 0)

                    q = rows[0][1]
                    exact = ivf.store.search(q, k=10, metric=metric)
                    r1 = recall_at_k(ivf.search(q, k=10, n_probe=1), exact, 10)
                    r4 = recall_at_k(ivf.search(q, k=10, n_probe=4), exact, 10)
                    r8 = recall_at_k(ivf.search(q, k=10, n_probe=8), exact, 10)
                    self.assertLessEqual(r1, r4)
                    self.assertLessEqual(r4, r8)
                    self.assertAlmostEqual(r8, 1.0, places=9)

    def test_hybrid_sql_filter_on_exact_and_ivf(self) -> None:
        rows = _clustered_data(seed=11, n_clusters=6, per_cluster=10, dim=8)
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                store = VectorStore(db, "Items", dim=8)
                for rid, vec, meta in rows:
                    store.add(rid, vec, meta)
                ivf = IVFIndex(store, n_lists=6, seed=42, metric="cosine")
                ivf.build()

                q = rows[0][1]
                exact_filt = store.search(q, k=5, where="category = ? AND price <= ?", params=["Electronics", 80.0])
                self.assertGreater(len(exact_filt), 0)
                for res in exact_filt:
                    self.assertEqual(res.metadata["category"], "Electronics")  # type: ignore[index]
                    self.assertLessEqual(res.metadata["price"], 80.0)  # type: ignore[index]

                ivf_filt = ivf.search(q, k=5, n_probe=6, where="category = ? AND price <= ?", params=["Electronics", 80.0])
                self.assertEqual(recall_at_k(ivf_filt, exact_filt, 5), 1.0)
                self.assertEqual([r.record_id for r in ivf_filt], [r.record_id for r in exact_filt])

    def test_updates_deletes_and_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_dir = Path(tmp) / "persist"
            with SmartRetailDB(db_dir) as db:
                ivf = db.ann_index("ProdEmb", dim=4, n_lists=2, metric="cosine", seed=42)
                ivf.add("p1", [1.0, 0.0, 0.0, 0.0], {"category": "A"})
                ivf.add("p2", [0.0, 1.0, 0.0, 0.0], {"category": "B"})
                ivf.add("p3", [0.9, 0.1, 0.0, 0.0], {"category": "A"})
                ivf.build()

                # Upsert p2 to align with query [1, 0, 0, 0] and delete p1
                ivf.add("p2", [1.0, 0.0, 0.0, 0.0], {"category": "A"})
                self.assertTrue(ivf.delete("p1"))
                self.assertFalse(ivf.delete("missing"))

                exact = ivf.store.search([1.0, 0.0, 0.0, 0.0], k=5)
                approx = ivf.search([1.0, 0.0, 0.0, 0.0], k=5, n_probe=2)
                self.assertEqual([r.record_id for r in approx], [r.record_id for r in exact])
                self.assertEqual([r.record_id for r in approx], ["p2", "p3"])

            with SmartRetailDB(db_dir) as db2:
                ivf2 = db2.ann_index("ProdEmb", dim=4, n_lists=2, metric="cosine", seed=42)
                reloaded = ivf2.search([1.0, 0.0, 0.0, 0.0], k=5, n_probe=2)
                self.assertEqual([r.record_id for r in reloaded], ["p2", "p3"])

    def test_validation_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                store = VectorStore(db, "V", dim=4)
                with self.assertRaises(ValidationError):
                    IVFIndex(store, n_lists=0)
                ivf = IVFIndex(store, n_lists=2)
                with self.assertRaises(ValidationError):
                    ivf.search([1.0, 0.0, 0.0, 0.0], k=2, n_probe=0)
                with self.assertRaises(ValidationError):
                    ivf.search([1.0, 0.0], k=2)


if __name__ == "__main__":
    unittest.main()
