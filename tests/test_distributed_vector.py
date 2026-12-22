"""Tests for distributed exact top-k vector search and result merging (Issue #19)."""
from __future__ import annotations

import math
import random
import tempfile
import unittest
from pathlib import Path

from smartdb import (
    DistributedVectorStore,
    VectorSearchResult,
    full_scan_reference,
    merge_top_k,
)
from smartdb.distributed import (
    DatabaseNode,
    InMemoryTransport,
    NodeConfig,
    NodeUnavailableError,
    ShardedCluster,
)


class DistributedVectorSearchTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _make_cluster(self, count: int) -> tuple[ShardedCluster, InMemoryTransport, dict[str, DatabaseNode]]:
        transport = InMemoryTransport()
        nodes: dict[str, DatabaseNode] = {}
        for i in range(count):
            nid = f"shard-{i}"
            node = DatabaseNode(NodeConfig(nid, data_dir=self.base / f"c{count}_{nid}"), transport)
            node.start()
            transport.register(node)
            nodes[nid] = node
        return ShardedCluster(nodes, transport), transport, nodes

    def test_matches_global_reference_across_shard_counts(self) -> None:
        rng = random.Random(123)
        records = [(f"p-{i:03d}", [rng.uniform(-1.0, 1.0) for _ in range(8)]) for i in range(90)]
        query = [rng.uniform(-1.0, 1.0) for _ in range(8)]

        for shard_count in (1, 3, 5):
            cluster, _, nodes = self._make_cluster(shard_count)
            try:
                store = DistributedVectorStore(cluster, "ProductVecs", dim=8)
                for rid, vec in records:
                    store.add(rid, vec, {"id": rid})

                for metric in ("cosine", "euclidean"):
                    for k in (0, 1, 5, 15):
                        res = store.search(query, k=k, metric=metric)
                        expected = full_scan_reference(records, query, k=k, metric=metric)
                        self.assertFalse(res.is_partial)
                        self.assertEqual(len(res.queried_shards), shard_count)
                        self.assertEqual(res.failed_shards, [])
                        self.assertEqual(
                            [r.record_id for r in res.results],
                            [r.record_id for r in expected],
                        )
                        for a, e in zip(res.results, expected):
                            self.assertTrue(math.isclose(a.score, e.score, rel_tol=1e-9, abs_tol=1e-9))
            finally:
                for node in nodes.values():
                    node.stop()

    def test_merge_top_k_deduplicates_and_breaks_ties(self) -> None:
        s1 = [
            VectorSearchResult("b", 0.8),
            VectorSearchResult("a", 0.8),
            VectorSearchResult("dup", 0.5),
        ]
        s2 = [
            VectorSearchResult("dup", 0.9),
            VectorSearchResult("c", 0.8),
        ]
        merged = merge_top_k([s1, s2], k=3, metric="cosine")
        self.assertEqual([r.record_id for r in merged], ["dup", "a", "b"])
        self.assertAlmostEqual(merged[0].score, 0.9)

        # For euclidean, lower score wins on duplicate id.
        e1 = [VectorSearchResult("x", 2.0), VectorSearchResult("b", 1.0)]
        e2 = [VectorSearchResult("x", 0.5), VectorSearchResult("a", 1.0)]
        merged_e = merge_top_k([e1, e2], k=3, metric="euclidean")
        self.assertEqual([r.record_id for r in merged_e], ["x", "a", "b"])
        self.assertAlmostEqual(merged_e[0].score, 0.5)

    def test_unavailable_shard_strict_vs_partial_results(self) -> None:
        cluster, transport, nodes = self._make_cluster(3)
        try:
            store = DistributedVectorStore(cluster, "ProductVecs", dim=3)
            for i in range(15):
                store.add(f"p-{i:02d}", [float(i), 1.0, 0.0])

            down = "shard-1"
            transport.stop_node(down)

            with self.assertRaises(NodeUnavailableError):
                store.search([5.0, 1.0, 0.0], k=5, metric="cosine", allow_partial=False)

            partial = store.search([5.0, 1.0, 0.0], k=5, metric="cosine", allow_partial=True)
            self.assertTrue(partial.is_partial)
            self.assertEqual(partial.failed_shards, [down])
            self.assertEqual(sorted(partial.queried_shards), ["shard-0", "shard-2"])
            self.assertEqual(len(partial.results), 5)
            for item in partial.results:
                self.assertNotEqual(cluster.router.node_for("ProductVecs", item.record_id), down)
        finally:
            for node in nodes.values():
                node.stop()


if __name__ == "__main__":
    unittest.main()
