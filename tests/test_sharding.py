"""Tests for deterministic hash sharding and query routing (Issue #15)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from smartdb.distributed import (
    DatabaseNode,
    InMemoryTransport,
    NodeConfig,
    NodeUnavailableError,
    ShardNotFoundError,
    ShardRouter,
    ShardedCluster,
)


class ShardingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _make_cluster(self, count: int = 3) -> tuple[ShardedCluster, InMemoryTransport, dict[str, DatabaseNode]]:
        transport = InMemoryTransport()
        nodes: dict[str, DatabaseNode] = {}
        for i in range(count):
            nid = f"node-{i}"
            node = DatabaseNode(NodeConfig(nid, data_dir=self.base / f"c{count}_{nid}"), transport)
            node.start()
            transport.register(node)
            nodes[nid] = node
        cluster = ShardedCluster(nodes, transport)
        return cluster, transport, nodes

    def test_deterministic_placement_and_distribution(self) -> None:
        for count in (2, 3, 5):
            r1 = ShardRouter([f"n{i}" for i in range(count)])
            r2 = ShardRouter([f"n{i}" for i in range(count)])
            used = set()
            for key in range(100):
                self.assertEqual(r1.node_for("Products", key), r2.node_for("Products", key))
                used.add(r1.node_for("Products", key))
            self.assertEqual(len(used), count)

        router = ShardRouter(["n0", "n1"])
        with self.assertRaises(ShardNotFoundError):
            router.node_for_shard(5)
        with self.assertRaises(ShardNotFoundError):
            router.shard_id_for("Products", None)
        with self.assertRaises(ShardNotFoundError):
            ShardRouter([])

    def test_routing_insert_get_update_delete_scan(self) -> None:
        cluster, _, nodes = self._make_cluster(3)
        try:
            cluster.create_table("Products", [("product_id", "INT"), ("name", "STR"), ("price", "FLOAT")])
            placed = {}
            for pid in range(1, 13):
                rec = {"product_id": pid, "name": f"Item-{pid}", "price": float(pid * 10)}
                node_id = cluster.insert("Products", rec)
                self.assertEqual(node_id, cluster.router.node_for("Products", pid))
                placed[pid] = node_id

            # Verify record actually landed only on its target shard.
            self.assertEqual(cluster.get("Products", 5), [{"product_id": 5, "name": "Item-5", "price": 50.0}])
            target_db = nodes[placed[5]].db
            assert target_db is not None
            self.assertTrue(any(r["product_id"] == 5 for r in target_db.execute("SELECT * FROM Products")))
            for nid, node in nodes.items():
                if nid != placed[5]:
                    assert node.db is not None
                    self.assertFalse(any(r["product_id"] == 5 for r in node.db.execute("SELECT * FROM Products")))

            # Update and delete route to same shard.
            self.assertEqual(cluster.update("Products", 5, {"price": 99.0}), 1)
            self.assertEqual(cluster.get("Products", 5)[0]["price"], 99.0)
            self.assertEqual(cluster.delete("Products", 5), 1)
            self.assertEqual(cluster.get("Products", 5), [])
            self.assertEqual(len(cluster.scan("Products")), 11)
        finally:
            for node in nodes.values():
                node.stop()

    def test_missing_keys_and_unavailable_shard_errors(self) -> None:
        cluster, transport, nodes = self._make_cluster(3)
        try:
            cluster.create_table("Products", [("product_id", "INT"), ("name", "STR")])
            with self.assertRaises(ShardNotFoundError):
                cluster.insert("Products", {"name": "NoID"})
            with self.assertRaises(ShardNotFoundError):
                cluster.create_table("Custom", [("id", "INT")])

            cluster.insert("Products", {"product_id": 1, "name": "A"})
            cluster.insert("Products", {"product_id": 2, "name": "B"})
            cluster.insert("Products", {"product_id": 3, "name": "C"})
            target = cluster.router.node_for("Products", 1)
            transport.stop_node(target)

            with self.assertRaises(NodeUnavailableError):
                cluster.get("Products", 1)
            with self.assertRaises(NodeUnavailableError):
                cluster.scan("Products", allow_partial=False)

            partial = cluster.scan("Products", allow_partial=True)
            self.assertTrue(all(r["product_id"] != 1 for r in partial))
        finally:
            for node in nodes.values():
                node.stop()


if __name__ == "__main__":
    unittest.main()
