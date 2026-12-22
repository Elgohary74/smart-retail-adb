"""Tests for Raft leader election, log replication, failover, and restart (Issue #16)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from smartdb.distributed import (
    DatabaseNode,
    DistributedError,
    InMemoryTransport,
    NodeConfig,
    NotLeaderError,
    RaftCluster,
    RaftNode,
)


class RaftTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _make_raft_cluster(self, size: int = 3) -> tuple[RaftCluster, InMemoryTransport, list[RaftNode]]:
        transport = InMemoryTransport()
        ids = [f"r{i}" for i in range(size)]
        db_nodes: list[DatabaseNode] = []
        raft_nodes: list[RaftNode] = []
        for nid in ids:
            dbn = DatabaseNode(NodeConfig(nid, data_dir=self.base / f"raft{size}_{nid}"), transport)
            dbn.start()
            transport.register(dbn)
            rn = RaftNode(nid, ids, dbn, transport)
            db_nodes.append(dbn)
            raft_nodes.append(rn)
        return RaftCluster(raft_nodes), transport, raft_nodes

    def _stop_all(self, nodes: list[RaftNode]) -> None:
        for rn in nodes:
            rn.db_node.stop()

    def test_election_replication_and_ordered_apply(self) -> None:
        cluster, _, nodes = self._make_raft_cluster(3)
        try:
            leader = cluster.elect_leader("r0")
            self.assertEqual(leader.node_id, "r0")
            self.assertEqual(leader.current_term, 1)

            # Non-leader rejects writes.
            with self.assertRaises(NotLeaderError):
                nodes[1].propose({"op": "insert", "table": "Products", "record": {}})

            cluster.submit({
                "op": "create_table",
                "table": "Products",
                "fields": [("product_id", "INT"), ("name", "STR")],
            })
            cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 1, "name": "Tea"}})
            cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 2, "name": "Milk"}})
            cluster.submit({"op": "update", "table": "Products", "key_field": "product_id", "key_value": 1, "updates": {"name": "Green Tea"}})

            for rn in nodes:
                self.assertEqual(len(rn.log), 4)
                assert rn.db_node.db is not None
                rows = sorted(rn.db_node.db.execute("SELECT * FROM Products"), key=lambda r: r["product_id"])
                self.assertEqual(rows, [
                    {"product_id": 1, "name": "Green Tea"},
                    {"product_id": 2, "name": "Milk"},
                ])
        finally:
            self._stop_all(nodes)

    def test_minority_failure_commits_and_majority_failure_rejects(self) -> None:
        cluster, transport, nodes = self._make_raft_cluster(5)
        try:
            cluster.elect_leader("r0")
            cluster.submit({
                "op": "create_table",
                "table": "Products",
                "fields": [("product_id", "INT"), ("name", "STR")],
            })
            # Lose 2 of 5 followers (still have quorum of 3).
            transport.stop_node("r3")
            transport.stop_node("r4")
            cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 1, "name": "A"}})

            # Lose a 3rd follower -> no quorum (2/5).
            transport.stop_node("r2")
            with self.assertRaises(DistributedError):
                cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 2, "name": "B"}})

            # Bring followers back and catch them up.
            transport.start_node("r2")
            transport.start_node("r3")
            transport.start_node("r4")
            cluster.sync_all()
            for rn in nodes:
                assert rn.db_node.db is not None
                ids = sorted(r["product_id"] for r in rn.db_node.db.execute("SELECT * FROM Products"))
                self.assertEqual(ids, [1, 2])
        finally:
            self._stop_all(nodes)

    def test_leader_failover_and_follower_restart_catchup(self) -> None:
        cluster, transport, nodes = self._make_raft_cluster(3)
        try:
            old_leader = cluster.elect_leader("r0")
            cluster.submit({
                "op": "create_table",
                "table": "Products",
                "fields": [("product_id", "INT"), ("name", "STR")],
            })
            cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 1, "name": "One"}})

            # Crash old leader; r1 takes over in a higher term.
            transport.stop_node(old_leader.node_id)
            old_leader.db_node.stop()
            new_leader = cluster.elect_leader("r1")
            self.assertEqual(new_leader.node_id, "r1")
            self.assertGreater(new_leader.current_term, 1)

            cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 2, "name": "Two"}})

            # Restart r0 (former leader) and verify it catches up without conflicts.
            old_leader.restart()
            transport.start_node(old_leader.node_id)
            new_leader.heartbeat()

            self.assertEqual(old_leader.role, "follower")
            self.assertEqual(old_leader.current_term, new_leader.current_term)
            assert old_leader.db_node.db is not None
            rows = sorted(r["product_id"] for r in old_leader.db_node.db.execute("SELECT * FROM Products"))
            self.assertEqual(rows, [1, 2])
        finally:
            self._stop_all(nodes)


if __name__ == "__main__":
    unittest.main()
