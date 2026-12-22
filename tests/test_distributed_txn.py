"""Tests for 2PC distributed transactions, aborts, and crash recovery (Issue #18)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from smartdb.distributed import (
    DatabaseNode,
    InMemoryTransport,
    NodeConfig,
    ShardedCluster,
    TwoPhaseCommitCoordinator,
    TwoPhaseParticipant,
)
from smartdb.txn.errors import SimulatedCrash


class DistributedTxnTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _setup(self):
        transport = InMemoryTransport()
        nodes: dict[str, DatabaseNode] = {}
        participants: dict[str, TwoPhaseParticipant] = {}
        for i in range(2):
            nid = f"s{i}"
            node = DatabaseNode(NodeConfig(nid, data_dir=self.base / nid), transport)
            node.start()
            transport.register(node)
            nodes[nid] = node
            participants[nid] = TwoPhaseParticipant(node)
        cluster = ShardedCluster(nodes, transport)
        cluster.create_table("Orders", [("order_id", "INT"), ("status", "STR")])
        cluster.create_table("Inventory", [("product_id", "INT"), ("qty", "INT")])
        coord = TwoPhaseCommitCoordinator(cluster, log_dir=self.base / "coord", max_retries=1)
        return cluster, transport, nodes, participants, coord

    def _stop(self, nodes: dict[str, DatabaseNode]) -> None:
        for node in nodes.values():
            node.stop()

    def test_multi_shard_commit(self) -> None:
        cluster, _, nodes, _, coord = self._setup()
        try:
            res = coord.execute({
                "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 1, "status": "NEW"}}],
                "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 10, "qty": 5}}],
            })
            self.assertEqual(res.state, "COMMITTED")
            self.assertEqual(len(nodes["s0"].db.execute("SELECT * FROM Orders")), 1)  # type: ignore[union-attr]
            self.assertEqual(len(nodes["s1"].db.execute("SELECT * FROM Inventory")), 1)  # type: ignore[union-attr]
        finally:
            self._stop(nodes)

    def test_vote_abort_and_unreachable_prepare_leave_no_partial_writes(self) -> None:
        _, transport, nodes, _, coord = self._setup()
        try:
            res = coord.execute({
                "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 2, "status": "NEW"}}],
                "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 20, "qty": 3}, "fail_prepare": True}],
            })
            self.assertEqual(res.state, "ABORTED")
            self.assertEqual(nodes["s0"].db.execute("SELECT * FROM Orders"), [])  # type: ignore[union-attr]
            self.assertEqual(nodes["s1"].db.execute("SELECT * FROM Inventory"), [])  # type: ignore[union-attr]

            transport.stop_node("s1")
            res2 = coord.execute({
                "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 3, "status": "NEW"}}],
                "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 30, "qty": 1}}],
            })
            self.assertEqual(res2.state, "ABORTING")
            self.assertEqual(res2.pending_participants, ["s1"])
            self.assertEqual(nodes["s0"].db.execute("SELECT * FROM Orders"), [])  # type: ignore[union-attr]
            transport.start_node("s1")
            recovered = coord.recover()
            self.assertEqual(recovered[0].state, "ABORTED")
        finally:
            self._stop(nodes)

    def test_coordinator_crash_before_decision_and_after_commit(self) -> None:
        cluster, _, nodes, participants, coord = self._setup()
        try:
            with self.assertRaises(SimulatedCrash):
                coord.execute({
                    "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 10, "status": "PENDING"}}],
                    "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 100, "qty": 8}}],
                }, tx_id="tx-abort", crash_point="before_decision")

            # Restart coordinator and confirm presumed abort.
            coord2 = TwoPhaseCommitCoordinator(cluster, log_dir=self.base / "coord")
            rec = coord2.recover()
            self.assertEqual(rec[0].state, "ABORTED")
            self.assertEqual(nodes["s0"].db.execute("SELECT * FROM Orders"), [])  # type: ignore[union-attr]
            self.assertEqual(nodes["s1"].db.execute("SELECT * FROM Inventory"), [])  # type: ignore[union-attr]

            with self.assertRaises(SimulatedCrash):
                coord2.execute({
                    "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 11, "status": "PAID"}}],
                    "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 101, "qty": 4}}],
                }, tx_id="tx-commit", crash_point="after_commit_decision")

            # Restart participant s0 from disk after prepare, then recover coordinator.
            nodes["s0"].restart()
            participants["s0"].reload()
            coord3 = TwoPhaseCommitCoordinator(cluster, log_dir=self.base / "coord")
            rec2 = coord3.recover()
            self.assertEqual(rec2[0].state, "COMMITTED")
            self.assertEqual(len(nodes["s0"].db.execute("SELECT * FROM Orders")), 1)  # type: ignore[union-attr]
            self.assertEqual(len(nodes["s1"].db.execute("SELECT * FROM Inventory")), 1)  # type: ignore[union-attr]
        finally:
            self._stop(nodes)


if __name__ == "__main__":
    unittest.main()
