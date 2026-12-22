"""Tests for distributed architecture, node lifecycle, and RPC transports (Issue #14)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from smartdb.distributed import (
    ClusterConfig,
    DatabaseNode,
    HttpNodeServer,
    HttpTransport,
    InMemoryTransport,
    NodeConfig,
    NodeUnavailableError,
    RPCMessage,
    RPCResponse,
)


class DistributedArchitectureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_cluster_config_roundtrip_and_uniqueness(self) -> None:
        cfg = ClusterConfig([
            NodeConfig("n1", data_dir=self.base / "n1"),
            NodeConfig("n2", data_dir=self.base / "n2"),
        ])
        reloaded = ClusterConfig.from_dict(cfg.to_dict())
        self.assertEqual(reloaded.shard_count, 2)
        self.assertEqual(reloaded.get_node("n2").node_id, "n2")
        with self.assertRaises(NodeUnavailableError):
            reloaded.get_node("missing")

        with self.assertRaises(Exception):
            ClusterConfig([NodeConfig("dup"), NodeConfig("dup")])

    def test_message_and_response_serialization(self) -> None:
        msg = RPCMessage(action="ping", payload={"x": 1}, sender="client")
        self.assertEqual(RPCMessage.from_dict(msg.to_dict()), msg)
        resp = RPCResponse(ok=True, data={"pong": 1})
        self.assertEqual(RPCResponse.from_dict(resp.to_dict()), resp)

    def test_node_lifecycle_and_disk_persistence(self) -> None:
        node = DatabaseNode(NodeConfig("n1", data_dir=self.base / "n1"))
        node.start()
        resp = node.handle_rpc(RPCMessage("create_table", {
            "table": "Products",
            "fields": [("product_id", "INT"), ("name", "STR")],
        }))
        self.assertTrue(resp.ok)
        self.assertTrue(node.handle_rpc(RPCMessage("insert", {
            "table": "Products",
            "record": {"product_id": 10, "name": "Coffee"},
        })).ok)

        node.restart()
        scan = node.handle_rpc(RPCMessage("scan", {"table": "Products"}))
        self.assertTrue(scan.ok)
        self.assertEqual(scan.data, [{"product_id": 10, "name": "Coffee"}])

        node.stop()
        stopped = node.handle_rpc(RPCMessage("ping"))
        self.assertFalse(stopped.ok)
        self.assertEqual(stopped.error_type, "NodeUnavailableError")

    def test_in_memory_transport_and_partitions(self) -> None:
        transport = InMemoryTransport()
        n1 = DatabaseNode(NodeConfig("n1", data_dir=self.base / "n1"), transport)
        n2 = DatabaseNode(NodeConfig("n2", data_dir=self.base / "n2"), transport)
        n1.start()
        n2.start()
        transport.register(n1)
        transport.register(n2)

        self.assertTrue(transport.send("n2", RPCMessage("ping", sender="n1")).ok)

        transport.partition(["n1"], ["n2"])
        with self.assertRaises(NodeUnavailableError):
            transport.send("n2", RPCMessage("ping", sender="n1"))

        transport.heal()
        self.assertTrue(transport.send("n2", RPCMessage("ping", sender="n1")).ok)

        transport.stop_node("n2")
        with self.assertRaises(NodeUnavailableError):
            transport.send("n2", RPCMessage("ping", sender="n1"))

        n1.stop()
        n2.stop()

    def test_http_multi_node_roundtrip(self) -> None:
        transport = HttpTransport()
        nodes, servers = [], []
        try:
            for i in (1, 2):
                node = DatabaseNode(NodeConfig(f"n{i}", data_dir=self.base / f"http_n{i}"))
                node.start()
                server = HttpNodeServer(node, host="127.0.0.1", port=0)
                server.start()
                transport.register(node.node_id, server.address)
                nodes.append(node)
                servers.append(server)

            resp = transport.send("n1", RPCMessage("create_table", {
                "table": "Customers",
                "fields": [("customer_id", "INT"), ("name", "STR")],
            }))
            self.assertTrue(resp.ok)
            self.assertTrue(transport.send("n1", RPCMessage("insert", {
                "table": "Customers",
                "record": {"customer_id": 1, "name": "Amina"},
            })).ok)
            scan = transport.send("n1", RPCMessage("scan", {"table": "Customers"}))
            self.assertEqual(scan.data, [{"customer_id": 1, "name": "Amina"}])
            self.assertEqual(transport.send("n2", RPCMessage("ping")).data["node_id"], "n2")

            servers[1].stop()
            with self.assertRaises(NodeUnavailableError):
                transport.send("n2", RPCMessage("ping"), timeout=0.5)
        finally:
            for server in servers:
                try:
                    server.stop()
                except Exception:
                    pass
            for node in nodes:
                node.stop()

    def test_retail_distributed_demo_runs_cleanly(self) -> None:
        from workloads.retail_distributed_demo import run_demo

        summary = run_demo(verbose=False)
        self.assertEqual(summary["tx_2pc_state"], "COMMITTED")
        self.assertEqual(summary["recovered_tx_state"], "COMMITTED")
        self.assertEqual(summary["raft_replicated_ids"], [10, 11])
        self.assertEqual(summary["vector_top2"], ["p-keyboard", "p-mouse"])


if __name__ == "__main__":
    unittest.main()
