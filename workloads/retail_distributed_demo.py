"""Runnable Milestone 5 end-to-end Smart Retail distributed demo.

Demonstrates the CSAI 302 Page 2 worked example:
1. Partition Customers & Orders across 3 shard nodes (ShardedCluster).
2. Replicate Products across 3 Raft nodes and recover from leader failure.
3. Coordinate a cross-shard 2PC order + inventory update with crash recovery.
4. Run exact top-k similarity search over product vectors and verify against full scan.
"""
from __future__ import annotations

import math
import tempfile
from pathlib import Path

from smartdb import DistributedVectorStore, full_scan_reference
from smartdb.distributed import (
    DatabaseNode,
    InMemoryTransport,
    NodeConfig,
    RaftCluster,
    RaftNode,
    ShardedCluster,
    TwoPhaseCommitCoordinator,
    TwoPhaseParticipant,
)
from smartdb.txn.errors import SimulatedCrash


def run_demo(verbose: bool = True) -> dict[str, object]:
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)

        # 1. Sharded cluster (Customers, Orders, Inventory)
        transport = InMemoryTransport()
        shard_nodes: dict[str, DatabaseNode] = {}
        participants: dict[str, TwoPhaseParticipant] = {}
        for i in range(3):
            nid = f"shard-{i}"
            node = DatabaseNode(NodeConfig(nid, data_dir=base / nid), transport)
            node.start()
            transport.register(node)
            shard_nodes[nid] = node
            participants[nid] = TwoPhaseParticipant(node)

        sharded = ShardedCluster(shard_nodes, transport)
        sharded.create_table("Customers", [("customer_id", "INT"), ("name", "STR")])
        sharded.create_table("Orders", [("order_id", "INT"), ("customer_id", "INT"), ("status", "STR")])
        sharded.create_table("Inventory", [("product_id", "INT"), ("qty", "INT")])

        customer_placement = {}
        for cid, name in ((1, "Amina"), (2, "Omar"), (3, "Laila"), (4, "Youssef")):
            customer_placement[cid] = sharded.insert("Customers", {"customer_id": cid, "name": name})

        # 2. Cross-shard 2PC transaction + simulated coordinator crash & recovery
        coord = TwoPhaseCommitCoordinator(sharded, log_dir=base / "coord")
        order_shard = sharded.router.node_for("Orders", 101)
        inv_shard = sharded.router.node_for("Inventory", 10)
        ops = {
            order_shard: [{"op": "insert", "table": "Orders", "record": {"order_id": 101, "customer_id": 1, "status": "PAID"}}],
            inv_shard: [{"op": "insert", "table": "Inventory", "record": {"product_id": 10, "qty": 9}}],
        }
        if order_shard == inv_shard:
            ops = {
                order_shard: [
                    {"op": "insert", "table": "Orders", "record": {"order_id": 101, "customer_id": 1, "status": "PAID"}},
                    {"op": "insert", "table": "Inventory", "record": {"product_id": 10, "qty": 9}},
                ]
            }
        tx_res = coord.execute(ops, tx_id="tx-order-101")
        assert tx_res.state == "COMMITTED"

        try:
            coord.execute(
                {order_shard: [{"op": "insert", "table": "Orders", "record": {"order_id": 102, "customer_id": 2, "status": "RECOVERED"}}]},
                tx_id="tx-order-102",
                crash_point="after_commit_decision",
            )
        except SimulatedCrash:
            pass
        recovered = coord.recover()
        assert recovered[0].state == "COMMITTED"

        # 3. Distributed exact top-k vector search over product embeddings
        vec_records = [
            ("p-keyboard", [0.9, 0.1, 0.0, 0.2]),
            ("p-mouse", [0.85, 0.15, 0.05, 0.1]),
            ("p-monitor", [0.1, 0.9, 0.2, 0.0]),
            ("p-mug", [0.0, 0.0, 1.0, 0.1]),
        ]
        vstore = DistributedVectorStore(sharded, "ProductVecs", dim=4)
        for rid, vec in vec_records:
            vstore.add(rid, vec)
        query = [0.88, 0.12, 0.0, 0.15]
        v_res = vstore.search(query, k=2, metric="cosine")
        expected = full_scan_reference(vec_records, query, k=2, metric="cosine")
        assert [r.record_id for r in v_res.results] == [r.record_id for r in expected]
        assert all(math.isclose(a.score, e.score, rel_tol=1e-9) for a, e in zip(v_res.results, expected))

        for node in shard_nodes.values():
            node.stop()

        # 4. Raft replication + leader failover
        r_transport = InMemoryTransport()
        r_ids = ["raft-0", "raft-1", "raft-2"]
        r_nodes: list[RaftNode] = []
        for nid in r_ids:
            dbn = DatabaseNode(NodeConfig(nid, data_dir=base / nid), r_transport)
            dbn.start()
            r_transport.register(dbn)
            r_nodes.append(RaftNode(nid, r_ids, dbn, r_transport))

        raft = RaftCluster(r_nodes)
        old_leader = raft.elect_leader("raft-0")
        raft.submit({"op": "create_table", "table": "Products", "fields": [("product_id", "INT"), ("name", "STR")]})
        raft.submit({"op": "insert", "table": "Products", "record": {"product_id": 10, "name": "Mechanical Keyboard"}})

        r_transport.stop_node(old_leader.node_id)
        old_leader.db_node.stop()
        new_leader = raft.elect_leader("raft-1")
        raft.submit({"op": "insert", "table": "Products", "record": {"product_id": 11, "name": "Wireless Mouse"}})

        old_leader.restart()
        r_transport.start_node(old_leader.node_id)
        new_leader.heartbeat()
        replicated_ids = sorted(r["product_id"] for r in old_leader.db_node.db.execute("SELECT * FROM Products"))  # type: ignore[union-attr]
        assert replicated_ids == [10, 11]

        for rn in r_nodes:
            rn.db_node.stop()

        summary = {
            "customer_placement": customer_placement,
            "tx_2pc_state": tx_res.state,
            "recovered_tx_state": recovered[0].state,
            "raft_new_leader": new_leader.node_id,
            "raft_replicated_ids": replicated_ids,
            "vector_top2": [r.record_id for r in v_res.results],
        }
        if verbose:
            print("=== Smart Retail DB — Milestone 5 Distributed Demo ===")
            print(f"Sharding placement (Customers): {customer_placement}")
            print(f"2PC cross-shard order+inventory: {tx_res.state}; recovered tx-order-102: {recovered[0].state}")
            print(f"Raft failover: raft-0 -> {new_leader.node_id}; caught-up product IDs: {replicated_ids}")
            print(f"Distributed exact top-2 vector search: {summary['vector_top2']} (matches full_scan_reference)")
        return summary


if __name__ == "__main__":
    run_demo()
