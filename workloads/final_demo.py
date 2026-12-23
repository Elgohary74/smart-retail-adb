"""One-command end-to-end demonstration covering Milestones 1–6 (Issue #24)."""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from smartdb import (
    DatabaseNode,
    DistributedVectorStore,
    HashTextEmbedder,
    InMemoryTransport,
    InsufficientStockError,
    NodeConfig,
    RaftCluster,
    RaftNode,
    RetailStore,
    ShardedCluster,
    SimulatedCrash,
    SmartRetailDB,
    TwoPhaseCommitCoordinator,
    TwoPhaseParticipant,
    full_scan_reference,
    recall_at_k,
)
from workloads.retail_order_txn import run_crash_recovery_demo


def _make_raft_group(
    base_dir: Path, shard_name: str, transport: InMemoryTransport, replicas: int = 3
) -> tuple[list[DatabaseNode], RaftCluster]:
    ids = [f"{shard_name}-r{i}" for i in range(1, replicas + 1)]
    db_nodes: list[DatabaseNode] = []
    raft_nodes: list[RaftNode] = []
    for nid in ids:
        node = DatabaseNode(NodeConfig(node_id=nid, data_dir=base_dir / nid), transport=transport)
        node.start()
        transport.register(node)
        db_nodes.append(node)
    for nid, node in zip(ids, db_nodes):
        raft_nodes.append(RaftNode(nid, ids, node, transport))
    group = RaftCluster(raft_nodes)
    group.elect_leader(ids[0])
    return db_nodes, group


def run_final_demo() -> dict[str, Any]:
    """Run all core Smart Retail DB capabilities end-to-end inside temp directories."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # 1. M1-M3 + M6: Storage, B+ Tree indexes, RetailStore, transactions, optimizer, EXPLAIN
        with SmartRetailDB(root / "retail_db", buffer_frames=16, replacement_policy="LRU") as db:
            store = RetailStore(db, layout="row")
            store.create_product(1, "Keyboard", "Accessories", 34.99, 10, updated_date="2026-12-23")
            store.create_product(2, "Mouse", "Accessories", 15.50, 8, updated_date="2026-12-23")
            store.create_product(3, "Monitor", "Electronics", 199.99, 3, updated_date="2026-12-23")
            store.create_customer(1, "Alice", "alice@example.test", "North")
            store.create_customer(2, "Bob", "bob@example.test", "South")

            order_1001 = store.place_order(1001, 1, [(1, 2), (2, 1)], order_date="2026-12-23")
            rollback_msg = ""
            try:
                store.place_order(1002, 2, [(2, 2), (3, 99)], order_date="2026-12-23")
            except InsufficientStockError as exc:
                rollback_msg = str(exc)

            assert store.get_order(1002) is None
            assert store.get_inventory(2)["quantity_on_hand"] == 7  # type: ignore[index]

            db.analyze()
            join_sql = (
                "SELECT Orders.order_id, Customers.name, Orders.total_amount "
                "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
            )
            explain_tree = db.explain(join_sql, format="tree")
            opt_report = db.execute_optimized(join_sql)
            local_vs = db.vector_store("ProductVectors", dim=3)
            local_vs.add("p-keyboard", [1.0, 0.0, 0.1])
            local_vs.add("p-mouse", [0.9, 0.2, 0.0])
            local_vs.add("p-monitor", [0.0, 1.0, 0.8])
            local_top = [r.record_id for r in local_vs.search([1.0, 0.1, 0.0], k=2, metric="cosine")]

        # 2. M4: WAL + STEAL dirty page crash + ARIES recovery
        recovery_report = run_crash_recovery_demo()
        assert recovery_report["orders_after_recovery"] == [{"oid": 1, "sku": 1, "qty": 3}]
        assert recovery_report["sku1_inventory_after_recovery"] == [{"sku": 1, "qty": 7}]

        # 3. M5 + M6: Raft-replicated shards, leader failover, SQL/indexes, distributed vector search
        dist_transport = InMemoryTransport()
        s0_nodes, s0_raft = _make_raft_group(root / "replicated", "s0", dist_transport)
        s1_nodes, s1_raft = _make_raft_group(root / "replicated", "s1", dist_transport)
        replicated_nodes = s0_nodes + s1_nodes
        try:
            rep_cluster = ShardedCluster(
                nodes={},
                transport=dist_transport,
                shard_keys={"Products": "product_id", "Emb": "id"},
                raft_groups={"s0": s0_raft, "s1": s1_raft},
            )
            rep_cluster.create_table(
                "Products", [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", False)]
            )
            rep_cluster.create_index("Products", "product_id", "BPLUS")
            for pid, name, price in [(1, "Keyboard", 34.99), (2, "Mouse", 15.50), (3, "Monitor", 199.99)]:
                rep_cluster.insert("Products", {"product_id": pid, "name": name, "price": price})

            dvs = DistributedVectorStore(rep_cluster, "Emb", dim=3)
            vec_items = [
                ("p-keyboard", [1.0, 0.0, 0.1]),
                ("p-mouse", [0.9, 0.2, 0.0]),
                ("p-monitor", [0.0, 1.0, 0.8]),
            ]
            for rid, vec in vec_items:
                dvs.add(rid, vec)

            old_leader = s0_raft.leader()
            assert old_leader is not None
            dist_transport.stop_node(old_leader.node_id)
            old_leader.db_node.stop()
            new_leader = s0_raft.elect_leader()

            sql_after_failover = rep_cluster.execute("SELECT product_id FROM Products WHERE price >= ?", [30.0])
            query_vec = [1.0, 0.1, 0.0]
            dist_search = dvs.search(query_vec, k=2, metric="cosine")
            ref_top = [r.record_id for r in full_scan_reference(vec_items, query_vec, k=2, metric="cosine")]
            dist_top = [r.record_id for r in dist_search.results]
            assert dist_top == ref_top
        finally:
            for node in replicated_nodes:
                node.stop()

        # 4. M5: 2PC cross-shard transaction + coordinator crash recovery + MVCC visibility
        tpc_transport = InMemoryTransport()
        tpc_nodes: dict[str, DatabaseNode] = {}
        for sid in ("s0", "s1"):
            n = DatabaseNode(NodeConfig(node_id=sid, data_dir=root / "tpc" / sid), transport=tpc_transport)
            n.start()
            tpc_transport.register(n)
            TwoPhaseParticipant(n)
            tpc_nodes[sid] = n
        try:
            tpc_cluster = ShardedCluster(tpc_nodes, tpc_transport)
            tpc_cluster.create_table("Orders", [("order_id", "INT", False), ("status", "STR", False)])
            tpc_cluster.create_table("Inventory", [("product_id", "INT", False), ("qty", "INT", False)])
            coord = TwoPhaseCommitCoordinator(tpc_cluster, root / "tpc_coord")
            res1 = coord.execute({
                "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 500, "status": "NEW"}}],
                "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 1, "qty": 10}}],
            })
            assert res1.state == "COMMITTED"
            try:
                coord.execute(
                    {
                        "s0": [{"op": "update", "table": "Orders", "key_field": "order_id", "key_value": 500, "updates": {"status": "PAID"}}],
                        "s1": [{"op": "update", "table": "Inventory", "key_field": "product_id", "key_value": 1, "updates": {"qty": 8}}],
                    },
                    tx_id="tx-demo-crash",
                    crash_point="after_commit_decision",
                )
            except SimulatedCrash:
                pass
            recovered = TwoPhaseCommitCoordinator(tpc_cluster, root / "tpc_coord").recover()
            assert recovered and recovered[0].state == "COMMITTED"
            final_order = tpc_cluster.execute("SELECT order_id, status FROM Orders")
            assert final_order == [{"order_id": 500, "status": "PAID"}]
        finally:
            for n in tpc_nodes.values():
                n.stop()

        # 5. Bonus M7 (#25): Text embeddings, IVF ANN index, Recall@k, and hybrid SQL filtering
        with SmartRetailDB(root / "ann_db") as adb:
            embedder = HashTextEmbedder(dim=16)
            ivf = adb.ann_index("CatalogEmb", dim=16, n_lists=2, metric="cosine", seed=42)
            catalog = [
                ("p-kbd", "mechanical gaming keyboard rgb switches", {"category": "Accessories", "price": 35.0}),
                ("p-mse", "wireless ergonomic gaming mouse", {"category": "Accessories", "price": 16.0}),
                ("p-mon", "4k ultrawide office monitor display", {"category": "Electronics", "price": 200.0}),
                ("p-pad", "large desk mouse pad gaming mat", {"category": "Accessories", "price": 12.0}),
            ]
            for rid, text, meta in catalog:
                vec, enriched = embedder.embed_record(rid, text, meta)
                ivf.store.add(rid, vec, enriched)
            ivf.build()
            q_vec, embed_s = embedder.embed_batch(["wireless gaming mouse"])
            exact_h = ivf.store.search(q_vec[0], k=2, where="category = ?", params=["Accessories"])
            ann_h = ivf.search(q_vec[0], k=2, n_probe=2, where="category = ?", params=["Accessories"])
            ann_recall = recall_at_k(ann_h, exact_h, 2)
            assert ann_recall == 1.0
            ann_hybrid_top = [r.record_id for r in ann_h]

    return {
        "order_1001_total": order_1001["total_amount"],
        "rollback_error": rollback_msg,
        "explain_tree": explain_tree,
        "optimizer_plan": opt_report.optimization.selected.plan_type,
        "optimizer_rows": opt_report.result.rows,
        "local_vector_top2": local_top,
        "recovery_report": recovery_report,
        "raft_failover": f"{old_leader.node_id} -> {new_leader.node_id}",
        "sql_after_failover_ids": sorted(r["product_id"] for r in sql_after_failover),
        "dist_vector_top2": dist_top,
        "tpc_recovered_state": recovered[0].state,
        "tpc_final_order": final_order,
        "ann_recall_at_2": ann_recall,
        "ann_hybrid_top2": ann_hybrid_top,
        "ann_embed_ms": round(embed_s * 1000.0, 4),
    }


def main() -> None:
    res = run_final_demo()
    print("=== Smart Retail DB — Final End-to-End Demonstration (M1–M6 + Bonus M7) ===")
    print(f"\n[1] Retail Workflows, Optimizer & Local Vector (M1–M3, M6 #21)")
    print(f"    Committed order 1001 total: ${res['order_1001_total']:.2f}")
    print(f"    Order 1002 rolled back:     {res['rollback_error']}")
    print(f"    Optimizer selected plan:    {res['optimizer_plan']} -> {res['optimizer_rows']}")
    print(f"    EXPLAIN tree:\n{res['explain_tree']}")
    print(f"    Local exact top-2 vectors:  {res['local_vector_top2']}")
    print(f"\n[2] Transactions & ARIES Crash Recovery (M4)")
    print(f"    Orders after crash:         {res['recovery_report']['orders_after_recovery']}")
    print(f"    SKU 1 inventory:            {res['recovery_report']['sku1_inventory_after_recovery']}")
    print(f"    ARIES stats:                {res['recovery_report']['recovery_stats']}")
    print(f"\n[3] Raft-Replicated Shards, Failover & Distributed Vectors (M5, M6 #20)")
    print(f"    Leader failover:            {res['raft_failover']}")
    print(f"    SQL after failover (IDs):   {res['sql_after_failover_ids']}")
    print(f"    Distributed top-2 vectors:  {res['dist_vector_top2']} (matches full_scan_reference)")
    print(f"\n[4] 2PC Cross-Shard Update & Crash Recovery (M5, M6 #20)")
    print(f"    Recovered tx state:         {res['tpc_recovered_state']}")
    print(f"    Orders (no ghost rows):     {res['tpc_final_order']}")
    print(f"\n[5] Bonus: Text Embeddings, IVF ANN & Hybrid Search (M7 #25)")
    print(f"    Query embedding time:       {res['ann_embed_ms']:.4f} ms")
    print(f"    Hybrid top-2 (Accessories): {res['ann_hybrid_top2']} (Recall@2={res['ann_recall_at_2']:.2f})")
    print("\nFinal demonstration completed successfully.")


if __name__ == "__main__":
    main()
