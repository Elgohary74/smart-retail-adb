"""End-to-end cross-milestone integration tests for Smart Retail DB (Issue #20)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import smartdb
from smartdb import (
    BPlusTree,
    ClusterProtocol,
    DatabaseNode,
    DistributedVectorStore,
    InMemoryTransport,
    IndexAccessProtocol,
    IndexProtocol,
    Isolation,
    LSMTree,
    NodeConfig,
    QueryEngineProtocol,
    RaftCluster,
    RaftNode,
    SchemaProtocol,
    ShardedCluster,
    SmartRetailDB,
    TableStorageProtocol,
    TransactionProtocol,
    Transport,
    TwoPhaseCommitCoordinator,
    TwoPhaseParticipant,
    VectorStoreProtocol,
    collect_table_stats,
    full_scan_reference,
)


def _make_raft_shard(
    base_dir: Path,
    shard_name: str,
    transport: InMemoryTransport,
    replicas: int = 3,
) -> tuple[list[DatabaseNode], RaftCluster]:
    ids = [f"{shard_name}-r{i}" for i in range(1, replicas + 1)]
    db_nodes: list[DatabaseNode] = []
    raft_nodes: list[RaftNode] = []
    for nid in ids:
        cfg = NodeConfig(node_id=nid, host="127.0.0.1", port=0, data_dir=base_dir / nid)
        node = DatabaseNode(cfg, transport=transport)
        node.start()
        transport.register(node)
        db_nodes.append(node)
    for nid, node in zip(ids, db_nodes):
        raft_nodes.append(RaftNode(nid, ids, node, transport))
    group = RaftCluster(raft_nodes)
    group.elect_leader(ids[0])
    return db_nodes, group


class TestComponentIntegration(unittest.TestCase):
    def test_protocols_and_top_level_exports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            transport = InMemoryTransport()
            node = DatabaseNode(
                NodeConfig(node_id="n1", host="127.0.0.1", port=0, data_dir=root / "n1"),
                transport=transport,
            )
            node.start()
            transport.register(node)
            try:
                cluster = ShardedCluster({"n1": node}, transport)
                self.assertIsInstance(cluster, ClusterProtocol)
                self.assertIsInstance(transport, Transport)
                self.assertIsInstance(node.db, QueryEngineProtocol)
                db = node.db
                assert db is not None
                db.create_table(
                    "Products",
                    [("product_id", "INT", False), ("name", "STR", False)],
                )
                storage = db._get_table("Products")
                self.assertIsInstance(storage.schema, SchemaProtocol)
                self.assertIsInstance(storage, TableStorageProtocol)
                self.assertIsInstance(db.index_manager, IndexAccessProtocol)

                _, bplus = db.index_manager.create("Products", "product_id", "BPLUS")
                _, lsm = db.index_manager.create("Products", "name", "LSM")
                self.assertIsInstance(bplus, IndexProtocol)
                self.assertIsInstance(lsm, IndexProtocol)
                self.assertIsInstance(db.vector_store("Emb", 2), VectorStoreProtocol)

                with db.begin() as tx:
                    self.assertIsInstance(tx, TransactionProtocol)

                # Verify key M4/M5 symbols are exported from top-level smartdb
                for name in (
                    "Transaction",
                    "TransactionManager",
                    "Isolation",
                    "LockMode",
                    "DeadlockError",
                    "WriteConflictError",
                    "DatabaseNode",
                    "ShardedCluster",
                    "ShardRouter",
                    "RaftNode",
                    "RaftCluster",
                    "TwoPhaseCommitCoordinator",
                    "TwoPhaseParticipant",
                    "InMemoryTransport",
                    "HttpTransport",
                ):
                    self.assertTrue(hasattr(smartdb, name), f"smartdb missing {name}")
            finally:
                node.stop()

    def test_storage_indexes_sql_vectorized_optimizer_orm_agree(self) -> None:
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                with SmartRetailDB(Path(tmp) / "db") as db:
                    db.create_table(
                        "Products",
                        [
                            ("product_id", "INT", False),
                            ("category", "STR", True),
                            ("price", "FLOAT", True),
                        ],
                        layout=layout,
                    )
                    db.create_index("Products", "product_id", "BPLUS")
                    db.create_index("Products", "category", "LSM")

                    products = db.table("Products")
                    products.insert_many(
                        [
                            {"product_id": 1, "category": "Audio", "price": 50.0},
                            {"product_id": 2, "category": "Audio", "price": 120.0},
                            {"product_id": 3, "category": "Home", "price": 30.0},
                            {"product_id": 4, "category": None, "price": None},
                        ]
                    )
                    db.analyze()

                    sql_eq = db.execute("SELECT product_id, price FROM Products WHERE product_id = ?", [2])
                    vec_eq = db.execute(
                        "SELECT product_id, price FROM Products WHERE product_id = ?",
                        [2],
                        vectorized=True,
                        batch_size=2,
                    )
                    opt_eq = db.execute_optimized(
                        "SELECT product_id, price FROM Products WHERE product_id = ?", [2]
                    )
                    orm_eq = products.find(columns=["product_id", "price"], product_id=2)
                    self.assertEqual(sql_eq, [{"product_id": 2, "price": 120.0}])
                    self.assertEqual(vec_eq, sql_eq)
                    self.assertEqual(opt_eq.result.rows, sql_eq)
                    self.assertEqual(orm_eq.rows, sql_eq)

                    # Nullable indexed column does not crash LSM/B+ Tree and range excludes NULL
                    sql_rng = db.execute("SELECT product_id FROM Products WHERE product_id >= 2 AND price IS NOT NULL")
                    vec_rng = db.execute(
                        "SELECT product_id FROM Products WHERE product_id >= 2 AND price IS NOT NULL",
                        vectorized=True,
                        batch_size=2,
                    )
                    self.assertEqual(
                        sorted(r["product_id"] for r in sql_rng),
                        [2, 3],
                    )
                    self.assertEqual(vec_rng, sql_rng)
                    self.assertEqual(
                        sorted(r["product_id"] for r in products.find(category="Audio", columns=["product_id"]).rows),
                        [1, 2],
                    )

    def test_mvcc_visibility_and_checkpoint_across_orm_optimizer_and_vector_store(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                db.create_table(
                    "Items",
                    [("id", "INT", False), ("name", "STR", False), ("price", "FLOAT", False)],
                )
                db.create_index("Items", "id", "BPLUS")
                with db.begin() as tx:
                    loc1 = tx.insert("Items", {"id": 1, "name": "Alpha", "price": 10.0})
                with db.begin() as tx:
                    tx.update("Items", loc1, {"id": 1, "name": "Alpha-v2", "price": 20.0})

                # Start an uncommitted insert and update
                open_tx = db.begin(Isolation.REPEATABLE_READ)
                open_tx.insert("Items", {"id": 2, "name": "Uncommitted", "price": 99.0})

                items = db.table("Items")
                # Committed-only reads via ORM, optimizer, stats, and SQL must hide dead & uncommitted rows
                self.assertEqual([r["name"] for r in items.all().rows], ["Alpha-v2"])
                self.assertEqual([r["name"] for r in items.find(id=1).rows], ["Alpha-v2"])
                self.assertEqual([r["name"] for r in items.range("id", 1, 10).rows], ["Alpha-v2"])
                batches = list(items.iter_batches(columns=["name"], batch_size=10))
                self.assertEqual(batches, [{"name": ["Alpha-v2"]}])

                stats = collect_table_stats(db, "Items")
                self.assertEqual(stats.row_count, 1)

                opt_committed = db.execute_optimized("SELECT name FROM Items WHERE id >= 1")
                self.assertEqual([r["name"] for r in opt_committed.result.rows], ["Alpha-v2"])

                # Inside open_tx, execute_result and execute_optimized see the uncommitted row
                tx_res = open_tx.execute_result("SELECT name FROM Items", vectorized=True)
                self.assertEqual(sorted(r["name"] for r in tx_res.rows), ["Alpha-v2", "Uncommitted"])
                self.assertNotIn("VECTORIZED SCAN", tx_res.plan or "")

                tx_opt = open_tx.execute_optimized("SELECT name FROM Items")
                self.assertEqual(sorted(r["name"] for r in tx_opt.result.rows), ["Alpha-v2", "Uncommitted"])
                open_tx.rollback()

                # checkpoint() returns a positive int LSN
                ckpt_lsn = db.checkpoint()
                self.assertIsInstance(ckpt_lsn, int)
                self.assertGreater(ckpt_lsn, 0)

                # Local VectorStore respects MVCC after upsert/delete
                vs = db.vector_store("Vecs", 2)
                vs.add("v1", [1.0, 0.0], {"label": "old"})
                vs.add("v1", [0.0, 1.0], {"label": "new"})
                self.assertEqual(vs.count(), 1)
                self.assertEqual(vs.get("v1")["metadata"], {"label": "new"})  # type: ignore[index]
                self.assertEqual(vs.search([0.0, 1.0], k=5)[0].record_id, "v1")
                self.assertTrue(vs.delete("v1"))
                self.assertEqual(vs.count(), 0)
                self.assertIsNone(vs.get("v1"))

    def test_wal_recovery_rebuilds_bplus_without_duplicates_or_loser_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_dir = Path(tmp) / "crash_db"
            db = SmartRetailDB(db_dir, buffer_frames=2)
            db.create_table("Orders", [("order_id", "INT", False), ("amount", "FLOAT", False)])
            db.create_index("Orders", "order_id", "BPLUS")
            db.create_index("Orders", "amount", "LSM")

            with db.begin() as tx:
                tx.insert("Orders", {"order_id": 1, "amount": 100.0})

            # Start an uncommitted loser txn and STEAL-flush its dirty page to disk
            loser = db.begin()
            loser.insert("Orders", {"order_id": 999, "amount": 999.0})
            db.pool.flush()
            db.simulate_crash()

            with SmartRetailDB(db_dir, buffer_frames=4) as recovered:
                _, bplus = recovered.index_manager.indexes[("Orders", "order_id")]
                self.assertIsInstance(bplus, BPlusTree)
                self.assertEqual(bplus.search(999), [])
                locs_1 = bplus.search(1)
                self.assertEqual(len(locs_1), 1)
                self.assertEqual(len(set(locs_1)), 1)

                _, lsm = recovered.index_manager.indexes[("Orders", "amount")]
                self.assertIsInstance(lsm, LSMTree)
                self.assertEqual(lsm.search(999.0), [])
                self.assertEqual(len(lsm.search(100.0)), 1)

                self.assertEqual(
                    recovered.execute("SELECT order_id, amount FROM Orders"),
                    [{"order_id": 1, "amount": 100.0}],
                )
                self.assertEqual(len(recovered.table("Orders").all().rows), 1)

    def test_replicated_shards_indexes_sql_failover_and_distributed_vectors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            transport = InMemoryTransport()
            s0_nodes, s0_raft = _make_raft_shard(base, "s0", transport, replicas=3)
            s1_nodes, s1_raft = _make_raft_shard(base, "s1", transport, replicas=3)
            all_nodes = s0_nodes + s1_nodes
            try:
                cluster = ShardedCluster(
                    nodes={},
                    transport=transport,
                    shard_keys={"Products": "product_id", "ImgEmb": "id", "TextEmb": "id"},
                    raft_groups={"s0": s0_raft, "s1": s1_raft},
                )
                cluster.create_table(
                    "Products",
                    [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", False)],
                )
                cluster.create_index("Products", "product_id", "BPLUS")
                for pid, name, price in [
                    (1, "Keyboard", 30.0),
                    (2, "Mouse", 15.0),
                    (3, "Monitor", 200.0),
                    (4, "Headset", 60.0),
                ]:
                    cluster.insert("Products", {"product_id": pid, "name": name, "price": price})

                # Two separate DistributedVectorStore tables share the same cluster without colliding
                img_vs = DistributedVectorStore(cluster, "ImgEmb", dim=2)
                txt_vs = DistributedVectorStore(cluster, "TextEmb", dim=3)
                img_items = [
                    ("p1", [1.0, 0.0]),
                    ("p2", [0.8, 0.6]),
                    ("p3", [0.0, 1.0]),
                ]
                for rid, vec in img_items:
                    img_vs.add(rid, vec, {"kind": "img"})
                txt_vs.add("t1", [1.0, 0.0, 0.0], {"kind": "txt"})

                # Fail shard s0's current leader and elect a new leader
                old_leader = s0_raft.leader()
                assert old_leader is not None
                transport.stop_node(old_leader.node_id)
                old_leader.db_node.stop()
                new_leader = s0_raft.elect_leader()
                self.assertNotEqual(new_leader.node_id, old_leader.node_id)

                # Reads, SQL execute, updates, deletes, and both vector stores keep working after failover
                self.assertEqual(len(cluster.scan("Products")), 4)
                cluster.update("Products", 2, {"price": 19.99})
                self.assertEqual(cluster.get("Products", 2)[0]["price"], 19.99)
                self.assertEqual(cluster.delete("Products", 4), 1)
                sql_rows = cluster.execute("SELECT product_id FROM Products WHERE price >= ?", [25.0])
                self.assertEqual(sorted(r["product_id"] for r in sql_rows), [1, 3])

                self.assertEqual(img_vs.count(), 3)
                self.assertEqual(txt_vs.count(), 1)
                self.assertEqual(img_vs.get("p1")["metadata"], {"kind": "img"})  # type: ignore[index]
                self.assertEqual(txt_vs.get("t1")["metadata"], {"kind": "txt"})  # type: ignore[index]

                query = [1.0, 0.1]
                dist_res = img_vs.search(query, k=2, metric="cosine")
                ref = full_scan_reference(img_items, query, k=2, metric="cosine")
                self.assertEqual([r.record_id for r in dist_res.results], [r.record_id for r in ref])
            finally:
                for node in all_nodes:
                    node.stop()

    def test_2pc_update_and_delete_hide_old_mvcc_versions_on_sharded_reads(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            transport = InMemoryTransport()
            nodes: dict[str, DatabaseNode] = {}
            for sid in ("s0", "s1"):
                node = DatabaseNode(
                    NodeConfig(node_id=sid, host="127.0.0.1", port=0, data_dir=base / sid),
                    transport=transport,
                )
                node.start()
                transport.register(node)
                TwoPhaseParticipant(node)
                nodes[sid] = node
            try:
                cluster = ShardedCluster(nodes, transport)
                cluster.create_table(
                    "Inventory",
                    [("product_id", "INT", False), ("qty", "INT", False)],
                )
                cluster.create_index("Inventory", "product_id", "BPLUS")
                coord = TwoPhaseCommitCoordinator(cluster, base / "coord")

                # 2PC insert across shards
                s_p1 = cluster.router.node_for("Inventory", 1)
                s_p2 = cluster.router.node_for("Inventory", 2)
                ops_insert: dict[str, list[dict]] = {}
                ops_insert.setdefault(s_p1, []).append({"op": "insert", "table": "Inventory", "record": {"product_id": 1, "qty": 10}})
                ops_insert.setdefault(s_p2, []).append({"op": "insert", "table": "Inventory", "record": {"product_id": 2, "qty": 20}})
                self.assertEqual(coord.execute(ops_insert).state, "COMMITTED")

                # 2PC update p1 and delete p2
                ops_mod: dict[str, list[dict]] = {}
                ops_mod.setdefault(s_p1, []).append(
                    {"op": "update", "table": "Inventory", "key_field": "product_id", "key_value": 1, "updates": {"qty": 7}}
                )
                ops_mod.setdefault(s_p2, []).append(
                    {"op": "delete", "table": "Inventory", "key_field": "product_id", "key_value": 2}
                )
                self.assertEqual(coord.execute(ops_mod).state, "COMMITTED")

                # No stale/ghost rows should be visible via get(), scan(), or execute()
                self.assertEqual(cluster.get("Inventory", 1), [{"product_id": 1, "qty": 7}])
                self.assertEqual(cluster.get("Inventory", 2), [])
                self.assertEqual(cluster.scan("Inventory"), [{"product_id": 1, "qty": 7}])
                self.assertEqual(
                    cluster.execute("SELECT product_id, qty FROM Inventory"),
                    [{"product_id": 1, "qty": 7}],
                )
            finally:
                for node in nodes.values():
                    node.stop()


if __name__ == "__main__":
    unittest.main()
