"""Issue #13: Isolation levels (incl. write skew), SELECT/JOIN integration, index consistency, concurrency."""
import random
import tempfile
import threading
import unittest

from smartdb import SmartRetailDB
from smartdb.txn import DeadlockError, Isolation, WriteConflictError
from workloads.retail_order_txn import place_order, run_crash_recovery_demo, setup_retail_txn_db


class IsolationAndIntegrationTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = SmartRetailDB(self._tmp.name, wal_sync=False)
        self.addCleanup(self.db.close)
        self.db.create_table("Inventory", [("sku", "INT"), ("qty", "INT")])
        self.db.create_table("Orders", [("oid", "INT"), ("sku", "INT"), ("qty", "INT")])
        self.db.create_index("Inventory", "sku", "BPLUS")
        self.db.create_index("Orders", "sku", "LSM")
        with self.db.begin() as tx:
            tx.insert("Inventory", {"sku": 1, "qty": 10})
            tx.insert("Inventory", {"sku": 2, "qty": 10})
            tx.insert("Orders", {"oid": 1, "sku": 1, "qty": 2})

    def test_select_and_join_respect_transaction_snapshots(self):
        reader = self.db.begin(Isolation.REPEATABLE_READ)
        self.assertEqual(reader.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 10}])

        writer = self.db.begin()
        writer.update_where("Inventory", "sku = ?", [1], {"qty": 5})
        writer.insert("Orders", {"oid": 2, "sku": 1, "qty": 5})

        # Uncommitted changes are invisible to both reader and auto-commit db.execute (incl. JOIN).
        self.assertEqual(reader.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 10}])
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 10}])
        join_sql = (
            "SELECT Orders.oid, Inventory.qty FROM Orders "
            "INNER JOIN Inventory ON Orders.sku = Inventory.sku"
        )
        self.assertEqual(len(self.db.execute(join_sql)), 1)
        # Writer sees its own uncommitted changes via SELECT and JOIN.
        self.assertEqual(writer.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 5}])
        self.assertEqual(len(writer.execute(join_sql)), 2)

        writer.commit()

        # REPEATABLE READ reader still sees its old snapshot; fresh queries see the committed version only.
        self.assertEqual(reader.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 10}])
        self.assertEqual(len(reader.execute(join_sql)), 1)
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 5}])
        self.assertEqual(len(self.db.execute(join_sql)), 2)
        reader.commit()

    def test_write_skew_allowed_in_repeatable_read_prevented_in_serializable(self):
        # Classic write skew: two SKUs start with qty=10 (total=20, invariant: total >= 10).
        # T1 reads both, sees total=20, sets sku=1 to 0.
        # T2 reads both, sees total=20, sets sku=2 to 0.
        # Under REPEATABLE READ (snapshot isolation), both commit -> total=0 (write skew!).
        def run_write_skew(level: Isolation) -> tuple[list[str], int]:
            barrier = threading.Barrier(2)
            outcomes: list[str] = []

            def worker(target_sku: int):
                try:
                    with self.db.begin(level) as tx:
                        rows = tx.execute("SELECT sku, qty FROM Inventory")
                        total = sum(r["qty"] for r in rows)
                        barrier.wait(timeout=2.0)
                        if total >= 10:
                            tx.update_where("Inventory", "sku = ?", [target_sku], {"qty": 0})
                    outcomes.append("committed")
                except (DeadlockError, WriteConflictError):
                    outcomes.append("aborted")

            t1 = threading.Thread(target=worker, args=(1,))
            t2 = threading.Thread(target=worker, args=(2,))
            t1.start()
            t2.start()
            t1.join(timeout=4.0)
            t2.join(timeout=4.0)
            final_total = sum(r["qty"] for r in self.db.execute("SELECT qty FROM Inventory"))
            return sorted(outcomes), final_total

        # 1. Under REPEATABLE READ: write skew occurs (both commit, total drops to 0).
        rr_outcomes, rr_total = run_write_skew(Isolation.REPEATABLE_READ)
        self.assertEqual(rr_outcomes, ["committed", "committed"])
        self.assertEqual(rr_total, 0)

        # Reset quantities to 10 each.
        with self.db.begin() as tx:
            tx.update_where("Inventory", "sku = ?", [1], {"qty": 10})
            tx.update_where("Inventory", "sku = ?", [2], {"qty": 10})

        # 2. Under SERIALIZABLE: strict 2PL table S->X upgrade detects deadlock; invariant holds!
        ser_outcomes, ser_total = run_write_skew(Isolation.SERIALIZABLE)
        self.assertEqual(ser_outcomes, ["aborted", "committed"])
        self.assertEqual(ser_total, 10)

    def test_lsm_and_bplus_indexes_stay_consistent_across_rollback_and_vacuum(self):
        tx = self.db.begin()
        tx.insert("Orders", {"oid": 99, "sku": 2, "qty": 7})
        tx.rollback()
        self.assertEqual(self.db.execute("SELECT oid FROM Orders WHERE sku = 2"), [])

        with self.db.begin() as tx2:
            tx2.update_where("Inventory", "sku = ?", [1], {"qty": 42})
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 42}])
        self.assertEqual(self.db.vacuum(), 1)
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 42}])

    def test_concurrent_retail_orders_preserve_inventory_invariant(self):
        with tempfile.TemporaryDirectory() as tmp:
            skus, initial_qty = 4, 25
            db = setup_retail_txn_db(tmp, skus=skus, initial_qty=initial_qty, wal_sync=False)
            try:
                threads_count = 4
                orders_per_thread = 15
                errors: list[Exception] = []

                def buyer(tid: int):
                    rng = random.Random(100 + tid)
                    try:
                        for i in range(orders_per_thread):
                            oid = tid * 1000 + i
                            sku = rng.randint(1, skus)
                            qty = rng.randint(1, 3)
                            place_order(db, oid, sku, qty, isolation=Isolation.REPEATABLE_READ)
                    except Exception as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=buyer, args=(t,)) for t in range(threads_count)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=15.0)

                self.assertEqual(errors, [])
                orders = db.execute("SELECT oid, sku, qty FROM Orders")
                inv = db.execute("SELECT sku, qty FROM Inventory")
                sold_by_sku: dict[int, int] = {s: 0 for s in range(1, skus + 1)}
                for o in orders:
                    sold_by_sku[o["sku"]] += o["qty"]
                for row in inv:
                    self.assertGreaterEqual(row["qty"], 0)
                    self.assertEqual(row["qty"], initial_qty - sold_by_sku[row["sku"]])
            finally:
                db.close()

    def test_worked_retail_crash_recovery_demo(self):
        report = run_crash_recovery_demo()
        self.assertEqual(report["orders_after_recovery"], [{"oid": 1, "sku": 1, "qty": 3}])
        self.assertEqual(report["sku1_inventory_after_recovery"], [{"sku": 1, "qty": 7}])
        self.assertEqual(report["recovery_stats"]["losers"], 1)


if __name__ == "__main__":
    unittest.main()
