"""Issue #11: Write-Ahead Logging (WAL), checkpoints, crash injection, and ARIES recovery."""
from pathlib import Path
import tempfile
import unittest

from smartdb import SmartRetailDB
from smartdb.txn import SimulatedCrash, WriteAheadLog


class WALAndRecoveryTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)

    def _init_retail_db(self, *, layout: str = "row", buffer_frames: int = 16) -> SmartRetailDB:
        db = SmartRetailDB(self.dir, buffer_frames=buffer_frames, wal_sync=False)
        db.create_table("Inventory", [("sku", "INT"), ("qty", "INT")], layout=layout)
        db.create_table("Orders", [("oid", "INT"), ("sku", "INT"), ("qty", "INT")], layout=layout)
        db.create_index("Inventory", "sku", "BPLUS")
        db.create_index("Orders", "oid", "BPLUS")
        with db.begin() as tx:
            tx.insert("Inventory", {"sku": 1, "qty": 10})
            tx.insert("Inventory", {"sku": 2, "qty": 20})
        db.checkpoint()
        return db

    def test_wal_lsn_ordering_and_torn_tail_truncation(self):
        wal_path = self.dir / "unit.wal"
        wal = WriteAheadLog(wal_path, sync=False)
        lsn1 = wal.append({"type": "BEGIN", "xid": 1})
        lsn2 = wal.append({"type": "COMMIT", "xid": 1})
        self.assertEqual((lsn1, lsn2), (1, 2))
        wal.flush()
        wal.close()

        # Append a simulated torn/corrupt tail directly to the file.
        with open(wal_path, "ab") as f:
            f.write(b"\x00\x00\x00\x20\xde\xad\xbe\xefpartial")

        wal2 = WriteAheadLog(wal_path, sync=False)
        records = wal2.read_all()
        self.assertEqual([r["lsn"] for r in records], [1, 2])
        self.assertEqual(wal2.next_lsn, 3)
        lsn3 = wal2.append({"type": "BEGIN", "xid": 2})
        self.assertEqual(lsn3, 3)
        wal2.close()

        wal3 = WriteAheadLog(wal_path, sync=False)
        self.assertEqual([r["lsn"] for r in wal3.read_all()], [1, 2, 3])
        wal3.close()

    def test_write_ahead_rule_flushes_wal_before_dirty_page_write(self):
        db = self._init_retail_db(buffer_frames=2)
        flushes_before = db.txn.wal.flush_count
        with db.begin() as tx:
            # Insert enough rows across pages to force dirty-page eviction.
            for i in range(1, 200):
                tx.insert("Orders", {"oid": i, "sku": 1, "qty": 1})
        self.assertGreater(db.txn.wal.flush_count, flushes_before)
        db.close()

    def test_crash_before_commit_undoes_order_and_restores_inventory(self):
        db = self._init_retail_db()
        db.txn.crash_points.add("before_commit_record")

        # Force the uncommitted changes into WAL + dirty pages, then crash at commit.
        tx = db.begin()
        tx.insert("Orders", {"oid": 100, "sku": 1, "qty": 3})
        tx.update_where("Inventory", "sku = ?", [1], {"qty": 7})
        db.pool.flush()  # STEAL: dirty page reached disk before commit!
        with self.assertRaises(SimulatedCrash):
            tx.commit()
        db.simulate_crash()

        # Reopen and verify ARIES Undo rolled back the loser transaction.
        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        self.assertEqual(db2.txn.last_recovery["losers"], 1)
        self.assertGreaterEqual(db2.txn.last_recovery["undone"], 2)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [])
            qty = check.find("Inventory", "sku = ?", [1])[0][1]["qty"]
            self.assertEqual(qty, 10)
        # Indexes were rebuilt to match recovered tables.
        self.assertEqual(db2.execute("SELECT oid FROM Orders WHERE oid = 100"), [])

    def test_crash_after_commit_before_data_flush_redoes_transaction(self):
        db = self._init_retail_db()
        db.txn.crash_points.add("after_commit_before_data_flush")

        tx = db.begin()
        tx.insert("Orders", {"oid": 101, "sku": 1, "qty": 4})
        tx.update_where("Inventory", "sku = ?", [1], {"qty": 6})
        with self.assertRaises(SimulatedCrash):
            tx.commit()
        # Data pages were NOT flushed; simulate_crash drops them.
        db.simulate_crash()

        # Reopen and verify ARIES Redo restored the committed transaction.
        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        self.assertEqual(db2.txn.last_recovery["losers"], 0)
        self.assertGreaterEqual(db2.txn.last_recovery["redone"], 2)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [{"oid": 101, "sku": 1, "qty": 4}])
            qty = check.find("Inventory", "sku = ?", [1])[0][1]["qty"]
            self.assertEqual(qty, 6)
        self.assertEqual(db2.execute("SELECT oid FROM Orders WHERE oid = 101"), [{"oid": 101}])

    def test_crash_after_commit_record_unflushed_treats_txn_as_loser(self):
        db = self._init_retail_db()
        db.txn.crash_points.add("after_commit_record_unflushed")

        tx = db.begin()
        tx.insert("Orders", {"oid": 102, "sku": 2, "qty": 2})
        with self.assertRaises(SimulatedCrash):
            tx.commit()
        db.simulate_crash()

        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [])

    def test_mixed_winners_and_losers_and_repeated_recovery_idempotency(self):
        db = self._init_retail_db()
        with db.begin() as winner:
            winner.insert("Orders", {"oid": 201, "sku": 1, "qty": 2})
            winner.update_where("Inventory", "sku = ?", [1], {"qty": 8})

        loser = db.begin()
        loser.insert("Orders", {"oid": 202, "sku": 2, "qty": 5})
        loser.update_where("Inventory", "sku = ?", [2], {"qty": 15})
        db.pool.flush()  # force loser's WAL + pages to disk before crash
        db.simulate_crash()

        # First recovery
        db2 = SmartRetailDB(self.dir, wal_sync=False)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [{"oid": 201, "sku": 1, "qty": 2}])
            self.assertEqual(check.find("Inventory", "sku = ?", [1])[0][1]["qty"], 8)
            self.assertEqual(check.find("Inventory", "sku = ?", [2])[0][1]["qty"], 20)
        db2.simulate_crash()  # crash again without checkpointing

        # Second recovery (must be completely idempotent)
        db3 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db3.close)
        self.assertEqual(db3.txn.last_recovery["losers"], 0)
        with db3.begin() as check:
            self.assertEqual(check.scan("Orders"), [{"oid": 201, "sku": 1, "qty": 2}])
            self.assertEqual(check.find("Inventory", "sku = ?", [1])[0][1]["qty"], 8)
            self.assertEqual(check.find("Inventory", "sku = ?", [2])[0][1]["qty"], 20)

    def test_crash_during_recovery_undo_resumes_cleanly_via_clrs(self):
        db = self._init_retail_db()
        loser = db.begin()
        loser.insert("Orders", {"oid": 301, "sku": 1, "qty": 1})
        loser.insert("Orders", {"oid": 302, "sku": 1, "qty": 1})
        db.pool.flush()
        db.simulate_crash()

        # First restart crashes midway through Undo.
        with self.assertRaises(SimulatedCrash):
            SmartRetailDB(self.dir, wal_sync=False, crash_points={"during_recovery_undo"})
        # Cleanly close handles if any remain? In Python the partially-constructed
        # DB object is garbage collected; let's reopen normally.
        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [])

    def test_checkpoint_reduces_recovery_scan_window(self):
        db = self._init_retail_db()
        for i in range(1, 21):
            with db.begin() as tx:
                tx.insert("Orders", {"oid": i, "sku": 1, "qty": 1})
        db.checkpoint()
        with db.begin() as tx:
            tx.insert("Orders", {"oid": 999, "sku": 2, "qty": 1})
        db.simulate_crash()

        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        # Only the 1 transaction after checkpoint should be scanned (BEGIN, INSERT, COMMIT = 3).
        self.assertLessEqual(db2.txn.last_recovery["records_scanned"], 5)
        with db2.begin() as check:
            self.assertEqual(len(check.scan("Orders")), 21)

    def test_column_layout_recovery(self):
        db = self._init_retail_db(layout="column")
        with db.begin() as tx:
            tx.insert("Orders", {"oid": 501, "sku": 1, "qty": 3})
        loser = db.begin()
        loser.insert("Orders", {"oid": 502, "sku": 2, "qty": 9})
        db.pool.flush()
        db.simulate_crash()

        db2 = SmartRetailDB(self.dir, wal_sync=False)
        self.addCleanup(db2.close)
        with db2.begin() as check:
            self.assertEqual(check.scan("Orders"), [{"oid": 501, "sku": 1, "qty": 3}])


if __name__ == "__main__":
    unittest.main()
