"""Issue #10: MVCC snapshot visibility, isolation levels, conflicts and version cleanup."""
import tempfile
import unittest

from smartdb import SmartRetailDB
from smartdb.txn import Isolation, WriteConflictError


class MVCCTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = SmartRetailDB(self._tmp.name)
        self.addCleanup(self.db.close)
        self.db.create_table("Items", [("id", "INT"), ("qty", "INT")])
        self.db.create_index("Items", "id", "BPLUS")
        for i in range(1, 4):
            self.db.insert("Items", {"id": i, "qty": 10})

    def qty(self, tx, item_id):
        rows = tx.find("Items", "id = ?", [item_id])
        return rows[0][1]["qty"] if rows else None

    def commit_update(self, item_id, qty):
        with self.db.begin() as tx:
            tx.update_where("Items", "id = ?", [item_id], {"qty": qty})

    def test_no_dirty_reads_at_any_level(self):
        writer = self.db.begin()
        writer.update_where("Items", "id = ?", [1], {"qty": 99})
        for level in Isolation:
            if level is Isolation.SERIALIZABLE:
                continue
            with self.db.begin(level) as reader:
                self.assertEqual(self.qty(reader, 1), 10, level)
        writer.rollback()

    def test_read_committed_sees_new_commits_between_statements(self):
        reader = self.db.begin(Isolation.READ_COMMITTED)
        self.assertEqual(self.qty(reader, 1), 10)
        self.commit_update(1, 20)
        self.assertEqual(self.qty(reader, 1), 20)  # non-repeatable read is allowed
        reader.commit()

    def test_repeatable_read_keeps_its_snapshot(self):
        reader = self.db.begin(Isolation.REPEATABLE_READ)
        self.assertEqual(self.qty(reader, 1), 10)
        self.commit_update(1, 20)
        self.assertEqual(self.qty(reader, 1), 10)  # same answer every time
        reader.commit()
        with self.db.begin() as fresh:
            self.assertEqual(self.qty(fresh, 1), 20)

    def test_phantoms_read_committed_vs_repeatable_read(self):
        rc = self.db.begin(Isolation.READ_COMMITTED)
        rr = self.db.begin(Isolation.REPEATABLE_READ)
        self.assertEqual(len(rc.scan("Items")), 3)
        self.assertEqual(len(rr.scan("Items")), 3)
        with self.db.begin() as tx:
            tx.insert("Items", {"id": 4, "qty": 1})
        self.assertEqual(len(rc.scan("Items")), 4)  # phantom row appears
        self.assertEqual(len(rr.scan("Items")), 3)  # snapshot: no phantom
        rc.commit()
        rr.commit()

    def test_repeatable_read_first_updater_wins(self):
        stale = self.db.begin(Isolation.REPEATABLE_READ)
        locator, _ = stale.find("Items", "id = ?", [1])[0]
        self.commit_update(1, 50)
        with self.assertRaises(WriteConflictError):
            stale.update("Items", locator, {"id": 1, "qty": 0})
        stale.rollback()
        with self.db.begin() as tx:
            self.assertEqual(self.qty(tx, 1), 50)  # the first update was not lost

    def test_read_committed_update_where_uses_latest_value(self):
        rc = self.db.begin(Isolation.READ_COMMITTED)
        self.assertEqual(self.qty(rc, 1), 10)
        self.commit_update(1, 50)
        rc.update_where("Items", "id = ?", [1], {"qty": 51})  # re-reads, no lost update
        rc.commit()
        with self.db.begin() as tx:
            self.assertEqual(self.qty(tx, 1), 51)

    def test_concurrent_delete_conflict_and_update_of_deleted_row(self):
        a = self.db.begin()
        b = self.db.begin()
        a.delete_where("Items", "id = ?", [2])
        with self.assertRaises(WriteConflictError):
            b.delete_where("Items", "id = ?", [2])
        a.commit()
        self.assertEqual(b.find("Items", "id = ?", [2])[0][1]["qty"], 10)  # b's snapshot is older
        with self.assertRaises(WriteConflictError):
            b.delete_where("Items", "id = ?", [2])
        b.rollback()
        with self.db.begin() as tx:
            self.assertIsNone(self.qty(tx, 2))

    def test_own_changes_are_visible_and_updates_create_versions(self):
        with self.db.begin() as tx:
            tx.update_where("Items", "id = ?", [1], {"qty": 1})
            tx.update_where("Items", "id = ?", [1], {"qty": 2})
            self.assertEqual(self.qty(tx, 1), 2)
            self.assertEqual(len(tx.scan("Items")), 3)
        self.assertEqual(sum(1 for _ in self.db._get_table("Items").iter_records()), 5)  # 3 live + 2 dead
        self.assertEqual(self.db.table("Items").count(), 3)  # ORM shows only visible live rows

    def test_vacuum_keeps_versions_needed_by_active_snapshots(self):
        old_reader = self.db.begin(Isolation.REPEATABLE_READ)
        self.commit_update(1, 20)
        self.assertEqual(self.db.vacuum(), 0)  # old_reader may still need the old version
        self.assertEqual(self.qty(old_reader, 1), 10)
        old_reader.commit()
        self.assertEqual(self.db.vacuum(), 1)  # now the dead version can go
        self.assertEqual(sum(1 for _ in self.db._get_table("Items").iter_records()), 3)
        self.assertEqual(self.db.table("Items").count(), 3)
        with self.db.begin() as tx:
            self.assertEqual(self.qty(tx, 1), 20)
        self.assertEqual(self.db.execute("SELECT qty FROM Items WHERE id = 1"), [{"qty": 20}])

    def test_vacuum_ignores_rows_deleted_by_active_transactions(self):
        tx = self.db.begin()
        tx.delete_where("Items", "id = ?", [3])
        self.assertEqual(self.db.vacuum(), 0)
        tx.rollback()
        with self.db.begin() as check:
            self.assertEqual(self.qty(check, 3), 10)


if __name__ == "__main__":
    unittest.main()
