"""Issue #9: transaction lifecycle, atomicity and error handling."""
import tempfile
import unittest

from smartdb import SmartRetailDB
from smartdb.interfaces import RecordNotFoundError
from smartdb.txn import Isolation, TransactionStateError, TxnState, WriteConflictError


class TransactionLifecycleTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = SmartRetailDB(self._tmp.name)
        self.addCleanup(self.db.close)
        self.db.create_table("Inventory", [("sku", "INT"), ("qty", "INT")])
        self.db.create_index("Inventory", "sku", "BPLUS")
        self.db.insert("Inventory", {"sku": 1, "qty": 10})  # base row, no version metadata

    def qty(self, tx, sku):
        return tx.find("Inventory", "sku = ?", [sku])[0][1]["qty"]

    def test_commit_makes_changes_visible_to_new_transactions(self):
        with self.db.begin() as tx:
            tx.insert("Inventory", {"sku": 2, "qty": 5})
        self.assertEqual(tx.state, TxnState.COMMITTED)
        with self.db.begin() as reader:
            self.assertEqual(len(reader.scan("Inventory")), 2)

    def test_rollback_restores_logical_state_and_indexes(self):
        tx = self.db.begin()
        tx.insert("Inventory", {"sku": 2, "qty": 5})
        tx.update_where("Inventory", "sku = ?", [1], {"qty": 0})
        tx.delete_where("Inventory", "sku = ?", [2])
        tx.rollback()
        self.assertEqual(tx.state, TxnState.ABORTED)
        with self.db.begin() as reader:
            self.assertEqual(reader.scan("Inventory"), [{"sku": 1, "qty": 10}])
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 1"), [{"qty": 10}])
        self.assertEqual(self.db.execute("SELECT qty FROM Inventory WHERE sku = 2"), [])

    def test_exception_in_with_block_rolls_back(self):
        with self.assertRaises(RuntimeError):
            with self.db.begin() as tx:
                tx.insert("Inventory", {"sku": 3, "qty": 1})
                raise RuntimeError("boom")
        self.assertEqual(tx.state, TxnState.ABORTED)
        with self.db.begin() as reader:
            self.assertEqual(len(reader.scan("Inventory")), 1)

    def test_uncommitted_changes_are_invisible_to_others(self):
        writer = self.db.begin()
        writer.insert("Inventory", {"sku": 4, "qty": 1})
        writer.update_where("Inventory", "sku = ?", [1], {"qty": 99})
        with self.db.begin(Isolation.READ_COMMITTED) as reader:
            self.assertEqual(self.qty(reader, 1), 10)
            self.assertEqual(reader.find("Inventory", "sku = ?", [4]), [])
        self.assertEqual(self.qty(writer, 1), 99)  # own writes are visible
        writer.commit()

    def test_invalid_state_transitions(self):
        tx = self.db.begin()
        tx.commit()
        with self.assertRaises(TransactionStateError):
            tx.commit()
        with self.assertRaises(TransactionStateError):
            tx.insert("Inventory", {"sku": 9, "qty": 1})
        aborted = self.db.begin()
        aborted.rollback()
        aborted.rollback()  # rolling back twice is harmless
        with self.assertRaises(TransactionStateError):
            aborted.commit()

    def test_error_in_statement_keeps_transaction_usable(self):
        tx = self.db.begin()
        with self.assertRaises(TypeError):
            tx.insert("Inventory", {"sku": "bad", "qty": 1})  # typed schema rejects it
        with self.assertRaises(RecordNotFoundError):
            tx.delete("Inventory", (9, 9))
        tx.insert("Inventory", {"sku": 5, "qty": 1})
        tx.commit()
        with self.db.begin() as reader:
            self.assertEqual(len(reader.scan("Inventory")), 2)

    def test_write_write_conflict_between_active_transactions(self):
        a, b = self.db.begin(), self.db.begin()
        a.update_where("Inventory", "sku = ?", [1], {"qty": 1})
        with self.assertRaises(WriteConflictError):
            b.update_where("Inventory", "sku = ?", [1], {"qty": 2})
        a.commit()
        b.rollback()

    def test_close_rolls_back_open_transactions(self):
        tx = self.db.begin()
        tx.insert("Inventory", {"sku": 6, "qty": 1})
        self.db.txn.close()
        self.assertEqual(tx.state, TxnState.ABORTED)
        self.assertEqual(self.db.execute("SELECT sku FROM Inventory WHERE sku = 6"), [])


if __name__ == "__main__":
    unittest.main()
