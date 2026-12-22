"""Issue #12: Lock manager compatibility, waiting, upgrades, timeouts, and deadlock detection."""
import tempfile
import threading
import time
import unittest

from smartdb import SmartRetailDB
from smartdb.txn import DeadlockError, LockManager, LockMode, LockTimeoutError, TxnState


class LockManagerUnitTest(unittest.TestCase):
    def test_shared_locks_are_compatible_and_exclusive_blocks(self):
        lm = LockManager(default_timeout=1.0)
        lm.acquire(1, ("row", "T", (0, 0)), LockMode.S)
        lm.acquire(2, ("row", "T", (0, 0)), LockMode.S)
        self.assertEqual(lm.held_locks(1), {("row", "T", (0, 0)): LockMode.S})
        self.assertEqual(lm.held_locks(2), {("row", "T", (0, 0)): LockMode.S})

        acquired = threading.Event()

        def waiter():
            lm.acquire(3, ("row", "T", (0, 0)), LockMode.X)
            acquired.set()

        t = threading.Thread(target=waiter)
        t.start()
        time.sleep(0.05)
        self.assertFalse(acquired.is_set())
        lm.release_all(1)
        time.sleep(0.05)
        self.assertFalse(acquired.is_set())
        lm.release_all(2)
        t.join(timeout=2.0)
        self.assertTrue(acquired.is_set())
        lm.release_all(3)

    def test_lock_upgrade_and_timeout(self):
        lm = LockManager(default_timeout=0.15)
        res = ("table", "Orders")
        lm.acquire(1, res, LockMode.S)
        lm.acquire(1, res, LockMode.X)  # sole holder: immediate upgrade
        self.assertEqual(lm.held_locks(1)[res], LockMode.X)
        with self.assertRaises(LockTimeoutError):
            lm.acquire(2, res, LockMode.S, timeout=0.08)
        lm.release_all(1)
        lm.acquire(2, res, LockMode.S)
        self.assertEqual(lm.held_locks(2)[res], LockMode.S)
        lm.release_all(2)

    def test_two_thread_deadlock_aborts_youngest_victim(self):
        lm = LockManager(default_timeout=2.0)
        r1, r2 = ("row", "T", (0, 0)), ("row", "T", (0, 1))
        barrier = threading.Barrier(2)
        outcomes: dict[int, str] = {}

        def worker(xid: int, first, second):
            try:
                lm.acquire(xid, first, LockMode.X)
                barrier.wait(timeout=2.0)
                lm.acquire(xid, second, LockMode.X)
                outcomes[xid] = "ok"
            except DeadlockError:
                outcomes[xid] = "deadlock"
            finally:
                lm.release_all(xid)

        t1 = threading.Thread(target=worker, args=(1, r1, r2))
        t2 = threading.Thread(target=worker, args=(2, r2, r1))
        t1.start()
        t2.start()
        t1.join(timeout=3.0)
        t2.join(timeout=3.0)

        self.assertEqual(outcomes[1], "ok")
        self.assertEqual(outcomes[2], "deadlock")  # youngest xid=2 chosen as victim
        self.assertGreaterEqual(lm.deadlocks_detected, 1)

    def test_three_thread_deadlock_cycle(self):
        lm = LockManager(default_timeout=2.0)
        r1, r2, r3 = ("row", "T", (0, 1)), ("row", "T", (0, 2)), ("row", "T", (0, 3))
        barrier = threading.Barrier(3)
        outcomes: dict[int, str] = {}

        def worker(xid: int, first, second):
            try:
                lm.acquire(xid, first, LockMode.X)
                barrier.wait(timeout=2.0)
                lm.acquire(xid, second, LockMode.X)
                outcomes[xid] = "ok"
            except DeadlockError:
                outcomes[xid] = "deadlock"
            finally:
                lm.release_all(xid)

        threads = [
            threading.Thread(target=worker, args=(1, r1, r2)),
            threading.Thread(target=worker, args=(2, r2, r3)),
            threading.Thread(target=worker, args=(3, r3, r1)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=3.0)

        self.assertEqual(outcomes[3], "deadlock")  # youngest xid=3 aborted
        self.assertEqual(outcomes[1], "ok")
        self.assertEqual(outcomes[2], "ok")


class EngineDeadlockIntegrationTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = SmartRetailDB(self._tmp.name, wal_sync=False)
        self.addCleanup(self.db.close)
        self.db.create_table("Inventory", [("sku", "INT"), ("qty", "INT")])
        self.db.insert("Inventory", {"sku": 1, "qty": 10})
        self.db.insert("Inventory", {"sku": 2, "qty": 20})

    def test_concurrent_transactions_deadlock_and_victim_rolls_back(self):
        barrier = threading.Barrier(2)
        results: dict[str, str] = {}
        txns: dict[str, object] = {}

        def run(name: str, first_sku: int, second_sku: int):
            tx = self.db.begin()
            txns[name] = tx
            try:
                tx.update_where("Inventory", "sku = ?", [first_sku], {"qty": 100})
                barrier.wait(timeout=2.0)
                tx.update_where("Inventory", "sku = ?", [second_sku], {"qty": 200})
                tx.commit()
                results[name] = "committed"
            except DeadlockError:
                results[name] = "deadlock"

        t1 = threading.Thread(target=run, args=("t1", 1, 2))
        t2 = threading.Thread(target=run, args=("t2", 2, 1))
        t1.start()
        t2.start()
        t1.join(timeout=4.0)
        t2.join(timeout=4.0)

        self.assertEqual(sorted(results.values()), ["committed", "deadlock"])
        # Victim was rolled back and holds zero locks.
        for name, outcome in results.items():
            tx = txns[name]
            self.assertEqual(self.db.txn.locks.held_locks(tx.xid), {})
            if outcome == "deadlock":
                self.assertEqual(tx.state, TxnState.ABORTED)
            else:
                self.assertEqual(tx.state, TxnState.COMMITTED)

    def test_waiting_writer_proceeds_when_holder_rolls_back(self):
        holder_locked = threading.Event()
        release_holder = threading.Event()
        waiter_done = []

        def holder():
            tx = self.db.begin()
            tx.update_where("Inventory", "sku = ?", [1], {"qty": 99})
            holder_locked.set()
            release_holder.wait(timeout=2.0)
            tx.rollback()

        def waiter():
            holder_locked.wait(timeout=2.0)
            with self.db.begin() as tx:
                tx.update_where("Inventory", "sku = ?", [1], {"qty": 5})
            waiter_done.append(True)

        t1 = threading.Thread(target=holder)
        t2 = threading.Thread(target=waiter)
        t1.start()
        t2.start()
        time.sleep(0.05)
        release_holder.set()
        t1.join(timeout=3.0)
        t2.join(timeout=3.0)

        self.assertEqual(waiter_done, [True])
        with self.db.begin() as check:
            self.assertEqual(check.find("Inventory", "sku = ?", [1])[0][1]["qty"], 5)


if __name__ == "__main__":
    unittest.main()
