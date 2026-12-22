"""Retail order + inventory transaction workload (M4 worked example).

Demonstrates creating an order and decrementing inventory atomically within one
transaction, with retry on WriteConflictError / DeadlockError, plus a runnable
crash-recovery demonstration.
"""
from __future__ import annotations

import argparse
import tempfile
from pathlib import Path
from typing import Any

from smartdb import SmartRetailDB
from smartdb.txn import DeadlockError, Isolation, SimulatedCrash, WriteConflictError


def place_order(
    db: SmartRetailDB,
    order_id: int,
    sku: int,
    quantity: int,
    *,
    isolation: Isolation | str = Isolation.REPEATABLE_READ,
    max_retries: int = 20,
) -> tuple[bool, int]:
    """Atomically decrement inventory and insert an order.

    Returns ``(placed, retries_used)``. Returns ``(False, retries)`` if stock
    is insufficient. Retries on transient ``WriteConflictError`` / ``DeadlockError``.
    """
    for attempt in range(max_retries + 1):
        try:
            with db.begin(isolation) as tx:
                rows = tx.find("Inventory", "sku = ?", [sku])
                if not rows:
                    return False, attempt
                locator, inv = rows[0]
                if inv["qty"] < quantity:
                    return False, attempt
                tx.update("Inventory", locator, {"sku": sku, "qty": inv["qty"] - quantity})
                tx.insert("Orders", {"oid": order_id, "sku": sku, "qty": quantity})
            return True, attempt
        except (WriteConflictError, DeadlockError):
            if attempt == max_retries:
                raise
    return False, max_retries


def setup_retail_txn_db(directory: str | Path, *, skus: int = 5, initial_qty: int = 50, wal_sync: bool = True) -> SmartRetailDB:
    db = SmartRetailDB(directory, wal_sync=wal_sync)
    if "Inventory" not in db.tables:
        db.create_table("Inventory", [("sku", "INT"), ("qty", "INT")])
        db.create_index("Inventory", "sku", "BPLUS")
    if "Orders" not in db.tables:
        db.create_table("Orders", [("oid", "INT"), ("sku", "INT"), ("qty", "INT")])
        db.create_index("Orders", "oid", "BPLUS")
    with db.begin() as tx:
        for sku in range(1, skus + 1):
            tx.insert("Inventory", {"sku": sku, "qty": initial_qty})
    db.checkpoint()
    return db


def run_crash_recovery_demo() -> dict[str, Any]:
    """End-to-end demo: committed order survives crash; uncommitted order is rolled back."""
    with tempfile.TemporaryDirectory() as tmp:
        db = setup_retail_txn_db(tmp, skus=2, initial_qty=10, wal_sync=True)
        # 1. Committed order (order 1 buys 3 units of SKU 1 -> qty 7)
        placed, _ = place_order(db, order_id=1, sku=1, quantity=3)
        assert placed

        # 2. Uncommitted order crashes before commit (order 2 tries to buy 4 units of SKU 1)
        db.txn.crash_points.add("before_commit_record")
        tx = db.begin()
        rows = tx.find("Inventory", "sku = ?", [1])
        tx.update("Inventory", rows[0][0], {"sku": 1, "qty": rows[0][1]["qty"] - 4})
        tx.insert("Orders", {"oid": 2, "sku": 1, "qty": 4})
        db.pool.flush()  # STEAL: dirty page written before commit
        try:
            tx.commit()
        except SimulatedCrash:
            pass
        db.simulate_crash()

        # 3. Reopen and verify ARIES recovery
        recovered = SmartRetailDB(tmp, wal_sync=True)
        try:
            orders = recovered.execute("SELECT oid, sku, qty FROM Orders")
            inv = recovered.execute("SELECT sku, qty FROM Inventory WHERE sku = 1")
            report = {
                "orders_after_recovery": orders,
                "sku1_inventory_after_recovery": inv,
                "recovery_stats": recovered.txn.last_recovery,
            }
            return report
        finally:
            recovered.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    report = run_crash_recovery_demo()
    print("Crash-recovery demo succeeded:")
    print(f"  Orders after recovery:    {report['orders_after_recovery']}")
    print(f"  SKU 1 inventory:          {report['sku1_inventory_after_recovery']}")
    print(f"  ARIES recovery stats:     {report['recovery_stats']}")


if __name__ == "__main__":
    main()
