"""Unit and end-to-end tests for Smart Retail workflows (Issue #21)."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from smartdb import (
    InsufficientStockError,
    RecordNotFoundError,
    RetailStore,
    SmartRetailDB,
    ValidationError,
)
from workloads.final_demo import run_final_demo
from workloads.retail_workflow_demo import run_demo


class TestRetailWorkflows(unittest.TestCase):
    def test_product_and_customer_crud_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                store = RetailStore(db)
                created = store.create_product(1, "Keyboard", "Accessories", 29.99, 10)
                self.assertEqual(created["product_id"], 1)
                self.assertEqual(store.get_product(1), created)
                self.assertEqual(store.get_inventory(1)["quantity_on_hand"], 10)  # type: ignore[index]

                updated = store.update_product(1, price=34.99, stock=15)
                self.assertEqual(updated["price"], 34.99)
                self.assertEqual(updated["stock"], 15)
                self.assertEqual(store.get_inventory(1)["quantity_on_hand"], 15)  # type: ignore[index]

                with self.assertRaises(ValidationError):
                    store.create_product(1, "Dup", "Accessories", 10.0, 1)
                with self.assertRaises(ValidationError):
                    store.create_product(2, "BadPrice", "Accessories", -1.0, 1)
                with self.assertRaises(ValidationError):
                    store.create_product(3, "BadStock", "Accessories", 10.0, -5)
                with self.assertRaises(RecordNotFoundError):
                    store.update_product(999, price=1.0)

                cust = store.create_customer(1, "Alice", "alice@example.test", "North")
                self.assertEqual(store.get_customer(1), cust)
                with self.assertRaises(ValidationError):
                    store.create_customer(1, "Alice2", "a2@example.test", "South")

    def test_multi_item_order_and_joins_on_row_and_column_layouts(self) -> None:
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                with SmartRetailDB(Path(tmp) / "db") as db:
                    store = RetailStore(db, layout=layout)
                    store.create_product(1, "Keyboard", "Accessories", 30.0, 10, updated_date="2026-12-23")
                    store.create_product(2, "Monitor", "Electronics", 200.0, 5, updated_date="2026-12-23")
                    store.create_customer(1, "Alice", "alice@example.test", "North")
                    store.create_customer(2, "Bob", "bob@example.test", "South")

                    order = store.place_order(101, 1, [(1, 2), (2, 1)], order_date="2026-12-23")
                    self.assertEqual(order["total_amount"], 260.0)
                    self.assertEqual(len(order["items"]), 2)

                    fetched = store.get_order(101)
                    assert fetched is not None
                    self.assertEqual(fetched["total_amount"], 260.0)
                    self.assertEqual(len(fetched["items"]), 2)

                    # Both Products and Inventory decremented consistently
                    self.assertEqual(store.get_product(1)["stock"], 8)  # type: ignore[index]
                    self.assertEqual(store.get_inventory(1)["quantity_on_hand"], 8)  # type: ignore[index]
                    self.assertEqual(store.get_product(2)["stock"], 4)  # type: ignore[index]
                    self.assertEqual(store.get_inventory(2)["quantity_on_hand"], 4)  # type: ignore[index]

                    # Multi-table JOIN queries
                    self.assertEqual(len(store.customer_orders()), 1)
                    self.assertEqual(store.customer_orders(customer_id=2), [])
                    alice_orders = store.customer_orders(customer_id=1)
                    self.assertEqual(alice_orders[0]["Customers.name"], "Alice")
                    self.assertEqual(alice_orders[0]["Orders.total_amount"], 260.0)

                    details = store.order_details(101)
                    self.assertEqual(sorted(d["Products.name"] for d in details), ["Keyboard", "Monitor"])

                    elec = store.product_inventory(category="Electronics")
                    self.assertEqual(len(elec), 1)
                    self.assertEqual(elec[0]["Inventory.quantity_on_hand"], 4)
                    self.assertEqual(len(store.product_inventory()), 2)

    def test_rollback_on_insufficient_stock_and_mid_order_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                store = RetailStore(db)
                store.create_product(1, "Mouse", "Accessories", 15.0, 5)
                store.create_product(2, "Monitor", "Electronics", 200.0, 2)
                store.create_customer(1, "Alice", "alice@example.test", "North")

                # Second item exceeds stock -> first item's decrement must roll back
                with self.assertRaises(InsufficientStockError):
                    store.place_order(201, 1, [(1, 2), (2, 10)])
                self.assertIsNone(store.get_order(201))
                self.assertEqual(store.get_product(1)["stock"], 5)  # type: ignore[index]
                self.assertEqual(store.get_inventory(1)["quantity_on_hand"], 5)  # type: ignore[index]
                self.assertEqual(store.get_inventory(2)["quantity_on_hand"], 2)  # type: ignore[index]
                self.assertEqual(db.execute("SELECT * FROM OrderItems"), [])

                # Simulated exception mid-order -> full rollback
                with self.assertRaises(RuntimeError):
                    store.place_order(202, 1, [(1, 1), (2, 1)], fail_after_item=0)
                self.assertIsNone(store.get_order(202))
                self.assertEqual(store.get_product(1)["stock"], 5)  # type: ignore[index]
                self.assertEqual(store.get_inventory(1)["quantity_on_hand"], 5)  # type: ignore[index]
                self.assertEqual(db.execute("SELECT * FROM OrderItems"), [])

                # Missing customer / product / invalid quantity
                with self.assertRaises(RecordNotFoundError):
                    store.place_order(203, 999, [(1, 1)])
                with self.assertRaises(RecordNotFoundError):
                    store.place_order(204, 1, [(999, 1)])
                with self.assertRaises(ValidationError):
                    store.place_order(205, 1, [])
                with self.assertRaises(ValidationError):
                    store.place_order(206, 1, [(1, 0)])

    def test_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_dir = Path(tmp) / "persist"
            with SmartRetailDB(db_dir) as db:
                store = RetailStore(db)
                store.create_product(1, "Desk", "Home", 120.0, 4)
                store.create_customer(1, "Sam", "sam@example.test", "East")
                store.place_order(301, 1, [(1, 1)])

            with SmartRetailDB(db_dir) as db2:
                store2 = RetailStore(db2)
                self.assertEqual(store2.get_product(1)["stock"], 3)  # type: ignore[index]
                self.assertEqual(store2.get_inventory(1)["quantity_on_hand"], 3)  # type: ignore[index]
                self.assertEqual(store2.get_order(301)["total_amount"], 120.0)  # type: ignore[index]

    def test_cli_demo_runner(self) -> None:
        result = run_demo()
        self.assertEqual(result["order_1001"]["total_amount"], 85.48)
        self.assertIsNone(result["order_1002_after_rollback"])
        self.assertEqual(result["mouse_after_rollback"]["quantity_on_hand"], 7)
        self.assertEqual(result["monitor_after_rollback"]["quantity_on_hand"], 3)
        self.assertEqual(result["persisted_keyboard"]["stock"], 10)
        self.assertEqual(result["persisted_order"]["total_amount"], 85.48)

    def test_final_demo_runner(self) -> None:
        result = run_final_demo()
        self.assertEqual(result["order_1001_total"], 85.48)
        self.assertEqual(result["sql_after_failover_ids"], [1, 3])
        self.assertEqual(result["dist_vector_top2"], result["local_vector_top2"])
        self.assertEqual(result["tpc_recovered_state"], "COMMITTED")
        self.assertEqual(result["tpc_final_order"], [{"order_id": 500, "status": "PAID"}])
        self.assertEqual(result["ann_recall_at_2"], 1.0)
        self.assertEqual(len(result["ann_hybrid_top2"]), 2)


if __name__ == "__main__":
    unittest.main()
