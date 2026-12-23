"""Runnable CLI demonstration of end-to-end Smart Retail workflows (Issue #21)."""
from __future__ import annotations

import argparse
import tempfile
from pathlib import Path
from typing import Any

from smartdb import InsufficientStockError, RetailStore, SmartRetailDB


def _execute_workflow(db_path: Path, *, layout: str = "row") -> dict[str, Any]:
    with SmartRetailDB(db_path) as db:
        store = RetailStore(db, layout=layout)

        # 1. Create products and customers
        store.create_product(1, "Keyboard", "Accessories", 29.99, 10, updated_date="2026-12-23")
        store.create_product(2, "Mouse", "Accessories", 15.50, 8, updated_date="2026-12-23")
        store.create_product(3, "Monitor", "Electronics", 199.99, 3, updated_date="2026-12-23")
        store.create_customer(1, "Alice", "alice@example.test", "North")
        store.create_customer(2, "Bob", "bob@example.test", "South")

        # 2. Update a product and confirm inventory stays in sync
        updated_keyboard = store.update_product(1, price=34.99, stock=12, updated_date="2026-12-23")
        keyboard_inv = store.get_inventory(1)

        # 3. Place a successful multi-item order inside a transaction
        order_1001 = store.place_order(
            order_id=1001,
            customer_id=1,
            items=[(1, 2), (2, 1)],
            order_date="2026-12-23",
        )

        # 4. Run multi-table INNER JOIN queries
        alice_orders = store.customer_orders(customer_id=1)
        order_1001_details = store.order_details(1001)
        electronics_stock = store.product_inventory(category="Electronics")

        # 5. Attempt a failing multi-item order (item 1 fits, item 2 exceeds stock -> rollback)
        rollback_error = ""
        try:
            store.place_order(
                order_id=1002,
                customer_id=2,
                items=[(2, 2), (3, 99)],
                order_date="2026-12-23",
            )
        except InsufficientStockError as exc:
            rollback_error = str(exc)

        order_1002_after = store.get_order(1002)
        mouse_after_rollback = store.get_inventory(2)
        monitor_after_rollback = store.get_inventory(3)

    # 6. Reopen from disk to verify committed state persisted cleanly
    with SmartRetailDB(db_path) as reopened:
        store = RetailStore(reopened, layout=layout)
        persisted_order = store.get_order(1001)
        persisted_keyboard = store.get_product(1)

    return {
        "updated_keyboard": updated_keyboard,
        "keyboard_inventory_after_update": keyboard_inv,
        "order_1001": order_1001,
        "alice_orders": alice_orders,
        "order_1001_details": order_1001_details,
        "electronics_stock": electronics_stock,
        "rollback_error": rollback_error,
        "order_1002_after_rollback": order_1002_after,
        "mouse_after_rollback": mouse_after_rollback,
        "monitor_after_rollback": monitor_after_rollback,
        "persisted_order": persisted_order,
        "persisted_keyboard": persisted_keyboard,
    }


def run_demo(db_dir: str | Path | None = None, *, layout: str = "row") -> dict[str, Any]:
    if db_dir is not None:
        return _execute_workflow(Path(db_dir), layout=layout)
    with tempfile.TemporaryDirectory() as tmp:
        return _execute_workflow(Path(tmp) / "retail_workflow_db", layout=layout)


def main() -> None:
    parser = argparse.ArgumentParser(description="End-to-end Smart Retail workflow demonstration")
    parser.add_argument("--db", default=None, help="Optional database directory to persist data on disk")
    parser.add_argument("--layout", choices=["row", "column"], default="row", help="Table storage layout")
    args = parser.parse_args()

    result = run_demo(args.db, layout=args.layout)
    print("=== Smart Retail DB — End-to-End Retail Workflow Demo ===")
    print(f"1. Updated Keyboard: {result['updated_keyboard']} (inventory qty={result['keyboard_inventory_after_update']['quantity_on_hand']})")
    print(f"2. Placed order 1001: total=${result['order_1001']['total_amount']:.2f}, items={len(result['order_1001']['items'])}")
    print(f"3. Alice's orders (JOIN Orders x Customers): {result['alice_orders']}")
    print(f"4. Order 1001 details (JOIN OrderItems x Products): {result['order_1001_details']}")
    print(f"5. Electronics inventory (JOIN Products x Inventory): {result['electronics_stock']}")
    print(f"6. Order 1002 failed as expected: {result['rollback_error']}")
    print(
        f"   Rollback verified: order_1002={result['order_1002_after_rollback']}, "
        f"mouse_qty={result['mouse_after_rollback']['quantity_on_hand']}, "
        f"monitor_qty={result['monitor_after_rollback']['quantity_on_hand']}"
    )
    print(
        f"7. Persistence verified after reopen: order_1001 total=${result['persisted_order']['total_amount']:.2f}, "
        f"keyboard_stock={result['persisted_keyboard']['stock']}"
    )


if __name__ == "__main__":
    main()
