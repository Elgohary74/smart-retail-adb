"""End-to-end Smart Retail workflows built on SmartRetailDB (Milestone 6, Issue #21)."""
from __future__ import annotations

from datetime import date
from typing import Any, Sequence

from .engine import SmartRetailDB
from .interfaces import RecordNotFoundError, ValidationError
from .txn import Isolation

PRODUCT_SCHEMA = [
    ("product_id", "INT", False),
    ("name", "STR", False),
    ("category", "STR", False),
    ("price", "FLOAT", False),
    ("stock", "INT", False),
]
CUSTOMER_SCHEMA = [
    ("customer_id", "INT", False),
    ("name", "STR", False),
    ("email", "STR", False),
    ("region", "STR", False),
]
ORDER_SCHEMA = [
    ("order_id", "INT", False),
    ("customer_id", "INT", False),
    ("order_date", "STR", False),
    ("total_amount", "FLOAT", False),
]
ORDER_ITEM_SCHEMA = [
    ("order_item_id", "INT", False),
    ("order_id", "INT", False),
    ("product_id", "INT", False),
    ("quantity", "INT", False),
    ("unit_price", "FLOAT", False),
]
INVENTORY_SCHEMA = [
    ("product_id", "INT", False),
    ("warehouse_id", "INT", False),
    ("quantity_on_hand", "INT", False),
    ("last_updated", "STR", False),
]

RETAIL_SCHEMAS = (
    ("Products", PRODUCT_SCHEMA),
    ("Customers", CUSTOMER_SCHEMA),
    ("Orders", ORDER_SCHEMA),
    ("OrderItems", ORDER_ITEM_SCHEMA),
    ("Inventory", INVENTORY_SCHEMA),
)

RETAIL_INDEXES = (
    ("Products", "product_id"),
    ("Customers", "customer_id"),
    ("Orders", "order_id"),
    ("Orders", "customer_id"),
    ("OrderItems", "order_id"),
    ("Inventory", "product_id"),
)


class InsufficientStockError(ValidationError):
    """Raised when an order asks for more stock than is available."""


class RetailStore:
    """Simple transactional retail API over the 5 standard Smart Retail tables."""

    def __init__(self, db: SmartRetailDB, *, layout: str = "row") -> None:
        self.db = db
        self.layout = layout
        self.initialize_schema(layout=layout)

    def initialize_schema(self, *, layout: str = "row") -> None:
        """Create any missing retail tables and B+ Tree indexes."""
        existing = set(self.db.list_tables())
        for table_name, schema in RETAIL_SCHEMAS:
            if table_name not in existing:
                self.db.create_table(table_name, schema, layout=layout)
        for table_name, field in RETAIL_INDEXES:
            if not self.db.index_manager.has_index(table_name, field):
                self.db.create_index(table_name, field, "BPLUS")

    # -- Products & Inventory ---------------------------------------------
    def create_product(
        self,
        product_id: int,
        name: str,
        category: str,
        price: float,
        stock: int,
        *,
        warehouse_id: int = 1,
        updated_date: str | None = None,
    ) -> dict[str, Any]:
        if price < 0:
            raise ValidationError(f"Product price must be non-negative, got {price}")
        if stock < 0:
            raise ValidationError(f"Product stock must be non-negative, got {stock}")
        day = updated_date or date.today().isoformat()
        product = {
            "product_id": product_id,
            "name": name,
            "category": category,
            "price": float(price),
            "stock": stock,
        }
        inventory = {
            "product_id": product_id,
            "warehouse_id": warehouse_id,
            "quantity_on_hand": stock,
            "last_updated": day,
        }
        with self.db.begin() as tx:
            if tx.find("Products", "product_id = ?", [product_id]):
                raise ValidationError(f"Product {product_id} already exists")
            tx.insert("Products", product)
            tx.insert("Inventory", inventory)
        return dict(product)

    def get_product(self, product_id: int) -> dict[str, Any] | None:
        rows = self.db.execute("SELECT * FROM Products WHERE product_id = ?", [product_id])
        return rows[0] if rows else None

    def get_inventory(self, product_id: int) -> dict[str, Any] | None:
        rows = self.db.execute("SELECT * FROM Inventory WHERE product_id = ?", [product_id])
        return rows[0] if rows else None

    def update_product(
        self,
        product_id: int,
        *,
        name: str | None = None,
        category: str | None = None,
        price: float | None = None,
        stock: int | None = None,
        updated_date: str | None = None,
    ) -> dict[str, Any]:
        if price is not None and price < 0:
            raise ValidationError(f"Product price must be non-negative, got {price}")
        if stock is not None and stock < 0:
            raise ValidationError(f"Product stock must be non-negative, got {stock}")
        day = updated_date or date.today().isoformat()
        with self.db.begin() as tx:
            matches = tx.find("Products", "product_id = ?", [product_id])
            if not matches:
                raise RecordNotFoundError(f"Product {product_id} not found")
            prod_loc, prod = matches[0]
            updated = dict(prod)
            if name is not None:
                updated["name"] = name
            if category is not None:
                updated["category"] = category
            if price is not None:
                updated["price"] = float(price)
            if stock is not None:
                updated["stock"] = stock
            tx.update("Products", prod_loc, updated)

            if stock is not None:
                inv_matches = tx.find("Inventory", "product_id = ?", [product_id])
                if inv_matches:
                    inv_loc, inv = inv_matches[0]
                    tx.update(
                        "Inventory",
                        inv_loc,
                        {**inv, "quantity_on_hand": stock, "last_updated": day},
                    )
        return updated

    # -- Customers --------------------------------------------------------
    def create_customer(
        self,
        customer_id: int,
        name: str,
        email: str,
        region: str,
    ) -> dict[str, Any]:
        customer = {
            "customer_id": customer_id,
            "name": name,
            "email": email,
            "region": region,
        }
        with self.db.begin() as tx:
            if tx.find("Customers", "customer_id = ?", [customer_id]):
                raise ValidationError(f"Customer {customer_id} already exists")
            tx.insert("Customers", customer)
        return dict(customer)

    def get_customer(self, customer_id: int) -> dict[str, Any] | None:
        rows = self.db.execute("SELECT * FROM Customers WHERE customer_id = ?", [customer_id])
        return rows[0] if rows else None

    # -- Orders (transactional) -------------------------------------------
    def place_order(
        self,
        order_id: int,
        customer_id: int,
        items: Sequence[tuple[int, int]],
        *,
        order_date: str | None = None,
        isolation: Isolation | str = Isolation.REPEATABLE_READ,
        fail_after_item: int | None = None,
    ) -> dict[str, Any]:
        """Atomically validate customer/stock, update inventory & products, and create order."""
        if not items:
            raise ValidationError("Order must contain at least one item")
        for product_id, qty in items:
            if qty <= 0:
                raise ValidationError(
                    f"Order quantity must be positive for product {product_id}, got {qty}"
                )

        order_day = order_date or date.today().isoformat()
        with self.db.begin(isolation) as tx:
            if not tx.find("Customers", "customer_id = ?", [customer_id]):
                raise RecordNotFoundError(f"Customer {customer_id} not found")
            if tx.find("Orders", "order_id = ?", [order_id]):
                raise ValidationError(f"Order {order_id} already exists")

            next_item_id = (
                max((row["order_item_id"] for _, row in tx.find("OrderItems")), default=0) + 1
            )
            total_amount = 0.0
            created_items: list[dict[str, Any]] = []

            for idx, (product_id, qty) in enumerate(items):
                prod_matches = tx.find("Products", "product_id = ?", [product_id])
                if not prod_matches:
                    raise RecordNotFoundError(f"Product {product_id} not found")
                inv_matches = tx.find("Inventory", "product_id = ?", [product_id])
                if not inv_matches:
                    raise RecordNotFoundError(f"Inventory record for product {product_id} not found")

                prod_loc, prod = prod_matches[0]
                inv_loc, inv = inv_matches[0]
                if inv["quantity_on_hand"] < qty or prod["stock"] < qty:
                    available = min(inv["quantity_on_hand"], prod["stock"])
                    raise InsufficientStockError(
                        f"Insufficient stock for product {product_id}: requested {qty}, available {available}"
                    )

                unit_price = float(prod["price"])
                tx.update(
                    "Inventory",
                    inv_loc,
                    {**inv, "quantity_on_hand": inv["quantity_on_hand"] - qty, "last_updated": order_day},
                )
                tx.update("Products", prod_loc, {**prod, "stock": prod["stock"] - qty})

                item_row = {
                    "order_item_id": next_item_id,
                    "order_id": order_id,
                    "product_id": product_id,
                    "quantity": qty,
                    "unit_price": unit_price,
                }
                next_item_id += 1
                tx.insert("OrderItems", item_row)
                created_items.append(item_row)
                total_amount = round(total_amount + qty * unit_price, 2)

                if fail_after_item is not None and idx == fail_after_item:
                    raise RuntimeError("Simulated failure during order processing")

            order_row = {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_date": order_day,
                "total_amount": total_amount,
            }
            tx.insert("Orders", order_row)

        return {**order_row, "items": created_items}

    def get_order(self, order_id: int) -> dict[str, Any] | None:
        headers = self.db.execute("SELECT * FROM Orders WHERE order_id = ?", [order_id])
        if not headers:
            return None
        items = self.db.execute("SELECT * FROM OrderItems WHERE order_id = ?", [order_id])
        return {**headers[0], "items": items}

    # -- Multi-table JOIN queries -----------------------------------------
    def customer_orders(self, customer_id: int | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT Orders.order_id, Orders.order_date, Orders.total_amount, "
            "Customers.customer_id, Customers.name, Customers.region "
            "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
        )
        if customer_id is not None:
            return self.db.execute(sql + " WHERE Customers.customer_id = ?", [customer_id])
        return self.db.execute(sql)

    def order_details(self, order_id: int) -> list[dict[str, Any]]:
        return self.db.execute(
            "SELECT OrderItems.order_item_id, OrderItems.order_id, Products.product_id, "
            "Products.name, OrderItems.quantity, OrderItems.unit_price "
            "FROM OrderItems INNER JOIN Products ON OrderItems.product_id = Products.product_id "
            "WHERE OrderItems.order_id = ?",
            [order_id],
        )

    def product_inventory(self, category: str | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT Products.product_id, Products.name, Products.category, Products.price, "
            "Inventory.warehouse_id, Inventory.quantity_on_hand "
            "FROM Products INNER JOIN Inventory ON Products.product_id = Inventory.product_id"
        )
        if category is not None:
            return self.db.execute(sql + " WHERE Products.category = ?", [category])
        return self.db.execute(sql)
