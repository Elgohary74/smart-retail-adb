import tempfile
import unittest
from pathlib import Path

from smartdb import (
    BPlusTree,
    ColumnNotFoundError,
    IndexAccessProtocol,
    IndexProtocol,
    LSMTree,
    QueryEngineProtocol,
    QueryResult,
    Record,
    RecordNotFoundError,
    SchemaProtocol,
    SmartRetailDB,
    Table,
    TableExistsError,
    TableNotFoundError,
    TableStorageProtocol,
    ValidationError,
)


class InterfacesAndProtocolTests(unittest.TestCase):
    def test_runtime_protocol_conformance(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "db"
            with SmartRetailDB(root) as db:
                db.create_table(
                    "Products",
                    [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", True)],
                )
                storage_table = db.tables["Products"]
                bplus = BPlusTree()
                lsm = LSMTree(Path(tmp) / "lsm")

                self.assertIsInstance(storage_table.schema, SchemaProtocol)
                self.assertIsInstance(storage_table, TableStorageProtocol)
                self.assertIsInstance(bplus, IndexProtocol)
                self.assertIsInstance(lsm, IndexProtocol)
                self.assertIsInstance(db.index_manager, IndexAccessProtocol)
                self.assertIsInstance(db, QueryEngineProtocol)

                self.assertEqual(db.list_tables(), ["Products"])
                self.assertEqual(db.get_schema("Products").field_names, ["product_id", "name", "price"])


class ORMTableTests(unittest.TestCase):
    def test_crud_and_persistence_across_row_and_column_layouts(self):
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "db"
                with SmartRetailDB(root) as db:
                    db.create_table(
                        "Products",
                        [
                            ("product_id", "INT", False),
                            ("name", "STR", False),
                            ("category", "STR", False),
                            ("price", "FLOAT", True),
                        ],
                        layout=layout,
                    )
                    products = db.table("Products")
                    self.assertIsInstance(products, Table)
                    self.assertEqual(products.name, "Products")
                    self.assertEqual(products.layout, layout)
                    self.assertEqual(products.fields, ["product_id", "name", "category", "price"])

                    # Insert using dict, kwargs, and Record
                    r1 = products.insert(
                        {"product_id": 1, "name": "Keyboard", "category": "Gear", "price": 29.99}
                    )
                    r2 = products.insert(product_id=2, name="Mouse", category="Gear", price=15)
                    r3 = products.insert(
                        Record(
                            table="Products",
                            values={"product_id": 3, "name": "Lamp", "category": "Home", "price": None},
                        )
                    )
                    extra = products.insert_many(
                        [
                            {"product_id": 4, "name": "Desk", "category": "Home", "price": 120.0},
                            {"product_id": 5, "name": "Chair", "category": "Home", "price": 85.5},
                        ]
                    )
                    self.assertEqual(len(extra), 2)
                    self.assertIsInstance(r1, Record)
                    self.assertEqual(r2["price"], 15.0)
                    self.assertEqual(r2.get("missing", "fallback"), "fallback")
                    self.assertIn("name", r2)
                    self.assertEqual(set(r2.keys()), {"product_id", "name", "category", "price"})
                    self.assertEqual(r2.to_dict()["name"], "Mouse")

                    # Mutating to_dict() must not mutate the Record
                    copied = r1.to_dict()
                    copied["name"] = "Changed"
                    self.assertEqual(r1["name"], "Keyboard")

                    # Get by locator
                    fetched = products.get(r1.locator)
                    self.assertEqual(fetched.values, r1.values)
                    self.assertEqual(fetched.locator, r1.locator)

                    # Partial update by Record and by Locator
                    updated1 = products.update(r1, price=35.0)
                    self.assertEqual(updated1["name"], "Keyboard")
                    self.assertEqual(updated1["price"], 35.0)
                    updated2 = products.update(r2.locator, {"name": "Pro Mouse"})
                    self.assertEqual(updated2["name"], "Pro Mouse")
                    self.assertEqual(updated2["product_id"], 2)

                    # Delete by Record and by Locator
                    products.delete(r3)
                    products.delete(extra[0].locator)
                    self.assertEqual(products.count(), 3)

                    with self.assertRaises(RecordNotFoundError):
                        products.get(r3.locator)

                # Verify persistence across reopen
                with SmartRetailDB(root) as reopened:
                    products = reopened.table("Products")
                    self.assertEqual(products.count(), 3)
                    self.assertEqual(products.find_one(product_id=1)["price"], 35.0)
                    self.assertEqual(products.find_one(product_id=2)["name"], "Pro Mouse")
                    self.assertIsNone(products.find_one(product_id=3))

    def test_find_and_range_with_scan_bplus_and_lsm_indexes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "db"
            with SmartRetailDB(root) as db:
                db.create_table(
                    "Products",
                    [
                        ("product_id", "INT", False),
                        ("name", "STR", False),
                        ("category", "STR", False),
                        ("price", "FLOAT", True),
                    ],
                    layout="row",
                )
                products = db.table("Products")
                products.insert_many(
                    [
                        {"product_id": 1, "name": "Cable", "category": "Gear", "price": 10.0},
                        {"product_id": 2, "name": "Mouse", "category": "Gear", "price": 20.0},
                        {"product_id": 3, "name": "Keyboard", "category": "Gear", "price": 50.0},
                        {"product_id": 4, "name": "Monitor", "category": "Display", "price": 200.0},
                        {"product_id": 5, "name": "Stand", "category": "Display", "price": 40.0},
                        {"product_id": 6, "name": "Mystery", "category": "Misc", "price": None},
                    ]
                )

                # Unindexed find + projection
                res = products.find(columns=["name"], category="Gear", price=20.0)
                self.assertIsInstance(res, QueryResult)
                self.assertEqual(res.columns, ("name",))
                self.assertEqual(res.rows, [{"name": "Mouse"}])
                self.assertIn("TABLE SCAN", res.plan)
                self.assertEqual(res.first(), {"name": "Mouse"})
                self.assertFalse(res.is_empty())
                self.assertEqual(len(res), 1)
                self.assertEqual(res[0], {"name": "Mouse"})
                self.assertEqual(list(res), [{"name": "Mouse"}])

                # Unindexed range scan (NULL skipped)
                rng_scan = products.range("price", low=15.0, high=50.0, columns=["name", "price"])
                self.assertIn("TABLE SCAN", rng_scan.plan)
                self.assertEqual({r["name"] for r in rng_scan}, {"Mouse", "Keyboard", "Stand"})

                # Create B+ Tree index on product_id and LSM index on category
                self.assertEqual(products.create_index("product_id", "BPLUS"), "BPLUS")
                self.assertEqual(products.create_index("category", "LSM"), "LSM")
                self.assertTrue(db.index_manager.has_index("Products", "product_id"))
                self.assertFalse(db.index_manager.has_index("Products", "price"))
                self.assertEqual(set(products.indexed_fields), {"product_id", "category"})

                # Indexed equality lookup (B+ Tree)
                by_id = products.find(product_id=3, columns=["name", "price"])
                self.assertIn("INDEX LOOKUP BPLUS", by_id.plan)
                self.assertEqual(by_id.rows, [{"name": "Keyboard", "price": 50.0}])

                # Indexed equality lookup with secondary filter (LSM)
                by_cat = products.find(category="Gear", price=50.0, columns=["name"])
                self.assertIn("INDEX LOOKUP LSM", by_cat.plan)
                self.assertEqual(by_cat.rows, [{"name": "Keyboard"}])

                # Indexed range scan (B+ Tree) + open-ended + empty low > high
                rng_bplus = products.range("product_id", low=2, high=4, columns=["product_id"])
                self.assertIn("INDEX RANGE SCAN BPLUS", rng_bplus.plan)
                self.assertEqual([r["product_id"] for r in rng_bplus], [2, 3, 4])

                open_high = products.range("product_id", low=5, columns=["product_id"])
                self.assertEqual([r["product_id"] for r in open_high], [5, 6])

                open_low = products.range("product_id", high=2, columns=["product_id"])
                self.assertEqual([r["product_id"] for r in open_low], [1, 2])

                empty_rng = products.range("product_id", low=5, high=2)
                self.assertTrue(empty_rng.is_empty())
                self.assertIsNone(empty_rng.first())

                # Indexed range scan (LSM)
                rng_lsm = products.range("category", low="Display", high="Gear", columns=["product_id"])
                self.assertIn("INDEX RANGE SCAN LSM", rng_lsm.plan)
                self.assertEqual(len(rng_lsm), 5)

                # IndexManager.range_search returns None when unindexed and [] when low > high
                self.assertIsNone(db.index_manager.range_search("Products", "price", 1, 10))
                self.assertEqual(db.index_manager.range_search("Products", "product_id", 10, 1), [])

                # SmartRetailDB.execute_result returns structured QueryResult
                qres = db.execute_result("SELECT * FROM Products WHERE product_id = 4")
                self.assertIsInstance(qres, QueryResult)
                self.assertEqual(qres.table, "Products")
                self.assertEqual(qres.columns, ("product_id", "name", "category", "price"))
                self.assertIn("INDEX LOOKUP BPLUS", qres.plan)
                self.assertEqual(qres.first()["name"], "Monitor")
                copied_rows = qres.to_dicts()
                copied_rows[0]["name"] = "Other"
                self.assertEqual(qres.first()["name"], "Monitor")

    def test_iter_records_and_iter_batches(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                db.create_table(
                    "Items",
                    [("id", "INT", False), ("label", "STR", False)],
                    layout="column",
                )
                items = db.table("Items")
                items.insert_many([{"id": i, "label": f"item-{i}"} for i in range(5)])

                records = list(items.iter_records(columns=["label"]))
                self.assertEqual(len(records), 5)
                self.assertIsInstance(records[0], Record)
                self.assertEqual(list(records[0].keys()), ["label"])

                batches = list(items.iter_batches(columns=["id", "label"], batch_size=2))
                self.assertEqual([len(b["id"]) for b in batches], [2, 2, 1])

                with self.assertRaises(ValidationError):
                    list(items.iter_batches(batch_size=0))
                with self.assertRaises(ValidationError):
                    list(items.iter_batches(batch_size=True))

    def test_input_validation_and_error_hierarchy(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                with self.assertRaises(ValidationError):
                    db.create_table("bad name", ["id"])
                db.create_table("Users", [("id", "INT", False), ("name", "STR", True)])
                db.create_table("Orders", [("order_id", "INT", False)])

                with self.assertRaises(TableExistsError):
                    db.create_table("Users", ["id"])
                with self.assertRaises(TableNotFoundError):
                    db.table("Missing")

                users = db.table("Users")
                with self.assertRaises(ColumnNotFoundError):
                    users.find(nonexistent=1)
                with self.assertRaises(ColumnNotFoundError):
                    users.find(columns=["nonexistent"])
                with self.assertRaises(ColumnNotFoundError):
                    users.range("nonexistent", 1, 5)
                with self.assertRaises(ValidationError):
                    users.all(columns=[])
                with self.assertRaises(ValidationError):
                    users.insert()
                with self.assertRaises(ValidationError):
                    users.insert({"id": 1, "name": "A"}, id=2)
                with self.assertRaises(ValidationError):
                    users.insert("not-a-dict")
                with self.assertRaises(ValidationError):
                    users.insert(id=1)  # missing required field 'name'
                with self.assertRaises(ValidationError):
                    users.insert(id=None, name="A")  # NOT NULL violation
                with self.assertRaises(TypeError):
                    users.insert(id="oops", name="A")  # wrong dtype

                rec = users.insert(id=1, name="Alice")
                with self.assertRaises(ColumnNotFoundError):
                    users.update(rec, bad_col=123)
                with self.assertRaises(ValidationError):
                    users.update(Record(table="Orders", values={"order_id": 1}, locator=(0, 0)), name="X")
                with self.assertRaises(ValidationError):
                    users.update(Record(table="Users", values={"id": 1, "name": "A"}), name="X")
                with self.assertRaises(ValidationError):
                    users.delete((0,))
                with self.assertRaises(ValidationError):
                    users.delete((-1, 0))
                with self.assertRaises(ValidationError):
                    users.delete((True, 0))
                with self.assertRaises(RecordNotFoundError):
                    users.get((99, 0))
                with self.assertRaises(RecordNotFoundError):
                    users.delete((99, 0))
                with self.assertRaises(ValidationError):
                    users.range("id", low=1, high="bad")
                with self.assertRaises(ValidationError):
                    users.range("id", low="bad")

                # Engine explain/execute also reject unknown fields cleanly
                with self.assertRaises(ColumnNotFoundError):
                    db.execute("SELECT * FROM Users WHERE nope = 1")
                with self.assertRaises(ColumnNotFoundError):
                    db.explain("SELECT * FROM Users WHERE nope = 1")


if __name__ == "__main__":
    unittest.main()
