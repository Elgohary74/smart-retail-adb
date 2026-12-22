import tempfile
import unittest
from pathlib import Path

from smartdb import (
    ColumnNotFoundError,
    Comparison,
    LogicalOp,
    NotOp,
    Parameter,
    SelectQuery,
    SmartRetailDB,
    TableNotFoundError,
    ValidationError,
    bind_parameters,
    evaluate_where,
    parse_select,
)


class QueryParserUnitTests(unittest.TestCase):
    def test_parse_projection_and_ast_shapes(self):
        q1 = parse_select("select product_id, name from Products;")
        self.assertIsInstance(q1, SelectQuery)
        self.assertEqual(q1.table, "Products")
        self.assertEqual(q1.columns, ("product_id", "name"))
        self.assertIsNone(q1.where)
        self.assertIsNone(q1.field)

        q2 = parse_select("SELECT * FROM Products WHERE product_id = 42")
        self.assertIsNone(q2.columns)
        self.assertEqual(q2.field, "product_id")
        self.assertEqual(q2.value, 42)
        self.assertIsInstance(q2.where, Comparison)

    def test_parse_precedence_not_and_or_parentheses(self):
        # NOT binds tighter than AND, AND binds tighter than OR
        q = parse_select("SELECT name FROM Products WHERE a = 1 OR NOT b = 2 AND c <> 3")
        self.assertIsInstance(q.where, LogicalOp)
        self.assertEqual(q.where.op, "OR")
        self.assertIsInstance(q.where.right, LogicalOp)
        self.assertEqual(q.where.right.op, "AND")
        self.assertIsInstance(q.where.right.left, NotOp)
        self.assertEqual(q.where.right.right.op, "!=")

        q_paren = parse_select("SELECT name FROM Products WHERE (a = 1 OR b = 2) AND c = 3")
        self.assertEqual(q_paren.where.op, "AND")
        self.assertEqual(q_paren.where.left.op, "OR")

    def test_parse_literals_and_parameters(self):
        q = parse_select(
            "SELECT * FROM Items WHERE qty >= -5 AND rate < -0.5 AND label = 'O''Brien \"A\"' AND active = TRUE"
        )
        self.assertIsInstance(q.where, LogicalOp)

        q_pos = parse_select("SELECT id FROM Items WHERE a = ? AND b >= ?")
        self.assertIsInstance(q_pos.where.left.value, Parameter)
        bound = bind_parameters(q_pos, [10, 2.5])
        self.assertEqual(bound.where.left.value, 10)
        self.assertEqual(bound.where.right.value, 2.5)

        q_named = parse_select("SELECT id FROM Items WHERE a = :a AND b = :b")
        bound_named = bind_parameters(q_named, {"a": "x", "b": None})
        self.assertEqual(bound_named.where.left.value, "x")
        self.assertIsNone(bound_named.where.right.value)

    def test_evaluate_three_valued_null_logic(self):
        expr_eq = parse_select("SELECT * FROM T WHERE price = 10").where
        self.assertFalse(evaluate_where(expr_eq, {"price": None}))

        expr_not_gt = parse_select("SELECT * FROM T WHERE NOT (price > 10)").where
        self.assertFalse(evaluate_where(expr_not_gt, {"price": None}))
        self.assertTrue(evaluate_where(expr_not_gt, {"price": 5}))

        expr_and = parse_select("SELECT * FROM T WHERE price > 10 AND active = FALSE").where
        self.assertFalse(evaluate_where(expr_and, {"price": None, "active": False}))

        expr_or = parse_select("SELECT * FROM T WHERE price > 10 OR active = TRUE").where
        self.assertTrue(evaluate_where(expr_or, {"price": None, "active": True}))
        self.assertFalse(evaluate_where(expr_or, {"price": None, "active": False}))

    def test_invalid_queries_and_parameters_rejected(self):
        bad_queries = [
            "",
            "DELETE FROM Products",
            "SELECT FROM Products",
            "SELECT name, FROM Products",
            "SELECT * FROM Products WHERE 1 = 1",
            "SELECT * FROM Products WHERE id = 1 OR 1 = 1",
            "SELECT * FROM Products WHERE id = 1; DROP TABLE Products",
            "SELECT * FROM Products WHERE (id = 1",
            "SELECT * FROM Products WHERE id ~~ 1",
            "SELECT * FROM Products WHERE name = 'unterminated",
            "SELECT * FROM Products WHERE id = :",
            "SELECT * FROM Products WHERE id = -'abc'",
            "SELECT * FROM Products WHERE id = 1.2.3",
            "SELECT * FROM Products WHERE id = 1.",
        ]
        for sql in bad_queries:
            with self.subTest(sql=sql), self.assertRaises(ValidationError):
                parse_select(sql)

        q_pos = parse_select("SELECT * FROM Products WHERE id = ? AND price > ?")
        with self.assertRaises(ValidationError):
            bind_parameters(q_pos, [1])  # too few
        with self.assertRaises(ValidationError):
            bind_parameters(q_pos, [1, 2, 3])  # too many
        with self.assertRaises(ValidationError):
            bind_parameters(q_pos, {"id": 1, "price": 2})  # wrong type
        with self.assertRaises(ValidationError):
            bind_parameters(q_pos, [[1], 2])  # non-scalar container

        q_named = parse_select("SELECT * FROM Products WHERE id = :id AND price > :min_p")
        with self.assertRaises(ValidationError):
            bind_parameters(q_named, {"id": 1})  # missing :min_p
        with self.assertRaises(ValidationError):
            bind_parameters(q_named, [1, 2])  # wrong type

        q_mixed = parse_select("SELECT * FROM Products WHERE id = ? AND price > :min_p")
        with self.assertRaises(ValidationError):
            bind_parameters(q_mixed, [1])

        q_none = parse_select("SELECT * FROM Products WHERE id = 1")
        with self.assertRaises(ValidationError):
            bind_parameters(q_none, [1])


class QueryExecutionTests(unittest.TestCase):
    def _seed_db(self, root: Path, layout: str = "row") -> SmartRetailDB:
        db = SmartRetailDB(root)
        db.create_table(
            "Products",
            [
                ("product_id", "INT", False),
                ("name", "STR", False),
                ("category", "STR", False),
                ("price", "FLOAT", True),
                ("in_stock", "BOOL", False),
            ],
            layout=layout,
        )
        rows = [
            {"product_id": 1, "name": "Cable", "category": "Gear", "price": 10.0, "in_stock": True},
            {"product_id": 2, "name": "Mouse", "category": "Gear", "price": 25.0, "in_stock": True},
            {"product_id": 3, "name": "Keyboard", "category": "Gear", "price": 60.0, "in_stock": False},
            {"product_id": 4, "name": "Monitor", "category": "Display", "price": 200.0, "in_stock": True},
            {"product_id": 5, "name": "Mystery Box", "category": "Misc", "price": None, "in_stock": False},
        ]
        for row in rows:
            db.insert("Products", row)
        return db

    def test_projection_comparisons_logical_ops_and_nulls(self):
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                with self._seed_db(Path(tmp) / "db", layout=layout) as db:
                    res = db.execute("SELECT name, price FROM Products WHERE price >= 25 AND price < 200")
                    self.assertEqual(
                        res,
                        [
                            {"name": "Mouse", "price": 25.0},
                            {"name": "Keyboard", "price": 60.0},
                        ],
                    )
                    self.assertEqual(list(res[0].keys()), ["name", "price"])

                    res_neq = db.execute("SELECT name FROM Products WHERE category != 'Gear' AND in_stock = TRUE")
                    self.assertEqual(res_neq, [{"name": "Monitor"}])

                    res_null = db.execute("SELECT name FROM Products WHERE price IS NULL")
                    self.assertEqual(res_null, [{"name": "Mystery Box"}])

                    res_not_null = db.execute("SELECT name FROM Products WHERE price IS NOT NULL AND price <= 10")
                    self.assertEqual(res_not_null, [{"name": "Cable"}])

                    res_complex = db.execute(
                        "SELECT product_id, name FROM Products "
                        "WHERE (category = 'Gear' AND NOT (in_stock = FALSE)) OR category = 'Display'"
                    )
                    self.assertEqual(
                        [r["product_id"] for r in res_complex],
                        [1, 2, 4],
                    )

                    # Empty result set
                    self.assertEqual(
                        db.execute("SELECT name FROM Products WHERE price > 1000 AND category = 'Gear'"),
                        [],
                    )

    def test_parameterized_queries_prevent_injection(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                res_pos = db.execute(
                    "SELECT name FROM Products WHERE category = ? AND price >= ?",
                    ["Gear", 20.0],
                )
                self.assertEqual([r["name"] for r in res_pos], ["Mouse", "Keyboard"])

                res_named = db.execute_result(
                    "SELECT name, price FROM Products WHERE name = :n",
                    params={"n": "Cable"},
                )
                self.assertEqual(res_named.columns, ("name", "price"))
                self.assertEqual(res_named.first(), {"name": "Cable", "price": 10.0})
                self.assertIn("PROJECT (name, price)", res_named.plan)

                # Injection payload passed as parameter is treated purely as data.
                injected = db.execute(
                    "SELECT * FROM Products WHERE name = :n",
                    {"n": "Cable' OR 1=1 --"},
                )
                self.assertEqual(injected, [])

    def test_index_lookup_and_range_scan_for_bplus_and_lsm(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                db.create_index("Products", "product_id", "BPLUS")
                db.create_index("Products", "category", "LSM")

                eq_plan = db.explain("SELECT name FROM Products WHERE product_id = 2")
                self.assertIn("INDEX LOOKUP BPLUS ON Products.product_id", eq_plan)
                self.assertIn("PROJECT (name)", eq_plan)
                self.assertEqual(
                    db.execute("SELECT name FROM Products WHERE product_id = 2"),
                    [{"name": "Mouse"}],
                )

                rng_plan = db.explain("SELECT product_id, name FROM Products WHERE product_id > 2")
                self.assertIn("INDEX RANGE SCAN BPLUS ON Products.product_id", rng_plan)
                self.assertEqual(
                    [r["product_id"] for r in db.execute("SELECT product_id FROM Products WHERE product_id > 2")],
                    [3, 4, 5],
                )

                lsm_plan = db.explain("SELECT name FROM Products WHERE category >= 'Gear'")
                self.assertIn("INDEX RANGE SCAN LSM ON Products.category", lsm_plan)
                self.assertEqual(
                    {r["name"] for r in db.execute("SELECT name FROM Products WHERE category >= 'Gear'")},
                    {"Cable", "Mouse", "Keyboard", "Mystery Box"},
                )

                scan_plan = db.explain("SELECT name FROM Products WHERE price > 50 AND in_stock = TRUE")
                self.assertIn("TABLE SCAN Products FILTER price > 50 AND in_stock = True", scan_plan)
                self.assertIn("PROJECT (name)", scan_plan)

    def test_empty_table_and_runtime_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                db.create_table(
                    "Products",
                    [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", True)],
                )
                self.assertEqual(db.execute("SELECT name FROM Products WHERE price > 10"), [])

                with self.assertRaises(TableNotFoundError):
                    db.execute("SELECT * FROM Missing")
                with self.assertRaises(ColumnNotFoundError):
                    db.execute("SELECT bogus FROM Products")
                with self.assertRaises(ColumnNotFoundError):
                    db.execute("SELECT name FROM Products WHERE bogus = 1")

                db.insert("Products", {"product_id": 1, "name": "Book", "price": 12.5})
                with self.assertRaises(ValidationError):
                    db.execute("SELECT * FROM Products WHERE price > 'text'")
                with self.assertRaises(ValidationError):
                    db.execute("SELECT * FROM Products WHERE product_id > TRUE")


if __name__ == "__main__":
    unittest.main()
