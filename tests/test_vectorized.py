import tempfile
import unittest
from pathlib import Path

from smartdb import (
    ColumnNotFoundError,
    RecordBatch,
    SmartRetailDB,
    ValidationError,
    evaluate_batch_expr,
    filter_batch,
    parse_select,
)


class RecordBatchUnitTests(unittest.TestCase):
    def test_record_batch_operations_and_validation(self):
        empty = RecordBatch.from_column_dict({})
        self.assertTrue(empty.is_empty())
        self.assertEqual(empty.column_names, ())
        self.assertEqual(empty.to_rows(), [])

        batch = RecordBatch.from_column_dict(
            {"id": [1, 2, 3], "name": ["a", "b", "c"], "price": [10.0, None, 30.0]}
        )
        self.assertFalse(batch.is_empty())
        self.assertEqual(batch.size, 3)
        self.assertEqual(batch.column_names, ("id", "name", "price"))

        projected = batch.project(["name", "id"])
        self.assertEqual(projected.column_names, ("name", "id"))
        self.assertEqual(projected.to_rows(), [{"name": "a", "id": 1}, {"name": "b", "id": 2}, {"name": "c", "id": 3}])

        selected = batch.select([True, None, False])
        self.assertEqual(selected.size, 1)
        self.assertEqual(selected.to_rows(), [{"id": 1, "name": "a", "price": 10.0}])

        dropped_all = batch.select([False, None, False])
        self.assertTrue(dropped_all.is_empty())
        self.assertEqual(dropped_all.to_rows(), [])

        with self.assertRaises(ValidationError):
            RecordBatch(columns={"a": [1, 2], "b": [1]}, size=2)
        with self.assertRaises(ValidationError):
            RecordBatch(columns={"a": []}, size=-1)
        with self.assertRaises(ValidationError):
            batch.select([True])
        with self.assertRaises(ColumnNotFoundError):
            batch.project(["missing"])
        with self.assertRaises(ColumnNotFoundError):
            batch.to_rows(["missing"])

    def test_filter_batch_preserves_three_valued_null_logic(self):
        batch = RecordBatch.from_column_dict(
            {"id": [1, 2, 3], "price": [10.0, None, 50.0], "active": [True, False, True]}
        )
        q = parse_select("SELECT id FROM T WHERE NOT (price > 20)")
        self.assertEqual(evaluate_batch_expr(q.where, batch), [True, None, False])
        filtered = filter_batch(batch, q.where)
        self.assertEqual(filtered.to_rows(["id"]), [{"id": 1}])

        q_is_null = parse_select("SELECT id FROM T WHERE price IS NULL")
        self.assertEqual(filter_batch(batch, q_is_null.where).to_rows(["id"]), [{"id": 2}])


class VectorizedExecutionTests(unittest.TestCase):
    def _build_db(self, root: Path, layout: str, row_count: int) -> SmartRetailDB:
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
        categories = ("Gear", "Display", "Audio", "Home")
        for i in range(row_count):
            price = None if i % 7 == 0 else round(5.0 + (i % 50) * 4.5, 2)
            db.insert(
                "Products",
                {
                    "product_id": i,
                    "name": f"Product-{i}",
                    "category": categories[i % len(categories)],
                    "price": price,
                    "in_stock": (i % 3 != 0),
                },
            )
        return db

    def test_equivalence_across_sizes_batch_sizes_and_layouts(self):
        queries = [
            ("SELECT * FROM Products", None),
            ("SELECT name, price FROM Products WHERE price >= 50 AND price < 120", None),
            ("SELECT product_id, name FROM Products WHERE category != 'Gear' AND in_stock = TRUE", None),
            ("SELECT product_id FROM Products WHERE price IS NULL", None),
            (
                "SELECT product_id, category, price FROM Products "
                "WHERE (category = 'Gear' AND NOT (in_stock = FALSE)) OR (price IS NOT NULL AND price <= 10)",
                None,
            ),
            ("SELECT name, price FROM Products WHERE category = ? AND price >= ?", ["Audio", 80.0]),
            ("SELECT name FROM Products WHERE category = :cat OR price IS NULL", {"cat": "Display"}),
            ("SELECT name FROM Products WHERE price > 99999", None),
        ]

        for layout in ("row", "column"):
            for row_count in (0, 1, 600):
                with self.subTest(layout=layout, row_count=row_count), tempfile.TemporaryDirectory() as tmp:
                    with self._build_db(Path(tmp) / "db", layout=layout, row_count=row_count) as db:
                        for batch_size in (1, 7, 64, 256, 1000):
                            for sql, params in queries:
                                expected = db.execute(sql, params=params, vectorized=False)
                                actual = db.execute(
                                    sql, params=params, vectorized=True, batch_size=batch_size
                                )
                                self.assertEqual(actual, expected)

    def test_explain_execute_result_and_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._build_db(Path(tmp) / "db", layout="column", row_count=20) as db:
                sql = "SELECT name, price FROM Products WHERE price >= 20 AND in_stock = TRUE"
                plan = db.explain(sql, vectorized=True, batch_size=8)
                self.assertIn("VECTORIZED SCAN Products", plan)
                self.assertIn("batch_size=8", plan)
                self.assertIn("PROJECT (name, price)", plan)

                plain_plan = db.explain("SELECT name FROM Products", vectorized=True, batch_size=16)
                self.assertIn("VECTORIZED SCAN Products (layout=column, batch_size=16)", plain_plan)

                res = db.execute_result(sql, vectorized=True, batch_size=8)
                self.assertEqual(res.plan, plan)
                self.assertEqual(res.rows, db.execute(sql, vectorized=False))

                with self.assertRaises(ValidationError):
                    db.execute(sql, vectorized=True, batch_size=0)
                with self.assertRaises(ValidationError):
                    db.execute(sql, vectorized=True, batch_size=True)
                with self.assertRaises(ValidationError):
                    db.explain(sql, vectorized=True, batch_size=-4)
                with self.assertRaises(ValidationError):
                    db.execute("SELECT * FROM Products WHERE price > 'bad'", vectorized=True)
                with self.assertRaises(ValidationError):
                    db.execute("SELECT * FROM Products WHERE product_id > TRUE", vectorized=True)


if __name__ == "__main__":
    unittest.main()
