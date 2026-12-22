import tempfile
import unittest
from collections import Counter
from pathlib import Path

from smartdb import (
    ColumnNotFoundError,
    ColumnStats,
    ExecutionReport,
    OptimizationResult,
    SmartRetailDB,
    TableNotFoundError,
    TableStats,
    ValidationError,
    estimate_selectivity,
    parse_select,
)


def _freeze(rows: list[dict]) -> Counter:
    return Counter(tuple(sorted(r.items())) for r in rows)


class SelectivityUnitTests(unittest.TestCase):
    def test_selectivity_for_all_operators_and_empty_table(self):
        empty = TableStats(table="T", row_count=0, page_count=0, layout="row", columns={})
        self.assertEqual(estimate_selectivity(parse_select("SELECT * FROM T WHERE a = 1").where, empty), 0.0)

        stats = TableStats(
            table="Products",
            row_count=100,
            page_count=4,
            layout="row",
            columns={
                "id": ColumnStats("id", distinct_count=100, null_count=0, min_value=1, max_value=100),
                "price": ColumnStats("price", distinct_count=50, null_count=20, min_value=0.0, max_value=100.0),
                "flag": ColumnStats("flag", distinct_count=2, null_count=0, min_value="A", max_value="B"),
            },
        )
        self.assertAlmostEqual(estimate_selectivity(None, stats), 1.0)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE id = 5").where, stats), 0.01)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE id != 5").where, stats), 0.99)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE price IS NULL").where, stats), 0.2)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE price IS NOT NULL").where, stats), 0.8)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE price < 25").where, stats), 0.2)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE price >= 75").where, stats), 0.2)
        self.assertAlmostEqual(estimate_selectivity(parse_select("SELECT * FROM Products WHERE flag = 'A'").where, stats), 0.5)
        self.assertAlmostEqual(
            estimate_selectivity(parse_select("SELECT * FROM Products WHERE id = 5 AND flag = 'A'").where, stats),
            0.005,
        )
        self.assertAlmostEqual(
            estimate_selectivity(parse_select("SELECT * FROM Products WHERE id = 5 OR flag = 'A'").where, stats),
            0.01 + 0.5 - 0.005,
        )
        self.assertAlmostEqual(
            estimate_selectivity(parse_select("SELECT * FROM Products WHERE NOT (flag = 'A')").where, stats),
            0.5,
        )


class CostBasedOptimizerTests(unittest.TestCase):
    def _seed_products(self, root: Path, layout: str = "row") -> SmartRetailDB:
        db = SmartRetailDB(root)
        db.create_table(
            "Products",
            [
                ("product_id", "INT", False),
                ("flag", "STR", False),
                ("price", "FLOAT", False),
                ("note", "STR", True),
            ],
            layout=layout,
        )
        for i in range(500):
            db.insert(
                "Products",
                {
                    "product_id": i,
                    "flag": "A" if i < 250 else "B",
                    "price": float(i + 1),
                    "note": None if i % 10 == 0 else f"n-{i}",
                },
            )
        db.create_index("Products", "product_id", "BPLUS")
        db.create_index("Products", "flag", "BPLUS")
        db.create_index("Products", "price", "BPLUS")
        db.analyze("Products")
        return db

    def test_collect_stats_on_row_and_column_layouts(self):
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                with self._seed_products(Path(tmp) / "db", layout=layout) as db:
                    stats = db.analyze()["Products"]
                    self.assertEqual(stats.row_count, 500)
                    self.assertGreater(stats.page_count, 0)
                    self.assertEqual(stats.layout, layout)
                    self.assertEqual(stats.columns["product_id"].distinct_count, 500)
                    self.assertTrue(stats.columns["product_id"].indexed)
                    self.assertEqual(stats.columns["product_id"].index_kind, "BPLUS")
                    self.assertEqual(stats.columns["note"].null_count, 50)
                    self.assertEqual(stats.columns["price"].min_value, 1.0)
                    self.assertEqual(stats.columns["price"].max_value, 500.0)

    def test_single_table_plan_selection_follows_selectivity(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_products(Path(tmp) / "db") as db:
                # High selectivity equality -> index_lookup
                opt_eq = db.optimize("SELECT product_id, price FROM Products WHERE product_id = 42")
                self.assertIsInstance(opt_eq, OptimizationResult)
                self.assertEqual(opt_eq.selected.plan_type, "index_lookup")
                self.assertGreater(len(opt_eq.candidates), 2)

                # Low selectivity equality on indexed low-NDV column -> vectorized_scan beats index_lookup
                opt_skew = db.optimize("SELECT product_id FROM Products WHERE flag = 'A'")
                self.assertEqual(opt_skew.selected.plan_type, "vectorized_scan")

                # Narrow range -> index_range_scan; wide range -> vectorized_scan
                opt_narrow = db.optimize("SELECT product_id FROM Products WHERE price < 10")
                self.assertEqual(opt_narrow.selected.plan_type, "index_range_scan")
                opt_wide = db.optimize("SELECT product_id FROM Products WHERE price > 0")
                self.assertEqual(opt_wide.selected.plan_type, "vectorized_scan")

                # Execute report honors force_plan and matches db.execute()
                sql = "SELECT product_id, price FROM Products WHERE product_id = 42"
                expected = db.execute(sql)
                for plan_type in ("index_lookup", "table_scan", "vectorized_scan"):
                    report = db.execute_optimized(sql, force_plan=plan_type)
                    self.assertIsInstance(report, ExecutionReport)
                    self.assertEqual(report.optimization.selected.plan_type, plan_type)
                    self.assertEqual(report.actual_rows, len(expected))
                    self.assertEqual(report.result.rows, expected)
                    self.assertGreaterEqual(report.actual_elapsed_seconds, 0.0)
                    self.assertGreaterEqual(report.buffer_reads_delta, 0)
                    self.assertGreaterEqual(report.buffer_hits_delta, 0)

    def test_join_plan_selection_under_different_distributions(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                db.create_table("SmallOrders", [("order_id", "INT", False), ("customer_id", "INT", False)])
                db.create_table("BigOrders", [("order_id", "INT", False), ("customer_id", "INT", False)])
                db.create_table("Customers", [("customer_id", "INT", False), ("name", "STR", False)])

                for cid in range(500):
                    db.insert("Customers", {"customer_id": cid, "name": f"C-{cid}"})
                for oid in range(10):
                    db.insert("SmallOrders", {"order_id": oid, "customer_id": oid * 10})
                for oid in range(500):
                    db.insert("BigOrders", {"order_id": oid, "customer_id": oid % 500})
                db.create_index("Customers", "customer_id", "BPLUS")
                db.analyze()

                small_sql = "SELECT SmallOrders.order_id, Customers.name FROM SmallOrders JOIN Customers ON SmallOrders.customer_id = Customers.customer_id"
                opt_small = db.optimize(small_sql)
                self.assertEqual(opt_small.selected.plan_type, "index_nested_loop")

                big_sql = "SELECT BigOrders.order_id, Customers.name FROM BigOrders JOIN Customers ON BigOrders.customer_id = Customers.customer_id"
                opt_big = db.optimize(big_sql)
                self.assertEqual(opt_big.selected.plan_type, "hash")

                # Verify all join plans return equivalent results
                expected = _freeze(db.execute(small_sql))
                for plan in ("nested_loop", "hash", "index_nested_loop"):
                    rep = db.execute_optimized(small_sql, force_plan=plan)
                    self.assertEqual(_freeze(rep.result.rows), expected)

    def test_rejects_invalid_queries_and_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_products(Path(tmp) / "db") as db:
                with self.assertRaises(TableNotFoundError):
                    db.optimize("SELECT * FROM Missing")
                with self.assertRaises(ColumnNotFoundError):
                    db.optimize("SELECT nope FROM Products")
                with self.assertRaises(ValidationError):
                    db.optimize("SELECT * FROM Products WHERE 1 = 1")
                with self.assertRaises(ValidationError):
                    db.execute_optimized(
                        "SELECT product_id FROM Products WHERE note = 'x'",
                        force_plan="index_lookup",  # note has no index
                    )
                with self.assertRaises(ValidationError):
                    db.execute_optimized(
                        "SELECT product_id FROM Products",
                        force_plan="magic_scan",
                    )


if __name__ == "__main__":
    unittest.main()
