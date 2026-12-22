import json
import tempfile
import unittest
from pathlib import Path

from smartdb import (
    PlanNode,
    QueryPlan,
    SmartRetailDB,
    ValidationError,
    build_query_plan,
)


class ExplainVisualizationTests(unittest.TestCase):
    def _seed_db(self, root: Path) -> SmartRetailDB:
        db = SmartRetailDB(root)
        db.create_table(
            "Products",
            [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", False)],
            layout="column",
        )
        db.create_table(
            "Customers",
            [("customer_id", "INT", False), ("name", "STR", False)],
            layout="row",
        )
        db.create_table(
            "Orders",
            [("order_id", "INT", False), ("customer_id", "INT", False), ("total", "FLOAT", False)],
            layout="row",
        )
        for i in range(200):
            db.insert("Products", {"product_id": i, "name": f"P-{i}", "price": float(i + 1)})
            db.insert("Customers", {"customer_id": i, "name": f"C-{i}"})
        for i in range(150):
            db.insert("Orders", {"order_id": i, "customer_id": i % 200, "total": float(10 + i)})
        db.create_index("Products", "product_id", "BPLUS")
        db.create_index("Products", "price", "BPLUS")
        db.create_index("Customers", "customer_id", "BPLUS")
        db.analyze()
        return db

    def test_single_table_select_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                # Index lookup + projection
                p_idx = db.explain_plan("SELECT product_id, name FROM Products WHERE product_id = 42")
                self.assertIsInstance(p_idx, QueryPlan)
                self.assertIsInstance(p_idx.root, PlanNode)
                self.assertEqual(p_idx.root.operator, "Projection")
                self.assertEqual(p_idx.root.children[0].operator, "IndexLookup")
                tree = p_idx.to_tree()
                self.assertIn("Projection", tree)
                self.assertIn("IndexLookup", tree)
                self.assertIn("est_rows=", tree)
                self.assertIn("est_cost=", tree)

                # Index range scan + projection
                p_rng = db.explain_plan("SELECT name FROM Products WHERE price < 10")
                self.assertEqual(p_rng.root.children[0].operator, "IndexRangeScan")

                # Vectorized scan with Filter + Projection on wide range
                p_vec = db.explain_plan("SELECT name FROM Products WHERE price > 0")
                self.assertEqual(p_vec.root.operator, "Projection")
                self.assertEqual(p_vec.root.children[0].operator, "Filter")
                self.assertEqual(p_vec.root.children[0].children[0].operator, "VectorizedScan")

                # Forced TableScan
                p_scan = db.explain_plan("SELECT name FROM Products WHERE product_id = 42", force_plan="table_scan")
                self.assertEqual(p_scan.root.children[0].operator, "Filter")
                self.assertEqual(p_scan.root.children[0].children[0].operator, "TableScan")

    def test_join_plans_and_algorithms(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                sql = (
                    "SELECT Orders.order_id, Customers.name "
                    "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id "
                    "WHERE total >= 100"
                )
                for force, expected_op in (
                    ("hash", "HashJoin"),
                    ("nested_loop", "NestedLoopJoin"),
                    ("index_nested_loop", "IndexNestedLoopJoin"),
                ):
                    with self.subTest(force=force):
                        plan = build_query_plan(db, sql, force_plan=force)
                        self.assertEqual(plan.root.operator, "Projection")
                        self.assertEqual(plan.root.children[0].operator, "Filter")
                        join_node = plan.root.children[0].children[0]
                        self.assertEqual(join_node.operator, expected_op)
                        self.assertEqual(join_node.details["algorithm"], force)
                        self.assertEqual(len(join_node.children), 2)
                        tree = plan.to_tree()
                        self.assertIn("├── ", tree)
                        self.assertIn("└── ", tree)
                        self.assertIn(expected_op, tree)

    def test_reproducibility_formats_and_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                sql = "SELECT Orders.order_id, Customers.name FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id"
                p1 = db.explain_plan(sql)
                p2 = db.explain_plan(sql)
                self.assertEqual(p1.to_tree(), p2.to_tree())
                self.assertEqual(p1.to_json(), p2.to_json())

                parsed = json.loads(p1.to_json())
                self.assertEqual(parsed["selected_plan_type"], p1.selected_plan_type)
                self.assertTrue(any(alt["selected"] for alt in parsed["alternatives"]))

                # db.explain format modes
                self.assertIn("JOIN", db.explain(sql, format="summary"))
                self.assertEqual(db.explain(sql, format="tree"), p1.to_tree())
                self.assertEqual(db.explain(sql, format="json"), p1.to_json())
                with self.assertRaises(ValidationError):
                    db.explain(sql, format="xml")

                # Export to disk
                json_path = p1.export(Path(tmp) / "out" / "plan.json", fmt="json")
                tree_path = p1.export(Path(tmp) / "out" / "plan.txt", fmt="tree")
                self.assertEqual(json.loads(json_path.read_text(encoding="utf-8")), parsed)
                self.assertEqual(tree_path.read_text(encoding="utf-8").strip(), p1.to_tree())
                with self.assertRaises(ValidationError):
                    p1.export(Path(tmp) / "out" / "plan.yaml", fmt="yaml")

    def test_explain_rejects_data_modifying_statements(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_db(Path(tmp) / "db") as db:
                before = len(db.execute("SELECT * FROM Customers"))
                for stmt in (
                    "INSERT INTO Customers VALUES (999, 'Mallory')",
                    "UPDATE Customers SET name = 'X'",
                    "DELETE FROM Customers WHERE customer_id = 1",
                    "DROP TABLE Customers",
                    "CREATE TABLE Evil (id INT)",
                ):
                    with self.subTest(stmt=stmt), self.assertRaises(ValidationError):
                        db.explain(stmt, format="tree")
                    with self.subTest(stmt=stmt), self.assertRaises(ValidationError):
                        db.explain_plan(stmt)
                self.assertEqual(len(db.execute("SELECT * FROM Customers")), before)


if __name__ == "__main__":
    unittest.main()
