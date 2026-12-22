import tempfile
import unittest
from collections import Counter
from pathlib import Path

from smartdb import (
    ColumnNotFoundError,
    SmartRetailDB,
    TableNotFoundError,
    ValidationError,
    hash_join,
    nested_loop_join,
    parse_select,
)


def _freeze_rows(rows: list[dict]) -> Counter:
    return Counter(tuple(sorted(row.items())) for row in rows)


class JoinAlgorithmUnitTests(unittest.TestCase):
    def test_direct_nested_loop_and_hash_join_with_duplicates_and_nulls(self):
        left = [
            {"id": 1, "k": 10},
            {"id": 2, "k": 10},
            {"id": 3, "k": None},
            {"id": 4, "k": True},
            {"id": 5, "k": 99},
        ]
        right = [
            {"rk": 10, "tag": "a"},
            {"rk": 10, "tag": "b"},
            {"rk": None, "tag": "null"},
            {"rk": 1, "tag": "one"},
            {"rk": 88, "tag": "none"},
        ]
        nl = nested_loop_join(left, right, "k", "rk")
        hj = hash_join(left, right, "k", "rk")
        self.assertEqual(len(nl), 4)  # 2x2 duplicates for k=10; NULL and True!=1 excluded
        self.assertEqual(nl, hj)
        self.assertEqual(hash_join([], right, "k", "rk"), [])
        self.assertEqual(hash_join(left, [], "k", "rk"), [])


class JoinExecutionTests(unittest.TestCase):
    def _seed_retail(self, root: Path, layout: str = "row", index_kind: str | None = None) -> SmartRetailDB:
        db = SmartRetailDB(root)
        db.create_table(
            "Customers",
            [
                ("customer_id", "INT", True),
                ("name", "STR", False),
                ("region", "STR", False),
            ],
            layout=layout,
        )
        db.create_table(
            "Orders",
            [
                ("order_id", "INT", False),
                ("customer_id", "INT", True),
                ("total", "FLOAT", False),
            ],
            layout=layout,
        )
        customers = [
            {"customer_id": 1, "name": "Alice", "region": "North"},
            {"customer_id": 2, "name": "Bob", "region": "South"},
            {"customer_id": 2, "name": "Bob-Dup", "region": "South"},  # duplicate key
            {"customer_id": 3, "name": "Carol", "region": "West"},  # unmatched
        ]
        if index_kind is None:
            # Existing B+/LSM indexes require comparable non-NULL keys; test NULL right keys on unindexed paths.
            customers.append({"customer_id": None, "name": "Ghost", "region": "Nowhere"})
        orders = [
            {"order_id": 101, "customer_id": 1, "total": 50.0},
            {"order_id": 102, "customer_id": 2, "total": 20.0},
            {"order_id": 103, "customer_id": 2, "total": 80.0},
            {"order_id": 104, "customer_id": 9, "total": 15.0},  # unmatched
            {"order_id": 105, "customer_id": None, "total": 10.0},  # NULL key on left
        ]
        for c in customers:
            db.insert("Customers", c)
        for o in orders:
            db.insert("Orders", o)
        if index_kind:
            db.create_index("Customers", "customer_id", index_kind)
        return db

    def test_all_algorithms_equivalent_across_layouts_and_indexes(self):
        sql = (
            "SELECT Orders.order_id, Customers.name, total "
            "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
        )
        for layout in ("row", "column"):
            for index_kind in ("BPLUS", "LSM"):
                with self.subTest(layout=layout, index_kind=index_kind), tempfile.TemporaryDirectory() as tmp:
                    with self._seed_retail(Path(tmp) / "db", layout=layout, index_kind=index_kind) as db:
                        nl = db.execute(sql, join_algorithm="nested_loop")
                        hj = db.execute(sql, join_algorithm="hash")
                        inl = db.execute(sql, join_algorithm="index_nested_loop")
                        auto = db.execute(sql, join_algorithm="auto")

                        # 1 match for customer_id=1, 2x2=4 matches for customer_id=2 => 5 total
                        self.assertEqual(len(nl), 5)
                        self.assertEqual(_freeze_rows(nl), _freeze_rows(hj))
                        self.assertEqual(_freeze_rows(nl), _freeze_rows(inl))
                        self.assertEqual(_freeze_rows(nl), _freeze_rows(auto))

                        self.assertIn("NESTED LOOP JOIN", db.explain(sql, join_algorithm="nested_loop"))
                        self.assertIn("HASH JOIN", db.explain(sql, join_algorithm="hash"))
                        self.assertIn(
                            f"INDEX NESTED LOOP JOIN ({index_kind})",
                            db.explain(sql, join_algorithm="auto"),
                        )

    def test_swapped_on_star_projection_where_and_params(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_retail(Path(tmp) / "db", layout="row", index_kind="BPLUS") as db:
                sql_star = (
                    "SELECT * FROM Orders JOIN Customers "
                    "ON Customers.customer_id = Orders.customer_id "
                    "WHERE total >= ? AND region = ?"
                )
                res = db.execute_result(sql_star, [50.0, "South"], join_algorithm="auto")
                self.assertEqual(len(res), 2)
                self.assertIn("Orders.order_id", res.columns)
                self.assertIn("Customers.name", res.columns)
                self.assertIn("FILTER Orders.total >= 50.0 AND Customers.region = 'South'", res.plan)

                # All algorithms agree with parameterized WHERE filter
                nl = db.execute(sql_star, [50.0, "South"], join_algorithm="nested_loop")
                hj = db.execute(sql_star, [50.0, "South"], join_algorithm="hash")
                self.assertEqual(_freeze_rows(res.rows), _freeze_rows(nl))
                self.assertEqual(_freeze_rows(res.rows), _freeze_rows(hj))

    def test_vectorized_hash_join_equivalence(self):
        sql = (
            "SELECT Orders.order_id, Customers.name, total "
            "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
        )
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                with self._seed_retail(Path(tmp) / "db", layout=layout, index_kind=None) as db:
                    expected = _freeze_rows(db.execute(sql, join_algorithm="hash"))
                    self.assertEqual(len(expected), 5)
                    for bs in (1, 3, 64):
                        actual = db.execute(
                            sql,
                            join_algorithm="hash",
                            vectorized=True,
                            batch_size=bs,
                        )
                        self.assertEqual(_freeze_rows(actual), expected)
                    plan = db.explain(sql, join_algorithm="hash", vectorized=True, batch_size=3)
                    self.assertIn("VECTORIZED HASH JOIN (batch_size=3)", plan)

    def test_empty_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db") as db:
                db.create_table("L", [("k", "INT", False), ("lv", "STR", False)])
                db.create_table("R", [("k", "INT", False), ("rv", "STR", False)])
                db.create_index("R", "k", "BPLUS")
                sql = "SELECT L.lv, R.rv FROM L INNER JOIN R ON L.k = R.k"

                for algo in ("nested_loop", "hash", "index_nested_loop", "auto"):
                    self.assertEqual(db.execute(sql, join_algorithm=algo), [])

                db.insert("L", {"k": 1, "lv": "only-left"})
                for algo in ("nested_loop", "hash", "index_nested_loop", "auto"):
                    self.assertEqual(db.execute(sql, join_algorithm=algo), [])

    def test_validation_and_error_cases(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self._seed_retail(Path(tmp) / "db", layout="row", index_kind=None) as db:
                # NULL keys on both sides never match in nested_loop or hash join
                sql_nulls = (
                    "SELECT Orders.order_id, Customers.name "
                    "FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id"
                )
                nl_nulls = db.execute(sql_nulls, join_algorithm="nested_loop")
                hj_nulls = db.execute(sql_nulls, join_algorithm="hash")
                self.assertEqual(len(nl_nulls), 5)
                self.assertEqual(_freeze_rows(nl_nulls), _freeze_rows(hj_nulls))
                # No index on Customers.customer_id
                with self.assertRaises(ValidationError):
                    db.execute(
                        "SELECT Orders.order_id FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id",
                        join_algorithm="index_nested_loop",
                    )
                # auto falls back to HASH JOIN when no index exists
                self.assertIn(
                    "HASH JOIN",
                    db.explain(
                        "SELECT Orders.order_id FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id",
                        join_algorithm="auto",
                    ),
                )
                # Invalid algorithm
                with self.assertRaises(ValidationError):
                    db.execute(
                        "SELECT Orders.order_id FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id",
                        join_algorithm="sort_merge",
                    )
                # Ambiguous unqualified column
                with self.assertRaises(ValidationError):
                    db.execute(
                        "SELECT customer_id FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id"
                    )
                # Non-equality ON condition
                with self.assertRaises(ValidationError):
                    parse_select("SELECT * FROM Orders JOIN Customers ON Orders.customer_id < Customers.customer_id")
                # Same-table ON condition
                with self.assertRaises(ValidationError):
                    db.execute("SELECT Orders.order_id FROM Orders JOIN Customers ON Orders.order_id = Orders.customer_id")
                # Self-join without aliases
                with self.assertRaises(ValidationError):
                    db.execute("SELECT * FROM Orders JOIN Orders ON Orders.order_id = Orders.order_id")
                # Unknown table / column
                with self.assertRaises(TableNotFoundError):
                    db.execute("SELECT * FROM Orders JOIN Missing ON Orders.customer_id = Missing.id")
                with self.assertRaises(ColumnNotFoundError):
                    db.execute("SELECT Orders.nope FROM Orders JOIN Customers ON Orders.customer_id = Customers.customer_id")


if __name__ == "__main__":
    unittest.main()
