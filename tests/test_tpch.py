import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from smartdb import SmartRetailDB
from workloads.generate_tpch_subset import TPCH_QUERIES, generate_tpch_subset, reference_result


def _freeze(rows: list[dict]) -> Counter:
    return Counter(tuple(sorted(r.items())) for r in rows)


class TPCHSubsetTests(unittest.TestCase):
    def test_deterministic_generation(self):
        with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
            raw1 = generate_tpch_subset(
                Path(tmp1) / "db", customers=20, orders=40, parts=20, lineitems_per_order=2, seed=7
            )
            raw2 = generate_tpch_subset(
                Path(tmp2) / "db", customers=20, orders=40, parts=20, lineitems_per_order=2, seed=7
            )
            self.assertEqual(raw1, raw2)

    def test_all_tpch_queries_match_reference_across_all_plans_and_layouts(self):
        for layout in ("row", "column"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                db_dir = Path(tmp) / "tpch"
                raw = generate_tpch_subset(
                    db_dir,
                    customers=30,
                    orders=60,
                    parts=30,
                    lineitems_per_order=2,
                    seed=42,
                    layout=layout,
                    create_indexes=True,
                )
                with SmartRetailDB(db_dir, buffer_frames=64) as db:
                    db.analyze()
                    for qname, sql, _ in TPCH_QUERIES:
                        expected = _freeze(reference_result(qname, raw))
                        opt = db.optimize(sql)
                        self.assertGreaterEqual(len(opt.candidates), 2)
                        for cand in opt.candidates:
                            rep = db.execute_optimized(sql, force_plan=cand.plan_type)
                            self.assertEqual(
                                _freeze(rep.result.rows),
                                expected,
                                f"Mismatch for {layout}/{qname}/{cand.plan_type}",
                            )
                        plan = db.explain_plan(sql)
                        self.assertTrue(plan.to_tree())
                        self.assertTrue(plan.to_json())


if __name__ == "__main__":
    unittest.main()
