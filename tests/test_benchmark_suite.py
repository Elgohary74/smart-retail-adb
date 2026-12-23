"""Smoke tests for the unified reproducible benchmark suite runner (Issue #22)."""
from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.run_suite import SUITES, run_suite


class TestBenchmarkSuite(unittest.TestCase):
    def test_registry_covers_all_11_suites_and_rejects_unknown_name(self) -> None:
        names = [spec.name for spec in SUITES]
        self.assertEqual(
            names,
            [
                "storage",
                "indexes",
                "vectorized",
                "joins",
                "optimizer",
                "tpch",
                "txn",
                "distributed",
                "vector",
                "distributed_vector",
                "ann",
            ],
        )
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                run_suite(only=["does_not_exist"], output_dir=tmp)

    def test_quick_subset_writes_manifest_and_verified_csvs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "results"
            manifest = run_suite(
                only=["storage", "vector", "distributed_vector"],
                quick=True,
                repeats=2,
                seed=42,
                output_dir=out_dir,
            )
            manifest_path = out_dir / "m6_suite_manifest.json"
            self.assertTrue(manifest_path.exists())
            saved = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["config"]["seed"], 42)
            self.assertEqual(saved["config"]["repeats"], 2)
            self.assertTrue(saved["config"]["quick"])
            for key in ("os", "python_version", "cpu_cores"):
                self.assertIn(key, saved["environment"])

            self.assertEqual(len(manifest["suites"]), 3)
            for suite in manifest["suites"]:
                self.assertEqual(suite["status"], "ok", suite)
                csv_path = Path(suite["output_csv"])
                self.assertTrue(csv_path.exists())
                with csv_path.open(encoding="utf-8") as f:
                    rows = list(csv.DictReader(f))
                self.assertGreater(len(rows), 0)
                if "correctness_ok" in rows[0]:
                    self.assertTrue(all(r["correctness_ok"] == "True" for r in rows))


if __name__ == "__main__":
    unittest.main()
