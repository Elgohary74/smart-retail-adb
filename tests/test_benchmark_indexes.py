"""Smoke test: the M2 benchmark runs end to end on a tiny dataset."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class BenchmarkIndexesSmokeTest(unittest.TestCase):
    def test_runs_and_writes_csv(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "m2.csv"
            result = subprocess.run(
                [sys.executable, str(ROOT / "benchmarks" / "benchmark_indexes.py"),
                 "--records", "300", "--queries", "50", "--range-queries", "5",
                 "--range-width", "10", "--engine-records", "100",
                 "--engine-queries", "10", "--repeats", "2", "--out", str(out)],
                capture_output=True, text=True, env={"PYTHONPATH": str(ROOT / "src"),
                                                     "SYSTEMROOT": __import__("os").environ.get("SYSTEMROOT", "")},
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            text = out.read_text(encoding="utf-8")
            for scenario in ("build", "point", "range", "read_heavy", "write_heavy", "engine_read", "engine_write"):
                self.assertIn(scenario, text)
            self.assertNotIn("False", text)


if __name__ == "__main__":
    unittest.main()
