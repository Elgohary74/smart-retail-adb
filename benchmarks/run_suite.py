"""Unified reproducible benchmark suite runner for Smart Retail DB (Issue #22)."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.metrics import collect_environment_info


@dataclass(frozen=True)
class SuiteSpec:
    name: str
    category: str
    script: str
    csv_name: str
    output_flag: str
    chart_name: str | None = None
    quick_args: tuple[str, ...] = ()
    description: str = ""


SUITES: tuple[SuiteSpec, ...] = (
    SuiteSpec(
        name="storage",
        category="M1 Storage",
        script="benchmarks/benchmark_storage.py",
        csv_name="m1_storage.csv",
        output_flag="--out",
        quick_args=("--pages", "32", "--accesses", "500", "--records", "200", "--insert-records", "100"),
        description="FIFO vs LRU buffer pool, row vs column projection, lookup vs scan, backends",
    ),
    SuiteSpec(
        name="indexes",
        category="M2 Indexing",
        script="benchmarks/benchmark_indexes.py",
        csv_name="m2_indexes.csv",
        output_flag="--out",
        quick_args=("--records", "500", "--queries", "200", "--range-queries", "20", "--engine-records", "200", "--engine-queries", "50"),
        description="B+ Tree vs LSM Tree build/point/range/mix and indexed vs full-scan lookups",
    ),
    SuiteSpec(
        name="vectorized",
        category="M3 Query Execution",
        script="benchmarks/benchmark_vectorized.py",
        csv_name="m3_vectorized.csv",
        output_flag="--output",
        quick_args=("--records", "500", "--batch-sizes", "64,256"),
        description="Row-by-row vs vectorized RecordBatch SELECT across row/column layouts",
    ),
    SuiteSpec(
        name="joins",
        category="M3 Join Algorithms",
        script="benchmarks/benchmark_joins.py",
        csv_name="m3_joins.csv",
        output_flag="--output",
        quick_args=(),
        description="nested_loop vs hash vs vectorized_hash vs index_nested_loop INNER JOIN",
    ),
    SuiteSpec(
        name="optimizer",
        category="M3 Cost-Based Optimizer",
        script="benchmarks/benchmark_optimizer.py",
        csv_name="m3_optimizer.csv",
        output_flag="--output",
        quick_args=(),
        description="Optimizer estimated cost/cardinality vs measured runtime and buffer I/O",
    ),
    SuiteSpec(
        name="tpch",
        category="M3 TPC-H Subset",
        script="benchmarks/benchmark_tpch.py",
        csv_name="m3_tpch.csv",
        output_flag="--output",
        quick_args=("--customers", "50", "--orders", "100", "--parts", "50", "--lineitems-per-order", "2"),
        description="5 adapted TPC-H query cores across valid physical plans vs reference",
    ),
    SuiteSpec(
        name="txn",
        category="M4 Transactions & Recovery",
        script="benchmarks/benchmark_txn.py",
        csv_name="m4_txn.csv",
        output_flag="--out",
        chart_name="m4_txn_recovery.svg",
        quick_args=("--orders", "20", "--wal-txns", "25"),
        description="Concurrent orders throughput, WAL sync overhead, ARIES recovery time",
    ),
    SuiteSpec(
        name="distributed",
        category="M5 Distributed",
        script="benchmarks/benchmark_distributed.py",
        csv_name="m5_distributed.csv",
        output_flag="--output",
        chart_name="m5_distributed_latency.svg",
        quick_args=("--shard-ops", "15", "--raft-writes", "10", "--txn-count", "5"),
        description="Sharding scaling, Raft 3 vs 5 replication, failover, 2PC vs local & recovery",
    ),
    SuiteSpec(
        name="vector",
        category="M5 Exact Vector Search",
        script="benchmarks/benchmark_vector.py",
        csv_name="m5_vector.csv",
        output_flag="--output",
        chart_name="m5_vector_latency.svg",
        quick_args=("--sizes", "50,150", "--ks", "1,5,10"),
        description="Exact top-k cosine/euclidean latency and correctness vs full_scan_reference",
    ),
    SuiteSpec(
        name="distributed_vector",
        category="M5 Distributed Vector",
        script="benchmarks/benchmark_distributed_vector.py",
        csv_name="m5_distributed_vector.csv",
        output_flag="--output",
        chart_name="m5_distributed_vector.svg",
        quick_args=("--dataset-size", "100", "--nodes", "1,2", "--k", "5"),
        description="Distributed exact top-k latency/QPS across shard counts vs reference",
    ),
    SuiteSpec(
        name="ann",
        category="M7 Bonus ANN Vector",
        script="benchmarks/benchmark_ann.py",
        csv_name="m7_ann.csv",
        output_flag="--output",
        chart_name="m7_ann_recall_latency.svg",
        quick_args=("--sizes", "100,250", "--n-lists", "8", "--n-probes", "1,4,8", "--k", "5"),
        description="HashTextEmbedder + IVF-Flat ANN vs exact top-k Recall@k, latency, memory & hybrid filter",
    ),
)

SUITE_MAP: dict[str, SuiteSpec] = {spec.name: spec for spec in SUITES}


def _git_commit() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=REPO_ROOT,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        return out.strip() or "unknown"
    except Exception:
        return "unknown"


def _resolve_suites(only: Sequence[str] | None) -> list[SuiteSpec]:
    if not only:
        return list(SUITES)
    selected: list[SuiteSpec] = []
    for raw_name in only:
        name = raw_name.strip()
        if not name:
            continue
        if name not in SUITE_MAP:
            valid = ", ".join(SUITE_MAP)
            raise ValueError(f"Unknown benchmark suite {name!r}; expected one of: {valid}")
        if SUITE_MAP[name] not in selected:
            selected.append(SUITE_MAP[name])
    if not selected:
        raise ValueError("No benchmark suites selected")
    return selected


def run_suite(
    *,
    only: Sequence[str] | None = None,
    repeats: int | None = None,
    seed: int = 42,
    quick: bool = False,
    output_dir: str | Path = "benchmarks/results",
) -> dict[str, Any]:
    """Run selected benchmark suites and write m6_suite_manifest.json."""
    selected = _resolve_suites(only)
    actual_repeats = repeats if repeats is not None else (2 if quick else 5)
    if actual_repeats < 1:
        raise ValueError(f"repeats must be positive, got {actual_repeats}")

    out_dir = Path(output_dir)
    charts_dir = out_dir / "charts"
    out_dir.mkdir(parents=True, exist_ok=True)
    charts_dir.mkdir(parents=True, exist_ok=True)

    env = dict(os.environ)
    src_path = str(REPO_ROOT / "src")
    env["PYTHONPATH"] = f"{src_path}{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else src_path

    results: list[dict[str, Any]] = []
    for spec in selected:
        csv_path = out_dir / spec.csv_name
        cmd = [
            sys.executable,
            str(REPO_ROOT / spec.script),
            "--seed",
            str(seed),
            "--repeats",
            str(actual_repeats),
            spec.output_flag,
            str(csv_path),
        ]
        if spec.chart_name is not None:
            cmd.extend(["--chart", str(charts_dir / spec.chart_name)])
        if quick and spec.quick_args:
            cmd.extend(spec.quick_args)

        t0 = time.perf_counter()
        proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True)
        elapsed = round(time.perf_counter() - t0, 4)

        csv_ok = csv_path.exists() and len(csv_path.read_text(encoding="utf-8").splitlines()) > 1
        status = "ok" if proc.returncode == 0 and csv_ok else "failed"
        entry: dict[str, Any] = {
            "name": spec.name,
            "category": spec.category,
            "command": cmd,
            "output_csv": str(csv_path),
            "elapsed_seconds": elapsed,
            "status": status,
        }
        if status != "ok":
            entry["returncode"] = proc.returncode
            entry["stderr"] = (proc.stderr or proc.stdout).strip()[-1000:]
        results.append(entry)

    manifest: dict[str, Any] = {
        "environment": collect_environment_info(),
        "git_commit": _git_commit(),
        "config": {
            "seed": seed,
            "repeats": actual_repeats,
            "quick": quick,
            "output_dir": str(out_dir),
            "selected_suites": [s.name for s in selected],
        },
        "suites": results,
    }
    manifest_path = out_dir / "m6_suite_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def _print_list() -> None:
    print("Available benchmark suites:")
    for spec in SUITES:
        print(f"  {spec.name:<20} {spec.category:<26} {spec.description}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the unified Smart Retail DB benchmark suite.")
    parser.add_argument("--only", default=None, help="Comma-separated subset of suite names to run")
    parser.add_argument("--repeats", type=int, default=None, help="Measured repeats per suite (default: 5, or 2 with --quick)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed passed to every suite")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmarks/results"), help="Directory for CSVs, charts, and manifest")
    parser.add_argument("--quick", action="store_true", help="Use smaller datasets for fast smoke verification")
    parser.add_argument("--list", action="store_true", help="List available benchmark suites and exit")
    args = parser.parse_args()

    if args.list:
        _print_list()
        return

    only = [part.strip() for part in args.only.split(",")] if args.only else None
    manifest = run_suite(
        only=only,
        repeats=args.repeats,
        seed=args.seed,
        quick=args.quick,
        output_dir=args.output_dir,
    )
    failed = [s for s in manifest["suites"] if s["status"] != "ok"]
    for s in manifest["suites"]:
        print(f"[{s['status'].upper()}] {s['name']:<20} {s['elapsed_seconds']:>6.2f}s -> {s['output_csv']}")
        if s["status"] != "ok" and s.get("stderr"):
            print(f"       {s['stderr']}")
    print(f"Manifest written to {Path(manifest['config']['output_dir']) / 'm6_suite_manifest.json'}")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
