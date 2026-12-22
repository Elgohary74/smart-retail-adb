"""M2 index benchmarks: B+ Tree vs LSM Tree, and indexed lookup vs full scan.

Scenarios (each: 1 warm-up + N measured repeats, correctness asserted):
  build        - insert all keys (build cost) and report index size
  point        - random equality lookups
  range        - random range lookups
  read_heavy   - 90% lookups / 10% inserts, interleaved
  write_heavy  - 10% lookups / 90% inserts, interleaved
  engine_*     - SmartRetailDB equality query with an index vs a full table scan,
                 and insert cost with vs without index maintenance
"""
from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB
from smartdb.indexes.bplus_tree import BPlusTree
from smartdb.indexes.lsm_tree import LSMTree
from smartdb.storage.schema import Column

INDEXES = ("BPLUS", "LSM")


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _dir_size(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _new_index(kind: str, directory: str):
    return BPlusTree() if kind == "BPLUS" else LSMTree(Path(directory) / "lsm")


def _repeat(fn: Callable[[], tuple[float, dict[str, Any]]], repeats: int) -> tuple[list[float], dict[str, Any]]:
    """Run fn once as warm-up, then `repeats` times. fn returns (seconds, extras)."""
    fn()
    samples, extra = [], {}
    for _ in range(repeats):
        seconds, extra = fn()
        samples.append(seconds)
    return samples, extra


def _row(scenario: str, variant: str, ops: int, samples: list[float],
         extra: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    stats = summarize_timings_ms(samples)
    return {
        "scenario": scenario,
        "variant": variant,
        "records": args.records,
        "ops": ops,
        "seed": args.seed,
        "repeats": args.repeats,
        **stats,
        "ops_per_sec": round(ops / (stats["median_ms"] / 1000.0), 1) if stats["median_ms"] else 0,
        "index_size_bytes": extra.get("index_size_bytes", ""),
        "correct": extra.get("correct", True),
    }


def _build(kind: str, keys: list[int]) -> tuple[Any, tempfile.TemporaryDirectory]:
    tmp = tempfile.TemporaryDirectory()
    index = _new_index(kind, tmp.name)
    for key in keys:
        index.insert(key, (key, 0))
    return index, tmp


def bench_index_microbenchmarks(args: argparse.Namespace) -> list[dict[str, Any]]:
    rng = random.Random(args.seed)
    keys = list(range(args.records))
    rng.shuffle(keys)
    queries = [rng.randrange(args.records) for _ in range(args.queries)]
    ranges = []
    for _ in range(args.range_queries):
        low = rng.randrange(args.records - args.range_width)
        ranges.append((low, low + args.range_width - 1))
    rows: list[dict[str, Any]] = []

    for kind in INDEXES:
        def build() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                tracemalloc.start()
                index = _new_index(kind, tmp)
                start = time.perf_counter()
                for key in keys:
                    index.insert(key, (key, 0))
                if kind == "LSM":
                    index.close()  # flush memtable so on-disk size is final
                seconds = time.perf_counter() - start
                mem, _ = tracemalloc.get_traced_memory()
                tracemalloc.stop()
                size = _dir_size(Path(tmp)) if kind == "LSM" else mem
                return seconds, {"index_size_bytes": size, "correct": True}

        samples, extra = _repeat(build, args.repeats)
        rows.append(_row("build", kind, len(keys), samples, extra, args))

        def point() -> tuple[float, dict[str, Any]]:
            index, tmp = _build(kind, keys)
            try:
                start = time.perf_counter()
                results = [index.search(k) for k in queries]
                seconds = time.perf_counter() - start
                ok = all(r == [(k, 0)] for k, r in zip(queries, results))
                assert ok, f"{kind} point lookup returned wrong results"
                return seconds, {"correct": ok}
            finally:
                getattr(index, "close", lambda: None)()
                tmp.cleanup()

        samples, extra = _repeat(point, args.repeats)
        rows.append(_row("point", kind, len(queries), samples, extra, args))

        def range_scan() -> tuple[float, dict[str, Any]]:
            index, tmp = _build(kind, keys)
            try:
                start = time.perf_counter()
                results = [index.range_search(low=lo, high=hi) for lo, hi in ranges]
                seconds = time.perf_counter() - start
                ok = all(sorted(k for k, _ in r) == list(range(lo, hi + 1))
                         for (lo, hi), r in zip(ranges, results))
                assert ok, f"{kind} range lookup returned wrong results"
                return seconds, {"correct": ok}
            finally:
                getattr(index, "close", lambda: None)()
                tmp.cleanup()

        samples, extra = _repeat(range_scan, args.repeats)
        rows.append(_row("range", kind, len(ranges), samples, extra, args))

        for name, read_pct in (("read_heavy", 90), ("write_heavy", 10)):
            def mixed(read_pct: int = read_pct) -> tuple[float, dict[str, Any]]:
                mix_rng = random.Random(args.seed + read_pct)
                half = args.records // 2
                index, tmp = _build(kind, keys[:half])  # preload half the keys
                present = keys[:half]
                new_keys = keys[half:]
                try:
                    ops = args.queries
                    start = time.perf_counter()
                    next_new, ok = 0, True
                    for _ in range(ops):
                        if mix_rng.randrange(100) < read_pct or next_new >= len(new_keys):
                            k = present[mix_rng.randrange(len(present))]
                            ok &= index.search(k) == [(k, 0)]
                        else:
                            k = new_keys[next_new]
                            next_new += 1
                            index.insert(k, (k, 0))
                            present.append(k)
                    seconds = time.perf_counter() - start
                    assert ok, f"{kind} {name} returned wrong results"
                    return seconds, {"correct": ok}
                finally:
                    getattr(index, "close", lambda: None)()
                    tmp.cleanup()

            samples, extra = _repeat(mixed, args.repeats)
            rows.append(_row(name, kind, args.queries, samples, extra, args))
    return rows


def _make_db(tmp: str, records: int, indexed: bool, kind: str) -> SmartRetailDB:
    db = SmartRetailDB(tmp, buffer_frames=64)
    db.create_table("Items", [Column("id", "INT"), Column("price", "INT")])
    if indexed:
        db.create_index("Items", "id", kind)
    for i in range(records):
        db.insert("Items", {"id": i, "price": i % 100})
    return db


def bench_engine(args: argparse.Namespace) -> list[dict[str, Any]]:
    """Indexed equality query vs full scan through the real engine, plus write cost."""
    rng = random.Random(args.seed)
    n = min(args.records, args.engine_records)
    probes = [rng.randrange(n) for _ in range(args.engine_queries)]
    rows: list[dict[str, Any]] = []
    sub = argparse.Namespace(**{**vars(args), "records": n})

    for label, indexed, kind in (("full_scan", False, ""), ("BPLUS", True, "BPLUS"), ("LSM", True, "LSM")):
        def lookup() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                db = _make_db(tmp, n, indexed, kind)
                try:
                    start = time.perf_counter()
                    results = [db.execute("SELECT id, price FROM Items WHERE id = ?", [p]) for p in probes]
                    seconds = time.perf_counter() - start
                    ok = all(r == [{"id": p, "price": p % 100}] for p, r in zip(probes, results))
                    assert ok, f"engine {label} lookup returned wrong results"
                    return seconds, {"correct": ok}
                finally:
                    db.close()

        samples, extra = _repeat(lookup, args.repeats)
        rows.append(_row("engine_read", label, len(probes), samples, extra, sub))

        def inserts() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                db = SmartRetailDB(tmp, buffer_frames=64)
                db.create_table("Items", [Column("id", "INT"), Column("price", "INT")])
                if indexed:
                    db.create_index("Items", "id", kind)
                try:
                    start = time.perf_counter()
                    for i in range(n):
                        db.insert("Items", {"id": i, "price": i % 100})
                    seconds = time.perf_counter() - start
                    ok = len(db.execute("SELECT id FROM Items WHERE id = ?", [n - 1])) == 1
                    assert ok, "engine insert lost a row"
                    return seconds, {"correct": ok}
                finally:
                    db.close()

        samples, extra = _repeat(inserts, args.repeats)
        rows.append(_row("engine_write", label, n, samples, extra, sub))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--records", type=_positive_int, default=10_000)
    parser.add_argument("--queries", type=_positive_int, default=5_000)
    parser.add_argument("--range-queries", type=_positive_int, default=200)
    parser.add_argument("--range-width", type=_positive_int, default=100)
    parser.add_argument("--engine-records", type=_positive_int, default=2_000)
    parser.add_argument("--engine-queries", type=_positive_int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeats", type=_positive_int, default=5)
    parser.add_argument("--out", type=Path, default=Path("benchmarks/results/m2_indexes.csv"))
    args = parser.parse_args()
    if args.records <= args.range_width:
        parser.error("--records must be greater than --range-width")

    rows = bench_index_microbenchmarks(args) + bench_engine(args)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    write_environment_json(args.out.with_name("m2_environment.json"))

    for r in rows:
        print(f"{r['scenario']:<12} {r['variant']:<10} median={r['median_ms']:>10.3f} ms "
              f"p95={r['p95_ms']:>10.3f} ms ops/s={r['ops_per_sec']:>12.0f} size={r['index_size_bytes']}")
    print(f"Saved results to {args.out}")


if __name__ == "__main__":
    main()
