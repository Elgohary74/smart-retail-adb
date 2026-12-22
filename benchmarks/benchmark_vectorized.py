"""Benchmark row-by-row vs. vectorized SELECT execution across batch sizes."""
from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB

BENCHMARK_QUERIES = (
    (
        "selective_filter",
        "SELECT name, price FROM Products WHERE price >= 120.0 AND price < 180.0 AND in_stock = TRUE",
    ),
    (
        "compound_boolean",
        "SELECT product_id, name, price FROM Products "
        "WHERE (category = 'Gear' AND NOT (in_stock = FALSE)) OR (price IS NOT NULL AND price <= 25.0)",
    ),
)


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _parse_batch_sizes(raw: str) -> list[int]:
    sizes = [int(item.strip()) for item in raw.split(",") if item.strip()]
    if not sizes or any(s < 1 for s in sizes):
        raise argparse.ArgumentTypeError("batch sizes must be positive integers")
    return sizes


def _seed_products(db: SmartRetailDB, records: int, seed: int, layout: str) -> None:
    rng = random.Random(seed)
    categories = ("Gear", "Display", "Audio", "Home", "Office")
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
    for i in range(records):
        price = None if rng.random() < 0.1 else round(rng.uniform(5.0, 250.0), 2)
        db.insert(
            "Products",
            {
                "product_id": i,
                "name": f"Product-{i}",
                "category": rng.choice(categories),
                "price": price,
                "in_stock": rng.choice((True, False)),
            },
        )
    db.pool.flush()


def run(records: int, batch_sizes: list[int], repeats: int, seed: int, layouts: list[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for layout in layouts:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db", buffer_frames=128) as db:
                _seed_products(db, records=records, seed=seed, layout=layout)

                for query_name, sql in BENCHMARK_QUERIES:
                    baseline = db.execute(sql, vectorized=False)
                    mode_configs = [("row", False, 0)] + [
                        ("vectorized", True, bs) for bs in batch_sizes
                    ]
                    samples: dict[tuple[str, int], list[float]] = {
                        (mode, bs): [] for mode, _, bs in mode_configs
                    }

                    # One warm-up pass before measured runs.
                    for _, is_vec, bs in mode_configs:
                        db.execute(sql, vectorized=is_vec, batch_size=bs if is_vec else 256)

                    for repeat in range(1, repeats + 1):
                        for mode, is_vec, bs in mode_configs:
                            start = time.perf_counter()
                            result = db.execute(
                                sql,
                                vectorized=is_vec,
                                batch_size=bs if is_vec else 256,
                            )
                            elapsed = time.perf_counter() - start
                            if result != baseline:
                                raise AssertionError(
                                    f"Result mismatch for {layout}/{query_name}/{mode}(bs={bs})"
                                )
                            samples[(mode, bs)].append(elapsed)
                            rows.append(
                                {
                                    "layout": layout,
                                    "query": query_name,
                                    "mode": mode,
                                    "batch_size": bs if is_vec else "",
                                    "records": records,
                                    "matched_rows": len(result),
                                    "seed": seed,
                                    "repeat": repeat,
                                    "elapsed_ms": round(elapsed * 1000.0, 4),
                                    "mean_ms": "",
                                    "median_ms": "",
                                    "p95_ms": "",
                                    "stdev_ms": "",
                                    "rows_per_second": round(records / elapsed, 2) if elapsed > 0 else 0.0,
                                }
                            )

                    for mode, is_vec, bs in mode_configs:
                        stats = summarize_timings_ms(samples[(mode, bs)])
                        rows.append(
                            {
                                "layout": layout,
                                "query": query_name,
                                "mode": mode,
                                "batch_size": bs if is_vec else "",
                                "records": records,
                                "matched_rows": len(baseline),
                                "seed": seed,
                                "repeat": "summary",
                                "elapsed_ms": "",
                                **stats,
                                "rows_per_second": round(records / (stats["median_ms"] / 1000.0), 2)
                                if stats["median_ms"] > 0
                                else 0.0,
                            }
                        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark row vs. vectorized SELECT execution")
    parser.add_argument("--records", type=_positive_int, default=5000)
    parser.add_argument("--batch-sizes", type=_parse_batch_sizes, default=[64, 256, 1024])
    parser.add_argument("--repeats", type=_positive_int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--layout", choices=["both", "row", "column"], default="both")
    parser.add_argument("--output", default="benchmarks/results/m3_vectorized.csv")
    args = parser.parse_args()

    write_environment_json()
    layouts = ["row", "column"] if args.layout == "both" else [args.layout]
    results = run(
        records=args.records,
        batch_sizes=args.batch_sizes,
        repeats=args.repeats,
        seed=args.seed,
        layouts=layouts,
    )

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "layout",
        "query",
        "mode",
        "batch_size",
        "records",
        "matched_rows",
        "seed",
        "repeat",
        "elapsed_ms",
        "mean_ms",
        "median_ms",
        "p95_ms",
        "stdev_ms",
        "rows_per_second",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"Saved {len(results)} benchmark rows to {out_path} (warm-up + {args.repeats} repeats)")
    for row in results:
        if row["repeat"] == "summary":
            bs_label = f" bs={row['batch_size']}" if row["batch_size"] else ""
            print(
                f"  {row['layout']:6s} | {row['query']:16s} | {row['mode']:10s}{bs_label:8s} "
                f"| median={row['median_ms']:6.3f}ms mean={row['mean_ms']:6.3f}ms "
                f"p95={row['p95_ms']:6.3f}ms stdev={row['stdev_ms']:5.3f}ms"
            )


if __name__ == "__main__":
    main()
