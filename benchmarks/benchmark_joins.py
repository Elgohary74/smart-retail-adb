"""Benchmark nested-loop, hash, vectorized hash, and index nested-loop INNER JOINs."""
from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB

JOIN_CONFIGS = (
    ("nested_loop", "nested_loop", False),
    ("hash", "hash", False),
    ("vectorized_hash", "hash", True),
    ("index_nested_loop", "index_nested_loop", False),
)


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _freeze(rows: list[dict[str, Any]]) -> Counter:
    return Counter(tuple(sorted(r.items())) for r in rows)


def _populate_scenario(db: SmartRetailDB, distribution: str, left_n: int, right_n: int, seed: int) -> None:
    rng = random.Random(seed)
    db.create_table("Orders", [("order_id", "INT", False), ("customer_id", "INT", False), ("amount", "FLOAT", False)])
    db.create_table("Customers", [("customer_id", "INT", False), ("name", "STR", False)])

    if distribution == "unique":
        for cid in range(right_n):
            db.insert("Customers", {"customer_id": cid, "name": f"Cust-{cid}"})
        for oid in range(left_n):
            db.insert("Orders", {"order_id": oid, "customer_id": oid % right_n, "amount": round(rng.uniform(5, 200), 2)})
    elif distribution == "skewed":
        key_space = 10
        for cid in range(right_n):
            db.insert("Customers", {"customer_id": cid % key_space, "name": f"Cust-{cid}"})
        for oid in range(left_n):
            key = 0 if rng.random() < 0.5 else rng.randint(1, key_space - 1)
            db.insert("Orders", {"order_id": oid, "customer_id": key, "amount": round(rng.uniform(5, 200), 2)})
    elif distribution == "selective":
        for cid in range(right_n):
            db.insert("Customers", {"customer_id": cid * 10, "name": f"Cust-{cid}"})
        for oid in range(left_n):
            db.insert("Orders", {"order_id": oid, "customer_id": rng.randint(0, right_n * 10 - 1), "amount": round(rng.uniform(5, 200), 2)})
    else:
        raise ValueError(f"Unknown distribution: {distribution}")

    db.create_index("Customers", "customer_id", "BPLUS")
    db.pool.flush()


def run(repeats: int, seed: int) -> list[dict[str, Any]]:
    scenarios = (
        ("unique", 200, 200),
        ("unique", 800, 800),
        ("skewed", 400, 400),
        ("selective", 800, 200),
    )
    sql = (
        "SELECT Orders.order_id, Customers.name, Orders.amount "
        "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
    )
    output_rows: list[dict[str, Any]] = []

    for distribution, left_n, right_n in scenarios:
        with tempfile.TemporaryDirectory() as tmp:
            with SmartRetailDB(Path(tmp) / "db", buffer_frames=128) as db:
                _populate_scenario(db, distribution, left_n, right_n, seed)
                baseline: Counter | None = None
                samples: dict[str, list[float]] = {label: [] for label, _, _ in JOIN_CONFIGS}
                matched = 0

                # One warm-up pass before measured runs.
                for _, algo, is_vec in JOIN_CONFIGS:
                    db.execute(sql, join_algorithm=algo, vectorized=is_vec, batch_size=256)

                for repeat in range(1, repeats + 1):
                    for label, algo, is_vec in JOIN_CONFIGS:
                        start = time.perf_counter()
                        rows = db.execute(sql, join_algorithm=algo, vectorized=is_vec, batch_size=256)
                        elapsed = time.perf_counter() - start
                        frozen = _freeze(rows)
                        if baseline is None:
                            baseline = frozen
                        elif frozen != baseline:
                            raise AssertionError(f"Mismatch in {distribution}({left_n},{right_n}) for {label}")
                        matched = len(rows)
                        samples[label].append(elapsed)
                        output_rows.append(
                            {
                                "distribution": distribution,
                                "left_rows": left_n,
                                "right_rows": right_n,
                                "algorithm": label,
                                "matched_rows": matched,
                                "seed": seed,
                                "repeat": repeat,
                                "elapsed_ms": round(elapsed * 1000.0, 4),
                                "mean_ms": "",
                                "median_ms": "",
                                "p95_ms": "",
                                "stdev_ms": "",
                            }
                        )

                for label, _, _ in JOIN_CONFIGS:
                    stats = summarize_timings_ms(samples[label])
                    output_rows.append(
                        {
                            "distribution": distribution,
                            "left_rows": left_n,
                            "right_rows": right_n,
                            "algorithm": label,
                            "matched_rows": matched,
                            "seed": seed,
                            "repeat": "summary",
                            "elapsed_ms": "",
                            **stats,
                        }
                    )
    return output_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark INNER JOIN algorithms")
    parser.add_argument("--repeats", type=_positive_int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default="benchmarks/results/m3_joins.csv")
    args = parser.parse_args()

    write_environment_json()
    results = run(repeats=args.repeats, seed=args.seed)
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "distribution",
        "left_rows",
        "right_rows",
        "algorithm",
        "matched_rows",
        "seed",
        "repeat",
        "elapsed_ms",
        "mean_ms",
        "median_ms",
        "p95_ms",
        "stdev_ms",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"Saved {len(results)} benchmark rows to {out_path} (warm-up + {args.repeats} repeats)")
    for row in results:
        if row["repeat"] == "summary":
            print(
                f"  {row['distribution']:9s} ({row['left_rows']:3d}x{row['right_rows']:3d}) "
                f"| {row['algorithm']:17s} | median={row['median_ms']:7.3f}ms "
                f"mean={row['mean_ms']:7.3f}ms p95={row['p95_ms']:7.3f}ms stdev={row['stdev_ms']:6.3f}ms"
            )


if __name__ == "__main__":
    main()
