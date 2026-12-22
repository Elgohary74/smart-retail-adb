"""Benchmark nested-loop, hash, and index nested-loop INNER JOIN algorithms."""
from __future__ import annotations

import argparse
import csv
import random
import statistics
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any

from smartdb import SmartRetailDB

ALGORITHMS = ("nested_loop", "hash", "index_nested_loop")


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
        # Heavy duplicate keys concentrated on a small key range (10 distinct keys).
        key_space = 10
        for cid in range(right_n):
            db.insert("Customers", {"customer_id": cid % key_space, "name": f"Cust-{cid}"})
        for oid in range(left_n):
            key = 0 if rng.random() < 0.5 else rng.randint(1, key_space - 1)
            db.insert("Orders", {"order_id": oid, "customer_id": key, "amount": round(rng.uniform(5, 200), 2)})
    elif distribution == "selective":
        # ~10% of left rows match a right row.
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
                grouped: dict[str, list[dict[str, Any]]] = {algo: [] for algo in ALGORITHMS}

                for repeat in range(1, repeats + 1):
                    for algo in ALGORITHMS:
                        start = time.perf_counter()
                        rows = db.execute(sql, join_algorithm=algo)
                        elapsed = time.perf_counter() - start
                        frozen = _freeze(rows)
                        if baseline is None:
                            baseline = frozen
                        elif frozen != baseline:
                            raise AssertionError(f"Mismatch in {distribution}({left_n},{right_n}) for {algo}")
                        entry = {
                            "distribution": distribution,
                            "left_rows": left_n,
                            "right_rows": right_n,
                            "algorithm": algo,
                            "matched_rows": len(rows),
                            "seed": seed,
                            "repeat": repeat,
                            "elapsed_seconds": round(elapsed, 6),
                        }
                        output_rows.append(entry)
                        grouped[algo].append(entry)

                for algo in ALGORITHMS:
                    med = statistics.median(e["elapsed_seconds"] for e in grouped[algo])
                    output_rows.append(
                        {
                            "distribution": distribution,
                            "left_rows": left_n,
                            "right_rows": right_n,
                            "algorithm": algo,
                            "matched_rows": grouped[algo][0]["matched_rows"],
                            "seed": seed,
                            "repeat": "median",
                            "elapsed_seconds": round(med, 6),
                        }
                    )
    return output_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark INNER JOIN algorithms")
    parser.add_argument("--repeats", type=_positive_int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default="benchmarks/results/m3_joins.csv")
    args = parser.parse_args()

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
        "elapsed_seconds",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"Saved {len(results)} benchmark rows to {out_path}")
    for row in results:
        if row["repeat"] == "median":
            print(
                f"  {row['distribution']:9s} ({row['left_rows']:3d}x{row['right_rows']:3d}) "
                f"| {row['algorithm']:17s} | {row['elapsed_seconds']:.6f}s (matches={row['matched_rows']})"
            )


if __name__ == "__main__":
    main()
