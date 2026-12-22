"""Compare optimizer cost estimates against measured execution times across distributions."""
from __future__ import annotations

import argparse
import csv
import random
import statistics
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

from smartdb import SmartRetailDB


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _freeze(rows: list[dict[str, Any]]) -> Counter:
    return Counter(tuple(sorted(r.items())) for r in rows)


def run(repeats: int, seed: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    output_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmp:
        with SmartRetailDB(Path(tmp) / "db", buffer_frames=128) as db:
            db.create_table(
                "Products",
                [("product_id", "INT", False), ("flag", "STR", False), ("price", "FLOAT", False)],
            )
            for i in range(1000):
                db.insert(
                    "Products",
                    {
                        "product_id": i,
                        "flag": "A" if i < 600 else "B",
                        "price": float(i + 1),
                    },
                )
            db.create_index("Products", "product_id", "BPLUS")
            db.create_index("Products", "flag", "BPLUS")
            db.create_index("Products", "price", "BPLUS")

            db.create_table("SmallOrders", [("order_id", "INT", False), ("customer_id", "INT", False)])
            db.create_table("SkewOrders", [("order_id", "INT", False), ("customer_id", "INT", False)])
            db.create_table("Customers", [("customer_id", "INT", False), ("name", "STR", False)])

            for cid in range(600):
                db.insert("Customers", {"customer_id": cid, "name": f"Cust-{cid}"})
            for oid in range(20):
                db.insert("SmallOrders", {"order_id": oid, "customer_id": rng.randrange(600)})
            for oid in range(400):
                db.insert("SkewOrders", {"order_id": oid, "customer_id": oid % 20})
            db.create_index("Customers", "customer_id", "BPLUS")

            db.analyze()
            db.pool.flush()

            scenarios = (
                ("selective_eq", "SELECT product_id, price FROM Products WHERE product_id = 42"),
                ("skewed_eq", "SELECT product_id FROM Products WHERE flag = 'A'"),
                ("narrow_range", "SELECT product_id FROM Products WHERE price < 20"),
                ("wide_range", "SELECT product_id FROM Products WHERE price > 10"),
                (
                    "join_small_left_indexed",
                    "SELECT SmallOrders.order_id, Customers.name "
                    "FROM SmallOrders JOIN Customers ON SmallOrders.customer_id = Customers.customer_id",
                ),
                (
                    "join_skewed",
                    "SELECT SkewOrders.order_id, Customers.name "
                    "FROM SkewOrders JOIN Customers ON SkewOrders.customer_id = Customers.customer_id",
                ),
            )

            for name, sql in scenarios:
                opt = db.optimize(sql)
                selected = opt.selected.plan_type
                baseline: Counter | None = None

                for cand in opt.candidates:
                    times: list[float] = []
                    actual_rows = 0
                    reads_list: list[int] = []
                    for _ in range(repeats):
                        rep = db.execute_optimized(sql, force_plan=cand.plan_type)
                        frozen = _freeze(rep.result.rows)
                        if baseline is None:
                            baseline = frozen
                        elif frozen != baseline:
                            raise AssertionError(f"Mismatch in {name} for plan {cand.plan_type}")
                        times.append(rep.actual_elapsed_seconds)
                        actual_rows = rep.actual_rows
                        reads_list.append(rep.buffer_reads_delta)

                    output_rows.append(
                        {
                            "scenario": name,
                            "plan_type": cand.plan_type,
                            "selected": cand.plan_type == selected,
                            "estimated_rows": cand.estimated_rows,
                            "actual_rows": actual_rows,
                            "estimated_cost": cand.estimated_cost,
                            "median_elapsed_seconds": round(statistics.median(times), 6),
                            "median_buffer_reads": int(statistics.median(reads_list)),
                            "seed": seed,
                        }
                    )
    return output_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark cost-based optimizer estimates vs measured time")
    parser.add_argument("--repeats", type=_positive_int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default="benchmarks/results/m3_optimizer.csv")
    args = parser.parse_args()

    rows = run(repeats=args.repeats, seed=args.seed)
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "scenario",
        "plan_type",
        "selected",
        "estimated_rows",
        "actual_rows",
        "estimated_cost",
        "median_elapsed_seconds",
        "median_buffer_reads",
        "seed",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved {len(rows)} benchmark rows to {out_path}")
    for row in rows:
        mark = "*" if row["selected"] else " "
        print(
            f" {mark} {row['scenario']:23s} | {row['plan_type']:17s} "
            f"| est_cost={row['estimated_cost']:8.2f} | actual={row['median_elapsed_seconds']:.6f}s "
            f"| est_rows={row['estimated_rows']:6.1f} actual_rows={row['actual_rows']}"
        )


if __name__ == "__main__":
    main()
