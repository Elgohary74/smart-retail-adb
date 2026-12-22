"""Compare optimizer cost estimates against measured execution times across distributions."""
from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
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
                    # One warm-up run before measured repeats.
                    db.execute_optimized(sql, force_plan=cand.plan_type)
                    times: list[float] = []
                    actual_rows = 0
                    reads_total = 0
                    for repeat in range(1, repeats + 1):
                        rep = db.execute_optimized(sql, force_plan=cand.plan_type)
                        frozen = _freeze(rep.result.rows)
                        if baseline is None:
                            baseline = frozen
                        elif frozen != baseline:
                            raise AssertionError(f"Mismatch in {name} for plan {cand.plan_type}")
                        times.append(rep.actual_elapsed_seconds)
                        actual_rows = rep.actual_rows
                        reads_total += rep.buffer_reads_delta
                        output_rows.append(
                            {
                                "scenario": name,
                                "plan_type": cand.plan_type,
                                "selected": cand.plan_type == selected,
                                "estimated_rows": cand.estimated_rows,
                                "actual_rows": actual_rows,
                                "estimated_cost": cand.estimated_cost,
                                "repeat": repeat,
                                "elapsed_ms": round(rep.actual_elapsed_seconds * 1000.0, 4),
                                "mean_ms": "",
                                "median_ms": "",
                                "p95_ms": "",
                                "stdev_ms": "",
                                "buffer_reads": rep.buffer_reads_delta,
                                "seed": seed,
                            }
                        )

                    stats = summarize_timings_ms(times)
                    output_rows.append(
                        {
                            "scenario": name,
                            "plan_type": cand.plan_type,
                            "selected": cand.plan_type == selected,
                            "estimated_rows": cand.estimated_rows,
                            "actual_rows": actual_rows,
                            "estimated_cost": cand.estimated_cost,
                            "repeat": "summary",
                            "elapsed_ms": "",
                            **stats,
                            "buffer_reads": round(reads_total / repeats, 2),
                            "seed": seed,
                        }
                    )
    return output_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark cost-based optimizer estimates vs measured time")
    parser.add_argument("--repeats", type=_positive_int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default="benchmarks/results/m3_optimizer.csv")
    args = parser.parse_args()

    write_environment_json()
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
        "repeat",
        "elapsed_ms",
        "mean_ms",
        "median_ms",
        "p95_ms",
        "stdev_ms",
        "buffer_reads",
        "seed",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved {len(rows)} benchmark rows to {out_path} (warm-up + {args.repeats} repeats)")
    for row in rows:
        if row["repeat"] == "summary":
            mark = "*" if row["selected"] else " "
            print(
                f" {mark} {row['scenario']:23s} | {row['plan_type']:17s} "
                f"| est_cost={row['estimated_cost']:8.2f} | median={row['median_ms']:6.3f}ms "
                f"p95={row['p95_ms']:6.3f}ms stdev={row['stdev_ms']:5.3f}ms "
                f"| est_rows={row['estimated_rows']:6.1f} actual={row['actual_rows']}"
            )


if __name__ == "__main__":
    main()
