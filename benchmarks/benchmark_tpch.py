"""Benchmark the TPC-H subset across SELECT, vectorized, JOIN, and optimizer plans."""
from __future__ import annotations

import argparse
import csv
import sys
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB
from workloads.generate_tpch_subset import TPCH_QUERIES, generate_tpch_subset, reference_result


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _freeze(rows: list[dict[str, Any]]) -> Counter:
    return Counter(tuple(sorted(r.items())) for r in rows)


def run(
    *,
    customers: int,
    orders: int,
    parts: int,
    lineitems_per_order: int,
    seed: int,
    repeats: int,
    layout: str,
) -> list[dict[str, Any]]:
    output_rows: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as tmp:
        db_dir = Path(tmp) / "tpch"
        raw = generate_tpch_subset(
            db_dir,
            customers=customers,
            orders=orders,
            parts=parts,
            lineitems_per_order=lineitems_per_order,
            seed=seed,
            layout=layout,
            create_indexes=True,
        )
        with SmartRetailDB(db_dir, buffer_frames=128) as db:
            db.analyze()
            for qname, sql, _ in TPCH_QUERIES:
                expected = _freeze(reference_result(qname, raw))
                actual_count = sum(expected.values())
                opt = db.optimize(sql)
                selected = opt.selected.plan_type

                for cand in opt.candidates:
                    # One warm-up run before measured repeats.
                    db.execute_optimized(sql, force_plan=cand.plan_type)
                    times: list[float] = []
                    for repeat in range(1, repeats + 1):
                        report = db.execute_optimized(sql, force_plan=cand.plan_type)
                        if _freeze(report.result.rows) != expected:
                            raise AssertionError(
                                f"Reference mismatch on {qname} using plan {cand.plan_type}"
                            )
                        times.append(report.actual_elapsed_seconds)
                        output_rows.append(
                            {
                                "query": qname,
                                "layout": layout,
                                "plan_type": cand.plan_type,
                                "selected": cand.plan_type == selected,
                                "estimated_rows": cand.estimated_rows,
                                "actual_rows": report.actual_rows,
                                "estimated_cost": cand.estimated_cost,
                                "repeat": repeat,
                                "elapsed_ms": round(report.actual_elapsed_seconds * 1000.0, 4),
                                "mean_ms": "",
                                "median_ms": "",
                                "p95_ms": "",
                                "stdev_ms": "",
                                "buffer_reads": report.buffer_reads_delta,
                                "seed": seed,
                                "customers": customers,
                                "orders": orders,
                                "parts": parts,
                                "lineitems": len(raw["Lineitem"]),
                            }
                        )
                    stats = summarize_timings_ms(times)
                    output_rows.append(
                        {
                            "query": qname,
                            "layout": layout,
                            "plan_type": cand.plan_type,
                            "selected": cand.plan_type == selected,
                            "estimated_rows": cand.estimated_rows,
                            "actual_rows": actual_count,
                            "estimated_cost": cand.estimated_cost,
                            "repeat": "summary",
                            "elapsed_ms": "",
                            **stats,
                            "buffer_reads": "",
                            "seed": seed,
                            "customers": customers,
                            "orders": orders,
                            "parts": parts,
                            "lineitems": len(raw["Lineitem"]),
                        }
                    )
    return output_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Run TPC-H subset query benchmarks")
    parser.add_argument("--customers", type=_positive_int, default=200)
    parser.add_argument("--orders", type=_positive_int, default=600)
    parser.add_argument("--parts", type=_positive_int, default=200)
    parser.add_argument("--lineitems-per-order", type=_positive_int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeats", type=_positive_int, default=5)
    parser.add_argument("--layout", choices=["row", "column"], default="row")
    parser.add_argument("--output", default="benchmarks/results/m3_tpch.csv")
    args = parser.parse_args()

    write_environment_json()
    results = run(
        customers=args.customers,
        orders=args.orders,
        parts=args.parts,
        lineitems_per_order=args.lineitems_per_order,
        seed=args.seed,
        repeats=args.repeats,
        layout=args.layout,
    )
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "query",
        "layout",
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
        "customers",
        "orders",
        "parts",
        "lineitems",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"Saved {len(results)} TPC-H benchmark rows to {out_path} (warm-up + {args.repeats} repeats)")
    for row in results:
        if row["repeat"] == "summary":
            mark = "*" if row["selected"] else " "
            print(
                f" {mark} {row['query']:15s} | {row['plan_type']:17s} "
                f"| est_cost={row['estimated_cost']:8.2f} | median={row['median_ms']:7.3f}ms "
                f"p95={row['p95_ms']:7.3f}ms stdev={row['stdev_ms']:6.3f}ms "
                f"| est_rows={row['estimated_rows']:6.1f} actual={row['actual_rows']}"
            )


if __name__ == "__main__":
    main()
