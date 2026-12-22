"""M4 Transaction, Concurrency, WAL Overhead, and ARIES Recovery Benchmarks.

Suites (each: 1 warm-up + N measured repeats, correctness asserted):
  1. concurrent_orders  - 1, 2, 4, 8 threads running atomic order + inventory updates
                          (throughput txn/s, median/p95 ms, conflict retries, invariant check)
  2. wal_overhead       - direct insert (no txn) vs txn (wal_sync=False) vs txn (wal_sync=True)
  3. crash_recovery     - ARIES recovery duration for 100 / 500 / 1000 WAL txns
                          (without checkpoint vs with checkpoint), asserting exact recovery
"""
from __future__ import annotations

import argparse
import csv
import html
import random
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB
from smartdb.txn import Isolation
from workloads.retail_order_txn import place_order, setup_retail_txn_db


def _repeat(fn: Callable[[], tuple[float, dict[str, Any]]], repeats: int) -> tuple[list[float], dict[str, Any]]:
    fn()  # warm-up
    samples: list[float] = []
    extra: dict[str, Any] = {}
    for _ in range(repeats):
        seconds, extra = fn()
        samples.append(seconds)
    return samples, extra


def _make_row(
    suite: str,
    variant: str,
    ops: int,
    samples: list[float],
    extra: dict[str, Any],
    seed: int,
    repeats: int,
) -> dict[str, Any]:
    stats = summarize_timings_ms(samples)
    tps = round(ops / (stats["median_ms"] / 1000.0), 1) if stats["median_ms"] > 0 else 0.0
    return {
        "suite": suite,
        "variant": variant,
        "ops": ops,
        "seed": seed,
        "repeats": repeats,
        **stats,
        "ops_per_sec": tps,
        "retries": extra.get("retries", 0),
        "records_scanned": extra.get("records_scanned", ""),
        "correct": extra.get("correct", True),
    }


def bench_concurrent_orders(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    total_orders = args.orders
    for n_threads in (1, 2, 4, 8):
        per_thread = max(1, total_orders // n_threads)
        actual_ops = per_thread * n_threads

        def run_once() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                skus, init_qty = 8, 500
                db = setup_retail_txn_db(tmp, skus=skus, initial_qty=init_qty, wal_sync=False)
                try:
                    retries_list = [0] * n_threads
                    errors: list[Exception] = []

                    def worker(tid: int):
                        rng = random.Random(args.seed + tid)
                        local_retries = 0
                        try:
                            for i in range(per_thread):
                                oid = tid * 100_000 + i
                                sku = rng.randint(1, skus)
                                _, r = place_order(
                                    db, oid, sku, 1, isolation=Isolation.REPEATABLE_READ, max_retries=50
                                )
                                local_retries += r
                        except Exception as exc:
                            errors.append(exc)
                        retries_list[tid] = local_retries

                    threads = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
                    t0 = time.perf_counter()
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join(timeout=30.0)
                    elapsed = time.perf_counter() - t0

                    assert not errors, f"Concurrency errors: {errors}"
                    orders = db.execute("SELECT oid, sku, qty FROM Orders")
                    inv = db.execute("SELECT sku, qty FROM Inventory")
                    sold = {s: 0 for s in range(1, skus + 1)}
                    for o in orders:
                        sold[o["sku"]] += o["qty"]
                    ok = all(r["qty"] >= 0 and r["qty"] == init_qty - sold[r["sku"]] for r in inv)
                    assert ok, "Inventory invariant violated"
                    return elapsed, {"retries": sum(retries_list), "correct": ok}
                finally:
                    db.close()

        samples, extra = _repeat(run_once, args.repeats)
        rows.append(_make_row("concurrent_orders", f"{n_threads}_threads", actual_ops, samples, extra, args.seed, args.repeats))
    return rows


def bench_wal_overhead(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    n_txns = args.wal_txns

    for variant, use_txn, wal_sync in (
        ("no_txn_baseline", False, False),
        ("txn_wal_nosync", True, False),
        ("txn_wal_fsync", True, True),
    ):
        # fsync on Windows is much slower per commit; cap fsync ops if needed so benchmark stays fast.
        ops = min(n_txns, 25) if wal_sync else n_txns

        def run_once() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                db = SmartRetailDB(tmp, wal_sync=wal_sync)
                db.create_table("Orders", [("oid", "INT"), ("sku", "INT"), ("qty", "INT")])
                try:
                    t0 = time.perf_counter()
                    if not use_txn:
                        for i in range(ops):
                            db.insert("Orders", {"oid": i, "sku": 1, "qty": 1})
                    else:
                        for i in range(ops):
                            with db.begin() as tx:
                                tx.insert("Orders", {"oid": i, "sku": 1, "qty": 1})
                    elapsed = time.perf_counter() - t0
                    ok = len(db.execute("SELECT oid FROM Orders")) == ops
                    assert ok, f"WAL benchmark lost rows in {variant}"
                    return elapsed, {"correct": ok}
                finally:
                    db.close()

        samples, extra = _repeat(run_once, args.repeats)
        rows.append(_make_row("wal_overhead", variant, ops, samples, extra, args.seed, args.repeats))
    return rows


def bench_crash_recovery(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for n_txns, do_checkpoint, label in (
        (100, False, "100_txns_no_ckpt"),
        (500, False, "500_txns_no_ckpt"),
        (500, True, "500_txns_with_ckpt"),
    ):
        def run_once() -> tuple[float, dict[str, Any]]:
            with tempfile.TemporaryDirectory() as tmp:
                db = SmartRetailDB(tmp, wal_sync=False)
                db.create_table("Orders", [("oid", "INT"), ("sku", "INT"), ("qty", "INT")])
                db.create_index("Orders", "oid", "BPLUS")
                for i in range(n_txns):
                    with db.begin() as tx:
                        tx.insert("Orders", {"oid": i, "sku": i % 5, "qty": 1})
                    if do_checkpoint and i == n_txns - 10:
                        db.checkpoint()
                # Add one uncommitted loser transaction whose page hits disk before crash.
                loser = db.begin()
                loser.insert("Orders", {"oid": 999_999, "sku": 1, "qty": 99})
                db.pool.flush()
                db.simulate_crash()

                t0 = time.perf_counter()
                recovered = SmartRetailDB(tmp, wal_sync=False)
                elapsed = time.perf_counter() - t0
                try:
                    stats = dict(recovered.txn.last_recovery)
                    count = len(recovered.execute("SELECT oid FROM Orders"))
                    loser_gone = recovered.execute("SELECT oid FROM Orders WHERE oid = 999999") == []
                    ok = (count == n_txns) and loser_gone and stats["losers"] == 1
                    assert ok, f"Recovery check failed: count={count}, loser_gone={loser_gone}, stats={stats}"
                    return elapsed, {"records_scanned": stats["records_scanned"], "correct": ok}
                finally:
                    recovered.close()

        samples, extra = _repeat(run_once, args.repeats)
        rows.append(_make_row("crash_recovery", label, n_txns, samples, extra, args.seed, args.repeats))
    return rows


def _write_svg_chart(rows: list[dict[str, Any]], out_path: Path) -> None:
    colors = {
        "concurrent_orders": "#2563eb",
        "wal_overhead": "#16a34a",
        "crash_recovery": "#d97706",
    }
    items = [
        (
            f"{r['suite']} / {r['variant']}",
            float(r["median_ms"]),
            colors.get(r["suite"], "#64748b"),
            f"({r['ops_per_sec']:.0f} ops/s)",
        )
        for r in rows
    ]
    width, label_w, chart_w, row_h, top_pad, bottom_pad = 920, 310, 430, 30, 74, 46
    chart_x = label_w + 12
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        '<text x="24" y="34" font-size="18" font-weight="700">M4 Transactions: Concurrency, WAL Overhead &amp; ARIES Recovery</text>',
        '<text x="24" y="54" font-size="12" fill="#475569">Median wall-clock latency (ms) over 5 measured repeats after 1 warm-up (lower is faster)</text>',
    ]
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        x = chart_x + frac * chart_w
        parts.append(f'<line x1="{x:.1f}" y1="{top_pad - 6}" x2="{x:.1f}" y2="{height - bottom_pad}" stroke="#e2e8f0"/>')
        parts.append(f'<text x="{x:.1f}" y="{height - bottom_pad + 18}" font-size="11" fill="#64748b" text-anchor="middle">{max_val * frac:.1f}</text>')
    parts.append(f'<text x="{chart_x + chart_w / 2:.1f}" y="{height - 10}" font-size="12" fill="#334155" text-anchor="middle">Median latency (ms)</text>')

    for idx, (label, val, color, note) in enumerate(items):
        y = top_pad + idx * row_h
        bar_w = max(2.0, (val / max_val) * chart_w)
        parts.append(f'<text x="{label_w}" y="{y + 18}" font-size="12" text-anchor="end">{html.escape(label)}</text>')
        parts.append(f'<rect x="{chart_x}" y="{y + 5}" width="{bar_w:.1f}" height="18" rx="3" fill="{color}"/>')
        parts.append(f'<text x="{chart_x + bar_w + 6:.1f}" y="{y + 18}" font-size="11" fill="#334155">{val:.2f} ms {html.escape(note)}</text>')

    parts.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--orders", type=int, default=80)
    parser.add_argument("--wal-txns", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--out", type=Path, default=Path("benchmarks/results/m4_txn.csv"))
    parser.add_argument("--chart", type=Path, default=Path("benchmarks/results/charts/m4_txn_recovery.svg"))
    args = parser.parse_args()

    rows = bench_concurrent_orders(args) + bench_wal_overhead(args) + bench_crash_recovery(args)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    write_environment_json(args.out.with_name("m4_environment.json"))
    _write_svg_chart(rows, args.chart)

    for r in rows:
        print(
            f"{r['suite']:<18} {r['variant']:<20} median={r['median_ms']:>8.2f} ms "
            f"p95={r['p95_ms']:>8.2f} ms ops/s={r['ops_per_sec']:>8.1f} retries={r['retries']}"
        )
    print(f"Saved CSV to {args.out} and chart to {args.chart}")


if __name__ == "__main__":
    main()
