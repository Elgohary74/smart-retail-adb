"""Reproducible benchmark for distributed exact top-k vector search (Issue #19)."""
from __future__ import annotations

import argparse
import csv
import html
import math
import random
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms
from smartdb import DistributedVectorStore, full_scan_reference
from smartdb.distributed import DatabaseNode, InMemoryTransport, NodeConfig, ShardedCluster

SEED = 42
DATASET_SIZE = 600
DIM = 16
K = 10
REPEATS = 5


def _parse_ints(raw: str) -> list[int]:
    values = [int(part.strip()) for part in raw.split(",") if part.strip()]
    if not values or any(v <= 0 for v in values):
        raise argparse.ArgumentTypeError("must be comma-separated positive integers")
    return values


def _write_svg_chart(
    rows: list[dict[str, object]],
    out_path: Path,
    *,
    dataset_size: int = DATASET_SIZE,
    k: int = K,
    repeats: int = REPEATS,
) -> None:
    colors = {"cosine": "#2563eb", "euclidean": "#16a34a"}
    items = [
        (
            f"{r['node_count']} node(s) / {r['metric']}",
            float(r["median_ms"]),
            colors.get(str(r["metric"]), "#64748b"),
            f"({float(r['queries_per_sec']):.1f} QPS, {'OK' if r['correctness_ok'] else 'FAIL'})",
        )
        for r in rows
    ]
    width, label_w, chart_w, row_h, top_pad, bottom_pad = 900, 240, 440, 32, 74, 46
    chart_x = label_w + 12
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="24" y="34" font-size="18" font-weight="700">M5 Distributed Vector Search: Latency &amp; Throughput (N={dataset_size}, k={k})</text>',
        f'<text x="24" y="54" font-size="12" fill="#475569">Median wall-clock latency (ms) over {repeats} measured repeats after 1 warm-up (lower is faster)</text>',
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
    parser = argparse.ArgumentParser(description="Benchmark distributed exact top-k vector search.")
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--dataset-size", type=int, default=DATASET_SIZE)
    parser.add_argument("--dim", type=int, default=DIM)
    parser.add_argument("--k", type=int, default=K)
    parser.add_argument("--nodes", type=_parse_ints, default=[1, 2, 4])
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/m5_distributed_vector.csv"))
    parser.add_argument("--chart", type=Path, default=Path("benchmarks/results/charts/m5_distributed_vector.svg"))
    args = parser.parse_args()

    out_csv = args.output
    out_chart = args.chart
    out_csv.parent.mkdir(parents=True, exist_ok=True)

    rng = random.Random(args.seed)
    records = [(f"v-{i:04d}", [rng.uniform(-1.0, 1.0) for _ in range(args.dim)]) for i in range(args.dataset_size)]
    query = [rng.uniform(-1.0, 1.0) for _ in range(args.dim)]
    expected_by_metric = {
        m: full_scan_reference(records, query, k=args.k, metric=m) for m in ("cosine", "euclidean")
    }
    rows: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        for node_count in args.nodes:
            transport = InMemoryTransport()
            nodes: dict[str, DatabaseNode] = {}
            for i in range(node_count):
                nid = f"node-{i}"
                node = DatabaseNode(NodeConfig(nid, data_dir=Path(tmp) / f"c{node_count}_{nid}"), transport)
                node.start()
                transport.register(node)
                nodes[nid] = node
            try:
                cluster = ShardedCluster(nodes, transport)
                store = DistributedVectorStore(cluster, "Vecs", dim=args.dim)
                for rid, vec in records:
                    store.add(rid, vec)
                for metric in ("cosine", "euclidean"):
                    warm = store.search(query, k=args.k, metric=metric)
                    expected = expected_by_metric[metric]
                    ok = (
                        not warm.is_partial
                        and [r.record_id for r in warm.results] == [r.record_id for r in expected]
                        and all(math.isclose(a.score, e.score, rel_tol=1e-9, abs_tol=1e-9) for a, e in zip(warm.results, expected))
                    )
                    assert ok, f"Mismatch for nodes={node_count}, metric={metric}"
                    samples = []
                    for _ in range(args.repeats):
                        t0 = time.perf_counter()
                        store.search(query, k=args.k, metric=metric)
                        samples.append(time.perf_counter() - t0)
                    stats = summarize_timings_ms(samples)
                    qps = round(1000.0 / stats["mean_ms"], 2) if stats["mean_ms"] > 0 else 0.0
                    rows.append({
                        "node_count": node_count,
                        "dataset_size": args.dataset_size,
                        "dim": args.dim,
                        "metric": metric,
                        "k": args.k,
                        **stats,
                        "queries_per_sec": qps,
                        "correctness_ok": ok,
                    })
            finally:
                for node in nodes.values():
                    node.stop()

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "node_count",
                "dataset_size",
                "dim",
                "metric",
                "k",
                "mean_ms",
                "median_ms",
                "p95_ms",
                "stdev_ms",
                "queries_per_sec",
                "correctness_ok",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    _write_svg_chart(rows, out_chart, dataset_size=args.dataset_size, k=args.k, repeats=args.repeats)
    print(f"Wrote {len(rows)} rows to {out_csv} and chart to {out_chart}")


if __name__ == "__main__":
    main()
