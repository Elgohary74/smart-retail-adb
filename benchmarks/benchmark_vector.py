"""Reproducible benchmark for exact top-k vector search (Issue #17)."""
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

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB, VectorStore, full_scan_reference

SEED = 42
DIM = 16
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
    dim: int = DIM,
    repeats: int = REPEATS,
) -> None:
    colors = {"cosine": "#2563eb", "euclidean": "#16a34a"}
    ks = sorted({int(r["k"]) for r in rows})
    chart_k = 10 if 10 in ks else (ks[-1] if ks else 1)
    selected = [r for r in rows if int(r["k"]) == chart_k]
    items = [
        (
            f"N={r['dataset_size']} / {r['metric']} (k={chart_k})",
            float(r["median_ms"]),
            colors.get(str(r["metric"]), "#64748b"),
            "OK" if r["correctness_ok"] else "FAIL",
        )
        for r in selected
    ]
    width, label_w, chart_w, row_h, top_pad, bottom_pad = 860, 260, 440, 32, 74, 46
    chart_x = label_w + 12
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="24" y="34" font-size="18" font-weight="700">M5 Exact Top-k Vector Search Latency (dim={dim}, k={chart_k})</text>',
        f'<text x="24" y="54" font-size="12" fill="#475569">Median wall-clock latency (ms) over {repeats} measured repeats after 1 warm-up (lower is faster)</text>',
    ]
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        x = chart_x + frac * chart_w
        parts.append(f'<line x1="{x:.1f}" y1="{top_pad - 6}" x2="{x:.1f}" y2="{height - bottom_pad}" stroke="#e2e8f0"/>')
        parts.append(f'<text x="{x:.1f}" y="{height - bottom_pad + 18}" font-size="11" fill="#64748b" text-anchor="middle">{max_val * frac:.1f}</text>')
    parts.append(f'<text x="{chart_x + chart_w / 2:.1f}" y="{height - 10}" font-size="12" fill="#334155" text-anchor="middle">Median latency (ms)</text>')

    for idx, (label, val, color, status) in enumerate(items):
        y = top_pad + idx * row_h
        bar_w = max(2.0, (val / max_val) * chart_w)
        parts.append(f'<text x="{label_w}" y="{y + 18}" font-size="12" text-anchor="end">{html.escape(label)}</text>')
        parts.append(f'<rect x="{chart_x}" y="{y + 5}" width="{bar_w:.1f}" height="18" rx="3" fill="{color}"/>')
        parts.append(f'<text x="{chart_x + bar_w + 6:.1f}" y="{y + 18}" font-size="11" fill="#334155">{val:.2f} ms ({status})</text>')

    parts.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark exact top-k vector search.")
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--dim", type=int, default=DIM)
    parser.add_argument("--sizes", type=_parse_ints, default=[200, 1000, 3000])
    parser.add_argument("--ks", type=_parse_ints, default=[1, 5, 10, 50])
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/m5_vector.csv"))
    parser.add_argument("--chart", type=Path, default=Path("benchmarks/results/charts/m5_vector_latency.svg"))
    args = parser.parse_args()

    out_csv = args.output
    out_chart = args.chart
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    write_environment_json(out_csv.parent / "m5_environment.json")

    rng = random.Random(args.seed)
    query = [rng.uniform(-1.0, 1.0) for _ in range(args.dim)]
    rows: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        for size in args.sizes:
            records = [(f"v-{i:04d}", [rng.uniform(-1.0, 1.0) for _ in range(args.dim)]) for i in range(size)]
            with SmartRetailDB(Path(tmp) / f"vec_{size}") as db:
                store = VectorStore(db, "Vecs", dim=args.dim)
                for rid, vec in records:
                    store.add(rid, vec)
                for metric in ("cosine", "euclidean"):
                    for k in args.ks:
                        expected = full_scan_reference(records, query, k=k, metric=metric)
                        warm = store.search(query, k=k, metric=metric)
                        ok = (
                            [r.record_id for r in warm] == [r.record_id for r in expected]
                            and all(math.isclose(a.score, e.score, rel_tol=1e-9, abs_tol=1e-9) for a, e in zip(warm, expected))
                        )
                        assert ok, f"Mismatch for size={size}, metric={metric}, k={k}"
                        samples = []
                        for _ in range(args.repeats):
                            t0 = time.perf_counter()
                            store.search(query, k=k, metric=metric)
                            samples.append(time.perf_counter() - t0)
                        stats = summarize_timings_ms(samples)
                        rows.append({
                            "dataset_size": size,
                            "dim": args.dim,
                            "metric": metric,
                            "k": k,
                            **stats,
                            "correctness_ok": ok,
                        })

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["dataset_size", "dim", "metric", "k", "mean_ms", "median_ms", "p95_ms", "stdev_ms", "correctness_ok"],
        )
        writer.writeheader()
        writer.writerows(rows)
    _write_svg_chart(rows, out_chart, dim=args.dim, repeats=args.repeats)
    print(f"Wrote {len(rows)} rows to {out_csv} and chart to {out_chart}")


if __name__ == "__main__":
    main()
