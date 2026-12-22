"""Reproducible benchmark for exact top-k vector search (Issue #17)."""
from __future__ import annotations

import csv
import html
import math
import random
import tempfile
import time
from pathlib import Path

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB, VectorStore, full_scan_reference

SEED = 42
DIM = 16
REPEATS = 5


def _write_svg_chart(rows: list[dict[str, object]], out_path: Path) -> None:
    colors = {"cosine": "#2563eb", "euclidean": "#16a34a"}
    selected = [r for r in rows if r["k"] == 10]
    items = [
        (
            f"N={r['dataset_size']} / {r['metric']} (k=10)",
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
        '<text x="24" y="34" font-size="18" font-weight="700">M5 Exact Top-k Vector Search Latency (dim=16, k=10)</text>',
        '<text x="24" y="54" font-size="12" fill="#475569">Median wall-clock latency (ms) over 5 measured repeats after 1 warm-up (lower is faster)</text>',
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
    out_csv = Path("benchmarks/results/m5_vector.csv")
    out_chart = Path("benchmarks/results/charts/m5_vector_latency.svg")
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    write_environment_json("benchmarks/results/m5_environment.json")

    rng = random.Random(SEED)
    query = [rng.uniform(-1.0, 1.0) for _ in range(DIM)]
    rows: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        for size in (200, 1000, 3000):
            records = [(f"v-{i:04d}", [rng.uniform(-1.0, 1.0) for _ in range(DIM)]) for i in range(size)]
            with SmartRetailDB(Path(tmp) / f"vec_{size}") as db:
                store = VectorStore(db, "Vecs", dim=DIM)
                for rid, vec in records:
                    store.add(rid, vec)
                for metric in ("cosine", "euclidean"):
                    for k in (1, 5, 10, 50):
                        expected = full_scan_reference(records, query, k=k, metric=metric)
                        warm = store.search(query, k=k, metric=metric)
                        ok = (
                            [r.record_id for r in warm] == [r.record_id for r in expected]
                            and all(math.isclose(a.score, e.score, rel_tol=1e-9, abs_tol=1e-9) for a, e in zip(warm, expected))
                        )
                        assert ok, f"Mismatch for size={size}, metric={metric}, k={k}"
                        samples = []
                        for _ in range(REPEATS):
                            t0 = time.perf_counter()
                            store.search(query, k=k, metric=metric)
                            samples.append(time.perf_counter() - t0)
                        stats = summarize_timings_ms(samples)
                        rows.append({
                            "dataset_size": size,
                            "dim": DIM,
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
    _write_svg_chart(rows, out_chart)
    print(f"Wrote {len(rows)} rows to {out_csv} and chart to {out_chart}")


if __name__ == "__main__":
    main()
