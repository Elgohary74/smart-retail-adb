"""Benchmark Bonus M7: HashTextEmbedder, IVFIndex ANN vs Exact top-k, and Hybrid search (#25)."""
from __future__ import annotations

import argparse
import csv
import html
import math
import random
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import HashTextEmbedder, IVFIndex, SmartRetailDB, VectorStore, recall_at_k

CATEGORIES = ("Electronics", "Accessories", "Home", "Office")


def _parse_ints(raw: str) -> list[int]:
    values = [int(part.strip()) for part in raw.split(",") if part.strip()]
    if not values or any(v <= 0 for v in values):
        raise argparse.ArgumentTypeError("must be comma-separated positive integers")
    return values


def _make_clustered_vectors(rng: random.Random, size: int, dim: int, n_clusters: int) -> list[tuple[str, list[float], dict[str, object]]]:
    centers = [[rng.uniform(-1.0, 1.0) for _ in range(dim)] for _ in range(n_clusters)]
    records: list[tuple[str, list[float], dict[str, object]]] = []
    for i in range(size):
        cid = i % n_clusters
        center = centers[cid]
        vec = [c + rng.gauss(0.0, 0.12) for c in center]
        norm = math.sqrt(sum(x * x for x in vec)) or 1.0
        vec = [x / norm for x in vec]
        meta = {"category": CATEGORIES[cid % len(CATEGORIES)], "price": round(rng.uniform(10.0, 300.0), 2)}
        records.append((f"p-{i:04d}", vec, meta))
    return records


def _write_svg_chart(rows: list[dict[str, object]], out_path: Path, *, k: int, repeats: int) -> None:
    max_size = max(int(r["dataset_size"]) for r in rows)
    chart_rows = [r for r in rows if int(r["dataset_size"]) == max_size and r["scenario"] in {"exact", "ivf"}]
    items: list[tuple[str, float, str, str]] = []
    for r in chart_rows:
        if r["scenario"] == "exact":
            label = f"Exact baseline (N={max_size})"
            color = "#64748b"
            note = f"(Recall@{k}=1.00, {float(r['queries_per_sec']):.0f} QPS)"
        else:
            label = f"IVF n_probe={r['n_probe']}/{r['n_lists']}"
            color = "#2563eb" if float(r["recall_at_k"]) >= 0.9 else "#f59e0b"
            note = f"(Recall@{k}={float(r['recall_at_k']):.2f}, {float(r['speedup_vs_exact']):.2f}x)"
        items.append((label, float(r["median_ms"]), color, note))

    width, label_w, chart_w, row_h, top_pad, bottom_pad = 920, 260, 420, 30, 78, 46
    chart_x = label_w + 12
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="24" y="34" font-size="18" font-weight="700">M7 Bonus IVF ANN vs Exact Top-{k} (N={max_size})</text>',
        f'<text x="24" y="56" font-size="12" fill="#475569">Median search latency (ms) over {repeats} repeats after 1 warm-up with Recall@{k} vs exact baseline</text>',
    ]
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        x = chart_x + frac * chart_w
        parts.append(f'<line x1="{x:.1f}" y1="{top_pad - 6}" x2="{x:.1f}" y2="{height - bottom_pad}" stroke="#e2e8f0"/>')
        parts.append(f'<text x="{x:.1f}" y="{height - bottom_pad + 18}" font-size="11" fill="#64748b" text-anchor="middle">{max_val * frac:.2f}</text>')
    parts.append(f'<text x="{chart_x + chart_w / 2:.1f}" y="{height - 12}" font-size="12" fill="#334155" text-anchor="middle">Median latency (ms) — lower is faster</text>')

    for idx, (label, val, color, note) in enumerate(items):
        y = top_pad + idx * row_h
        bar_w = max(2.0, (val / max_val) * chart_w)
        parts.append(f'<text x="{label_w}" y="{y + 18}" font-size="12" text-anchor="end">{html.escape(label)}</text>')
        parts.append(f'<rect x="{chart_x}" y="{y + 5}" width="{bar_w:.1f}" height="18" rx="3" fill="{color}"/>')
        parts.append(f'<text x="{chart_x + bar_w + 6:.1f}" y="{y + 18}" font-size="11" fill="#334155">{val:.3f} ms {html.escape(note)}</text>')

    parts.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Bonus M7 IVF ANN vs Exact top-k search.")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dim", type=int, default=16)
    parser.add_argument("--sizes", type=_parse_ints, default=[500, 2000, 4000])
    parser.add_argument("--n-lists", type=int, default=32)
    parser.add_argument("--n-probes", type=_parse_ints, default=[1, 2, 4, 8, 16, 32])
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/m7_ann.csv"))
    parser.add_argument("--chart", type=Path, default=Path("benchmarks/results/charts/m7_ann_recall_latency.svg"))
    args = parser.parse_args()

    out_csv: Path = args.output
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    write_environment_json(out_csv.parent / "m7_environment.json")

    # 1. Measure embedding inference time separately from retrieval
    embedder = HashTextEmbedder(dim=args.dim)
    sample_texts = [
        f"{CATEGORIES[i % len(CATEGORIES)]} wireless ergonomic product item {i} fast charging"
        for i in range(500)
    ]
    _, embed_secs = embedder.embed_batch(sample_texts)
    embed_ms = round(embed_secs * 1000.0, 4)

    rng = random.Random(args.seed)
    rows: list[dict[str, object]] = []
    rows.append({
        "scenario": "embedding_batch",
        "dataset_size": len(sample_texts),
        "dim": args.dim,
        "n_lists": 0,
        "n_probe": 0,
        "k": 0,
        "recall_at_k": 1.0,
        "mean_ms": embed_ms,
        "median_ms": embed_ms,
        "p95_ms": embed_ms,
        "stdev_ms": 0.0,
        "queries_per_sec": round(len(sample_texts) / embed_secs, 1) if embed_secs > 0 else 0.0,
        "speedup_vs_exact": 1.0,
        "index_build_ms": 0.0,
        "index_size_bytes": 0,
        "memory_kb": 0.0,
        "correctness_ok": True,
    })

    with tempfile.TemporaryDirectory() as tmp:
        for size in args.sizes:
            n_lists = min(args.n_lists, size)
            records = _make_clustered_vectors(rng, size, args.dim, n_lists)
            queries = [records[rng.randrange(size)][1] for _ in range(10)]
            with SmartRetailDB(Path(tmp) / f"ann_{size}") as db:
                store = VectorStore(db, "ProductsVec", dim=args.dim)
                for rid, vec, meta in records:
                    store.add(rid, vec, meta)

                # Measure exact baseline
                exact_results = [store.search(q, k=args.k, metric="cosine") for q in queries]
                exact_samples = []
                for _ in range(args.repeats):
                    t0 = time.perf_counter()
                    for q in queries:
                        store.search(q, k=args.k, metric="cosine")
                    exact_samples.append((time.perf_counter() - t0) / len(queries))
                exact_stats = summarize_timings_ms(exact_samples)
                exact_qps = round(1000.0 / exact_stats["mean_ms"], 1) if exact_stats["mean_ms"] > 0 else 0.0
                rows.append({
                    "scenario": "exact",
                    "dataset_size": size,
                    "dim": args.dim,
                    "n_lists": 0,
                    "n_probe": 0,
                    "k": args.k,
                    "recall_at_k": 1.0,
                    **exact_stats,
                    "queries_per_sec": exact_qps,
                    "speedup_vs_exact": 1.0,
                    "index_build_ms": 0.0,
                    "index_size_bytes": 0,
                    "memory_kb": 0.0,
                    "correctness_ok": True,
                })

                # Build IVF index & measure build time, disk size, and peak memory
                tracemalloc.start()
                ivf = IVFIndex(store, n_lists=n_lists, max_iter=10, seed=args.seed, metric="cosine")
                build_info = ivf.build()
                _, peak_bytes = tracemalloc.get_traced_memory()
                tracemalloc.stop()
                memory_kb = round(peak_bytes / 1024.0, 2)

                probes = sorted({min(p, n_lists) for p in args.n_probes})
                for n_probe in probes:
                    approx_results = [ivf.search(q, k=args.k, n_probe=n_probe) for q in queries]
                    avg_recall = sum(
                        recall_at_k(a, e, args.k) for a, e in zip(approx_results, exact_results)
                    ) / len(queries)
                    if n_probe == n_lists:
                        assert math.isclose(avg_recall, 1.0, abs_tol=1e-9), (
                            f"Expected Recall@{args.k}=1.0 when n_probe==n_lists ({n_lists}), got {avg_recall}"
                        )
                    samples = []
                    for _ in range(args.repeats):
                        t0 = time.perf_counter()
                        for q in queries:
                            ivf.search(q, k=args.k, n_probe=n_probe)
                        samples.append((time.perf_counter() - t0) / len(queries))
                    st = summarize_timings_ms(samples)
                    qps = round(1000.0 / st["mean_ms"], 1) if st["mean_ms"] > 0 else 0.0
                    speedup = round(exact_stats["median_ms"] / st["median_ms"], 2) if st["median_ms"] > 0 else 0.0
                    rows.append({
                        "scenario": "ivf",
                        "dataset_size": size,
                        "dim": args.dim,
                        "n_lists": n_lists,
                        "n_probe": n_probe,
                        "k": args.k,
                        "recall_at_k": round(avg_recall, 4),
                        **st,
                        "queries_per_sec": qps,
                        "speedup_vs_exact": speedup,
                        "index_build_ms": build_info["build_ms"],
                        "index_size_bytes": build_info["index_size_bytes"],
                        "memory_kb": memory_kb,
                        "correctness_ok": True,
                    })

                # Hybrid SQL-filtered search comparison (Electronics & price <= 150)
                where_sql = "category = ? AND price <= ?"
                where_params = ["Electronics", 150.0]
                exact_filt = [store.search(q, k=args.k, where=where_sql, params=where_params) for q in queries]
                ivf_filt_full = [
                    ivf.search(q, k=args.k, n_probe=n_lists, where=where_sql, params=where_params) for q in queries
                ]
                filt_recall = sum(
                    recall_at_k(a, e, args.k) for a, e in zip(ivf_filt_full, exact_filt)
                ) / len(queries)
                assert math.isclose(filt_recall, 1.0, abs_tol=1e-9), f"Hybrid recall mismatch: {filt_recall}"
                h_samples = []
                for _ in range(args.repeats):
                    t0 = time.perf_counter()
                    for q in queries:
                        ivf.search(q, k=args.k, n_probe=min(4, n_lists), where=where_sql, params=where_params)
                    h_samples.append((time.perf_counter() - t0) / len(queries))
                h_approx = [
                    ivf.search(q, k=args.k, n_probe=min(4, n_lists), where=where_sql, params=where_params)
                    for q in queries
                ]
                h_recall = sum(recall_at_k(a, e, args.k) for a, e in zip(h_approx, exact_filt)) / len(queries)
                h_st = summarize_timings_ms(h_samples)
                rows.append({
                    "scenario": "hybrid_filter",
                    "dataset_size": size,
                    "dim": args.dim,
                    "n_lists": n_lists,
                    "n_probe": min(4, n_lists),
                    "k": args.k,
                    "recall_at_k": round(h_recall, 4),
                    **h_st,
                    "queries_per_sec": round(1000.0 / h_st["mean_ms"], 1) if h_st["mean_ms"] > 0 else 0.0,
                    "speedup_vs_exact": round(exact_stats["median_ms"] / h_st["median_ms"], 2) if h_st["median_ms"] > 0 else 0.0,
                    "index_build_ms": build_info["build_ms"],
                    "index_size_bytes": build_info["index_size_bytes"],
                    "memory_kb": memory_kb,
                    "correctness_ok": True,
                })

    fieldnames = list(rows[0].keys())
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    _write_svg_chart(rows, args.chart, k=args.k, repeats=args.repeats)
    print(f"Wrote {len(rows)} rows to {out_csv} and chart to {args.chart}")


if __name__ == "__main__":
    main()
