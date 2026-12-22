"""Generate clean, labeled SVG bar charts from M3 benchmark CSV results (zero dependencies)."""
from __future__ import annotations

import csv
import html
from pathlib import Path

RESULTS_DIR = Path("benchmarks/results")
CHARTS_DIR = RESULTS_DIR / "charts"

_PALETTE = {
    "row": "#64748b",
    "table_scan": "#64748b",
    "vectorized": "#2563eb",
    "vectorized_scan": "#2563eb",
    "nested_loop": "#dc2626",
    "hash": "#16a34a",
    "vectorized_hash": "#0d9488",
    "index_nested_loop": "#f59e0b",
    "index_lookup": "#7c3aed",
    "index_range_scan": "#9333ea",
}


def _read_summary_rows(csv_path: Path) -> list[dict[str, str]]:
    with csv_path.open("r", encoding="utf-8") as f:
        return [row for row in csv.DictReader(f) if row.get("repeat") == "summary"]


def _write_bar_chart_svg(
    out_path: Path,
    title: str,
    subtitle: str,
    items: list[tuple[str, float, str, str]],  # (label, value_ms, color, note)
) -> None:
    width = 920
    label_w = 320
    chart_x = label_w + 12
    chart_w = 450
    row_h = 30
    top_pad = 78
    bottom_pad = 48
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="24" y="34" font-size="18" font-weight="700">{html.escape(title)}</text>',
        f'<text x="24" y="56" font-size="12" fill="#475569">{html.escape(subtitle)}</text>',
    ]

    # Subtle vertical gridlines (0%, 25%, 50%, 75%, 100%)
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        x = chart_x + frac * chart_w
        parts.append(
            f'<line x1="{x:.1f}" y1="{top_pad - 6}" x2="{x:.1f}" y2="{height - bottom_pad}" '
            f'stroke="#e2e8f0" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{x:.1f}" y="{height - bottom_pad + 18}" font-size="11" fill="#64748b" '
            f'text-anchor="middle">{max_val * frac:.2f}</text>'
        )
    parts.append(
        f'<text x="{chart_x + chart_w / 2:.1f}" y="{height - 12}" font-size="12" fill="#334155" '
        f'text-anchor="middle">Median latency (ms) — lower is faster</text>'
    )

    for idx, (label, val, color, note) in enumerate(items):
        y = top_pad + idx * row_h
        bar_w = max(2.0, (val / max_val) * chart_w)
        parts.append(
            f'<text x="{label_w}" y="{y + 18}" font-size="12" text-anchor="end">{html.escape(label)}</text>'
        )
        parts.append(
            f'<rect x="{chart_x}" y="{y + 5}" width="{bar_w:.1f}" height="18" rx="3" fill="{color}"/>'
        )
        text_val = f"{val:.3f} ms" + (f" {note}" if note else "")
        parts.append(
            f'<text x="{chart_x + bar_w + 8:.1f}" y="{y + 18}" font-size="11" fill="#1e293b">'
            f'{html.escape(text_val)}</text>'
        )

    parts.append("</svg>\n")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts), encoding="utf-8")


def main() -> None:
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Vectorized SELECT chart
    vec_rows = _read_summary_rows(RESULTS_DIR / "m3_vectorized.csv")
    vec_items = [
        (
            f"{r['layout']} / {r['query']} / {r['mode']}" + (f" (bs={r['batch_size']})" if r["batch_size"] else ""),
            float(r["median_ms"]),
            _PALETTE.get(r["mode"], "#334155"),
            "",
        )
        for r in vec_rows
    ]
    _write_bar_chart_svg(
        CHARTS_DIR / "m3_vectorized_latency.svg",
        "M3 Vectorized vs. Row-by-Row SELECT Latency",
        "5,000 rows, seed=42, 1 warm-up + 5 repeats (lower is better)",
        vec_items,
    )

    # 2. JOIN algorithms chart
    join_rows = _read_summary_rows(RESULTS_DIR / "m3_joins.csv")
    join_items = [
        (
            f"{r['distribution']} ({r['left_rows']}x{r['right_rows']}) — {r['algorithm']}",
            float(r["median_ms"]),
            _PALETTE.get(r["algorithm"], "#334155"),
            f"({r['matched_rows']} rows)",
        )
        for r in join_rows
    ]
    _write_bar_chart_svg(
        CHARTS_DIR / "m3_joins_latency.svg",
        "M3 INNER JOIN Algorithm Comparison",
        "nested_loop vs. hash vs. vectorized_hash vs. index_nested_loop (seed=42, warm-up + 5 repeats)",
        join_items,
    )

    # 3. Optimizer plan comparison chart
    opt_rows = _read_summary_rows(RESULTS_DIR / "m3_optimizer.csv")
    opt_items = [
        (
            f"{r['scenario']} — {r['plan_type']}",
            float(r["median_ms"]),
            _PALETTE.get(r["plan_type"], "#334155"),
            "★ selected" if r["selected"] == "True" else "",
        )
        for r in opt_rows
    ]
    _write_bar_chart_svg(
        CHARTS_DIR / "m3_optimizer_latency.svg",
        "M3 Cost-Based Optimizer: Selected vs. Alternative Plans",
        "★ marks the lowest-estimated-cost plan selected by CostBasedOptimizer (seed=42, warm-up + 5 repeats)",
        opt_items,
    )

    # 4. TPC-H subset chart
    tpch_rows = _read_summary_rows(RESULTS_DIR / "m3_tpch.csv")
    tpch_items = [
        (
            f"{r['query']} — {r['plan_type']}",
            float(r["median_ms"]),
            _PALETTE.get(r["plan_type"], "#334155"),
            "★ selected" if r["selected"] == "True" else "",
        )
        for r in tpch_rows
    ]
    _write_bar_chart_svg(
        CHARTS_DIR / "m3_tpch_latency.svg",
        "M3 TPC-H Subset Query Latency by Execution Plan",
        "200 customers, 600 orders, 200 parts, 1,800 lineitems (row layout, seed=42, warm-up + 5 repeats)",
        tpch_items,
    )

    print(f"Generated 4 SVG charts in {CHARTS_DIR}/")


if __name__ == "__main__":
    main()
