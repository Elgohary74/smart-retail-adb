"""Generate labeled pure-Python SVG latency charts for M1 and M2 benchmarks (Issue #23)."""
from __future__ import annotations

import csv
import html
from pathlib import Path

RESULTS_DIR = Path("benchmarks/results")
CHARTS_DIR = RESULTS_DIR / "charts"


def _write_bar_chart_svg(
    out_path: Path,
    title: str,
    subtitle: str,
    items: list[tuple[str, float, str, str]],  # (label, value_ms, color, note)
) -> None:
    width = 920
    label_w = 290
    chart_x = label_w + 12
    chart_w = 430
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
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        x = chart_x + frac * chart_w
        parts.append(
            f'<line x1="{x:.1f}" y1="{top_pad - 6}" x2="{x:.1f}" y2="{height - bottom_pad}" stroke="#e2e8f0"/>'
        )
        parts.append(
            f'<text x="{x:.1f}" y="{height - bottom_pad + 18}" font-size="11" fill="#64748b" '
            f'text-anchor="middle">{max_val * frac:.1f}</text>'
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
        text_val = f"{val:.2f} ms" + (f" {note}" if note else "")
        parts.append(
            f'<text x="{chart_x + bar_w + 6:.1f}" y="{y + 18}" font-size="11" fill="#334155">{html.escape(text_val)}</text>'
        )
    parts.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def generate_m1_chart() -> Path:
    colors = {
        "buffer_policy": "#2563eb",
        "projection_scan": "#16a34a",
        "point_lookup": "#d97706",
        "backend_insert": "#7c3aed",
    }
    items: list[tuple[str, float, str, str]] = []
    with (RESULTS_DIR / "m1_storage.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            suite = row["suite"]
            note = f"(hit={float(row['hit_rate']) * 100:.1f}%)" if suite == "buffer_policy" else f"({float(row['ops_per_sec']):.0f} ops/s)"
            items.append((
                f"{suite} / {row['variant']}",
                float(row["median_ms"]),
                colors.get(suite, "#64748b"),
                note,
            ))
    out = CHARTS_DIR / "m1_storage_latency.svg"
    _write_bar_chart_svg(
        out,
        "M1 Storage Engine Latency (seed=42, 5 repeats)",
        "Median wall-clock latency (ms) after 1 warm-up across buffer policies, layouts, and backends",
        items,
    )
    return out


def generate_m2_chart() -> Path:
    colors = {
        "full_scan": "#64748b",
        "BPLUS": "#2563eb",
        "LSM": "#16a34a",
    }
    keep = {"engine_read", "engine_write", "point", "range", "read_heavy", "write_heavy"}
    items: list[tuple[str, float, str, str]] = []
    with (RESULTS_DIR / "m2_indexes.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            scenario = row["scenario"]
            if scenario not in keep:
                continue
            variant = row["variant"]
            items.append((
                f"{scenario} / {variant}",
                float(row["median_ms"]),
                colors.get(variant, "#64748b"),
                f"({float(row['ops_per_sec']):.0f} ops/s)",
            ))
    out = CHARTS_DIR / "m2_indexes_latency.svg"
    _write_bar_chart_svg(
        out,
        "M2 Indexing: B+ Tree vs LSM vs Full Scan (seed=42, 5 repeats)",
        "Median wall-clock latency (ms) after 1 warm-up (index build omitted to keep query bars readable)",
        items,
    )
    return out


def main() -> None:
    m1 = generate_m1_chart()
    m2 = generate_m2_chart()
    print(f"Generated {m1} and {m2}")


if __name__ == "__main__":
    main()
