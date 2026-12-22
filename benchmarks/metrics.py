"""Shared timing statistics and environment capture for M3 benchmarks."""
from __future__ import annotations

import json
import math
import os
import platform
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _linux_cpu_model() -> str:
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        for line in cpuinfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.lower().startswith("model name") and ":" in line:
                return line.split(":", 1)[1].strip()
    return platform.processor() or "unknown"


def _linux_ram_gb() -> float | None:
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2:
                    kb = int(parts[1])
                    return round(kb / (1024 * 1024), 2)
    return None


def collect_environment_info() -> dict[str, Any]:
    """Capture machine, OS, and Python runtime metadata for reproducible benchmarks."""
    return {
        "os": platform.platform(),
        "machine": platform.machine(),
        "python_version": sys.version.split()[0],
        "cpu_model": _linux_cpu_model(),
        "cpu_cores": os.cpu_count(),
        "ram_gb": _linux_ram_gb(),
        "recorded_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def write_environment_json(path: str | Path = "benchmarks/results/m3_environment.json") -> Path:
    """Write benchmark environment metadata to disk as formatted JSON."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(collect_environment_info(), indent=2) + "\n", encoding="utf-8")
    return target


def summarize_timings_ms(samples_seconds: list[float]) -> dict[str, float]:
    """Convert elapsed-second samples into mean/median/p95/stdev in milliseconds."""
    if not samples_seconds:
        raise ValueError("samples_seconds must be non-empty")
    ms = sorted(s * 1000.0 for s in samples_seconds)
    p95_idx = min(len(ms) - 1, max(0, math.ceil(0.95 * len(ms)) - 1))
    stdev = statistics.stdev(ms) if len(ms) >= 2 else 0.0
    return {
        "mean_ms": round(statistics.mean(ms), 4),
        "median_ms": round(statistics.median(ms), 4),
        "p95_ms": round(ms[p95_idx], 4),
        "stdev_ms": round(stdev, 4),
    }
