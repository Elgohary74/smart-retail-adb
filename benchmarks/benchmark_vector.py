"""Reproducible benchmark for exact top-k vector search (Issue #17)."""
from __future__ import annotations

import csv
import random
import tempfile
import time
from pathlib import Path

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB, VectorStore

SEED = 42
DIM = 16
REPEATS = 5


def main() -> None:
    out_csv = Path("benchmarks/results/m5_vector.csv")
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    write_environment_json("benchmarks/results/m5_environment.json")

    rng = random.Random(SEED)
    query = [rng.uniform(-1.0, 1.0) for _ in range(DIM)]
    rows: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        for size in (200, 1000, 3000):
            with SmartRetailDB(Path(tmp) / f"vec_{size}") as db:
                store = VectorStore(db, "Vecs", dim=DIM)
                for i in range(size):
                    store.add(f"v-{i:04d}", [rng.uniform(-1.0, 1.0) for _ in range(DIM)])
                for metric in ("cosine", "euclidean"):
                    for k in (1, 5, 10, 50):
                        # 1 warm-up + REPEATS measured runs
                        store.search(query, k=k, metric=metric)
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
                        })

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["dataset_size", "dim", "metric", "k", "mean_ms", "median_ms", "p95_ms", "stdev_ms"],
        )
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {out_csv}")


if __name__ == "__main__":
    main()
