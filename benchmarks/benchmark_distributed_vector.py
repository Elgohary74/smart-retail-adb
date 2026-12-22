"""Reproducible benchmark for distributed exact top-k vector search (Issue #19)."""
from __future__ import annotations

import csv
import random
import tempfile
import time
from pathlib import Path

from benchmarks.metrics import summarize_timings_ms
from smartdb import DistributedVectorStore
from smartdb.distributed import DatabaseNode, InMemoryTransport, NodeConfig, ShardedCluster

SEED = 42
DATASET_SIZE = 600
DIM = 16
K = 10
REPEATS = 5


def main() -> None:
    out_csv = Path("benchmarks/results/m5_distributed_vector.csv")
    out_csv.parent.mkdir(parents=True, exist_ok=True)

    rng = random.Random(SEED)
    records = [(f"v-{i:04d}", [rng.uniform(-1.0, 1.0) for _ in range(DIM)]) for i in range(DATASET_SIZE)]
    query = [rng.uniform(-1.0, 1.0) for _ in range(DIM)]
    rows: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        for node_count in (1, 2, 4):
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
                store = DistributedVectorStore(cluster, "Vecs", dim=DIM)
                for rid, vec in records:
                    store.add(rid, vec)
                for metric in ("cosine", "euclidean"):
                    # 1 warm-up + REPEATS measured runs
                    store.search(query, k=K, metric=metric)
                    samples = []
                    for _ in range(REPEATS):
                        t0 = time.perf_counter()
                        store.search(query, k=K, metric=metric)
                        samples.append(time.perf_counter() - t0)
                    stats = summarize_timings_ms(samples)
                    qps = round(1000.0 / stats["mean_ms"], 2) if stats["mean_ms"] > 0 else 0.0
                    rows.append({
                        "node_count": node_count,
                        "dataset_size": DATASET_SIZE,
                        "dim": DIM,
                        "metric": metric,
                        "k": K,
                        **stats,
                        "queries_per_sec": qps,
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
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {out_csv}")


if __name__ == "__main__":
    main()
