"""Reproducible benchmark for M5 sharding, Raft replication, failover, and 2PC."""
from __future__ import annotations

import argparse
import csv
import html
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmarks.metrics import summarize_timings_ms, write_environment_json
from smartdb import SmartRetailDB
from smartdb.distributed import (
    DatabaseNode,
    InMemoryTransport,
    NodeConfig,
    RaftCluster,
    RaftNode,
    ShardedCluster,
    TwoPhaseCommitCoordinator,
    TwoPhaseParticipant,
)
from smartdb.txn.errors import SimulatedCrash

REPEATS = 5
SHARD_OPS = 60
RAFT_WRITES = 30
TXN_COUNT = 20


def _make_row(suite: str, variant: str, nodes: int, ops: int, samples: list[float], ok: bool) -> dict[str, object]:
    stats = summarize_timings_ms(samples)
    ops_per_sec = round((ops * 1000.0) / stats["mean_ms"], 1) if stats["mean_ms"] > 0 else 0.0
    return {
        "suite": suite,
        "variant": variant,
        "nodes": nodes,
        "ops": ops,
        **stats,
        "ops_per_sec": ops_per_sec,
        "correctness_ok": ok,
    }


def bench_sharding(*, repeats: int = REPEATS, shard_ops: int = SHARD_OPS) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for count in (1, 2, 4):
        write_samples, read_samples = [], []
        ok = True
        for run in range(repeats + 1):  # 1 warm-up + repeats
            with tempfile.TemporaryDirectory() as tmp:
                transport = InMemoryTransport()
                nodes: dict[str, DatabaseNode] = {}
                for i in range(count):
                    nid = f"n{i}"
                    node = DatabaseNode(NodeConfig(nid, data_dir=Path(tmp) / nid), transport)
                    node.start()
                    transport.register(node)
                    nodes[nid] = node
                try:
                    cluster = ShardedCluster(nodes, transport)
                    cluster.create_table("Products", [("product_id", "INT"), ("name", "STR"), ("price", "FLOAT")])
                    t0 = time.perf_counter()
                    for pid in range(shard_ops):
                        cluster.insert("Products", {"product_id": pid, "name": f"P{pid}", "price": float(pid)})
                    w_elapsed = time.perf_counter() - t0

                    t1 = time.perf_counter()
                    found = 0
                    for pid in range(shard_ops):
                        if cluster.get("Products", pid):
                            found += 1
                    r_elapsed = time.perf_counter() - t1
                    if found != shard_ops:
                        ok = False
                    if run > 0:
                        write_samples.append(w_elapsed)
                        read_samples.append(r_elapsed)
                finally:
                    for node in nodes.values():
                        node.stop()
        assert ok, f"Sharding correctness failed for nodes={count}"
        rows.append(_make_row("sharding_write", f"{count}_nodes", count, shard_ops, write_samples, ok))
        rows.append(_make_row("sharding_read", f"{count}_nodes", count, shard_ops, read_samples, ok))
    return rows


def bench_raft(*, repeats: int = REPEATS, raft_writes: int = RAFT_WRITES) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for size in (3, 5):
        samples = []
        ok = True
        for run in range(repeats + 1):
            with tempfile.TemporaryDirectory() as tmp:
                transport = InMemoryTransport()
                ids = [f"r{i}" for i in range(size)]
                rnodes: list[RaftNode] = []
                for nid in ids:
                    dbn = DatabaseNode(NodeConfig(nid, data_dir=Path(tmp) / nid), transport)
                    dbn.start()
                    transport.register(dbn)
                    rnodes.append(RaftNode(nid, ids, dbn, transport))
                try:
                    cluster = RaftCluster(rnodes)
                    cluster.elect_leader("r0")
                    cluster.submit({
                        "op": "create_table",
                        "table": "Products",
                        "fields": [("product_id", "INT"), ("name", "STR")],
                    })
                    t0 = time.perf_counter()
                    for pid in range(raft_writes):
                        cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": pid, "name": f"P{pid}"}})
                    elapsed = time.perf_counter() - t0
                    counts = [len(rn.db_node.db.execute("SELECT * FROM Products")) for rn in rnodes]  # type: ignore[union-attr]
                    if counts != [raft_writes] * size:
                        ok = False
                    if run > 0:
                        samples.append(elapsed)
                finally:
                    for rn in rnodes:
                        rn.db_node.stop()
        assert ok, f"Raft replication mismatch for size={size}"
        rows.append(_make_row("raft_replication", f"{size}_replicas", size, raft_writes, samples, ok))

    # Leader failover + post-failover write + old leader restart catch-up
    fail_samples = []
    ok = True
    for run in range(repeats + 1):
        with tempfile.TemporaryDirectory() as tmp:
            transport = InMemoryTransport()
            ids = ["r0", "r1", "r2"]
            rnodes = []
            for nid in ids:
                dbn = DatabaseNode(NodeConfig(nid, data_dir=Path(tmp) / nid), transport)
                dbn.start()
                transport.register(dbn)
                rnodes.append(RaftNode(nid, ids, dbn, transport))
            try:
                cluster = RaftCluster(rnodes)
                old_leader = cluster.elect_leader("r0")
                cluster.submit({"op": "create_table", "table": "Products", "fields": [("product_id", "INT"), ("name", "STR")]})
                cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 1, "name": "Before"}})

                t0 = time.perf_counter()
                transport.stop_node(old_leader.node_id)
                old_leader.db_node.stop()
                new_leader = cluster.elect_leader("r1")
                cluster.submit({"op": "insert", "table": "Products", "record": {"product_id": 2, "name": "After"}})
                old_leader.restart()
                transport.start_node(old_leader.node_id)
                new_leader.heartbeat()
                elapsed = time.perf_counter() - t0

                pids = sorted(r["product_id"] for r in old_leader.db_node.db.execute("SELECT * FROM Products"))  # type: ignore[union-attr]
                if pids != [1, 2]:
                    ok = False
                if run > 0:
                    fail_samples.append(elapsed)
            finally:
                for rn in rnodes:
                    rn.db_node.stop()
    assert ok, "Raft failover verification failed"
    rows.append(_make_row("raft_failover", "3_replicas", 3, 1, fail_samples, ok))
    return rows


def bench_2pc(*, repeats: int = REPEATS, txn_count: int = TXN_COUNT) -> list[dict[str, object]]:
    local_samples, tpc_samples, rec_samples = [], [], []
    ok = True
    for run in range(repeats + 1):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            # Single-node baseline
            with SmartRetailDB(base / "local") as db:
                db.create_table("Orders", [("order_id", "INT"), ("status", "STR")])
                db.create_table("Inventory", [("product_id", "INT"), ("qty", "INT")])
                t0 = time.perf_counter()
                for i in range(txn_count):
                    with db.begin() as tx:
                        tx.insert("Orders", {"order_id": i, "status": "NEW"})
                        tx.insert("Inventory", {"product_id": i, "qty": 10})
                l_elapsed = time.perf_counter() - t0
                if len(db.execute("SELECT * FROM Orders")) != txn_count:
                    ok = False

            # Two-shard 2PC + crash recovery
            transport = InMemoryTransport()
            nodes: dict[str, DatabaseNode] = {}
            participants: dict[str, TwoPhaseParticipant] = {}
            for i in range(2):
                nid = f"s{i}"
                node = DatabaseNode(NodeConfig(nid, data_dir=base / nid), transport)
                node.start()
                transport.register(node)
                nodes[nid] = node
                participants[nid] = TwoPhaseParticipant(node)
            try:
                cluster = ShardedCluster(nodes, transport)
                cluster.create_table("Orders", [("order_id", "INT"), ("status", "STR")])
                cluster.create_table("Inventory", [("product_id", "INT"), ("qty", "INT")])
                coord = TwoPhaseCommitCoordinator(cluster, log_dir=base / "coord", max_retries=1)

                t1 = time.perf_counter()
                for i in range(txn_count):
                    res = coord.execute({
                        "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": i, "status": "NEW"}}],
                        "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": i, "qty": 10}}],
                    })
                    if res.state != "COMMITTED":
                        ok = False
                tpc_elapsed = time.perf_counter() - t1

                # Coordinator crash after commit decision + participant restart + recovery
                try:
                    coord.execute({
                        "s0": [{"op": "insert", "table": "Orders", "record": {"order_id": 999, "status": "RECOVERED"}}],
                        "s1": [{"op": "insert", "table": "Inventory", "record": {"product_id": 999, "qty": 1}}],
                    }, tx_id="tx-crash", crash_point="after_commit_decision")
                except SimulatedCrash:
                    pass
                t2 = time.perf_counter()
                nodes["s0"].restart()
                participants["s0"].reload()
                coord2 = TwoPhaseCommitCoordinator(cluster, log_dir=base / "coord")
                rec = coord2.recover()
                rec_elapsed = time.perf_counter() - t2
                if not rec or rec[0].state != "COMMITTED":
                    ok = False
                if len(nodes["s0"].db.execute("SELECT * FROM Orders")) != txn_count + 1:  # type: ignore[union-attr]
                    ok = False
            finally:
                for node in nodes.values():
                    node.stop()

            if run > 0:
                local_samples.append(l_elapsed)
                tpc_samples.append(tpc_elapsed)
                rec_samples.append(rec_elapsed)

    assert ok, "2PC benchmark verification failed"
    return [
        _make_row("txn_2pc_vs_local", "local_1_node", 1, txn_count, local_samples, ok),
        _make_row("txn_2pc_vs_local", "2pc_2_shards", 2, txn_count, tpc_samples, ok),
        _make_row("txn_2pc_recovery", "crash_after_commit", 2, 1, rec_samples, ok),
    ]


def _write_svg_chart(rows: list[dict[str, object]], out_path: Path) -> None:
    colors = {
        "sharding_write": "#2563eb",
        "sharding_read": "#0ea5e9",
        "raft_replication": "#16a34a",
        "raft_failover": "#d97706",
        "txn_2pc_vs_local": "#9333ea",
        "txn_2pc_recovery": "#dc2626",
    }
    items = [
        (
            f"{r['suite']} / {r['variant']}",
            float(r["median_ms"]),
            colors.get(str(r["suite"]), "#64748b"),
            f"({float(r['ops_per_sec']):.0f} ops/s, {'OK' if r['correctness_ok'] else 'FAIL'})",
        )
        for r in rows
    ]
    width, label_w, chart_w, row_h, top_pad, bottom_pad = 940, 310, 420, 30, 74, 46
    chart_x = label_w + 12
    height = top_pad + len(items) * row_h + bottom_pad
    max_val = max((v for _, v, _, _ in items), default=1.0) or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;fill:#0f172a}</style>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        '<text x="24" y="34" font-size="18" font-weight="700">M5 Distributed Systems: Sharding, Raft, Failover &amp; 2PC</text>',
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
    parser = argparse.ArgumentParser(description="Benchmark M5 sharding, Raft, failover, and 2PC.")
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--shard-ops", type=int, default=SHARD_OPS)
    parser.add_argument("--raft-writes", type=int, default=RAFT_WRITES)
    parser.add_argument("--txn-count", type=int, default=TXN_COUNT)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/m5_distributed.csv"))
    parser.add_argument("--chart", type=Path, default=Path("benchmarks/results/charts/m5_distributed_latency.svg"))
    args = parser.parse_args()

    out_csv = args.output
    out_chart = args.chart
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    write_environment_json(out_csv.parent / "m5_environment.json")

    rows = (
        bench_sharding(repeats=args.repeats, shard_ops=args.shard_ops)
        + bench_raft(repeats=args.repeats, raft_writes=args.raft_writes)
        + bench_2pc(repeats=args.repeats, txn_count=args.txn_count)
    )
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    _write_svg_chart(rows, out_chart)
    for r in rows:
        print(f"{r['suite']:<18} {r['variant']:<18} median={r['median_ms']:>7.2f} ms ops/s={r['ops_per_sec']:>7.1f} ok={r['correctness_ok']}")
    print(f"Wrote {len(rows)} rows to {out_csv} and chart to {out_chart}")


if __name__ == "__main__":
    main()
