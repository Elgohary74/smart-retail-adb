# Distributed SmartDB Architecture (Milestone 5)

This document explains the distributed database layer added in Milestone 5. All components are built with the Python standard library only and reuse the existing `SmartRetailDB` storage, query, and transaction engine on every node.

## 1. Architecture & Node Roles

```mermaid
flowchart LR
    Client["Client / Coordinator"] -->|RPCMessage JSON| Transport["Transport (InMemory / HTTP)"]
    Transport --> N1["DatabaseNode (node-1)\nSmartRetailDB"]
    Transport --> N2["DatabaseNode (node-2)\nSmartRetailDB"]
    Transport --> N3["DatabaseNode (node-3)\nSmartRetailDB"]
```

- **Storage node (`DatabaseNode`)**: Owns one local `SmartRetailDB` directory (`catalog.json`, `tables/`, `indexes/`, `wal/`). Exposes storage actions (`ping`, `status`, `create_table`, `insert`, `scan`, `update`, `delete`) and lets later modules register Raft, 2PC, and vector RPC handlers via `register_handler()`.
- **Cluster membership (`ClusterConfig`, `NodeConfig`)**: Static list of nodes with unique `node_id`, `host`, `port`, `data_dir`, and `role`.
- **Transport (`Transport`)**:
  - `InMemoryTransport`: Fast deterministic transport for unit tests, with fault injection (`stop_node`, `start_node`, `partition`, `heal`).
  - `HttpNodeServer` + `HttpTransport`: Real localhost JSON-over-HTTP (`POST /rpc`) using stdlib `http.server.ThreadingHTTPServer` and `urllib.request`.

## 2. Message Formats & Error Handling

Every request is an `RPCMessage`:

```json
{
  "action": "insert",
  "payload": {"table": "Products", "record": {"product_id": 1, "name": "Milk"}},
  "sender": "client",
  "request_id": "a1b2c3d4e5f6"
}
```

Every response is an `RPCResponse`:

```json
{"ok": true, "data": {"locator": [0, 0]}, "error": null, "error_type": null}
```

Controlled exceptions (all inherit from `SmartDBError`):
- `DistributedError`: Base class for distributed failures.
- `NodeUnavailableError`: Node is stopped, unknown, unreachable, or partitioned.
- `ShardNotFoundError`: Missing shard key, unknown table shard mapping, or invalid shard id.
- `NotLeaderError`: Write sent to a non-leader Raft node (carries `leader_id` if known).
- `DistributedTxnError`: Distributed transaction failure or unresolved state.

## 3. Lifecycle & Recovery

- `node.start()`: Creates `data_dir` if missing and opens `SmartRetailDB(data_dir)` (running M4 WAL recovery automatically).
- `node.stop()`: Marks the node offline and closes `SmartRetailDB`; subsequent RPCs fail with `NodeUnavailableError`.
- `node.restart()`: Cleanly stops and reopens `SmartRetailDB` from disk.

## 4. Local Multi-Node Development Setup

```python
from pathlib import Path
from smartdb.distributed import DatabaseNode, HttpNodeServer, HttpTransport, NodeConfig, RPCMessage

nodes, servers, transport = [], [], HttpTransport()
for i in range(1, 4):
    cfg = NodeConfig(node_id=f"node-{i}", host="127.0.0.1", port=0, data_dir=Path(f"/tmp/smartdb_node_{i}"))
    node = DatabaseNode(cfg)
    node.start()
    server = HttpNodeServer(node, host="127.0.0.1", port=0)
    server.start()
    transport.register(node.node_id, server.address)
    nodes.append(node)
    servers.append(server)

print(transport.send("node-1", RPCMessage("ping")).data)
```

## 5. Design Decisions & Trade-offs

- **Reuse `SmartRetailDB`**: Keeps each node self-contained with the custom page engine, indexes, and WAL recovery instead of building a second storage engine.
- **Static membership**: Simpler for an undergraduate project; dynamic cluster reconfiguration is out of scope.
- **Two transports behind one interface**: Tests run in milliseconds with `InMemoryTransport`, while `HttpNodeServer`/`HttpTransport` verify real network serialization over localhost.

## 6. Data Sharding & Query Routing (`sharding.py`)

Smart Retail tables use natural primary/foreign keys as default shard keys:
- `Products` / `Inventory` -> `product_id`
- `Customers` -> `customer_id`
- `Orders` / `OrderItems` -> `order_id` (co-locating order headers with their line items)

Placement uses SHA-256 instead of Python's randomized `hash()` so routing is deterministic across runs and processes:

```text
shard_id = int.from_bytes(sha256(f"{table}:{key}").digest()[:8], "big") % len(node_ids)
```

- Single-key `insert`, `get`, `update`, and `delete` route to the single responsible shard.
- `scan(table, allow_partial=False)` queries all shards; if a shard is offline, it raises `NodeUnavailableError` unless `allow_partial=True`.
- **Errors**: Missing shard key, unknown table shard key, `None` key, or invalid shard id raise `ShardNotFoundError`.
- **Limitations**: Uses static modulo hashing; adding or removing nodes requires offline data rebalancing (consistent hashing / live resharding is out of scope).

## 7. Replication & Raft Consensus (`raft.py`)

Each `RaftNode` wraps a `DatabaseNode` and persists `{current_term, voted_for, log}` atomically to `raft_state.json`.

- **Replication unit**: Ordered, 1-indexed state-machine commands (`create_table`, `insert`, `update`, `delete`).
- **Leader election**: `start_election()` increments term, votes for self, sends `raft_request_vote` checking log up-to-dateness, and becomes leader on majority (`N // 2 + 1`).
- **Log replication & commitment**: Only the leader accepts writes (`NotLeaderError` otherwise). Entries replicate via `raft_append_entries` with `next_index` backtracking and are committed/applied in order once replicated on a majority.
- **Consistency guarantees & limitations**:
  - Committed entries survive minority failures and leader changes without conflicting histories.
  - Writes fail when fewer than a majority of nodes are reachable.
  - This is a clean educational Raft implementation guided by Ongaro & Ousterhout (2014). It is tested with local simulations and is **not** a production-grade consensus engine (no randomized election timer daemon, no log compaction/snapshots, and no dynamic membership changes).

## 8. Distributed Transactions — Two-Phase Commit (`txn_2pc.py`)

Cross-shard updates use **Two-Phase Commit (2PC)** with persistent coordinator (`2pc_coordinator.json`) and participant (`2pc_participant.json`) logs:

1. **Prepare phase**: Coordinator sends `2pc_prepare` (with retry/timeout) to every participating shard. Each `TwoPhaseParticipant` validates operations, rejects key conflicts with other `PREPARED` transactions, persists `PREPARED` + operations, and replies `VOTE_COMMIT` or `VOTE_ABORT`.
2. **Commit/Abort phase**:
   - If any participant votes abort or is unreachable during prepare, the coordinator logs `ABORTING` and broadcasts `2pc_abort` to all participants.
   - If all participants vote commit, the coordinator logs `COMMITTING` (the commit point) and broadcasts idempotent `2pc_commit`. Each participant applies its operations atomically inside a local `SmartRetailDB` transaction (`with db.begin() as tx:`).
3. **Failure recovery (`recover()`)**:
   - Crash before decision (`INIT`): presumed abort — all participants receive `2pc_abort`.
   - Crash after commit decision (`COMMITTING`): redo commit — all participants receive `2pc_commit`.
   - Participant restart after prepare: `2pc_participant.json` preserves `PREPARED` state until the coordinator delivers the final decision.

- **Blocking & limitations**: Classic 2PC is a **blocking protocol** — if the coordinator crashes while participants are `PREPARED`, those participants hold their prepared key locks until the coordinator recovers. Running the coordinator itself on a Raft-replicated log (to remove the single point of failure) is future work.

## 9. Exact Top-k Vector Search (`vector.py`)

`VectorStore(db, table_name, dim)` stores fixed-dimensional float vectors directly inside a `SmartRetailDB` table (`id`, `vector`, `metadata`), persisting them in the custom page storage engine.

- **Validation**: Rejects wrong length, non-list/tuple inputs, `bool`, non-numeric values, `NaN`, and `Inf` with `ValidationError`.
- **Upsert behavior**: `add()` updates an existing `record_id` in place instead of creating duplicates.
- **Metrics**:
  - `cosine`: Higher similarity is better; if either vector has zero norm, similarity is defined as `0.0` (no division by zero).
  - `euclidean`: Lower L2 distance is better.
- **Tie-breaking**: Deterministic ascending `record_id` order (`(-score, record_id)` for cosine, `(score, record_id)` for euclidean).
- **Reference baseline**: `full_scan_reference()` provides a pure-Python ground truth used in correctness tests.

## 10. Distributed Vector Search (`vector_cluster.py`)

`DistributedVectorStore(cluster, table_name, dim)` partitions vectors deterministically across shards using `ShardedCluster.router` and registers `vector_add`, `vector_delete`, and `vector_search` handlers on each `DatabaseNode`, each backed by a local `VectorStore`.

- **Local search + merge**: `search(query, k, metric, allow_partial=False)` queries every shard for its local top-`k`, then runs `merge_top_k()` to produce the global top-`k`.
- **Duplicate & tie handling**: `merge_top_k()` deduplicates by `record_id` (keeping the higher cosine score or lower euclidean distance) and sorts using the same deterministic tie-breaking rule as `VectorStore` (`record_id` ascending).
- **Partial-result behavior**:
  - `allow_partial=False` (default): any unavailable shard raises `NodeUnavailableError`.
  - `allow_partial=True`: unavailable shards are recorded in `failed_shards`, remaining shards are merged, and `is_partial=True` is returned so callers always know the answer may be incomplete.
- **Equivalence**: When all shards are available, results match `full_scan_reference()` exactly.

### M5 Benchmark Commands & Summary

```bash
PYTHONPATH=src:. python3 benchmarks/benchmark_vector.py
PYTHONPATH=src:. python3 benchmarks/benchmark_distributed_vector.py
```

- Single-node exact top-k (`dim=16`, 1 warm-up + 5 repeats, `benchmarks/results/m5_vector.csv`):
  - `N=200`: ~1.83–2.05 ms mean
  - `N=1000`: ~9.72–10.36 ms mean
  - `N=3000`: ~30.16–31.78 ms mean
- Distributed exact top-k (`N=600`, `dim=16`, `k=10`, 1 warm-up + 5 repeats, `benchmarks/results/m5_distributed_vector.csv`, sequential in-memory RPC):
  - 1 node: cosine `6.10 ms` (`163.83 QPS`), euclidean `6.15 ms` (`162.66 QPS`)
  - 2 nodes: cosine `6.17 ms` (`162.21 QPS`), euclidean `5.90 ms` (`169.61 QPS`)
  - 4 nodes: cosine `5.39 ms` (`185.67 QPS`), euclidean `5.27 ms` (`189.74 QPS`)
