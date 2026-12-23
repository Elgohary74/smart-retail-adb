# Smart Retail DB

A custom, zero-dependency educational DBMS built from scratch in pure Python for **CSAI 302 (Advanced Database Systems)**.

Everything — persistent 4 KB page files, buffer pool, row/column layouts, B+ Tree & LSM Tree indexes, SQL-like parser, ORM, vectorized execution, join algorithms, cost-based optimizer, `EXPLAIN` trees, ACID transactions with MVCC & ARIES crash recovery, Raft-replicated sharding, Two-Phase Commit, exact top-k vector search, and an IVF-Flat ANN index with hybrid filtering — is built from scratch. **No SQLite, PostgreSQL, MySQL, or external DBMS is used.**

---

## What's Implemented

| Milestone | Status | Highlights |
| --- | --- | --- |
| **M1 — Storage Engine** | ✅ Done | 4 KB `PageFile` pages, shared multi-stream `BufferPool` (`FIFO`/`LRU`, pinning, dirty write-back), typed schemas (`INT`/`FLOAT`/`STR`/`BOOL`/`NOT NULL`), `RowLayout` & `ColumnLayout` with tombstones & projection pushdown |
| **M2 — Advanced Indexing** | ✅ Done | In-memory `BPlusTree` (with `reset()` for clean recovery rebuilds), disk-persisted `LSMTree` (memtable, sorted JSONL runs, tombstones, compaction), workload-based `auto` selection, `LocalObjectStore`, `TransformingBackend` hooks |
| **M3 — Query Processing** | ✅ Done | `@runtime_checkable` protocols & MVCC-aware ORM (`Table`, `Record`, `QueryResult`), recursive-descent `SELECT`/`INNER JOIN` parser with `?`/`:name` parameters & 3-valued `NULL` logic, vectorized `RecordBatch` scans & vectorized hash join, `nested_loop`/`hash`/`index_nested_loop` joins, cost-based optimizer, ASCII/JSON `EXPLAIN` trees, 5-query TPC-H subset |
| **M4 — Transactions & Recovery** | ✅ Done | ACID lifecycle (`db.begin()`, `commit()`, `rollback()`), MVCC snapshots (`xmin`/`xmax`, `vacuum()`), `READ COMMITTED` / `REPEATABLE READ` / `SERIALIZABLE` (Strict 2PL table locks preventing write skew), CRC32 `WriteAheadLog` + `BufferPool` WAL hook, checkpoints & 3-phase ARIES recovery (Analysis/Redo/Undo with CLRs), `LockManager` (`S`/`X` locks + wait-for-graph deadlock detection) |
| **M5 — Distributed Layer & Vector Search** | ✅ Done | `DatabaseNode` + `InMemoryTransport`/localhost HTTP RPC, deterministic SHA-256 `ShardRouter` & `ShardedCluster`, educational `RaftNode`/`RaftCluster` (leader election, quorum replication, failover, restart catch-up), `TwoPhaseCommitCoordinator` + `TwoPhaseParticipant` (persistent logs, crash recovery), exact top-k `VectorStore` & `DistributedVectorStore` (`cosine`/`euclidean`, dedup, strict/partial failure modes) |
| **M6 — Full System Integration** | ✅ Done | Cross-layer MVCC/recovery/2PC fixes, optional Raft-replicated shards inside `ShardedCluster`, node `create_index`/`execute` RPCs, `RetailStore` transactional 5-table workflows & CLI demo, unified `benchmarks/run_suite.py` runner, evaluation report, final technical report & one-command end-to-end demo |
| **Bonus M7 — ANN & Embeddings** | ✅ Done | Zero-dependency deterministic `HashTextEmbedder` (word + char n-gram hashing), persistent `IVFIndex` (k-means inverted lists, incremental upserts/deletes, atomic JSON persistence), SQL-like `where` hybrid metadata filtering on both exact `VectorStore` and `IVFIndex`, Recall@k vs exact baseline benchmark & chart |

> **Documentation:** [Final Report](docs/FINAL_REPORT.md) · [Architecture](docs/ARCHITECTURE.md) · [Transactions (M4)](docs/TRANSACTIONS.md) · [Distributed (M5)](docs/DISTRIBUTED.md) · [Benchmark Suite](docs/BENCHMARKS.md) · [Evaluation & Fault Tolerance](docs/EVALUATION.md) · [Student Guide](docs/STUDENTS.md)

---

## Quick Start

**Requirements:** Python `>= 3.10` (**zero runtime dependencies**; `setuptools>=68` build-time only).

### Install (editable)

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e .
```

**Windows (PowerShell):**
```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
```

### Run without installing
Prefix commands with `PYTHONPATH=src` (Linux/macOS) or `$env:PYTHONPATH="src"` (PowerShell).

---

## Usage Examples

### 1. One-Command Final Demonstration (M1–M6 + Bonus M7)

Runs every major capability end-to-end inside temporary directories with zero side effects:

```bash
PYTHONPATH=src python3 workloads/final_demo.py
```

Individual focused demos are also available:

```bash
PYTHONPATH=src python3 workloads/retail_workflow_demo.py      # M6 Smart Retail workflows & rollback
PYTHONPATH=src python3 workloads/retail_order_txn.py          # M4 concurrent orders & ARIES crash recovery
PYTHONPATH=src python3 workloads/retail_distributed_demo.py   # M5 sharding, 2PC, Raft failover & vector search
```

### 2. Interactive Web GUI Studio (Zero Dependencies)

Launch the local browser dashboard (SQL + `EXPLAIN` trees, Buffer Pool live stats, atomic Retail Orders & ARIES crash-recovery simulator, Vector & Hybrid ANN search, Raft/2PC demo, and all M1–M7 SVG charts):

```bash
smartdb-gui
# or without installing:
PYTHONPATH=src python3 -m smartdb.web_gui
```

### 3. Interactive CLI

```bash
smartdb --db ./my_retail_db --buffer-frames 16 --policy LRU --backend page
```

```sql
CREATE TABLE Products (product_id INT NOT NULL, name STR NOT NULL, price FLOAT) LAYOUT COLUMN;
INSERT INTO Products VALUES (1, 'Keyboard', 29.99);
INSERT INTO Products VALUES (2, 'Mouse', 15.50);

CREATE INDEX ON Products (product_id) USING AUTO READS 100 WRITES 10;

SELECT name, price FROM Products WHERE product_id = 1;
EXPLAIN SELECT name, price FROM Products WHERE product_id = 1;
:explain SELECT name FROM Products WHERE product_id = 1
:stats
:quit
```

* `--backend objects` switches persistence to one `.obj` file per page (`LocalObjectStore`).
* `EXPLAIN <SELECT>` (or `:explain-tree`) prints the optimizer's ASCII plan tree; `:explain` prints a one-line summary.

### 3. Python API (ORM, SQL, RetailStore, Transactions, Vector & ANN)

```python
from smartdb import HashTextEmbedder, RetailStore, SmartRetailDB

with SmartRetailDB("./demo_db", buffer_frames=16, replacement_policy="LRU") as db:
    # Transactional 5-table Smart Retail API (Products, Customers, Orders, OrderItems, Inventory)
    store = RetailStore(db, layout="row")
    store.create_product(1, "Keyboard", "Accessories", 29.99, 10)
    store.create_product(2, "Mouse", "Accessories", 15.50, 8)
    store.create_customer(1, "Alice", "alice@example.test", "North")
    store.place_order(101, customer_id=1, items=[(1, 2), (2, 1)])

    # Safe parameterized SQL, vectorized scan, JOIN, optimizer & EXPLAIN
    rows = db.execute(
        "SELECT name, price FROM Products WHERE price >= ? AND price IS NOT NULL",
        [15.0],
        vectorized=True,
        batch_size=256,
    )
    db.analyze()
    plan = db.explain_plan(
        "SELECT Orders.order_id, Customers.name "
        "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id"
    )
    print(plan.to_tree())

    # Exact vector search + Bonus M7 IVF ANN & hybrid SQL filtering
    embedder = HashTextEmbedder(dim=16)
    ivf = db.ann_index("CatalogEmb", dim=16, n_lists=2, metric="cosine")
    v1, m1 = embedder.embed_record("p1", "mechanical gaming keyboard", {"category": "Accessories"})
    v2, m2 = embedder.embed_record("p2", "wireless ergonomic mouse", {"category": "Accessories"})
    ivf.store.add("p1", v1, m1)
    ivf.store.add("p2", v2, m2)
    ivf.build()
    q_vec = embedder.embed("wireless mouse")
    hits = ivf.search(q_vec, k=2, n_probe=2, where="category = ?", params=["Accessories"])
```

### 4. Generate Datasets

```bash
# Retail Orders (5 tables: Products, Customers, Inventory, Orders, OrderItems)
PYTHONPATH=src python3 workloads/generate_retail_data.py --db ./my_retail_db --products 1000 --customers 200 --orders 500 --seed 42

# TPC-H subset (4 tables: Customer, Orders, Lineitem, Part + B+ Tree indexes)
PYTHONPATH=src python3 workloads/generate_tpch_subset.py --db ./tpch_subset_data --customers 200 --orders 600 --parts 200 --seed 42
```

Optional flags: `--layout {row,column}` and (for retail data) `--backend {page,objects}`.

---

## Testing

Run the full `unittest` suite (**146 tests across 27 modules**):

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

| Test file | Covers |
| --- | --- |
| [tests/test_storage.py](tests/test_storage.py) | `PageFile`, `LocalObjectStore`, `TransformingBackend`, `TableSchema`, shared `BufferPool`, `RowLayout` & `ColumnLayout` |
| [tests/test_indexes.py](tests/test_indexes.py) | `BPlusTree` (including `reset()`), `LSMTree` (flushes, tombstones, compaction, reset), `auto` index selection |
| [tests/test_benchmark_indexes.py](tests/test_benchmark_indexes.py) | M2 index benchmark script sanity checks |
| [tests/test_engine.py](tests/test_engine.py) | `SmartRetailDB` persistence, index maintenance on update/delete, index rebuild on open, CLI parsing |
| [tests/test_orm_and_interfaces.py](tests/test_orm_and_interfaces.py) | Runtime `Protocol` checks, ORM `Table` CRUD/find/range/batches, `QueryResult`, validation errors |
| [tests/test_query.py](tests/test_query.py) | `SELECT` grammar, projection, comparisons, `AND`/`OR`/`NOT`, 3-valued `NULL` logic, `?`/`:name` parameters |
| [tests/test_vectorized.py](tests/test_vectorized.py) | `RecordBatch` ops, equivalence with row-by-row across empty/large datasets and batch sizes `1`–`1000` |
| [tests/test_joins.py](tests/test_joins.py) | `nested_loop`, `hash`, `vectorized_hash`, `index_nested_loop` equivalence, duplicates, empty inputs, `NULL` exclusion |
| [tests/test_optimizer.py](tests/test_optimizer.py) | Stats collection, selectivity estimation, plan selection, `force_plan`, `ExecutionReport` |
| [tests/test_explain.py](tests/test_explain.py) | ASCII/JSON plan trees, reproducibility, file export, read-only rejection of DML/DDL |
| [tests/test_tpch.py](tests/test_tpch.py) | Deterministic TPC-H generator and reference verification across all 5 queries & all plans |
| [tests/test_workload.py](tests/test_workload.py) | 5-table retail dataset generator integrity and incremental append |
| [tests/test_txn_lifecycle.py](tests/test_txn_lifecycle.py) | Transaction `begin`/`commit`/`rollback`, write sets, and state transitions (M4) |
| [tests/test_mvcc.py](tests/test_mvcc.py) | MVCC snapshots, `READ COMMITTED`/`REPEATABLE READ`, conflicts, physical versions & `vacuum()` (M4) |
| [tests/test_wal_recovery.py](tests/test_wal_recovery.py) | CRC32 WAL, checkpoints, crash injection, torn-tail truncation & 3-phase ARIES recovery (M4) |
| [tests/test_locks_deadlocks.py](tests/test_locks_deadlocks.py) | Strict 2PL `S`/`X` locks, upgrades, timeouts & wait-for-graph deadlock detection (M4) |
| [tests/test_isolation_integration.py](tests/test_isolation_integration.py) | Transactional `SELECT`/`JOIN`, `SERIALIZABLE` write skew prevention & M4 crash demo (M4) |
| [tests/test_distributed_arch.py](tests/test_distributed_arch.py) | Node lifecycle, persistence, `InMemoryTransport` partitions, localhost HTTP RPC & M5 demo (M5) |
| [tests/test_sharding.py](tests/test_sharding.py) | Deterministic SHA-256 shard placement, routing, missing keys & unavailable shard errors (M5) |
| [tests/test_raft.py](tests/test_raft.py) | Raft leader election, quorum log replication, failover & restarted follower catch-up (M5) |
| [tests/test_distributed_txn.py](tests/test_distributed_txn.py) | 2PC multi-shard commit, abort/unreachable rollback, coordinator crash recovery & participant restart (M5) |
| [tests/test_vector_search.py](tests/test_vector_search.py) | Exact top-k `VectorStore` persistence, validation, zero vectors, ties & `full_scan_reference` check (M5) |
| [tests/test_distributed_vector.py](tests/test_distributed_vector.py) | Multi-shard exact top-k equivalence, `merge_top_k` dedup/ties & strict vs partial shard failure (M5) |
| [tests/test_integration.py](tests/test_integration.py) | End-to-end M1–M6 integration: protocols, MVCC everywhere, WAL+B+Tree rebuild, Raft-replicated shards, 2PC updates/deletes & multi-table vectors (M6) |
| [tests/test_retail_workflows.py](tests/test_retail_workflows.py) | `RetailStore` CRUD, multi-item orders, rollbacks, JOINs, persistence, `retail_workflow_demo` & `final_demo` (M6) |
| [tests/test_benchmark_suite.py](tests/test_benchmark_suite.py) | Unified `benchmarks/run_suite.py` registry, unknown-suite rejection, `--quick` run, manifest & CSV checks (M6) |
| [tests/test_ann_search.py](tests/test_ann_search.py) | `HashTextEmbedder`, `IVFIndex` Recall@k vs exact, hybrid SQL `WHERE` filtering, upserts/deletes & persistence (Bonus M7) |

---

## Benchmarks

Run all **11 benchmark suites** (M1–M5 + Bonus M7 `ann`) through the unified reproducible runner (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md) and [docs/EVALUATION.md](docs/EVALUATION.md)):

```bash
PYTHONPATH=src python3 benchmarks/run_suite.py --list
PYTHONPATH=src python3 benchmarks/run_suite.py --quick --output-dir /tmp/smartdb_bench_smoke
PYTHONPATH=src python3 benchmarks/run_suite.py --seed 42 --repeats 5
```

Every suite follows the same reproducible protocol: **1 warm-up pass + 5 measured repeats**, reporting `mean_ms`, `median_ms`, `p95_ms`, `stdev_ms`, throughput, and correctness assertions. Machine specs, git commit, seed, and exact commands are recorded in [benchmarks/results/m6_suite_manifest.json](benchmarks/results/m6_suite_manifest.json).

| Milestone | Script | Output CSV | Command |
| --- | --- | --- | --- |
| **M1** | `benchmarks/benchmark_storage.py` | [m1_storage.csv](benchmarks/results/m1_storage.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_storage.py --seed 42 --repeats 5` |
| **M2** | `benchmarks/benchmark_indexes.py` | [m2_indexes.csv](benchmarks/results/m2_indexes.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_indexes.py --seed 42 --repeats 5` |
| **M3** | `benchmarks/benchmark_vectorized.py` | [m3_vectorized.csv](benchmarks/results/m3_vectorized.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_vectorized.py --seed 42 --repeats 5` |
| **M3** | `benchmarks/benchmark_joins.py` | [m3_joins.csv](benchmarks/results/m3_joins.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_joins.py --seed 42 --repeats 5` |
| **M3** | `benchmarks/benchmark_optimizer.py` | [m3_optimizer.csv](benchmarks/results/m3_optimizer.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_optimizer.py --seed 42 --repeats 5` |
| **M3** | `benchmarks/benchmark_tpch.py` | [m3_tpch.csv](benchmarks/results/m3_tpch.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_tpch.py --seed 42 --repeats 5` |
| **M4** | `benchmarks/benchmark_txn.py` | [m4_txn.csv](benchmarks/results/m4_txn.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_txn.py --seed 42 --repeats 5` |
| **M5** | `benchmarks/benchmark_distributed.py` | [m5_distributed.csv](benchmarks/results/m5_distributed.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_distributed.py --seed 42 --repeats 5` |
| **M5** | `benchmarks/benchmark_vector.py` | [m5_vector.csv](benchmarks/results/m5_vector.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_vector.py --seed 42 --repeats 5` |
| **M5** | `benchmarks/benchmark_distributed_vector.py` | [m5_distributed_vector.csv](benchmarks/results/m5_distributed_vector.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_distributed_vector.py --seed 42 --repeats 5` |
| **Bonus M7** | `benchmarks/benchmark_ann.py` | [m7_ann.csv](benchmarks/results/m7_ann.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_ann.py --seed 42 --repeats 5` |

Regenerate SVG charts for M1–M3 from the saved CSVs (M4, M5, and M7 scripts generate their charts automatically):

```bash
PYTHONPATH=src python3 benchmarks/generate_m3_charts.py
PYTHONPATH=src python3 benchmarks/generate_m6_charts.py
```

* [m1_storage_latency.svg](benchmarks/results/charts/m1_storage_latency.svg)
* [m2_indexes_latency.svg](benchmarks/results/charts/m2_indexes_latency.svg)
* [m3_vectorized_latency.svg](benchmarks/results/charts/m3_vectorized_latency.svg)
* [m3_joins_latency.svg](benchmarks/results/charts/m3_joins_latency.svg)
* [m3_optimizer_latency.svg](benchmarks/results/charts/m3_optimizer_latency.svg)
* [m3_tpch_latency.svg](benchmarks/results/charts/m3_tpch_latency.svg)
* [m4_txn_recovery.svg](benchmarks/results/charts/m4_txn_recovery.svg)
* [m5_distributed_latency.svg](benchmarks/results/charts/m5_distributed_latency.svg)
* [m5_vector_latency.svg](benchmarks/results/charts/m5_vector_latency.svg)
* [m5_distributed_vector.svg](benchmarks/results/charts/m5_distributed_vector.svg)
* [m7_ann_recall_latency.svg](benchmarks/results/charts/m7_ann_recall_latency.svg)

---

## Declared Scope & Known Limitations

* **SQL subset:** Supports `SELECT` projection, `WHERE` (comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, `?`/`:name` parameters), and two-table equality `INNER JOIN`. No `GROUP BY`, aggregates (`SUM`/`COUNT`), `ORDER BY`, `LIMIT`, outer joins, subqueries, or SQL DML (writes use Python/ORM/`RetailStore` APIs).
* **TPC-H subset:** 5 scan/filter/join *cores* (Q1, Q3, Q6, Q12, Q19) over 4 synthetic tables checked against a pure-Python reference; aggregation stages are omitted.
* **Index persistence:** `BPlusTree` lives in memory and is cleanly rebuilt from storage on open/recovery (`reset()`); `LSMTree` persists sorted JSONL runs and tombstones (no bloom filters or sparse fence pointers).
* **Concurrency & MVCC:** A global storage latch (`_latch`) keeps thread safety simple at the cost of multi-core write scaling. When MVCC version metadata is active, single-table scans and joins fall back to row-by-row visibility filtering (reported accurately in `plan`).
* **Distributed & vector search:** Uses static SHA-256 modulo hashing (no live resharding) and sequential shard fan-out for distributed vector search. `HashTextEmbedder` is deterministic/offline (not a transformer model), and selective post-filtered IVF queries trade recall for latency at low `n_probe`.

---

## Project Structure

```text
smart-retail-adb/
├── src/smartdb/
│   ├── __init__.py          # Public API exports (M1–M7)
│   ├── cli.py               # Interactive REPL (smartdb)
│   ├── engine.py            # SmartRetailDB coordinator, shared BufferPool, catalogs, vector/ANN factories
│   ├── interfaces.py        # 9 @runtime_checkable Protocols, Record, QueryResult, error hierarchy
│   ├── orm.py               # MVCC-aware lightweight ORM Table API
│   ├── retail.py            # Transactional 5-table RetailStore API (M6)
│   ├── query.py             # Recursive-descent SQL SELECT/JOIN parser & 3-valued NULL evaluator
│   ├── vectorized.py        # RecordBatch & vectorized batch scan execution
│   ├── joins.py             # nested_loop, hash, vectorized_hash & index_nested_loop INNER JOIN
│   ├── optimizer.py         # MVCC-aware stats, selectivity, cost model, plan selection
│   ├── explain.py           # PlanNode, QueryPlan, ASCII tree & JSON export
│   ├── vector.py            # Fixed-dimensional exact top-k VectorStore with hybrid WHERE filter
│   ├── ann.py               # HashTextEmbedder, persistent IVFIndex & recall_at_k (Bonus M7)
│   ├── storage/             # PageFile, LocalObjectStore, TransformingBackend, BufferPool, schemas, layouts
│   ├── indexes/             # BPlusTree, LSMTree, IndexManager & auto selection
│   ├── txn/                 # MVCC, Strict 2PL LockManager, CRC32 WAL & ARIES recovery
│   └── distributed/         # DatabaseNode, RPC transports, ShardRouter, Raft, 2PC, DistributedVectorStore
├── workloads/               # Generators, final_demo.py, retail_workflow_demo.py, M4 txn & M5 distributed demos
├── benchmarks/              # run_suite.py, M1–M5 & M7 scripts, chart generators, results/ & SVG charts/
├── tests/                   # Automated unittest suite (146 tests across 27 modules)
└── docs/
    ├── FINAL_REPORT.md      # Complete M1–M6 + Bonus M7 technical report, rubric matrix & team contributions
    ├── ARCHITECTURE.md      # Authoritative architecture, interfaces, grammar & Mermaid diagrams
    ├── TRANSACTIONS.md      # M4 transactions, MVCC, locking & ARIES recovery guide
    ├── DISTRIBUTED.md       # M5 distributed architecture, Raft, 2PC & vector search guide
    ├── BENCHMARKS.md        # Reproducible benchmark suite & command guide
    ├── EVALUATION.md        # M6 performance, scalability, fault-tolerance matrix & analysis
    └── STUDENTS.md          # Undergraduate-friendly walkthrough of every module
```
