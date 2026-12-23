# Smart Retail DB

A custom, zero-dependency educational DBMS built in pure Python for **CSAI 302 (Advanced Database Systems)**.

Everything — persistent page files, buffer pool, row/column layouts, B+ Tree & LSM Tree indexes, SQL-like parser, ORM, vectorized execution, join algorithms, cost-based optimizer, and `EXPLAIN` trees — is built from scratch. **No SQLite, PostgreSQL, MySQL, or external DBMS is used.**

---

## What's Implemented

| Milestone | Status | Highlights |
| --- | --- | --- |
| **M1 — Storage Engine** | ✅ Done | 4 KB `PageFile` pages, shared multi-stream `BufferPool` (`FIFO`/`LRU`, pinning, dirty write-back), typed schemas (`INT`/`FLOAT`/`STR`/`BOOL`/`NOT NULL`), `RowLayout` & `ColumnLayout` with tombstones & projection |
| **M2 — Advanced Indexing** | ✅ Done | In-memory `BPlusTree`, disk-persisted `LSMTree` (memtable, JSONL runs, tombstones, compaction), workload-based `auto` selection, `LocalObjectStore`, `TransformingBackend` hooks |
| **M3 — Query Processing** | ✅ Done | `@runtime_checkable` protocols & lightweight ORM (`Table`, `Record`, `QueryResult`), recursive-descent `SELECT` parser with `?`/`:name` parameters & 3-valued `NULL` logic, vectorized `RecordBatch` scans & vectorized hash join, `INNER JOIN` (`nested_loop`, `hash`, `index_nested_loop`), cost-based optimizer, ASCII/JSON `EXPLAIN` trees, 5-query TPC-H subset, warm-up + 5-repeat benchmarks & SVG charts |
| **M4 — Transactions & Recovery** | ✅ Done | ACID transaction lifecycle (`db.begin()`, `commit()`, `rollback()`), MVCC snapshots (`xmin`/`xmax`, `vacuum()`), `READ COMMITTED` / `REPEATABLE READ` / `SERIALIZABLE` (Strict 2PL table locks preventing write skew), CRC32 `WriteAheadLog` + `BufferPool` WAL hook, checkpoints & 3-phase ARIES recovery (Analysis/Redo/Undo with CLRs), `LockManager` (`S`/`X` locks + wait-for-graph deadlock detection), transactional `SELECT`/`JOIN` integration, crash-recovery demo & M4 benchmarks |
| **M5 — Distributed Layer & Vector Search** | ✅ Done | `DatabaseNode` + `InMemoryTransport`/localhost HTTP RPC, deterministic SHA-256 `ShardRouter` & `ShardedCluster`, educational `RaftNode` (leader election, quorum replication, failover, restart catch-up), `TwoPhaseCommitCoordinator` + `TwoPhaseParticipant` (persistent logs, crash recovery), exact top-k `VectorStore` & `DistributedVectorStore` (`cosine`/`euclidean`, dedup, partial-result mode), retail distributed demo & M5 benchmarks + SVG charts |

> **Documentation:** See [docs/FINAL_REPORT.md](docs/FINAL_REPORT.md) for the complete M1–M6 technical report, [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for architecture diagrams and interfaces, [docs/TRANSACTIONS.md](docs/TRANSACTIONS.md) for M4, [docs/DISTRIBUTED.md](docs/DISTRIBUTED.md) for M5, [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for the unified benchmark suite, [docs/EVALUATION.md](docs/EVALUATION.md) for M6 evaluation, and [docs/STUDENTS.md](docs/STUDENTS.md) for a step-by-step student guide.

---

## Quick Start

**Requirements:** Python `>= 3.10` (zero runtime dependencies).

### Install (editable)

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

**Windows (PowerShell):**
```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
```

### Run without installing
Prefix any command with `PYTHONPATH=src` (Linux/macOS) or `$env:PYTHONPATH="src"` (PowerShell).

---

## Usage Examples

### 1. Interactive CLI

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

### 2. Python API (ORM, SQL, Vectorized, JOIN, Optimizer, EXPLAIN)

```python
from smartdb import SmartRetailDB

with SmartRetailDB("./demo_db", buffer_frames=16, replacement_policy="LRU") as db:
    # Create typed tables
    db.create_table(
        "Products",
        [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", True)],
        layout="column",
    )
    db.create_table("Orders", [("order_id", "INT", False), ("product_id", "INT", False), ("qty", "INT", False)])

    # Lightweight ORM access (keeps indexes in sync automatically)
    products = db.table("Products")
    p1 = products.insert(product_id=1, name="Keyboard", price=29.99)
    p2 = products.insert(product_id=2, name="Mouse", price=15.50)
    products.update(p2, price=19.99)
    products.create_index("product_id", index_type="auto", reads=100, writes=10)

    db.insert("Orders", {"order_id": 101, "product_id": 1, "qty": 2})

    # Safe parameterized SQL + vectorized scan
    rows = db.execute(
        "SELECT name, price FROM Products WHERE price >= ? AND price IS NOT NULL",
        [15.0],
        vectorized=True,
        batch_size=256,
    )

    # INNER JOIN (algorithm: "auto", "nested_loop", "hash", or "index_nested_loop")
    joined = db.execute(
        "SELECT Orders.order_id, Products.name, Orders.qty "
        "FROM Orders INNER JOIN Products ON Orders.product_id = Products.product_id",
        join_algorithm="auto",
    )

    # Cost-based optimizer & EXPLAIN tree
    db.analyze()
    plan = db.explain_plan(
        "SELECT Orders.order_id, Products.name "
        "FROM Orders INNER JOIN Products ON Orders.product_id = Products.product_id"
    )
    print(plan.to_tree())
    report = db.execute_optimized("SELECT name FROM Products WHERE product_id = 1")
    print(report.optimization.selected.plan_type, report.actual_rows, report.actual_elapsed_seconds)
```

### 3. Generate Datasets

```bash
# Retail Orders (5 tables: Products, Customers, Inventory, Orders, OrderItems)
python3 workloads/generate_retail_data.py --db ./my_retail_db --products 1000 --customers 200 --orders 500 --seed 42

# TPC-H subset (4 tables: Customer, Orders, Lineitem, Part + B+ Tree indexes)
PYTHONPATH=src python3 workloads/generate_tpch_subset.py --db ./tpch_subset_data --customers 200 --orders 600 --parts 200 --seed 42
```

Optional flags: `--layout {row,column}` and (for retail data) `--backend {page,objects}`.

---

## Testing

Run the full `unittest` suite (**127 tests**):

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

| Test file | Covers |
| --- | --- |
| [tests/test_storage.py](tests/test_storage.py) | `PageFile`, `LocalObjectStore`, `TransformingBackend`, `TableSchema`, shared `BufferPool`, `RowLayout` & `ColumnLayout` |
| [tests/test_indexes.py](tests/test_indexes.py) | `BPlusTree`, `LSMTree` (flushes, tombstones, compaction, reset), `auto` index selection |
| [tests/test_engine.py](tests/test_engine.py) | `SmartRetailDB` persistence, index maintenance on update/delete, index rebuild on open, CLI parsing |
| [tests/test_orm_and_interfaces.py](tests/test_orm_and_interfaces.py) | Runtime `Protocol` checks, ORM `Table` CRUD/find/range/batches, `QueryResult`, validation errors |
| [tests/test_query.py](tests/test_query.py) | `SELECT` grammar, projection, comparisons, `AND`/`OR`/`NOT`, 3-valued `NULL` logic, `?`/`:name` parameters |
| [tests/test_vectorized.py](tests/test_vectorized.py) | `RecordBatch` ops, equivalence with row-by-row across empty/large datasets and batch sizes `1`–`1000` |
| [tests/test_joins.py](tests/test_joins.py) | `nested_loop`, `hash`, `index_nested_loop` equivalence, duplicate keys, empty inputs, `NULL` exclusion |
| [tests/test_optimizer.py](tests/test_optimizer.py) | Stats collection, selectivity estimation, plan selection, `force_plan`, `ExecutionReport` |
| [tests/test_explain.py](tests/test_explain.py) | ASCII/JSON plan trees, reproducibility, file export, read-only rejection of DML/DDL |
| [tests/test_tpch.py](tests/test_tpch.py) | Deterministic TPC-H generator and reference verification across all 5 queries & all plans |
| [tests/test_workload.py](tests/test_workload.py) | 5-table retail dataset generator integrity and incremental append |
| [tests/test_distributed_arch.py](tests/test_distributed_arch.py) | Node lifecycle, persistence, `InMemoryTransport` partitions, localhost HTTP RPC & M5 demo smoke test |
| [tests/test_sharding.py](tests/test_sharding.py) | Deterministic SHA-256 shard placement, routing, missing keys & unavailable shard errors |
| [tests/test_raft.py](tests/test_raft.py) | Raft leader election, quorum log replication, failover & restarted follower catch-up |
| [tests/test_distributed_txn.py](tests/test_distributed_txn.py) | 2PC multi-shard commit, abort/unreachable rollback, coordinator crash recovery & participant restart |
| [tests/test_vector_search.py](tests/test_vector_search.py) | Exact top-k `VectorStore` persistence, validation, zero vectors, ties & `full_scan_reference` check |
| [tests/test_distributed_vector.py](tests/test_distributed_vector.py) | Multi-shard exact top-k equivalence, `merge_top_k` dedup/ties & strict vs partial shard failure |

---

## Benchmarks

Run all 10 M1–M5 benchmarks through the unified reproducible runner (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):
```bash
PYTHONPATH=src python3 benchmarks/run_suite.py --list
PYTHONPATH=src python3 benchmarks/run_suite.py --quick --output-dir /tmp/smartdb_bench_smoke
PYTHONPATH=src python3 benchmarks/run_suite.py --seed 42 --repeats 5
```

All M3 benchmarks follow the reproducible protocol: **1 warm-up pass + 5 measured repeats**, reporting `mean_ms`, `median_ms`, `p95_ms`, and `stdev_ms`. Machine/OS/Python metadata is recorded in [benchmarks/results/m3_environment.json](benchmarks/results/m3_environment.json), and labeled SVG charts are generated in [benchmarks/results/charts/](benchmarks/results/charts/).

| Milestone | Script | Output CSV | Command |
| --- | --- | --- | --- |
| **M1** | `benchmarks/benchmark_storage.py` | `benchmarks/results/m1_storage.csv` | `PYTHONPATH=src python3 benchmarks/benchmark_storage.py --pages 128 --accesses 10000 --records 2000 --insert-records 500 --capacity 16 --repeats 5 --seed 42` |
| **M2** | `benchmarks/benchmark_indexes.py` | `benchmarks/results/m2_indexes.csv` | `PYTHONPATH=src python3 benchmarks/benchmark_indexes.py --records 10000 --repeats 5 --seed 42` (build cost + index size, point/range lookup, read-heavy/write-heavy mixes, indexed vs full scan; env in `benchmarks/results/m2_environment.json`) |
| **M3** | `benchmarks/benchmark_vectorized.py` | [benchmarks/results/m3_vectorized.csv](benchmarks/results/m3_vectorized.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_vectorized.py --records 5000 --batch-sizes 64,256,1024 --repeats 5 --seed 42` |
| **M3** | `benchmarks/benchmark_joins.py` | [benchmarks/results/m3_joins.csv](benchmarks/results/m3_joins.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_joins.py --repeats 5 --seed 42` |
| **M3** | `benchmarks/benchmark_optimizer.py` | [benchmarks/results/m3_optimizer.csv](benchmarks/results/m3_optimizer.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_optimizer.py --repeats 5 --seed 42` |
| **M3** | `benchmarks/benchmark_tpch.py` | [benchmarks/results/m3_tpch.csv](benchmarks/results/m3_tpch.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_tpch.py --customers 200 --orders 600 --parts 200 --lineitems-per-order 3 --seed 42 --repeats 5` |
| **M4** | `benchmarks/benchmark_txn.py` | [benchmarks/results/m4_txn.csv](benchmarks/results/m4_txn.csv) | `PYTHONPATH=src python3 benchmarks/benchmark_txn.py --orders 80 --wal-txns 100 --repeats 5 --seed 42` |
| **M5** | `benchmarks/benchmark_distributed.py` | [benchmarks/results/m5_distributed.csv](benchmarks/results/m5_distributed.csv) | `PYTHONPATH=src:. python3 benchmarks/benchmark_distributed.py` |
| **M5** | `benchmarks/benchmark_vector.py` | [benchmarks/results/m5_vector.csv](benchmarks/results/m5_vector.csv) | `PYTHONPATH=src:. python3 benchmarks/benchmark_vector.py` |
| **M5** | `benchmarks/benchmark_distributed_vector.py` | [benchmarks/results/m5_distributed_vector.csv](benchmarks/results/m5_distributed_vector.csv) | `PYTHONPATH=src:. python3 benchmarks/benchmark_distributed_vector.py` |

Run the **one-command final end-to-end demo (M1–M6)** or individual milestone demos:
```bash
PYTHONPATH=src python3 workloads/final_demo.py
PYTHONPATH=src python3 workloads/retail_workflow_demo.py
PYTHONPATH=src python3 workloads/retail_order_txn.py
PYTHONPATH=src python3 workloads/retail_distributed_demo.py
```

### Declared scope and known limits (M1–M3)

* **Query language:** `SELECT` with projection, `WHERE` (comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, `?`/`:name` parameters) and two-table equality `INNER JOIN`. There is **no `GROUP BY`, aggregate (`SUM`/`COUNT`), `ORDER BY` or `LIMIT`**; writes go through the Python/ORM API (`insert`/`update`/`delete`), not SQL DML.
* **TPC-H subset:** 5 scan/filter/join *cores* of Q1, Q3, Q6, Q12 and Q19 over 4 tables at a small synthetic scale (200 customers, 600 orders, 1800 line items, seed 42), checked against a pure-Python reference. Aggregation stages of the full TPC-H queries are not executed.
* **Index persistence:** B+ Tree indexes live in memory and are rebuilt from the table on open; LSM runs are persisted on disk (and also rebuilt on open).

Regenerate all M3 SVG charts from the CSVs:
```bash
PYTHONPATH=src python3 benchmarks/generate_m3_charts.py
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

## Project Structure

```text
smart-retail-adb/
├── src/smartdb/
│   ├── __init__.py          # Public API exports
│   ├── cli.py               # Interactive REPL (smartdb)
│   ├── engine.py            # SmartRetailDB coordinator, shared BufferPool, catalogs
│   ├── interfaces.py        # Protocols, Record, QueryResult, error hierarchy
│   ├── orm.py               # Lightweight ORM Table API
│   ├── query.py             # Recursive-descent SQL SELECT/JOIN parser & evaluator
│   ├── vectorized.py        # RecordBatch & vectorized batch scan execution
│   ├── joins.py             # nested_loop, hash, and index_nested_loop INNER JOIN
│   ├── optimizer.py         # Stats, selectivity, cost model, plan selection
│   ├── explain.py           # PlanNode, QueryPlan, ASCII tree & JSON export
│   ├── vector.py            # Fixed-dimensional VectorStore & exact top-k search
│   ├── storage/             # PageFile, LocalObjectStore, TransformingBackend, BufferPool, schemas, layouts
│   ├── indexes/             # BPlusTree, LSMTree, IndexManager & auto selection
│   ├── txn/                 # MVCC, Strict 2PL LockManager, CRC32 WAL & ARIES recovery
│   └── distributed/         # DatabaseNode, RPC transports, ShardRouter, Raft, 2PC, DistributedVectorStore
├── workloads/               # Synthetic retail, TPC-H subset, M4 txn & M5 distributed demos
├── benchmarks/              # M1–M5 benchmark scripts, metrics helper, results/ & SVG charts/
├── tests/                   # Automated unittest suite (127 tests)
└── docs/
    ├── ARCHITECTURE.md      # Authoritative architecture, interfaces, grammar & diagrams
    ├── TRANSACTIONS.md      # M4 transactions, MVCC, locking & ARIES recovery guide
    ├── DISTRIBUTED.md       # M5 distributed architecture, Raft, 2PC, vector search & benchmark analysis
    └── STUDENTS.md          # Undergraduate-friendly walkthrough of every module
```
