# Smart Retail DB — Architecture

> **Status:** Milestones 1–6 (Issues #2–#24) and Optional Bonus Milestone 7 (Issue #25: Embeddings, IVF ANN & Hybrid Search) implemented.
>
> **Note:** `docs/architecture.md` (lowercase) is a legacy file and is intentionally ignored. This file (`docs/ARCHITECTURE.md`) is the authoritative architecture reference for the repository.

---

## 1. System Overview

Smart Retail DB is an educational, zero-dependency Python DBMS built from scratch around a retail domain (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`). It does **not** wrap SQLite, PostgreSQL, MySQL, or any external database engine.

At its current stage (M1–M5 + M6 Issue #20), the system is layered into seven parts:

1. **Entry points & tooling:** Interactive CLI (`smartdb`), Python API (`import smartdb`), benchmark scripts, and synthetic retail/TPC-H/transaction/distributed workloads.
2. **Interfaces & ORM layer (`interfaces.py`, `orm.py`):** Defines stable `@runtime_checkable` `Protocol` contracts (`SchemaProtocol`, `TableStorageProtocol`, `IndexProtocol`, `IndexAccessProtocol`, `QueryEngineProtocol`, `TransactionProtocol`, `VectorStoreProtocol`, `ClusterProtocol`, `Transport`), structured data models (`Record`, `QueryResult`), backward-compatible error classes, and the MVCC-aware `Table` ORM handle.
3. **Engine & query layer (`engine.py`, `query.py`, `vectorized.py`, `joins.py`, `optimizer.py`, `explain.py`):** `SmartRetailDB` owns a **shared `BufferPool`**, catalogs (`catalog.json`, `indexes.json`), `StorageTable` instances, `IndexManager`, and `TransactionManager`. It supports CRUD, index maintenance, `execute()`, `execute_result()`, `execute_optimized()`, `explain()`, `vector_store()`, and `table()`/`list_tables()`/`get_schema()`.
4. **Transaction & recovery layer (`txn/`):** `TransactionManager` provides `BEGIN`/`COMMIT`/`ROLLBACK`, MVCC row versioning (`xmin`/`xmax`, snapshots, `vacuum()`), `READ COMMITTED`/`REPEATABLE READ`/`SERIALIZABLE`, Strict 2PL `LockManager` with wait-for-graph deadlock detection, CRC32 `WriteAheadLog`, checkpoints, and 3-phase ARIES crash recovery.
5. **Indexing layer (`indexes/`):** `IndexManager` manages secondary indexes backed by an in-memory **B+ Tree** (`BPlusTree`, supporting `reset()` for clean recovery rebuilds) or a disk-persisted **LSM Tree** (`LSMTree` with durable tombstones and compaction), skipping `NULL` keys safely.
6. **Storage layer (`storage/`):** `TableSchema` validates typed/nullable records. `StorageTable` coordinates `RowLayout` or `ColumnLayout` over a shared multi-stream `BufferPool` (`FIFO`/`LRU` with pinning, dirty write-back, and WAL `before_write` hook), optionally wrapped in `TransformingBackend`, persisted via `PageFile` or `LocalObjectStore`.
7. **Vector & distributed layer (`vector.py`, `distributed/`):** Fixed-dimensional exact top-k `VectorStore`, `DatabaseNode` RPC server (`ping`, `status`, `create_table`, `create_index`, `insert`, `scan`, `execute`, `update`, `delete`), `InMemoryTransport`/`HttpTransport`, SHA-256 `ShardRouter`/`ShardedCluster` (supporting optional per-shard `RaftCluster` replication), `TwoPhaseCommitCoordinator`/`TwoPhaseParticipant`, and multi-table `DistributedVectorStore`.

```mermaid
flowchart TB
    subgraph Entry["1. Entry Points & Tooling"]
        CLI["cli.py (smartdb CLI)"]
        API["Python API (import smartdb)"]
        WL["workloads/ (retail, TPC-H, txn, distributed)"]
        BM["benchmarks/ (M1–M5)"]
    end

    subgraph DistLayer["7. Vector & Distributed Layer"]
        VS["vector.py (VectorStore)"]
        DVS["distributed/vector_cluster.py (DistributedVectorStore)"]
        SC["distributed/sharding.py (ShardedCluster / ShardRouter)"]
        RAFT["distributed/raft.py (RaftNode / RaftCluster)"]
        TWO["distributed/txn_2pc.py (2PC Coordinator / Participant)"]
        NODE["distributed/node.py (DatabaseNode + Transport)"]
    end

    subgraph InterfaceLayer["2. Interfaces & ORM Layer"]
        IF["interfaces.py (9 Protocols, Record, QueryResult, Errors)"]
        ORM["orm.py (MVCC-aware Table ORM)"]
    end

    subgraph EngineLayer["3. Engine & Query Layer"]
        DB["engine.py (SmartRetailDB)"]
        QP["query.py / vectorized.py / joins.py"]
        OPT["optimizer.py / explain.py"]
    end

    subgraph TxnLayer["4. Transactions & Recovery (src/smartdb/txn/)"]
        TM["manager.py (Transaction / TransactionManager)"]
        MVCC["versions.py (MVCC Snapshots / Vacuum)"]
        LM["lock_manager.py (Strict 2PL + Deadlocks)"]
        WAL["wal.py / recovery.py (CRC32 WAL + ARIES)"]
    end

    subgraph IndexLayer["5. Indexing Layer (src/smartdb/indexes/)"]
        IM["manager.py (IndexManager)"]
        BP["bplus_tree.py (BPlusTree)"]
        LSM["lsm_tree.py (LSMTree)"]
    end

    subgraph StorageLayer["6. Storage Layer (src/smartdb/storage/)"]
        ST["table.py / layouts.py / schema.py"]
        POOL["buffer_pool.py (shared BufferPool + WAL hook)"]
        BACK["page_file.py / object_store.py / encryption.py"]
    end

    CLI --> DB
    API --> ORM
    API --> DB
    API --> SC
    WL --> DB
    WL --> SC
    BM --> DB
    SC --> RAFT
    SC --> NODE
    DVS --> SC
    TWO --> NODE
    NODE --> DB
    VS --> DB
    ORM --> DB
    ORM --> IF
    ORM --> ST
    ORM --> IM
    DB --> QP
    DB --> OPT
    DB --> TM
    DB --> IM
    DB --> ST
    TM --> MVCC
    TM --> LM
    TM --> WAL
    WAL --> POOL
    IM --> BP
    IM --> LSM
    ST --> POOL
    POOL --> BACK
```

---

## 2. Project Structure

### 2.1 Git-Tracked Repository Layout

```text
smart-retail-adb/
├── .gitignore                        # Ignores venv, caches, egg-info, local DB/benchmark outputs
├── AGENTS.md                         # Workflow and engineering rules for AI coding agents
├── MANIFEST.in                       # Extra files included when packaging source distributions
├── README.md                         # Project overview, quick start, CLI and benchmark commands
├── pyproject.toml                    # PEP 621 package metadata, src/ layout, `smartdb` CLI entry point
├── requirements.txt                  # Build requirement (`setuptools>=68`)
├── benchmarks/
│   ├── benchmark_indexes.py          # Repeatable B+ Tree vs LSM write & point-lookup benchmark
│   ├── benchmark_storage.py          # Deterministic FIFO vs LRU buffer-pool benchmark
│   ├── benchmark_vectorized.py       # Row-by-row vs vectorized batch SELECT benchmark (warm-up + 5 repeats)
│   ├── benchmark_joins.py            # Nested-loop vs hash vs vectorized hash vs index NLJ benchmark
│   ├── benchmark_optimizer.py        # Optimizer estimated cost vs measured time benchmark
│   ├── benchmark_tpch.py             # TPC-H subset benchmark comparing plans against reference output
│   ├── generate_m3_charts.py         # Pure-Python SVG bar-chart generator for M3 benchmark CSVs
│   ├── generate_m6_charts.py         # Pure-Python SVG bar-chart generator for M1/M2 benchmark CSVs (#23)
│   ├── metrics.py                    # Shared warm-up timing summary (mean/median/p95/stdev) & env metadata
│   ├── run_suite.py                  # Unified reproducible benchmark runner + m6_suite_manifest.json (#22)
│   └── results/
│       ├── m3_environment.json       # Recorded OS, CPU, RAM, Python version for M3 benchmark runs
│       ├── m3_joins.csv              # Measured M3 INNER JOIN benchmark results (warm-up + 5 repeats)
│       ├── m3_optimizer.csv          # Measured M3 cost-based optimizer benchmark results (warm-up + 5 repeats)
│       ├── m3_tpch.csv               # Measured M3 TPC-H subset benchmark results (warm-up + 5 repeats)
│       ├── m3_vectorized.csv         # Measured M3 vectorized execution benchmark results (warm-up + 5 repeats)
│       └── charts/                   # Labeled pure-Python SVG latency charts for all 4 M3 benchmarks
├── docs/
│   ├── ARCHITECTURE.md               # Authoritative architecture, interfaces, file map, and Mermaid diagrams
│   ├── BENCHMARKS.md                 # Reproducible benchmark suite & command guide (M6 #22)
│   ├── DISTRIBUTED.md                # M5 distributed architecture, Raft, 2PC, vector search, benchmarks
│   ├── EVALUATION.md                 # M6 #23 performance, scalability & fault-tolerance evaluation report
│   ├── FINAL_REPORT.md               # M6 #24 final technical report & deliverables summary
│   ├── STUDENTS.md                   # Detailed undergraduate guide covering every part of the project
│   ├── TRANSACTIONS.md               # M4 transactions, MVCC, Strict 2PL, WAL, and ARIES recovery guide
│   ├── architecture.md               # Legacy M1/M2 notes (ignored — kept untouched)
│   └── milestone-checklist.md        # M1/M2 completion checklist and submission reminders
├── src/
│   └── smartdb/
│       ├── __init__.py               # Public package re-exports (M1–M7 classes, models, protocols, errors)
│       ├── ann.py                    # Bonus M7: `HashTextEmbedder`, persistent `IVFIndex`, `recall_at_k` (#25)
│       ├── cli.py                    # Interactive REPL (`smartdb`) and CLI argument parsing
│       ├── engine.py                 # `SmartRetailDB` orchestrator, shared BufferPool, catalogs, CRUD, SQL, vector_store()
│       ├── explain.py                # `PlanNode`, `QueryPlan`, ASCII tree & reproducible JSON export
│       ├── interfaces.py             # 9 Protocols, `Record`, `QueryResult`, type aliases, error hierarchy
│       ├── joins.py                  # `INNER JOIN` algorithms (nested-loop, hash, vectorized_hash, index nested-loop)
│       ├── optimizer.py              # Table/column stats (MVCC-aware), selectivity, cost model, plan selection
│       ├── orm.py                    # Lightweight MVCC-aware ORM `Table` API
│       ├── query.py                  # Recursive-descent SQL SELECT parser, AST, binder, 3-valued evaluator
│       ├── retail.py                 # `RetailStore` transactional end-to-end retail workflows (M6 #21)
│       ├── vector.py                 # Fixed-dimensional MVCC-aware `VectorStore` & exact top-k search
│       ├── vectorized.py             # `RecordBatch`, vectorized filter/projection, batch scan executor
│       ├── distributed/              # Node RPC, transports, sharding, Raft, 2PC, distributed vector search
│       ├── indexes/
│       │   ├── __init__.py           # Public exports for the indexes subpackage
│       │   ├── bplus_tree.py         # In-memory B+ Tree with duplicate buckets, remove, reset, and leaf links
│       │   ├── lsm_tree.py           # Memtable + sorted JSONL runs + durable tombstones + compaction
│       │   └── manager.py            # `choose_index_type` heuristic and `IndexManager` query-access facade
│       ├── storage/
│       │   ├── __init__.py           # Public exports for the storage subpackage
│       │   ├── buffer_pool.py        # Multi-stream FIFO/LRU page cache with pinning, dirty write-back, WAL hook
│       │   ├── encryption.py         # Optional paired same-length page transform wrapper
│       │   ├── layouts.py            # `RowLayout` (slotted JSON pages) and `ColumnLayout` (per-column streams)
│       │   ├── object_store.py       # Local one-file-per-page backend adapter (`LocalObjectStore`)
│       │   ├── page_file.py          # `PAGE_SIZE`, `PageBackend` protocol, contiguous `PageFile`
│       │   ├── schema.py             # `Column`, `TableSchema`, `VALID_DTYPES`, validation, serialization
│       │   └── table.py              # `StorageTable`: facade over `BufferPool` and `RowLayout`/`ColumnLayout`
│       └── txn/                      # MVCC, Strict 2PL LockManager, CRC32 WAL & ARIES recovery
├── tests/                            # 26 unittest modules (M1–M5 + integration, retail, benchmark suite tests)
└── workloads/
    ├── final_demo.py                 # One-command end-to-end M1–M6 final demonstration (#24)
    ├── generate_retail_data.py       # Deterministic generator (Products, Customers, Orders, OrderItems, Inventory)
    ├── generate_tpch_subset.py       # Deterministic 4-table TPC-H subset, 5 queries, reference evaluators
    ├── retail_distributed_demo.py    # End-to-end M5 distributed demo
    ├── retail_order_txn.py           # End-to-end M4 concurrent order & crash-recovery demo
    └── retail_workflow_demo.py       # End-to-end M6 Smart Retail workflow CLI demo (#21)
```

### 2.2 Untracked / Ignored Local Directories

You may also see local directories that are **not** part of the active tracked codebase:

- **Gitignored runtime/build outputs:** `.venv/`, `__pycache__/`, `.pytest_cache/`, `*.egg-info/`, `retail_data/`, `my_retail_db/`, `retail_benchmark_data/`, `benchmark_results/`, `*.tmp`.
- **Empty leftover directories from earlier branch refactors:** e.g. `src/smartdb/core/`, `src/smartdb/engine/`, `src/smartdb/query/`, `src/smartdb/indexes/bplus/`, `src/smartdb/indexes/lsm/`, `src/smartdb/storage/backends/`, `src/smartdb/storage/pages/`, `src/smartdb/storage/tables/`. They contain no tracked source files (at most `__pycache__/`).

---

## 3. File and Directory Reference

### 3.1 Root Files

| Path | Role |
| --- | --- |
| `.gitignore` | Excludes virtual environments, Python caches, packaging metadata, generated data/results, and atomic-write `.tmp` files. |
| `AGENTS.md` | Agent workflow rules: check GitHub issues assigned to `@me`, branch per issue, plan first, keep code simple, run tests, commit clearly, maintain `docs/ARCHITECTURE.md` and `docs/STUDENTS.md`, ignore `docs/architecture.md`, open PR without merging, and keep branches. |
| `MANIFEST.in` | Tells `setuptools` to include `README.md`, `requirements.txt`, `docs/*.md`, `benchmarks/*.py`, and `workloads/*.py` in source distributions. |
| `README.md` | User-facing summary, quick-start instructions, CLI examples, synthetic data generation, and benchmark commands. |
| `pyproject.toml` | Defines the `smart-retail-db` package (`0.1.0`), Python `>=3.10`, zero runtime dependencies, `src/` package layout, and the `smartdb = "smartdb.cli:main"` console script. |
| `requirements.txt` | Lists the build-time dependency (`setuptools>=68`). |

### 3.2 `docs/` — Project Documentation

| Path | Role |
| --- | --- |
| `docs/ARCHITECTURE.md` | This document: authoritative architecture, component interfaces, project structure, file/directory reference, and Mermaid diagrams. |
| `docs/DISTRIBUTED.md` | M5 distributed architecture, Raft, 2PC, distributed vector search, and benchmark analysis. |
| `docs/STUDENTS.md` | Detailed, student-friendly guide explaining every layer of the codebase, how components interact, and how to use the APIs with examples. |
| `docs/TRANSACTIONS.md` | M4 transactions, MVCC, Strict 2PL locking, deadlock detection, WAL, and ARIES recovery guide. |
| `docs/architecture.md` | Legacy short list of M1/M2 notes. Intentionally ignored in favor of `docs/ARCHITECTURE.md`. |
| `docs/milestone-checklist.md` | Checkbox tracker for M1 and M2 deliverables plus pre-submission reminders. |

### 3.3 `src/smartdb/` — Core Package

| Path | Role |
| --- | --- |
| `src/smartdb/__init__.py` | Re-exports `SmartRetailDB`, `Table`, `Record`, `QueryResult`, `Column`, `TableSchema`, storage/index classes, `Locator`/`RecordData`, all 5 protocols, all `SmartDBError` subclasses, and query AST/parser/evaluator helpers. |
| `src/smartdb/cli.py` | Interactive command-line shell (`smartdb`). Supports `--db`, `--buffer-frames`, `--policy`, `--backend`, regex-parsed `CREATE TABLE` (untyped or typed with `NOT NULL`), `INSERT INTO ... VALUES (...)`, `CREATE INDEX ... USING AUTO\|BPLUS\|LSM [READS n WRITES n]`, `SELECT ...`, `EXPLAIN <SELECT>`, `:explain`, `:explain-tree`, `:stats`, `:help`, `:quit`. |
| `src/smartdb/engine.py` | Implements `SmartRetailDB` — owns one shared `BufferPool`, table schemas (`catalog.json`), index definitions (`indexes.json`), `StorageTable` instances, cached `TableStats`, and `IndexManager`. Supports CRUD, `create_index()`, `execute()`, `execute_result()`, `explain(format="summary"\|"tree"\|"json")`, `explain_plan()`, `analyze()`, `optimize()`, `execute_optimized()`, `table()`, `list_tables()`, `get_schema()`, `buffer_stats()`, and `close()`. Rebuilds indexes on open. |
| `src/smartdb/explain.py` | Structured query plan visualization: `PlanNode`, `QueryPlan` (`to_dict`, `to_tree`, `to_json`, `export`), `format_plan_tree()`, and `build_query_plan()`. Renders read-only operator trees (scans, index lookups, filters, projections, joins) with estimated rows, costs, and candidate alternatives. |
| `src/smartdb/interfaces.py` | Defines shared type aliases (`Locator`, `RecordData`), error hierarchy (`SmartDBError`, `TableNotFoundError`, `TableExistsError`, `ColumnNotFoundError`, `RecordNotFoundError`, `ValidationError`), data models (`Record`, `QueryResult`), and five `@runtime_checkable` `Protocol` contracts (`SchemaProtocol`, `TableStorageProtocol`, `IndexProtocol`, `IndexAccessProtocol`, `QueryEngineProtocol`). |
| `src/smartdb/joins.py` | Implements `INNER JOIN` with equality conditions: `VALID_JOIN_ALGORITHMS`, `nested_loop_join()`, `hash_join()`, `vectorized_hash_join()` (batch-oriented via `iter_batches()`), `index_nested_loop_join()`, `choose_join_algorithm()`, `resolve_join_plan()`, `format_join_plan()`, and `execute_join()`. Handles duplicate keys, empty inputs, `NULL` key exclusion, `bool` vs `int` distinction, column qualification/ambiguity checks, and post-join `WHERE` filtering. |
| `src/smartdb/optimizer.py` | Cost-based query optimizer: `ColumnStats`, `TableStats`, `collect_table_stats()`, `collect_database_stats()`, `estimate_selectivity()`, `PlanCandidate`, `OptimizationResult`, `ExecutionReport`, and `CostBasedOptimizer` (`optimize()`, `execute_plan()`). Generates candidate scan/index/join plans, picks the cheapest, and compares estimated vs. actual execution cost. |
| `src/smartdb/orm.py` | Implements the lightweight ORM `Table` class wrapping a table in `SmartRetailDB`. Validates fields, columns, locators, record shapes, `batch_size`, and range bounds. Routes writes (`insert`, `insert_many`, partial `update`, `delete`) through `SmartRetailDB` so indexes stay in sync. Routes reads (`get`, `iter_records`, `iter_batches`, `all`, `find_records`, `find`, `find_one`, `range`, `count`) through `StorageTable` and `IndexManager` with projection and plan strings. |
| `src/smartdb/query.py` | Tokenizer, recursive-descent parser (`parse_select`), AST (`SelectQuery`, `Comparison`, `LogicalOp`, `NotOp`, `Parameter`), safe parameter binder (`bind_parameters`), column/format helpers (`referenced_columns`, `format_expr`), and 3-valued `NULL` evaluator (`evaluate_expr`, `evaluate_where`). |
| `src/smartdb/vectorized.py` | Pure-Python vectorized execution over columnar batches: `DEFAULT_BATCH_SIZE` (256), `validate_batch_size()`, `RecordBatch` (`from_column_dict`, `project`, `select`, `to_rows`), `evaluate_batch_expr()`, `filter_batch()`, and `execute_vectorized_scan()`. |

### 3.4 `src/smartdb/storage/` — Storage Engine Subpackage

| Path | Role |
| --- | --- |
| `src/smartdb/storage/__init__.py` | Re-exports `PAGE_SIZE`, `PageFile`, `PageBackend`, `BufferPool`, `BufferStats`, `Column`, `TableSchema`, `RowLayout`, `ColumnLayout`, `StorageTable`, `LocalObjectStore`, and `TransformingBackend`. |
| `src/smartdb/storage/page_file.py` | Defines `PAGE_SIZE = 4096`, the `PageBackend` structural `Protocol`, and `PageFile` (single contiguous binary file of fixed-size pages with bounds/size validation and `flush()` on write/allocate/close). |
| `src/smartdb/storage/object_store.py` | Implements `LocalObjectStore` conforming to `PageBackend`, storing each page as `page_{page_id:012d}.obj` in a directory. Demonstrates object-store abstraction locally (not an S3 client). |
| `src/smartdb/storage/encryption.py` | Implements `TransformingBackend`, wrapping any `PageBackend` with paired same-length `encrypt`/`decrypt` callables (defaults to identity; explicitly transforms the zero page on `allocate_page()`). Hooks only — **no built-in cryptography**. |
| `src/smartdb/storage/buffer_pool.py` | Implements `BufferStats` and multi-stream `BufferPool`. Frames are keyed by `(stream_id, page_id)` inside an `OrderedDict` (`FIFO` or `LRU`). Supports `register_backend()`, `unregister_backend()`, `pin_page()`, `unpin_page()`, dirty write-back on eviction, `flush(stream_id=...)`, `close()`, and `snapshot()`. |
| `src/smartdb/storage/schema.py` | Defines `VALID_DTYPES = {"ANY", "INT", "FLOAT", "STR", "BOOL"}`, frozen `Column(name, dtype, nullable)`, and `TableSchema`. Validates exact field sets, nullability, and types (int-to-float coercion for `FLOAT`, rejecting `bool` for `INT`/`FLOAT`), and supports `to_dict()` / `from_spec()` / `from_dict()`. |
| `src/smartdb/storage/layouts.py` | Implements `encode_records()`/`decode_records()`/`empty_page()` helpers plus `RowLayout` (slotted JSON pages where deletes write `None` tombstones to keep `(page_id, slot_id)` stable; overflow on update tombstones old slot and appends) and `ColumnLayout` (one page stream per column with 8-byte `(payload_len, item_count)` header plus `_tombstones` stream, `(0, row_id)` locators, projection-only I/O, and batched iteration). |
| `src/smartdb/storage/table.py` | Implements `StorageTable`, owning/sharing a `BufferPool`, opening `PageFile` (`backend_kind="page"`) or `LocalObjectStore` (`backend_kind="objects"`) with optional `TransformingBackend`, registering stream(s) for `RowLayout` or `ColumnLayout`, and exposing `insert`, `get_record`, `update`, `delete`, `iter_records`, `iter_batches`, `scan`, `flush`, and `close`. |

### 3.5 `src/smartdb/indexes/` — Indexing Subpackage

| Path | Role |
| --- | --- |
| `src/smartdb/indexes/__init__.py` | Re-exports `BPlusTree`, `LSMTree`, `IndexManager`, and `choose_index_type`. |
| `src/smartdb/indexes/bplus_tree.py` | In-memory educational `BPlusTree` (`order=16` by default, min 3). Leaf nodes hold sorted keys, duplicate locator buckets, and `next` sibling pointers. Supports `insert()`, `search()`, `remove()` (no rebalancing), and `range_search(low, high)`. Rebuilt from storage on DB open. |
| `src/smartdb/indexes/lsm_tree.py` | Disk-persisted `LSMTree` with in-memory `memtable`, sorted JSONL runs (`run_XXXXXXXX.jsonl`, flushing at `flush_threshold=128`), durable tombstone log (`tombstones.jsonl`), `reset()`, `search()`, `range_search()`, and automatic compaction into `run_00000000.jsonl` once `len(runs) >= 8` (dropping tombstoned entries). |
| `src/smartdb/indexes/manager.py` | Defines `choose_index_type(reads, writes)` (`"LSM"` when `writes > max(1, reads) * 2`, else `"BPLUS"`) and `IndexManager` (`create`, `add`, `remove`, `has_index`, `indexed_fields`, `search`, `range_search`, `kind`, `close`). Satisfies `IndexAccessProtocol`. |

### 3.6 `tests/` — Automated Test Suite

Uses Python's standard `unittest` framework (run with `PYTHONPATH=src python -m unittest discover -s tests -v`).

| Path | Role |
| --- | --- |
| `tests/test_storage.py` | Tests `PageFile`, multi-stream `BufferPool` (FIFO/LRU, pinning, unregister), `TableSchema`, `RowLayout` and `ColumnLayout` CRUD & projection I/O savings, `TransformingBackend`, `LocalObjectStore`, and `StorageTable` persistence. |
| `tests/test_tpch.py` | Tests deterministic TPC-H subset generation and verifies all 5 adapted queries against independent pure-Python reference evaluators across every valid physical plan and both `row`/`column` layouts. |
| `tests/test_indexes.py` | Tests `BPlusTree` splits/duplicates/range/remove, `LSMTree` flush/reload/tombstones/compaction/reset, and `choose_index_type`. |
| `tests/test_joins.py` | Tests `nested_loop`, `hash`, `index_nested_loop` (`BPLUS` and `LSM`), and `auto` `INNER JOIN` equivalence, duplicate keys, empty inputs, `NULL` exclusion, swapped `ON`, qualified/unqualified projection, post-join parameterized `WHERE`, and error handling. |
| `tests/test_optimizer.py` | Tests statistics collection (`row`/`column`), selectivity estimation for all operators, distribution-driven plan selection (single-table and join), `force_plan`, `ExecutionReport` metrics, and invalid query/plan rejection. |
| `tests/test_engine.py` | Tests `SmartRetailDB` full lifecycle, LSM persistence, `objects` backend, query parser safety, shared buffer pool, typed schema enforcement, `update`/`delete` index maintenance, index rebuild on open, and CLI typed field parsing. |
| `tests/test_explain.py` | Tests single-table and join `QueryPlan` trees, ASCII/JSON reproducibility, file export, `db.explain(format=...)`, and rejection of data-modifying statements. |
| `tests/test_orm_and_interfaces.py` | Tests runtime `Protocol` conformance, ORM `Table` CRUD and persistence on `row` and `column` layouts, `find`/`range` across table scans/`BPLUS`/`LSM` indexes, `QueryResult` helpers, `execute_result()`, `iter_records`/`iter_batches`, and input validation/error hierarchy. |
| `tests/test_query.py` | Tests SQL-like `SELECT` projection, comparisons, `IS [NOT] NULL`, `AND`/`OR`/`NOT` precedence, parentheses, 3-valued `NULL` logic, positional/named parameter binding, index equality and range scans, `explain()` plans, and invalid query rejection. |
| `tests/test_vectorized.py` | Tests `RecordBatch` operations/validation, 3-valued vectorized filtering, equivalence with row-by-row execution across empty/single/large datasets, batch sizes `1`–`1000`, `row` and `column` layouts, `explain`/`execute_result`, and error handling. |
| `tests/test_workload.py` | Tests deterministic generation of all 5 retail tables (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`), total consistency, and incremental appends. |

### 3.7 `benchmarks/` and `workloads/` — Evaluation & Data Generation

| Path | Role |
| --- | --- |
| `benchmarks/benchmark_storage.py` | Builds a deterministic hot/cold page trace (`--seed`, `--pages`, `--accesses`, `--capacity`), compares `FIFO` vs `LRU`, and writes metrics to CSV (`benchmarks/results/m1_storage.csv`). |
| `benchmarks/benchmark_indexes.py` | Measures build cost and index size, point/range lookup, read-heavy (90/10) and write-heavy (10/90) mixes for `BPLUS` vs `LSM`, plus engine-level indexed lookup vs full scan and insert cost with/without an index (1 warm-up + `--repeats` runs, mean/median/p95/stdev, correctness asserted), and writes CSV (`benchmarks/results/m2_indexes.csv`). |
| `benchmarks/benchmark_vectorized.py` | Benchmarks row-by-row vs. vectorized `SELECT` execution across layouts and batch sizes, asserts output equivalence on every run, and saves per-repeat + median rows to `benchmarks/results/m3_vectorized.csv`. |
| `benchmarks/benchmark_joins.py` | Benchmarks `nested_loop`, `hash`, and `index_nested_loop` (`BPLUS`) across `unique`, `skewed`, and `selective` distributions, asserts multiset equivalence, and saves per-repeat + median rows to `benchmarks/results/m3_joins.csv`. |
| `benchmarks/benchmark_optimizer.py` | Compares optimizer estimated cost and cardinality against measured elapsed time and buffer reads across 6 single-table and join scenarios, saving results to `benchmarks/results/m3_optimizer.csv`. |
| `benchmarks/benchmark_tpch.py` | Evaluates all 5 adapted TPC-H queries across every valid plan (`table_scan`, `vectorized_scan`, `index_range_scan`, `nested_loop`, `hash`, `index_nested_loop`), verifies output against `reference_result()`, and saves raw + median rows to `benchmarks/results/m3_tpch.csv`. |
| `benchmarks/results/m3_joins.csv` | Tracked raw + summary benchmark results from `benchmark_joins.py` (seed 42, warm-up + 5 repeats). |
| `benchmarks/metrics.py` | Shared helper capturing machine/OS/Python metadata (`m3_environment.json`) and summarizing elapsed seconds into `mean_ms`, `median_ms`, `p95_ms`, and `stdev_ms`. |
| `benchmarks/generate_m3_charts.py` | Pure-Python generator producing 4 labeled horizontal bar-chart SVGs in `benchmarks/results/charts/` from the M3 summary CSV rows. |
| `benchmarks/results/m3_environment.json` | Recorded machine specs (OS, CPU model/cores, RAM, Python version, UTC timestamp) for the saved M3 benchmark runs. |
| `benchmarks/results/charts/*.svg` | Labeled latency comparison charts for vectorized SELECT, JOIN algorithms, optimizer plan selection, and the TPC-H subset. |
| `benchmarks/results/m3_optimizer.csv` | Tracked optimizer estimate vs. measured timing results from `benchmark_optimizer.py` (seed 42, 3 repeats). |
| `benchmarks/results/m3_tpch.csv` | Tracked TPC-H subset benchmark results (200 customers, 600 orders, 200 parts, 1,800 lineitems, seed 42, 3 repeats). |
| `benchmarks/results/m3_vectorized.csv` | Tracked raw + median benchmark results from `benchmark_vectorized.py` (5,000 rows, seed 42, batch sizes 64/256/1024, 3 repeats). |
| `workloads/generate_retail_data.py` | Deterministically populates `Products`, `Customers`, `Orders`, `OrderItems`, and `Inventory` via `SmartRetailDB` (supports `--backend page\|objects`, `--layout row\|column`, and incremental appends). |
| `workloads/generate_tpch_subset.py` | Deterministically generates the 4-table TPC-H subset (`Customer`, `Orders`, `Lineitem`, `Part`), creates `BPLUS` indexes, defines the 5 adapted queries (`TPCH_QUERIES`), and provides pure-Python `reference_result()` evaluators. |

---

## 4. Component Interfaces & Assumptions

### 4.1 Interface Contracts (`src/smartdb/interfaces.py`)

All contracts are `@runtime_checkable` `typing.Protocol` classes (`SchemaProtocol`, `TableStorageProtocol`, `IndexProtocol`, `IndexAccessProtocol`, `QueryEngineProtocol`, `TransactionProtocol`, `VectorStoreProtocol`, `ClusterProtocol`, and `Transport` in `distributed/transport.py`) so query, transaction, vector, and distributed components depend on stable interfaces rather than concrete classes:

```mermaid
classDiagram
    class SchemaProtocol {
        <<Protocol>>
        +columns tuple
        +field_names list~str~
        +validate_record(record) dict
        +to_dict() list
    }

    class TableStorageProtocol {
        <<Protocol>>
        +schema SchemaProtocol
        +fields list~str~
        +layout str
        +insert(record) Locator
        +get_record(locator) dict
        +update(locator, record) Locator
        +delete(locator) None
        +iter_records(columns) Iterator
        +iter_batches(columns, batch_size) Iterator
        +scan(field, value, columns) list
    }

    class IndexProtocol {
        <<Protocol>>
        +insert(key, value) None
        +remove(key, value) bool
        +search(key) list
        +range_search(low, high) list
    }

    class IndexAccessProtocol {
        <<Protocol>>
        +has_index(table, field) bool
        +kind(table, field) str
        +indexed_fields(table) list~str~
        +search(table, field, value) list~Locator~
        +range_search(table, field, low, high) list
    }

    class QueryEngineProtocol {
        <<Protocol>>
        +execute(sql) list~dict~
        +execute_result(sql) QueryResult
        +explain(sql) str
    }

    class Record {
        +table str
        +values dict
        +locator Locator
        +to_dict() dict
    }

    class QueryResult {
        +columns tuple~str~
        +rows list~dict~
        +table str
        +plan str
        +first() dict
        +is_empty() bool
        +to_dicts() list~dict~
    }

    SchemaProtocol <|.. TableSchema
    TableStorageProtocol <|.. StorageTable
    IndexProtocol <|.. BPlusTree
    IndexProtocol <|.. LSMTree
    IndexAccessProtocol <|.. IndexManager
    QueryEngineProtocol <|.. SmartRetailDB
```

### 4.2 Error Hierarchy

Every specific database exception inherits from both `SmartDBError` and the matching Python built-in exception so callers can catch either the domain error or the standard `KeyError`/`ValueError`:

| Exception | Inherits from | When raised |
| --- | --- | --- |
| `SmartDBError` | `Exception` | Base class for all Smart Retail DB errors |
| `TableNotFoundError` | `SmartDBError`, `KeyError` | Table name does not exist in the catalog |
| `TableExistsError` | `SmartDBError`, `ValueError` | `create_table()` called for an existing table |
| `ColumnNotFoundError` | `SmartDBError`, `KeyError` | Unknown column in query, filter, projection, update, or index creation |
| `RecordNotFoundError` | `SmartDBError`, `KeyError` | Locator points outside range or to a deleted record |
| `ValidationError` | `SmartDBError`, `ValueError` | Invalid identifier, layout, locator shape, record mapping, missing/extra fields, `NOT NULL` violation, invalid `batch_size`, or incomparable range bounds |

*(Note: wrong data types in `Column.validate_value()` continue to raise `TypeError` for backward compatibility with existing tests.)*

### 4.3 Key Design Assumptions

1. **Zero external DBMS:** All reads, writes, scans, and index lookups run through `StorageTable`, `BufferPool`, and `IndexManager`.
2. **Locators are `(page_id, slot_id)` tuples:**
   - In `RowLayout`, `page_id` is the data page index and `slot_id` is the slot within that page. Deletes set the slot to `None` so surviving locators remain stable. If an update overflows the page, the old slot is tombstoned and the row is appended at a new locator.
   - In `ColumnLayout`, locators are `(0, row_id)` and deletions are recorded in the `_tombstones` page stream.
3. **Write consistency through `SmartRetailDB`:** `Table.insert`, `Table.update`, and `Table.delete` always delegate to `SmartRetailDB` so every secondary index stays synchronized with storage.
4. **Index rebuild on reopen:** On startup, `SmartRetailDB._load_indexes()` rebuilds all registered indexes (`BPLUS` and `LSM`) from live rows, resetting persisted LSM runs first so stale entries cannot linger after unindexed writes or crashes.
5. **Range query semantics:** Bounds `low` and `high` are inclusive and optional (open-ended). `None` (SQL `NULL`) field values are excluded from range results. If `low > high`, an empty `QueryResult` is returned immediately.
6. **Transactions, recovery, and distributed coordination:** Single-node ACID transactions (`READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`), MVCC snapshots, CRC32 WAL, and 3-phase ARIES recovery live in `src/smartdb/txn/`. Distributed sharding, Raft replication, 2PC, and vector search live in `src/smartdb/distributed/` and `src/smartdb/vector.py`. All single-node read APIs (`execute`, `execute_result`, `execute_optimized`, `collect_table_stats`, `orm.Table`, `VectorStore`, and `DatabaseNode._handle_scan`) filter through MVCC visibility whenever version metadata is present (`len(db.txn.versions) > 0`).

### 4.4 Supported SQL-Like `SELECT` Grammar & Evaluation Semantics

`src/smartdb/query.py` defines a small, explicit grammar parsed by a recursive-descent parser:

```ebnf
query       := "SELECT" select_list "FROM" identifier [ join_clause ] [ "WHERE" expr ] [ ";" ]
select_list := "*" | col_ref ( "," col_ref )*
join_clause := [ "INNER" ] "JOIN" identifier "ON" col_ref "=" col_ref
col_ref     := identifier [ "." identifier ]
expr        := or_expr
or_expr     := and_expr ( "OR" and_expr )*
and_expr    := not_expr ( "AND" not_expr )*
not_expr    := "NOT" not_expr | primary
primary     := "(" expr ")" | comparison
comparison  := col_ref comp_op value
             | col_ref "IS" [ "NOT" ] "NULL"
comp_op     := "=" | "!=" | "<>" | "<" | "<=" | ">" | ">="
value       := literal | placeholder
literal     := [ "-" ] number | string | "TRUE" | "FALSE" | "NULL" | "NONE"
placeholder := "?" | ":" identifier
```

- **AST nodes:** `SelectQuery(table, columns, where)`, `Comparison(field, op, value)`, `LogicalOp(op, left, right)`, `NotOp(expr)`, and `Parameter(name, index)`. `<>` normalizes to `!=`.
- **Safe parameterization:** `bind_parameters(query, params)` binds positional `?` (`list`/`tuple`) or named `:name` (`dict`) scalar values (`None`, `bool`, `int`, `float`, `str`) directly into AST nodes without string interpolation. Mixing styles, wrong counts, missing keys, or non-scalar values raise `ValidationError`.
- **3-valued `NULL` logic:** Comparisons involving `None` evaluate to `None` (unknown) except `IS NULL` / `IS NOT NULL`. `AND`, `OR`, and `NOT` propagate unknowns per SQL rules; rows pass `WHERE` only when the root expression evaluates to `True`.
- **Injection resistance:** Comparisons require a column identifier on the left-hand side and trailing statements after `;` are rejected, so patterns like `OR 1=1` and `; DROP TABLE ...` raise `ValidationError`.
- **Access paths in `SmartRetailDB`:** Single `=` predicates on an indexed column use `INDEX LOOKUP`; single `<`, `<=`, `>`, `>=` predicates on an indexed column use `INDEX RANGE SCAN` (re-checking strict bounds on fetched rows); all other queries use `TABLE SCAN`, reading only projected and filter columns.

### 4.5 Vectorized Query Execution (`src/smartdb/vectorized.py`)

Instead of calling the AST evaluator once per row dict, vectorized execution processes chunks of `batch_size` rows (default `DEFAULT_BATCH_SIZE = 256`) stored as columnar Python lists (`RecordBatch`):

```mermaid
flowchart LR
    ST["StorageTable.iter_batches(read_cols, batch_size)"] --> RB["RecordBatch (col -> list)"]
    RB --> FLT["evaluate_batch_expr + select(mask)"]
    FLT --> PRJ["project(output_cols)"]
    PRJ --> OUT["to_rows(output_cols) -> list[dict]"]
```

- **Equivalence guarantee:** `evaluate_batch_expr()` implements the exact same SQL 3-valued `NULL` rules, `bool` vs. numeric mismatch checks, and `ValidationError` semantics as `query.evaluate_expr()`.
- **Projection pushdown:** `execute_vectorized_scan()` reads only `output_cols` plus columns referenced in `WHERE`; after filtering, `project(output_cols)` slices only the requested column lists before materializing row dicts.
- **Usage:** Pass `vectorized=True, batch_size=N` to `SmartRetailDB.execute()`, `execute_result()`, or `explain()`. When an index fast path does not apply, `SmartRetailDB` runs `execute_vectorized_scan()` and reports `VECTORIZED SCAN <table> (layout=..., batch_size=...)` in `explain()`.
- **Benchmark:** Reproduce with `PYTHONPATH=src python benchmarks/benchmark_vectorized.py --records 5000 --batch-sizes 64,256,1024 --repeats 3`. Raw and median timings are saved in `benchmarks/results/m3_vectorized.csv`.

### 4.6 `INNER JOIN` Algorithms (`src/smartdb/joins.py`)

```mermaid
flowchart TD
    Q["SELECT ... FROM L INNER JOIN R ON L.k = R.k"] --> R["resolve_join_plan()"]
    R --> A{"join_algorithm"}
    A -- nested_loop --> NL["nested_loop_join: O(N * M)"]
    A -- hash --> HJ["hash_join: build R buckets, probe L, O(N + M)"]
    A -- index_nested_loop --> INL["index_nested_loop_join: scan L, probe index on R.k"]
    A -- auto --> AUTO{"index on R.k?"}
    AUTO -- Yes --> INL
    AUTO -- No --> HJ
    NL --> FLT["Merge qualified dict + evaluate WHERE + PROJECT"]
    HJ --> FLT
    INL --> FLT
```

| Algorithm | Time complexity | Memory | Best use case | Trade-off / limitation |
| --- | --- | --- | --- | --- |
| `nested_loop` | `O(N × M)` | `O(1)` extra (rows loaded for scan) | Very small tables or baseline verification | Slow as table sizes grow |
| `hash` | `O(N + M)` avg | `O(M)` hash table on right input | General equi-joins, skewed duplicates, no index | Needs memory for the build side |
| `vectorized_hash` | `O(N + M)` avg | `O(M)` hash table + batch vectors | Batch-oriented equi-joins via `iter_batches()` (probes key vector before materializing left rows) | Slightly higher dict-batch overhead on tiny inputs |
| `index_nested_loop` | `O(N × log M)` + fetches | `O(1)` extra | Small/selective left side + indexed right key | Requires an index on right key; repeated page fetches hurt under heavy duplicate skew |

**Current limitations:** Equality `INNER JOIN` only (no `LEFT`/`RIGHT`/`FULL` outer joins, non-equality `ON` conditions, multi-way joins, or unaliased self-joins). `NULL` join keys never match, and `bool` values never match `int`/`float`. Note also that existing M2 `BPlusTree`/`LSMTree` indexes require non-`NULL` comparable keys.

**Benchmark:** Reproduce with `PYTHONPATH=src python benchmarks/benchmark_joins.py --repeats 3 --seed 42` (saved in `benchmarks/results/m3_joins.csv`).

### 4.7 Cost-Based Query Optimizer (`src/smartdb/optimizer.py`)

```mermaid
flowchart LR
    SQL["SQL Query + params"] --> PARSE["parse_select + bind + validate"]
    STATS["db.analyze() / TableStats cache"] --> OPT["CostBasedOptimizer.optimize()"]
    PARSE --> OPT
    OPT --> CAND["Generate candidates: scan / vectorized / index / join"]
    CAND --> COST["Estimate selectivity, rows & cost"]
    COST --> PICK["Select lowest estimated_cost plan"]
    PICK --> EXEC["execute_plan(): run & record actual time / I/O"]
```

- **Cost formulas (abstract units):**
  - `table_scan`: `io_pages * 1.0 + row_count * 0.01`
  - `vectorized_scan`: `io_pages * 1.0 + row_count * 0.006 + 0.05`
  - `index_lookup`: `0.5 + est_rows * 0.25`
  - `index_range_scan`: `0.5 + est_rows * (0.25 + 0.01)`
  - `nested_loop`: `(left_pages + right_pages) * 1.0 + L * R * 0.002`
  - `hash`: `(left_pages + right_pages) * 1.0 + R * 0.015 + L * 0.012`
  - `index_nested_loop`: `left_pages * 1.0 + L * (0.5 + (R / ndv_R) * 0.25)`
- **Key assumptions:**
  1. **Uniform value distribution** inside each column (`=` selectivity is `1 / NDV`, ranges linearly interpolate between `min_value` and `max_value`).
  2. **Predicate independence** (`AND` multiplies selectivities; `OR` uses `p + q - pq`).
  3. **Join containment** (`est_join_rows = (L * R) / max(ndv_L, ndv_R)`).
  4. **Explicit stats refresh:** `db._stats_cache` is populated lazily and refreshed whenever `db.analyze()` is called; heavy writes without calling `analyze()` may leave cached stats stale.
- **Benchmark:** Reproduce with `PYTHONPATH=src python benchmarks/benchmark_optimizer.py --repeats 3 --seed 42` (saved in `benchmarks/results/m3_optimizer.csv`).

### 4.8 `EXPLAIN` & Query Plan Visualization (`src/smartdb/explain.py`)

`explain_plan()` and `explain(..., format="tree"|"json")` inspect the optimizer's chosen plan without executing any data-modifying statement (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP` are rejected by `parse_select()`).

**Example `SELECT` tree:**
```text
Projection (columns=['name']) [est_rows=1.0, est_cost=0.75]
└── IndexLookup (table=Customers, column=customer_id, index=BPLUS, predicate=customer_id = 42) [est_rows=1.0, est_cost=0.75]
```

**Example `INNER JOIN` tree:**
```text
Projection (columns=['Orders.order_id', 'Customers.name']) [est_rows=59.4, est_cost=8.8]
└── Filter (predicate=Orders.total >= 100) [est_rows=59.4, est_cost=8.8]
    └── HashJoin (algorithm=hash, on=Orders.customer_id = Customers.customer_id) [est_rows=59.4, est_cost=8.8]
        ├── TableScan (table=Orders, layout=row) [est_rows=150.0, est_cost=2.0]
        └── TableScan (table=Customers, layout=row) [est_rows=200.0, est_cost=2.0]
```

**Example `INNER JOIN` JSON export (`plan.to_json()` / `plan.export("plan.json", fmt="json")`):**
```json
{
  "sql": "SELECT Orders.order_id, Customers.name FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id WHERE total >= 100",
  "selected_plan_type": "hash",
  "estimated_rows": 59.4,
  "estimated_cost": 8.8,
  "plan": {
    "operator": "Projection",
    "details": { "columns": ["Orders.order_id", "Customers.name"] },
    "estimated_rows": 59.4,
    "estimated_cost": 8.8,
    "children": [ ... ]
  },
  "alternatives": [
    { "plan_type": "hash", "estimated_rows": 59.4, "estimated_cost": 8.8, "selected": true },
    { "plan_type": "nested_loop", "estimated_rows": 59.4, "estimated_cost": 64.0, "selected": false },
    { "plan_type": "index_nested_loop", "estimated_rows": 59.4, "estimated_cost": 114.5, "selected": false }
  ]
}
```

### 4.9 TPC-H Subset & Query Benchmarks (`workloads/generate_tpch_subset.py`, `benchmarks/benchmark_tpch.py`)

A deterministic 4-table TPC-H schema (`Customer`, `Orders`, `Lineitem`, `Part`) with `BPLUS` indexes on `Customer.c_custkey`, `Orders.o_orderkey`, `Orders.o_custkey`, `Lineitem.l_shipdate`, and `Part.p_partkey` evaluates 5 adapted TPC-H queries against independent pure-Python reference evaluators:

| Query | Adapted TPC-H Stage | Supported Operations |
| --- | --- | --- |
| `TPCH_Q6_FILTER` | Q6 scan/filter stage | Projection, ISO date/numeric range comparisons, multi-predicate `AND` |
| `TPCH_Q1_FILTER` | Q1 scan/filter stage | Projection, indexed string date range filter (`<=`) |
| `TPCH_Q19_FILTER` | Q19 filter stage | Projection, parenthesized `OR` of `AND` predicates |
| `TPCH_Q3_JOIN` | Q3 core join stage | Two-table `INNER JOIN`, post-join `AND` filter, qualified projection |
| `TPCH_Q12_JOIN` | Q12 core join stage | Fact-to-dimension `INNER JOIN`, post-join date range filter |

- **Reproduce saved benchmark (`benchmarks/results/m3_tpch.csv`):**
  ```bash
  PYTHONPATH=src python benchmarks/benchmark_tpch.py --customers 200 --orders 600 --parts 200 --lineitems-per-order 3 --seed 42 --repeats 3
  ```
- **Dataset config:** 200 customers, 600 orders, 200 parts, 1,800 lineitems, `row` layout, `seed=42`, 3 repeats.
- **Note on cardinality estimate:** String date range predicates (such as `l_shipdate <= '1998-09-02'` in `TPCH_Q1_FILTER`) fall back to the optimizer's default `0.33` range selectivity because linear interpolation currently applies to numeric columns only.
- **Unsupported TPC-H features (intentionally excluded in M3):** `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`/`TOP`, aggregate functions (`SUM`, `AVG`, `COUNT`, `MIN`, `MAX`), `CASE WHEN`, `LIKE`, `IN`, `BETWEEN`, correlated/uncorrelated subqueries, `EXISTS`/`NOT EXISTS`, 3+-way joins, outer joins (`LEFT`/`RIGHT`/`FULL`), and computed arithmetic expressions (`l_extendedprice * (1 - l_discount)`).

---

## 5. Detailed Subsystem Architecture

### 5.1 Storage Backend Class & Composition Diagram

```mermaid
classDiagram
    class PageBackend {
        <<Protocol>>
        +page_size int
        +page_count int
        +allocate_page() int
        +read_page(page_id) bytes
        +write_page(page_id, data) None
        +close() None
    }

    class PageFile {
        +path Path
        +page_size int
        +allocate_page() int
        +read_page(page_id) bytes
        +write_page(page_id, data) None
        +close() None
    }

    class LocalObjectStore {
        +directory Path
        +page_size int
        +allocate_page() int
        +read_page(page_id) bytes
        +write_page(page_id, data) None
        +close() None
    }

    class TransformingBackend {
        +backend PageBackend
        -_encrypt Callable
        -_decrypt Callable
        +allocate_page() int
        +read_page(page_id) bytes
        +write_page(page_id, data) None
        +close() None
    }

    class BufferPool {
        +capacity int
        +policy str
        -_backends dict
        -_frames OrderedDict
        -_dirty set
        -_pins dict
        +stats BufferStats
        +register_backend(stream_id, backend) None
        +read_page(page_id, stream_id) bytes
        +write_page(page_id, data, stream_id) None
        +pin_page(page_id, stream_id) bytes
        +unpin_page(page_id, stream_id) None
        +flush(stream_id) None
        +snapshot() dict
    }

    class StorageTable {
        +schema TableSchema
        +fields list
        +layout str
        +backend_kind str
        +pool BufferPool
        +insert(record) Locator
        +get_record(locator) dict
        +update(locator, record) Locator
        +delete(locator) None
        +iter_records(columns) Iterator
        +iter_batches(columns, batch_size) Iterator
        +scan(field, value, columns) list
        +close() None
    }

    PageBackend <|.. PageFile
    PageBackend <|.. LocalObjectStore
    PageBackend <|.. TransformingBackend
    TransformingBackend o--> PageBackend : wraps
    BufferPool o--> PageBackend : caches per stream
    StorageTable o--> BufferPool : shares or owns
```

### 5.2 Fixed-Size Page Formats (`RowLayout` vs `ColumnLayout`)

Every page on disk is **exactly 4,096 bytes** (`PAGE_SIZE`):

- **Row page (`RowLayout`):** `4-byte big-endian payload_len` + UTF-8 JSON `{"layout":"row","records":[{...}, null, {...}]}` + zero padding. Deleted slots become `null` to preserve `(page_id, slot_id)` locators.
- **Column page (`ColumnLayout`):** `4-byte big-endian payload_len` + `4-byte big-endian item_count` + UTF-8 JSON array `[v0, v1, ...]` + zero padding. Each column lives in its own stream (`<table>.col.<col>`), so reading a subset of columns skips unrequested column files. Deleted row IDs are appended to `<table>._tombstones`.

### 5.3 Multi-Stream Buffer Pool (`FIFO` / `LRU` + Pinning)

```mermaid
flowchart TD
    REQ["read_page(page_id, stream_id)"] --> HIT{"(stream_id, page_id) in _frames?"}
    HIT -- Yes --> INC_H["stats.hits += 1"]
    INC_H --> TOUCH_H{"policy == LRU?"}
    TOUCH_H -- Yes --> MOVE["move_to_end(key)"]
    TOUCH_H -- No --> RET["Return cached bytes"]
    MOVE --> RET

    HIT -- No --> INC_M["stats.misses += 1, stats.disk_reads += 1"]
    INC_M --> READ["backend.read_page(page_id)"]
    READ --> EVICT{"len(_frames) >= capacity?"}
    EVICT -- No --> STORE["_frames[key] = data"]
    EVICT -- Yes --> VIC["Find oldest unpinned frame (pin count == 0)"]
    VIC --> POP["Pop victim frame"]
    POP --> DIRTY{"victim in _dirty?"}
    DIRTY -- Yes --> WB["backend.write_page, disk_writes += 1, unmark dirty"]
    DIRTY -- No --> INC_E["stats.evictions += 1"]
    WB --> INC_E
    INC_E --> STORE
    STORE --> RET
```

### 5.4 LSM Tree Lifecycle, Tombstones & Compaction

```mermaid
flowchart LR
    W["insert(key, locator)"] --> MT["memtable dict (key -> list of locators)"]
    REM["remove(key, locator)"] --> TMB["append to tombstones.jsonl & _tombstones set"]
    MT --> FULL{"len(memtable) >= flush_threshold (128)?"}
    FULL -- Yes --> FL["flush(): skip tombstoned, sort keys, write .tmp, replace run_XXXXXXXX.jsonl"]
    CL["close()"] --> FL
    FL --> CHECK{"len(runs) >= 8?"}
    CHECK -- Yes --> CMP["compact(): merge runs + memtable, drop tombstones, write run_00000000.jsonl"]
    CHECK -- No --> READY["Runs ready for search / range_search"]
    CMP --> READY
```

---

## 6. Core Runtime Flows

### 6.1 ORM `Table` Write & Read Sequence

```mermaid
sequenceDiagram
    participant App as Python Caller
    participant T as orm.Table
    participant DB as SmartRetailDB
    participant ST as StorageTable
    participant IM as IndexManager

    Note over App,IM: Write path (insert / update / delete)
    App->>T: table.insert(name="Book", price=12.5)
    T->>T: validate mapping & TableSchema
    T->>DB: db.insert(table.name, validated)
    DB->>ST: insert(validated)
    ST-->>DB: locator = (page_id, slot_id)
    loop For each field in table.fields
        DB->>IM: add(table.name, field, value, locator)
    end
    DB-->>T: locator
    T-->>App: Record(table, values, locator)

    Note over App,IM: Read path (find / range)
    App->>T: table.find(columns=["name"], product_id=1)
    T->>T: validate columns & filters
    T->>IM: has_index(table.name, "product_id")
    alt Index exists
        T->>IM: search(table.name, "product_id", 1)
        IM-->>T: locators
        loop For each unique locator
            T->>ST: get_record(locator)
            T->>T: re-check all filters & project columns
        end
    else No index
        T->>ST: iter_records(columns=read_cols)
        T->>T: filter rows & project columns
    end
    T-->>App: QueryResult(columns, rows, table, plan)
```

### 6.2 `SELECT` / `JOIN` Execution Sequence (`execute` / `execute_result`)

```mermaid
sequenceDiagram
    participant Caller as CLI / Python / DatabaseNode
    participant DB as SmartRetailDB
    participant QP as parse_select + bind_parameters
    participant TX as TransactionManager
    participant IM as IndexManager
    participant ST as StorageTable

    Caller->>DB: execute_result(sql, params, vectorized, join_algorithm, txn)
    DB->>QP: parse_select(sql) + bind_parameters(...)
    QP-->>DB: SelectQuery(table, columns, join, where)
    DB->>TX: _acquire_read_locks() + snapshot_for(txn)
    alt JOIN query
        DB->>DB: execute_join(..., snapshot)
    else Single-table equality/range on indexed column
        DB->>IM: search / range_search
        loop For each unique locator
            DB->>TX: is_visible(table, locator, snapshot)
            DB->>ST: get_record(locator)
        end
    else Table scan (vectorized when not MVCC-filtered)
        DB->>ST: iter_batches / iter_records(read_cols)
    end
    DB-->>Caller: QueryResult(columns, rows, table, plan)
```

---

## 7. On-Disk Database Directory Layout

```mermaid
flowchart TD
    ROOT["db_dir/"] --> CAT["catalog.json (table schemas, column types, layout, backend_kind)"]
    ROOT --> ICAT["indexes.json (table, field, index type)"]
    ROOT --> WAL["wal.log (CRC32-framed WAL records, LSN chain)"]
    ROOT --> META["txn_meta.json (checkpoint LSN, next_xid, commit metadata)"]
    ROOT --> RAFT["raft_state.json (per Raft node: term, voted_for, log)"]
    ROOT --> TWO_P["2pc_participant.json (per 2PC participant)"]
    ROOT --> TWO_C["2pc_coordinator.json (coordinator log dir)"]
    ROOT --> TBL["tables/"]
    ROOT --> IDX["index_data/"]

    TBL --> PFILE["RowTable.pages (layout = row, backend = page)"]
    TBL --> ODIR["RowTable.pages.objects/ (layout = row, backend = objects)"]
    ODIR --> O1["page_000000000000.obj, ..."]
    TBL --> CDIR["ColumnTable/ (layout = column)"]
    CDIR --> COLF["col_a.pages, col_b.pages, _tombstones.pages"]

    IDX --> ITBL["Table/"]
    ITBL --> IFLD["field/"]
    IFLD --> RUN["run_00000000.jsonl, ..., tombstones.jsonl"]
```

Metadata files (`catalog.json`, `indexes.json`, `txn_meta.json`, `raft_state.json`, `2pc_*.json`) and LSM run flushes are written to a `.tmp` sibling and atomically swapped in via `Path.replace()`.

---

## 8. Current Scope & Remaining Milestones

- **Implemented:** Storage Engine (M1), Indexing (M2), Query Engine & Optimization (M3 Issues #2–#8), Transactions & Recovery (M4 Issues #9–#13), Distributed Database & Vector Search (M5 Issues #14–#19), Component Integration (M6 #20), Smart Retail Workflows (M6 #21), Reproducible Benchmark Suite (M6 #22), Performance/Scalability/Fault-Tolerance Evaluation (M6 #23), Final Technical Report & Demonstration (M6 #24), and Bonus Embeddings / IVF ANN / Hybrid Search (M7 #25).

### M6 Issue #22 Reproducible Benchmark Suite

- **`benchmarks/run_suite.py`:** Unified CLI runner orchestrating all 10 M1–M5 benchmark scripts with shared `--seed`, `--repeats`, `--only`, `--quick`, `--list`, and `--output-dir` flags, writing `m6_suite_manifest.json` (environment, git commit, config, commands, elapsed time, status).
- **Consistent M5 CLIs:** `benchmark_distributed.py`, `benchmark_vector.py`, and `benchmark_distributed_vector.py` now accept `--repeats`, `--seed`, `--output`, `--chart`, and workload-size flags, matching M1–M4.
- **Docs & test:** `docs/BENCHMARKS.md` documents the protocol and exact reproduction commands; `tests/test_benchmark_suite.py` smoke-tests the runner and manifest output.

### M6 Issue #21 Smart Retail Workflows

- **`src/smartdb/retail.py`:** `RetailStore` manages the 5 standard retail tables (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`) with `BPLUS` indexes on primary/join keys. It supports product CRUD (keeping `Products.stock` and `Inventory.quantity_on_hand` in sync), customer CRUD, atomic multi-item `place_order()` inside a single transaction (raising `InsufficientStockError` and rolling back cleanly on stock shortages or mid-order failures), and multi-table `INNER JOIN` queries (`customer_orders`, `order_details`, `product_inventory`).
- **Demo & tests:** `workloads/retail_workflow_demo.py` provides a self-contained CLI walkthrough (optional `--db` and `--layout`); `tests/test_retail_workflows.py` verifies CRUD, joins on row/column layouts, rollbacks, persistence, and the CLI demo runner.

### M6 Issue #20 Integration Highlights & Known Limits

- **Cross-layer MVCC & recovery fixes:** `BPlusTree.reset()` ensures WAL recovery rebuilds B+ Trees cleanly with no duplicates or loser keys; `IndexManager.add()`/`remove()` and `_rebuild_index()` skip `None` values; `TransactionManager.checkpoint()` returns the `int` checkpoint LSN; `orm.Table`, `CostBasedOptimizer.execute_plan()`, `collect_table_stats()`, `VectorStore`, and `DatabaseNode._handle_scan`/`_handle_update`/`_handle_delete` respect MVCC visibility; `execute_result()` and `execute_join()` report the actual plan executed when MVCC falls back from vectorized or index-nested-loop paths.
- **Replicated shards & node RPCs:** `ShardedCluster` accepts optional `raft_groups: Mapping[str, RaftCluster]` so writes replicate via Raft consensus and reads target each shard's active leader (plain single-node shards continue to work unchanged). `DatabaseNode` exposes `create_index` and `execute` RPCs (also wrapped on `ShardedCluster`).
- **Vector integration:** `SmartRetailDB.vector_store(table_name, dim)` provides direct local access. `DistributedVectorStore` routes writes through `ShardedCluster._write_shard()` (supporting Raft replication), passes `table`/`dim` in RPC payloads so multiple vector tables share one cluster without colliding, and exposes `get()` and `count()`.
- **Interfaces & exports:** `src/smartdb/interfaces.py` adds `TransactionProtocol`, `VectorStoreProtocol`, `ClusterProtocol`, `redo_insert`/`redo_delete` on `TableStorageProtocol`, and `reset()` on `IndexProtocol`; `Transport` is `@runtime_checkable`. `src/smartdb/__init__.py` re-exports key M4 and M5 classes.
- **End-to-end test suite:** `tests/test_integration.py` verifies protocol conformance, row/column parity across SQL/vectorized/optimizer/ORM, MVCC visibility, WAL recovery index rebuild, Raft-replicated shards with leader failover, 2PC updates/deletes without ghost rows, and multi-table distributed vector search.
- **Known limitations:** Under MVCC (`len(db.txn.versions) > 0`), single-table scans and joins fall back to row-by-row visibility filtering (reported accurately in `plan`). `ShardedCluster` uses static modulo hashing (no live resharding). SQL remains limited to `SELECT`, two-table equality `INNER JOIN`, and `WHERE` (no `GROUP BY`, aggregates, `ORDER BY`, `LIMIT`, or SQL DML).

---

## 9. M4 — Transactions & Recovery

Full design, isolation matrix and recovery procedure: [TRANSACTIONS.md](TRANSACTIONS.md). Source lives in `src/smartdb/txn/` (`errors.py`, `versions.py` = MVCC version metadata + snapshots, `manager.py` = `Transaction` / `TransactionManager`).

- **Issue #9 (lifecycle):** `db.begin()` returns a `Transaction` (ACTIVE -> COMMITTED / ABORTED). Writes append to a per-transaction write set; rollback undoes it newest-first. Rows get `xmin`/`xmax` metadata kept in `VersionStore` so uncommitted data is invisible to other transactions.
- **Issue #10 (MVCC):** snapshots `(seq, xid)`, READ COMMITTED (per-statement snapshot) and REPEATABLE READ (per-transaction snapshot), first-updater-wins `WriteConflictError`, and `db.vacuum()` that only drops versions older than every active snapshot.
- **Issue #11 (WAL & ARIES recovery):** `wal.py` (CRC32-framed JSONL with LSNs and `fsync`), `BufferPool.before_write` WAL hook, `recovery.py` (checkpoints + ARIES Analysis/Redo/Undo with CLRs and idempotent `redo_insert`/`redo_delete`), and crash-injection hooks.
- **Issue #12 (Locks & deadlocks):** `lock_manager.py` (Strict 2PL with `S`/`X` locks, FIFO queues, lock upgrades, timeouts, and DFS wait-for-graph deadlock detection aborting the youngest transaction).
- **Issue #13 (Isolation & integration):** `tx.execute()` / `db.execute(..., txn=tx)` integrate MVCC snapshots and `SERIALIZABLE` Strict 2PL table locks with `SELECT`, indexed lookups, and `INNER JOIN`; `workloads/retail_order_txn.py` demonstrates concurrent orders and crash recovery.

### M4 Transaction & ARIES Recovery Flow

```mermaid
flowchart LR
    Client["Client / Workload"] --> Tx["Transaction (begin / commit / rollback)"]
    Tx --> LM["LockManager (S/X Strict 2PL + Wait-For Graph)"]
    Tx --> MVCC["VersionStore (xmin/xmax + Snapshots + Vacuum)"]
    Tx --> WAL["WriteAheadLog (CRC32 + LSN + fsync)"]
    Tx --> Pool["BufferPool (before_write -> wal.flush)"]
    Pool --> Storage["RowLayout / ColumnLayout (redo_insert / redo_delete)"]
    WAL --> Rec["ARIES Recovery (Analysis -> Redo -> Undo + CLRs)"]
    Rec --> Storage
    Rec --> Idx["IndexManager (rebuild B+ Tree / LSM)"]
```

- **M4 benchmarks & artifacts:** `benchmarks/benchmark_txn.py` writes `benchmarks/results/m4_txn.csv`, `benchmarks/results/m4_environment.json`, and `benchmarks/results/charts/m4_txn_recovery.svg`.

---

## 10. M5 — Distributed Database & Vector Search

Full design, message formats, local setup, and benchmark summary: [DISTRIBUTED.md](DISTRIBUTED.md). Source lives in `src/smartdb/vector.py` and `src/smartdb/distributed/` (stdlib only, zero external dependencies).

### M5 Modules & Files

| Path | Role |
| --- | --- |
| `src/smartdb/distributed/__init__.py` | Re-exports distributed nodes, configs, errors, transports, router, Raft, 2PC, and distributed vector search. |
| `src/smartdb/distributed/protocol.py` | Exceptions (`DistributedError`, `NodeUnavailableError`, `ShardNotFoundError`, `NotLeaderError`, `DistributedTxnError`), `NodeConfig`, `ClusterConfig`, `RPCMessage`, `RPCResponse`. |
| `src/smartdb/distributed/transport.py` | `Transport` protocol, `InMemoryTransport` (with stop/start/partition fault injection), and `HttpNodeServer` / `HttpTransport` (JSON over localhost HTTP, bypassing proxy env vars). |
| `src/smartdb/distributed/node.py` | `DatabaseNode` wrapping a local `SmartRetailDB` with `start`/`stop`/`restart`, storage RPC handlers, and extensible `register_handler()`. |
| `src/smartdb/distributed/sharding.py` | `ShardRouter` (deterministic SHA-256 modulo placement) and `ShardedCluster` routing CRUD and scans across shards. |
| `src/smartdb/distributed/raft.py` | Educational `RaftNode` (leader election, term tracking, log replication, `raft_state.json` persistence, restart catch-up) and `RaftCluster`. |
| `src/smartdb/distributed/txn_2pc.py` | `TwoPhaseParticipant` and `TwoPhaseCommitCoordinator` with persistent WALs, conflict checks, simulated crash points, and `recover()`. |
| `src/smartdb/distributed/vector_cluster.py` | `DistributedVectorStore`, `DistributedSearchResult`, and `merge_top_k()` (dedup + deterministic tie-breaking + strict/partial shard failure modes). |
| `src/smartdb/vector.py` | `VectorStore` persisting fixed-dimensional float vectors inside `SmartRetailDB`, `cosine_similarity`, `euclidean_distance`, `validate_vector`, and `full_scan_reference`. |
| `tests/test_distributed_arch.py` | Node lifecycle, persistence, `InMemoryTransport` partitions, and `HttpNodeServer`/`HttpTransport` tests (#14). |
| `tests/test_sharding.py` | Deterministic placement, distribution, CRUD routing, missing key, and unavailable shard tests (#15). |
| `tests/test_raft.py` | Election, replication, quorum failures, leader failover, and restarted follower catch-up tests (#16). |
| `tests/test_distributed_txn.py` | 2PC multi-shard commit, abort/unreachable rollback, coordinator crash recovery, and participant restart tests (#18). |
| `tests/test_vector_search.py` | Persistence, upsert, validation, zero vectors, tie-breaking, and `full_scan_reference` equivalence tests (#17). |
| `tests/test_distributed_vector.py` | Multi-shard equivalence, `merge_top_k` dedup/ties, and strict vs partial search tests (#19). |
| `benchmarks/benchmark_vector.py` | Exact top-k latency across dataset sizes and `k` (with `correctness_ok` assertions) -> `benchmarks/results/m5_vector.csv`, `m5_environment.json`, `charts/m5_vector_latency.svg`. |
| `benchmarks/benchmark_distributed_vector.py` | Distributed exact top-k latency & QPS across node counts (with `correctness_ok` assertions) -> `benchmarks/results/m5_distributed_vector.csv`, `charts/m5_distributed_vector.svg`. |
| `benchmarks/benchmark_distributed.py` | Sharding read/write scaling, Raft 3 vs 5 replication, failover, 2PC vs local, and crash recovery -> `benchmarks/results/m5_distributed.csv`, `charts/m5_distributed_latency.svg`. |
| `workloads/retail_distributed_demo.py` | Runnable end-to-end M5 retail demo (sharding, Raft failover, 2PC crash recovery, distributed top-k vector search). |

### M5 Distributed & Vector Architecture

```mermaid
flowchart TB
    Client["Client"] --> SC["ShardedCluster / ShardRouter (SHA-256)"]
    Client --> Coord["TwoPhaseCommitCoordinator (2pc_coordinator.json)"]
    Client --> DVS["DistributedVectorStore + merge_top_k()"]

    SC --> T["Transport (InMemoryTransport / HttpTransport)"]
    Coord --> T
    DVS --> T

    subgraph Cluster["Replicated / Sharded Nodes"]
        N1["DatabaseNode 1\nSmartRetailDB + VectorStore\nRaftNode + 2PC Participant"]
        N2["DatabaseNode 2\nSmartRetailDB + VectorStore\nRaftNode + 2PC Participant"]
        N3["DatabaseNode 3\nSmartRetailDB + VectorStore\nRaftNode + 2PC Participant"]
    end

    T --> N1
    T --> N2
    T --> N3
```

- **Interactive Web GUI (src/smartdb/web_gui.py):** zero-dependency ThreadingHTTPServer dashboard (smartdb-gui) exposing live SQL + EXPLAIN, Buffer Pool stats, atomic retail orders, ARIES crash simulator, Exact/IVF-ANN hybrid vector search, Raft/2PC failover demo, and committed SVG benchmark charts.
