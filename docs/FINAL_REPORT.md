# Smart Retail DB — Final Technical Report

**Course:** CSAI 302 — Advanced Database Systems  
**Repository Branch:** `milestone-6`  
**Scope Completed:** Milestones 1–6 (Issues #2–#24) **plus** Optional Bonus Milestone 7 — Advanced Vector Search & Embeddings (Issue #25).

---

## 1. Executive Summary

**Smart Retail DB** is a custom, zero-dependency educational DBMS built from scratch in pure Python (`>= 3.10`) around a five-table retail domain (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`). It uses **no external database engine** (no SQLite, PostgreSQL, or MySQL).

Across six milestones we implemented:
- Persistent 4 KB page storage, shared `BufferPool`, typed schemas, and `RowLayout`/`ColumnLayout` (**M1**)
- In-memory `BPlusTree` and disk-persisted `LSMTree` secondary indexes with workload-based `auto` selection (**M2**)
- SQL-like `SELECT`/`INNER JOIN` parsing, 3-valued `NULL` logic, vectorized `RecordBatch` scans, 4 join algorithms, cost-based optimizer, ASCII/JSON `EXPLAIN`, and a 5-query TPC-H subset (**M3**)
- ACID transactions, MVCC snapshots & `vacuum()`, Strict 2PL with deadlock detection, CRC32 WAL, checkpoints, and 3-phase ARIES crash recovery (**M4**)
- Sharding (`SHA-256`), Raft replication/failover, 2PC cross-shard transactions, and exact top-k local/distributed vector search (**M5**)
- Full cross-layer integration, transactional retail workflows, a unified reproducible benchmark suite, performance/fault-tolerance evaluation, and a one-command final demonstration (**M6**)
- Deterministic text embedding pipeline (`HashTextEmbedder`), persistent IVF-Flat ANN index (`IVFIndex`), hybrid SQL-like `WHERE` metadata filtering, and Recall@k vs exact top-k evaluation (**Bonus M7 / Issue #25**)

---

## 2. System Architecture & Component Interfaces

See [ARCHITECTURE.md](ARCHITECTURE.md) for the complete file map and subsystem diagrams.

```mermaid
flowchart TB
    Entry["1. Entry Points: cli.py, Python API, workloads/, benchmarks/"]
    Dist["7. Vector & Distributed: VectorStore, ShardedCluster, Raft, 2PC, DistributedVectorStore"]
    IF["2. Interfaces & ORM: interfaces.py (9 Protocols), MVCC-aware orm.py"]
    Engine["3. Engine & Query: SmartRetailDB, RetailStore, query, vectorized, joins, optimizer, explain"]
    Txn["4. Transactions & Recovery: MVCC, Strict 2PL LockManager, CRC32 WAL, ARIES"]
    Idx["5. Indexing: IndexManager, BPlusTree (reset), LSMTree (runs + tombstones)"]
    Store["6. Storage: StorageTable, Row/Column layouts, shared BufferPool, PageFile/LocalObjectStore"]

    Entry --> Dist
    Entry --> Engine
    Entry --> IF
    Dist --> Engine
    IF --> Engine
    Engine --> Txn
    Engine --> Idx
    Engine --> Store
    Txn --> Store
```

### Runtime-Checkable Interface Contracts (`src/smartdb/interfaces.py` & `distributed/transport.py`)

| Protocol | Implemented By | Purpose |
| --- | --- | --- |
| `SchemaProtocol` | `TableSchema` | Typed column definitions, validation, serialization |
| `TableStorageProtocol` | `StorageTable` | CRUD, scans, batch iteration, `redo_insert`/`redo_delete` |
| `IndexProtocol` | `BPlusTree`, `LSMTree` | `insert`, `remove`, `search`, `range_search`, `reset` |
| `IndexAccessProtocol` | `IndexManager` | Index inspection and query lookup facade |
| `QueryEngineProtocol` | `SmartRetailDB` | `execute`, `execute_result`, `explain` |
| `TransactionProtocol` | `Transaction` | Transactional CRUD, queries, `commit`, `rollback` |
| `VectorStoreProtocol` | `VectorStore` | Fixed-dim vector CRUD and exact top-k `search` |
| `ClusterProtocol` | `ShardedCluster` | Sharded (optionally Raft-replicated) table operations |
| `Transport` | `InMemoryTransport`, `HttpTransport` | JSON RPC messaging across nodes |

---

## 3. Storage & Indexing (M1–M2)

- **Disk backends (`storage/page_file.py`, `object_store.py`, `encryption.py`):** Fixed `PAGE_SIZE = 4096` byte pages behind a common `PageBackend` protocol (`PageFile` contiguous file, `LocalObjectStore` one `.obj` per page, optional `TransformingBackend` paired transform hooks — no built-in cryptography).
- **Shared Buffer Pool (`storage/buffer_pool.py`):** Multi-stream `(stream_id, page_id)` cache supporting `FIFO`/`LRU`, frame pinning, dirty write-back, and a `before_write` hook wired to `wal.flush()`.
- **Layouts & Schemas (`storage/schema.py`, `layouts.py`):** Typed nullable schemas (`INT`, `FLOAT`, `STR`, `BOOL`, `ANY`). `RowLayout` uses slotted JSON pages with `None` tombstones to keep `(page_id, slot_id)` locators stable. `ColumnLayout` stores one page stream per column plus `_tombstones`, enabling projection-only I/O.
- **Indexes (`indexes/`):**
  - `BPlusTree`: in-memory tree with duplicate locator buckets, linked leaves for range scans, and `reset()` for clean ARIES recovery rebuilds.
  - `LSMTree`: memtable flushed to atomic sorted JSONL runs (`run_XXXXXXXX.jsonl`), durable `tombstones.jsonl`, and automatic compaction at 8+ runs.
  - `choose_index_type(reads, writes)`: picks `LSM` when `writes > max(1, reads) * 2`, else `BPLUS`.

---

## 4. Query Processing & Optimization (M3)

- **Parser & Evaluator (`query.py`):** Recursive-descent grammar supporting `SELECT` projection, `WHERE` (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] NULL`, `AND`/`OR`/`NOT`, parentheses), two-table equality `INNER JOIN`, safe `?`/`:name` parameter binding (no string interpolation), and SQL 3-valued `NULL` logic.
- **Vectorized Execution (`vectorized.py`):** Columnar `RecordBatch` chunking (`DEFAULT_BATCH_SIZE = 256`) with projection pushdown and identical 3-valued `NULL` semantics.
- **Join Algorithms (`joins.py`):** `nested_loop`, `hash`, `vectorized_hash`, and `index_nested_loop` with `NULL` exclusion and `bool` vs `int` separation.
- **Cost-Based Optimizer & `EXPLAIN` (`optimizer.py`, `explain.py`):** Collects table/column stats (`collect_table_stats`, MVCC-aware), estimates selectivity under uniformity/independence, scores candidate scan/index/join plans, and renders ASCII trees or reproducible JSON exports via `db.explain(..., format="tree"|"json")`.
- **TPC-H Subset (`workloads/generate_tpch_subset.py`):** 5 adapted filter/join query cores (`Q1`, `Q3`, `Q6`, `Q12`, `Q19`) verified against independent pure-Python reference evaluators.

---

## 5. Transactions, Concurrency & ARIES Recovery (M4)

See [TRANSACTIONS.md](TRANSACTIONS.md) for full details.

- **Lifecycle & MVCC (`txn/manager.py`, `versions.py`):** `with db.begin(isolation) as tx:` supports `READ COMMITTED`, `REPEATABLE READ`, and `SERIALIZABLE`. Updates never overwrite in place — they mark `xmax` on the old version and insert a new version with `xmin`. `db.vacuum()` reclaims versions invisible to every active snapshot.
- **Locking & Deadlocks (`txn/lock_manager.py`):** Strict 2PL with `S`/`X` locks, lock upgrades, timeouts, and DFS wait-for-graph cycle detection aborting the youngest transaction (`DeadlockError`). `SERIALIZABLE` acquires table-level `S`/`X` locks to prevent write skew.
- **WAL & ARIES (`txn/wal.py`, `recovery.py`):** Length-prefixed, CRC32-checksummed JSONL records with LSN chains and `fsync`. Force-log-at-commit with Steal/No-Force buffer management. Automatic 3-phase recovery on startup (**Analysis → Redo → Undo with CLRs**), checkpoints (`db.checkpoint()` returning the checkpoint LSN), and secondary index rebuilds.

---

## 6. Distributed Layer & Exact Vector Search (M5)

See [DISTRIBUTED.md](DISTRIBUTED.md) for full details.

- **Nodes & Transports (`distributed/node.py`, `transport.py`, `protocol.py`):** `DatabaseNode` wraps a local `SmartRetailDB` behind JSON RPC (`ping`, `status`, `create_table`, `create_index`, `insert`, `scan`, `execute`, `update`, `delete`). Supports `InMemoryTransport` (with node-stop and network-partition fault injection) and `HttpNodeServer`/`HttpTransport` over localhost HTTP.
- **Sharding & Replicated Shards (`distributed/sharding.py`):** Deterministic `SHA-256` modulo placement (`Orders` and `OrderItems` co-located by `order_id`). Passing optional `raft_groups` routes shard writes through each shard's Raft leader and reads from the active leader.
- **Raft Consensus (`distributed/raft.py`):** Persistent `{current_term, voted_for, log}` in `raft_state.json`, majority leader election, quorum log replication, failover, and restart catch-up.
- **Two-Phase Commit (`distributed/txn_2pc.py`):** Persistent participant/coordinator logs (`2pc_participant.json`, `2pc_coordinator.json`), prepare/vote/commit/abort protocol, conflict detection, simulated crash points, and `recover()`.
- **Exact Top-k Vector Search (`vector.py`, `distributed/vector_cluster.py`):** Fixed-dimensional `cosine` and `euclidean` search stored inside `SmartRetailDB` (zero external vector DB). Rejects wrong dims, `bool`, `NaN`, and `Inf`. `DistributedVectorStore` shards by `record_id`, supports multiple vector tables per cluster, merges exact global top-k via `merge_top_k()`, and supports strict vs partial (`allow_partial=True`) failure handling. All results are verified against `full_scan_reference()`.

---

## 7. End-to-End Integration & Smart Retail Workflows (M6)

- **Component Integration (`#20`):** Fixed cross-layer MVCC leaks across ORM, optimizer, stats, `VectorStore`, and `DatabaseNode`; added `BPlusTree.reset()` for clean ARIES rebuilds; fixed `TransactionManager.checkpoint()` return value; connected `ShardedCluster` with `RaftCluster`; fixed multi-table `DistributedVectorStore` handler collisions; added `db.vector_store()`, `DatabaseNode` `create_index`/`execute` RPCs, and `tests/test_integration.py`.
- **Smart Retail Workflows (`#21`):** `src/smartdb/retail.py` implements `RetailStore` over the 5 standard retail tables with `BPLUS` indexes, synchronized `Products`/`Inventory` updates, atomic multi-item `place_order()` with full rollback on `InsufficientStockError` or mid-order failure, and multi-table `INNER JOIN` queries.

---

## 8. Benchmark Methodology, Summary Results & Charts

Full methodology, commands, and tables live in [BENCHMARKS.md](BENCHMARKS.md) and [EVALUATION.md](EVALUATION.md). All results below come from a single run of `benchmarks/run_suite.py --seed 42 --repeats 5` (commit `aa0efdb`, `AMD Ryzen 5 6600H`, `12` cores, `6.45 GB` RAM, `Linux-7.0.0`, `Python 3.14.4`), with **1 warm-up + 5 measured repeats** and correctness assertions passing on every suite.

| Area | Key Measured Comparison | Result |
| --- | --- | --- |
| **Buffer Pool (M1)** | `LRU` vs `FIFO` (10k accesses) | `25.02 ms` (`81.6%` hit) vs `45.32 ms` (`71.2%` hit) — **`1.81×` faster** |
| **Storage Layout (M1)** | `column` vs `row` (2-of-5 projection scan / point lookup) | **`2.15×` faster** scans (`2.16` vs `4.65 ms`); **`5.07×` slower** point lookups |
| **Indexing (M2)** | `BPLUS` / `LSM` vs `full_scan` (2k rows, 200 lookups) | `14.44 ms` (**`20.3×`**) / `15.58 ms` (**`18.8×`**) vs `293.13 ms`; `LSM` is **`3.0×` smaller** |
| **Vectorized (M3)** | `vectorized` vs `row` (5k rows, `column` layout) | **`1.46×–1.54×` faster** (up to `909,752 rows/s`) |
| **Joins (M3)** | `hash` vs `nested_loop` (800×800 unique) | `2.35 ms` vs `73.32 ms` — **`31.2×` faster** |
| **Optimizer (M3)** | Selected vs worst plan on `TPCH_Q12_JOIN` | `6.31 ms` (`hash`) vs `122.27 ms` (`nested_loop`) |
| **Recovery (M4)** | ARIES 500 txns with vs without checkpoint | `10.47 ms` (`29` recs) vs `61.51 ms` (`1,502` recs) — **`5.87×` faster** |
| **Sharding (M5)** | 4 nodes vs 1 node (60 ops) | Reads **`2.55×`** (`49.2k` vs `19.3k ops/s`), writes **`1.56×`** |
| **Failover / 2PC (M5)** | Raft leader failover / 2PC crash recovery | `2.81 ms` / `3.96 ms` median (`InMemoryTransport`) |
| **Exact Vector (M5)** | `N=200 → 3,000` (`dim=16`, `k=10`, cosine) | `1.85 → 32.34 ms`, `100%` exact match vs `full_scan_reference` |

### Labeled SVG Charts (`benchmarks/results/charts/`)

- M1: [`m1_storage_latency.svg`](../benchmarks/results/charts/m1_storage_latency.svg)
- M2: [`m2_indexes_latency.svg`](../benchmarks/results/charts/m2_indexes_latency.svg)
- M3: [`m3_vectorized_latency.svg`](../benchmarks/results/charts/m3_vectorized_latency.svg), [`m3_joins_latency.svg`](../benchmarks/results/charts/m3_joins_latency.svg), [`m3_optimizer_latency.svg`](../benchmarks/results/charts/m3_optimizer_latency.svg), [`m3_tpch_latency.svg`](../benchmarks/results/charts/m3_tpch_latency.svg)
- M4: [`m4_txn_recovery.svg`](../benchmarks/results/charts/m4_txn_recovery.svg)
- M5: [`m5_distributed_latency.svg`](../benchmarks/results/charts/m5_distributed_latency.svg), [`m5_vector_latency.svg`](../benchmarks/results/charts/m5_vector_latency.svg), [`m5_distributed_vector.svg`](../benchmarks/results/charts/m5_distributed_vector.svg)

---

## 9. Limitations, Design Trade-offs & Lessons Learned

- **Known limitations:**
  1. **SQL subset:** Supports `SELECT`, two-table equality `INNER JOIN`, and `WHERE` — no `GROUP BY`, aggregates (`SUM`/`COUNT`), `ORDER BY`, `LIMIT`, outer joins, subqueries, or SQL DML (`INSERT`/`UPDATE`/`DELETE` go through Python/ORM/RetailStore APIs).
  2. **Global storage latch (`_latch`):** Keeps concurrency simple and bug-free, at the cost of lower multi-thread throughput scaling (`3,489 → 2,527 txn/s` at 8 threads).
  3. **MVCC scan fallback:** When transaction version metadata is active, single-table scans and joins fall back to row-by-row visibility filtering (reported honestly in `plan`).
  4. **In-memory B+ Tree / unoptimized LSM:** `BPlusTree` rebuilds from storage on open; `LSMTree` lacks bloom filters and sparse fence pointers, making ranges `10.7×` slower than `BPlusTree`.
  5. **Distributed simplifications:** Static modulo hashing (no live resharding), static Raft membership, sequential shard fan-out for distributed vector search, and `InMemoryTransport` in benchmarks (excluding real network RTT).
  6. **Exact linear vector scan:** Guarantees `100%` recall (`correctness_ok=True`) but scales as `O(N × dim)`; the Bonus M7 `IVFIndex` addresses query latency (`29×–88×` faster) at the cost of build time and approximate recall under aggressive post-filtering.
  7. **String date selectivity:** Optimizer uses a fixed `0.33` fallback for non-numeric range predicates.
  8. **ANN post-filtering trade-off:** Probing too few IVF clusters (`n_probe=4`) with selective metadata filters (`category = 'Electronics' AND price <= 150`) drops Recall@10 to `0.21–0.53`; higher `n_probe` or pre-filtering is needed for high recall under strict selectivity.
  9. **Lightweight embedding model:** `HashTextEmbedder` is deterministic and zero-dependency (ideal for reproducible offline tests) but does not capture deep semantic synonyms like a pretrained transformer model.
- **Design alternatives considered:**
  - *Slotted JSON pages vs. compact binary structs:* Chose JSON pages for readability, debuggability, and schema flexibility in an undergraduate course project, accepting higher byte overhead and serialization cost.
  - *IVF-Flat vs. HNSW:* Chose IVF-Flat because k-means centroids and JSON inverted lists are concise, deterministic, persisted in a single atomic file, and cleanly verify exact equivalence when `n_probe == n_lists`.
  - *Static SHA-256 modulo sharding vs. consistent hashing:* Chose static modulo for simplicity and reproducible placement across runs; consistent hashing would reduce data movement on cluster resize.
  - *Global storage latch (`_latch`) vs. fine-grained page latches:* Chose `_latch` for correctness and simplicity under Strict 2PL/MVCC; page-level latches would improve multi-core write throughput.
- **Proposed future improvements:**
  - Add `GROUP BY`, aggregates (`SUM`/`COUNT`/`AVG`), `ORDER BY`, `LIMIT`, and outer joins to the SQL parser.
  - Add bloom filters and sparse fence pointers to `LSMTree` to accelerate point misses and range scans.
  - Replace sequential shard fan-out with concurrent RPCs and add consistent hashing for live resharding.
  - Add pre-filtering or adaptive `n_probe` expansion for selective hybrid vector queries, and optionally plug in a pretrained transformer embedder behind the same `embed_record()` interface.
  - Replace `SmartRetailDB._latch` with per-table/page latches for higher concurrent throughput.
- **Dependencies & references:**
  - **Runtime dependencies:** **None** (Python `>= 3.10` standard library only: `json`, `csv`, `hashlib`, `math`, `random`, `re`, `threading`, `http.server`, `urllib.request`, `zlib`, `tracemalloc`, `unittest`). Build-time only: `setuptools>=68`.
  - **Foundational references:**
    - Mohan et al. (1992), *ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging*.
    - Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Raft)*.
    - Gray (1978), *Notes on Data Base Operating Systems* (Two-Phase Commit & Strict 2PL).
    - TPC-H Benchmark Specification (adapted 4-table subset for Q1, Q3, Q6, Q12, Q19 filter/join cores).
    - Jégou et al. (2011), *Product Quantization for Nearest Neighbor Search* (Inverted File / IVF partitioning).
- **Lessons learned:**
  - Designing stable `@runtime_checkable` protocols early prevented rewrites across milestones.
  - Cross-layer integration tests caught subtle bugs that unit tests missed (e.g., `BPlusTree` missing `reset()` after WAL recovery, and `DatabaseNode._handle_scan` exposing deleted MVCC versions after 2PC updates/deletes).
  - Simple data formats (JSONL WAL/runs, slotted JSON pages, pure-Python SVG charts) made debugging and explaining every mechanism straightforward for an undergraduate course project.

---

## 10. Team Members & Course Deliverables

Team members: **Mohamed Radwan**, **Elgohary Mohamed Khedr**, **Osama Ashraf**.

| Team Member | Contribution Summary *(summarized from repository git history)* |
| --- | --- |
| **Mohamed Radwan** | M1–M2 storage/indexing/CLI foundation and refactoring; M3 query processing engine (#2–#8: interfaces/ORM, SQL `SELECT`/filtering, vectorized execution, `INNER JOIN` algorithms, cost-based optimizer, `EXPLAIN` trees, TPC-H subset & charts); M5 distributed layer & exact vector search (#14–#19: `DatabaseNode`/transports, SHA-256 sharding, Raft consensus, 2PC, exact top-k `VectorStore` & `DistributedVectorStore`, M5 benchmarks & demo). |
| **Elgohary Mohamed Khedr (`Elgohary74`)** | M1–M2 index tests & benchmark evidence completion; M4 transaction & recovery system (#9–#13: transaction lifecycle & write sets, MVCC snapshots/isolation/`vacuum()`, CRC32 WAL & 3-phase ARIES recovery with CLRs, Strict 2PL `LockManager` & wait-for-graph deadlock detection, transactional `SELECT`/`JOIN` integration, M4 crash-recovery demo, benchmarks & `docs/TRANSACTIONS.md`). |
| **Osama Ashraf (`OsamaAshraf01`)** | Repository packaging/hygiene & M2 index maintenance fixes (update/delete/rebuild-on-open); M6 full system integration (#20–#24: cross-layer MVCC/B+Tree recovery/checkpoint/2PC fixes, Raft-replicated shards, node SQL/index RPCs, end-to-end integration tests, `RetailStore` workflows & CLI demo, unified `benchmarks/run_suite.py`, M1–M5 evaluation & charts, one-command `final_demo.py`, `docs/FINAL_REPORT.md`); Bonus M7 (#25: `HashTextEmbedder`, persistent `IVFIndex` ANN, hybrid SQL filtering, ANN benchmarks & rubric verification). |

### Deliverables Checklist
- [x] Source code, automated tests (`146` `unittest` tests), workloads, and benchmarks committed to repository
- [x] Architecture, student, transaction, distributed, benchmark, evaluation, and final report docs inside `docs/`
- [x] Reproducible one-command final demonstration (`workloads/final_demo.py`) including Bonus M7 ANN & hybrid search
- [ ] Individual peer-evaluation forms (submitted separately on the course portal)

---

## 10A. Bonus Milestone 7 — Embeddings, IVF ANN & Hybrid Search (Issue #25)

- **Embedding pipeline (`src/smartdb/ann.py::HashTextEmbedder`):** Zero-dependency deterministic embedder using word + character n-gram (`2–4`) `blake2b` hashing and L2 normalization (`model_name="smartdb-char-ngram-hash-v1"`). `embed_record()` stores `embedding_model`, `embedding_dim`, and `source_id` in record metadata; `embed_batch()` reports inference time separately from retrieval time.
- **Persistent ANN index (`src/smartdb/ann.py::IVFIndex`):** IVF-Flat index integrated directly with `VectorStore` and `SmartRetailDB` (`db.ann_index(...)`). Uses deterministic Lloyd k-means to partition vectors into `n_lists` inverted lists persisted atomically to `ivf_<table_name>.json`. Supports `build()`, `rebuild()`, incremental `add()` (upsert), `delete()`, and `search(..., n_probe=..., where=..., params=...)`.
- **Hybrid search:** Both exact `VectorStore.search()` and `IVFIndex.search()` accept SQL-like `where` and `params` using the existing M3 parser & 3-valued `NULL` evaluator.
- **Measured evaluation (`benchmarks/benchmark_ann.py`, `benchmarks/results/m7_ann.csv`, chart: [`m7_ann_recall_latency.svg`](../benchmarks/results/charts/m7_ann_recall_latency.svg)):**
  - *Embedding generation (isolated):* `500` product descriptions (`dim=16`) in `70.81 ms` (`7,061.2 docs/s`).

| Scenario | `N` | `n_probe` / `n_lists` | Recall@10 | Median (ms) | QPS | Speedup vs Exact | Build (ms) | Disk (B) | Peak Mem (KB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `exact` | 500 | — | `1.00` | 5.88 | 170.2 | `1.00×` | — | — | — |
| `ivf` | 500 | `1 / 32` | `0.98` | 0.09 | 10,395.0 | `65.29×` | 639.2 | 23,024 | 736.3 |
| `ivf` | 500 | `4 / 32` | `1.00` | 0.17 | 5,580.4 | `33.71×` | 639.2 | 23,024 | 736.3 |
| `exact` | 2,000 | — | `1.00` | 24.76 | 40.1 | `1.00×` | — | — | — |
| `ivf` | 2,000 | `1 / 32` | `0.95` | 0.28 | 3,359.1 | `87.90×` | 5,114.8 | 47,023 | 2,222.9 |
| `ivf` | 2,000 | `2 / 32` | `1.00` | 0.49 | 1,986.1 | `50.46×` | 5,114.8 | 47,023 | 2,222.9 |
| `exact` | 4,000 | — | `1.00` | 41.02 | 24.0 | `1.00×` | — | — | — |
| `ivf` | 4,000 | `1 / 32` | `0.98` | 0.79 | 1,319.8 | `52.23×` | 12,659.5 | 79,043 | 4,333.2 |
| `ivf` | 4,000 | `2 / 32` | `1.00` | 0.89 | 985.0 | `46.24×` | 12,659.5 | 79,043 | 4,333.2 |
| `ivf` | 4,000 | `32 / 32` | `1.00` | 12.90 | 72.9 | `3.18×` | 12,659.5 | 79,043 | 4,333.2 |
| `hybrid_filter` | 4,000 | `4 / 32` | `0.47` | 0.54 | 1,854.9 | `75.72×` | 12,659.5 | 79,043 | 4,333.2 |

*(Full-probe `n_probe == n_lists` asserts `Recall@10 == 1.00` for both unfiltered and hybrid-filtered queries. Note that selective post-filtering at small `n_probe=4` trades recall (`0.21–0.53`) for low latency — an expected property of post-filtered IVF.)*

---

## 10B. Official CSAI 302 Rubric Verification Matrix

Verified directly against `CSAI302_Project_Requirements_Rubric_Deadlines.pdf` (Pages 11–12):

| Milestone & Criterion | Marks | Status | Concrete Evidence in Repository |
| --- | ---: | --- | --- |
| **M1** Custom persistent storage | 5 | ✅ | `storage/page_file.py` (4 KB pages), `tests/test_storage.py` |
| **M1** Buffer pool (`LRU` & `FIFO`) | 3 | ✅ | `storage/buffer_pool.py` (multi-stream, pins, dirty write-back) |
| **M1** Row & column layouts | 3 | ✅ | `storage/layouts.py`, `docs/ARCHITECTURE.md` |
| **M1** Testing & measurements | 4 | ✅ | `benchmarks/benchmark_storage.py`, `m1_storage.csv`, `m1_storage_latency.svg` |
| **M2** B+ Tree (equality & range) | 5 | ✅ | `indexes/bplus_tree.py`, `tests/test_indexes.py`, `tests/test_query.py` |
| **M2** LSM Tree (write-oriented) | 4 | ✅ | `indexes/lsm_tree.py` (memtable, runs, tombstones, compaction) |
| **M2** Workload-based choice | 2 | ✅ | `indexes/manager.py::choose_index_type` |
| **M2** Object storage & encryption hook | 1 | ✅ | `storage/object_store.py`, `storage/encryption.py` |
| **M2** Correctness & perf evidence | 3 | ✅ | `benchmarks/benchmark_indexes.py`, `m2_indexes.csv`, `m2_indexes_latency.svg` |
| **M3** Safe SQL-like / ORM interface | 3 | ✅ | `query.py` (parameter binding, no injection), `orm.py`, `tests/test_orm_and_interfaces.py` |
| **M3** Vectorized `SELECT` | 4 | ✅ | `vectorized.py` (`RecordBatch`), `tests/test_vectorized.py`, `m3_vectorized.csv` |
| **M3** Join algorithms (≥2) | 6 | ✅ | `joins.py` (4 algos: `nested_loop`, `hash`, `vectorized_hash`, `index_nested_loop`), `m3_joins.csv` |
| **M3** Cost-based optimizer & selection | 4 | ✅ | `optimizer.py`, `tests/test_optimizer.py`, `m3_optimizer.csv` |
| **M3** Plan visualization | 1 | ✅ | `explain.py` (ASCII tree & JSON), `tests/test_explain.py` |
| **M3** TPC-H subset evidence | 2 | ✅ | `workloads/generate_tpch_subset.py`, `tests/test_tpch.py`, `m3_tpch.csv` |
| **M4** Transactions & MVCC | 7 | ✅ | `txn/manager.py`, `txn/versions.py`, `tests/test_txn_lifecycle.py`, `tests/test_mvcc.py` |
| **M4** WAL & ARIES recovery | 5 | ✅ | `txn/wal.py`, `txn/recovery.py`, `tests/test_wal_recovery.py` |
| **M4** Locks & deadlock detection | 4 | ✅ | `txn/lock_manager.py` (Strict 2PL + WFG), `tests/test_locks_deadlocks.py` |
| **M4** Concurrency tests & analysis | 4 | ✅ | `tests/test_isolation_integration.py`, `m4_txn.csv`, `m4_txn_recovery.svg` |
| **M5** Sharding & replication | 4 | ✅ | `distributed/sharding.py` (optional `raft_groups`), `tests/test_sharding.py` |
| **M5** Raft consistency | 4 | ✅ | `distributed/raft.py`, `tests/test_raft.py` |
| **M5** Distributed commit (2PC) | 4 | ✅ | `distributed/txn_2pc.py`, `tests/test_distributed_txn.py` |
| **M5** Exact vector-search baseline | 4 | ✅ | `vector.py`, `distributed/vector_cluster.py`, `tests/test_vector_search.py`, `tests/test_distributed_vector.py` |
| **M5** Failure & performance tests | 4 | ✅ | `m5_distributed.csv`, `m5_vector.csv`, `m5_distributed_vector.csv`, 3 SVGs |
| **M6** Integrated end-to-end system | 3 | ✅ | `tests/test_integration.py`, `src/smartdb/retail.py`, `tests/test_retail_workflows.py` |
| **M6** Reproducibility | 2 | ✅ | `README.md`, `benchmarks/run_suite.py`, `docs/BENCHMARKS.md`, `m6_suite_manifest.json` |
| **M6** Formal report | 3 | ✅ | `docs/FINAL_REPORT.md`, `docs/EVALUATION.md`, `docs/ARCHITECTURE.md` |
| **M6** Final demonstration | 2 | ✅ | `workloads/final_demo.py`, `workloads/retail_workflow_demo.py` |
| **Bonus** Embeddings & ANN index | +1 | ✅ | `src/smartdb/ann.py` (`HashTextEmbedder`, `IVFIndex`), `tests/test_ann_search.py` |
| **Bonus** Hybrid search & evaluation | +1 | ✅ | `where` filter on exact/IVF, `benchmarks/benchmark_ann.py`, `m7_ann.csv`, `m7_ann_recall_latency.svg` |

**Note on final tag:** Before final submission, tag the merged `main` commit (e.g., `git tag v1.0-final`) as noted on Page 9 of the rubric.

---

## 11. Reproducible Final Demonstration & Verification Commands

```bash
# 1. Full one-command end-to-end demonstration (M1–M6)
PYTHONPATH=src python3 workloads/final_demo.py

# 2. Individual focused demos
PYTHONPATH=src python3 workloads/retail_workflow_demo.py
PYTHONPATH=src python3 workloads/retail_order_txn.py
PYTHONPATH=src python3 workloads/retail_distributed_demo.py

# 3. Full automated test suite
PYTHONPATH=src python3 -m unittest discover -s tests -v

# 4. Reproducible benchmark suite (fast smoke / full pass)
PYTHONPATH=src python3 benchmarks/run_suite.py --quick --output-dir /tmp/smartdb_bench_smoke
PYTHONPATH=src python3 benchmarks/run_suite.py --seed 42 --repeats 5 --output-dir benchmarks/results
PYTHONPATH=src python3 benchmarks/generate_m3_charts.py
PYTHONPATH=src python3 benchmarks/generate_m6_charts.py
```
