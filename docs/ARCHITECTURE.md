# Smart Retail DB — Architecture

> **Status:** Milestones 1 and 2 implemented (Storage Engine Foundation & Advanced Indexing).
>
> **Note:** `docs/architecture.md` (lowercase) is a legacy file and is intentionally ignored. This file (`docs/ARCHITECTURE.md`) is the authoritative architecture reference for the repository.

---

## 1. System Overview

Smart Retail DB is an educational, zero-dependency Python DBMS built from scratch around a retail-orders domain (`Products`, `Customers`, `Orders`). It does **not** wrap SQLite, PostgreSQL, MySQL, or any external database engine.

At its current stage (M1 + M2), the system is layered into four parts:

1. **Entry points & scripts:** Interactive CLI (`smartdb`), Python API (`SmartRetailDB`), benchmark scripts, and a synthetic retail data generator.
2. **Engine & query layer:** `SmartRetailDB` coordinates catalogs, tables, indexes, query parsing, execution, and plan explanation. `parse_select` implements a strict regex + `ast.literal_eval` parser for `SELECT * FROM table [WHERE field = literal]`.
3. **Indexing layer:** `IndexManager` manages secondary indexes backed by either an in-memory **B+ Tree** (`BPlusTree`) or a disk-persisted **LSM Tree** (`LSMTree`), and provides the `auto` workload heuristic.
4. **Storage layer:** `StorageTable` maps table records to fixed 4,096-byte pages encoded in `row` or `column` JSON format, cached in a `BufferPool` (`FIFO`/`LRU`), optionally wrapped in same-length transform hooks (`TransformingBackend`), and persisted via the `PageBackend` protocol (`PageFile` or `LocalObjectStore`).

```mermaid
flowchart TB
    subgraph Entry["Entry Points & Tooling"]
        CLI["cli.py (smartdb CLI)"]
        API["Python API (import smartdb)"]
        WL["workloads/generate_retail_data.py"]
        BM1["benchmarks/benchmark_storage.py"]
        BM2["benchmarks/benchmark_indexes.py"]
    end

    subgraph EngineLayer["Engine & Query Layer"]
        DB["engine.py (SmartRetailDB)"]
        QP["query.py (parse_select)"]
    end

    subgraph IndexLayer["Indexing Layer (src/smartdb/indexes/)"]
        IM["manager.py (IndexManager + choose_index_type)"]
        BP["bplus_tree.py (BPlusTree, in-memory)"]
        LSM["lsm_tree.py (LSMTree, memtable + JSONL runs)"]
    end

    subgraph StorageLayer["Storage Layer (src/smartdb/storage/)"]
        ST["table.py (StorageTable)"]
        LY["layouts.py (row / column JSON codec)"]
        POOL["buffer_pool.py (BufferPool: FIFO / LRU)"]
        ENC["encryption.py (TransformingBackend, optional)"]
        PF["page_file.py (PageFile)"]
        OS["object_store.py (LocalObjectStore)"]
    end

    subgraph Disk["Filesystem Persistence"]
        CAT["catalog.json & indexes.json"]
        PAGES["tables/*.pages or *.pages.objects/*.obj"]
        RUNS["index_data/table/field/run_*.jsonl"]
    end

    CLI --> DB
    API --> DB
    WL --> DB
    DB --> QP
    DB --> IM
    DB --> ST
    DB --> CAT

    IM --> BP
    IM --> LSM
    LSM --> RUNS

    ST --> LY
    ST --> POOL
    POOL --> ENC
    POOL --> PF
    POOL --> OS
    ENC --> PF
    ENC --> OS
    PF --> PAGES
    OS --> PAGES

    BM1 --> POOL
    BM1 --> PF
    BM2 --> BP
    BM2 --> LSM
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
│   └── benchmark_storage.py          # Deterministic FIFO vs LRU buffer-pool benchmark
├── docs/
│   ├── ARCHITECTURE.md               # Authoritative architecture, file map, and Mermaid diagrams (this file)
│   ├── architecture.md               # Legacy M1/M2 notes (ignored — kept untouched)
│   └── milestone-checklist.md        # M1/M2 completion checklist and submission reminders
├── src/
│   └── smartdb/
│       ├── __init__.py               # Public package re-exports (`SmartRetailDB`, `PageFile`, etc.)
│       ├── cli.py                    # Interactive REPL (`smartdb`) and CLI argument parsing
│       ├── engine.py                 # `SmartRetailDB` orchestrator, catalogs, execute, explain
│       ├── query.py                  # Restricted, safe `SELECT` parser (`SelectQuery`, `parse_select`)
│       ├── indexes/
│       │   ├── __init__.py           # Public exports for the indexes subpackage
│       │   ├── bplus_tree.py         # In-memory B+ Tree with duplicate buckets and leaf links
│       │   ├── lsm_tree.py           # Memtable + sorted JSONL runs + compaction
│       │   └── manager.py            # `choose_index_type` heuristic and `IndexManager` facade
│       └── storage/
│           ├── __init__.py           # Public exports for the storage subpackage
│           ├── buffer_pool.py        # FIFO/LRU page cache, dirty write-back, `BufferStats`
│           ├── encryption.py         # Optional paired same-length page transform wrapper
│           ├── layouts.py            # 4 KB row- and column-oriented JSON page encoders/decoders
│           ├── object_store.py       # Local one-file-per-page backend adapter (`LocalObjectStore`)
│           ├── page_file.py          # `PAGE_SIZE`, `PageBackend` protocol, contiguous `PageFile`
│           └── table.py              # `StorageTable`: records, `(page_id, row_offset)` locators, scans
├── tests/
│   ├── test_engine.py                # End-to-end tests for engine, persistence, LSM, objects, parser safety
│   ├── test_indexes.py               # Unit tests for B+ Tree, LSM Tree, and auto-selection heuristic
│   └── test_storage.py               # Unit tests for PageFile, BufferPool, layouts, transforms, object store
└── workloads/
    └── generate_retail_data.py       # Deterministic synthetic dataset generator (Products, Customers, Orders)
```

### 2.2 Untracked / Ignored Local Directories

You may also see local directories that are **not** part of the active tracked codebase:

- **Gitignored runtime/build outputs:** `.venv/`, `__pycache__/`, `.pytest_cache/`, `*.egg-info/`, `retail_data/`, `retail_benchmark_data/`, `benchmark_results/`, `*.tmp`.
- **Empty leftover directories from earlier branch refactors:** e.g. `src/smartdb/core/`, `src/smartdb/engine/`, `src/smartdb/query/`, `src/smartdb/indexes/bplus/`, `src/smartdb/indexes/lsm/`, `src/smartdb/storage/backends/`, `src/smartdb/storage/pages/`, `src/smartdb/storage/tables/`, `my_retail_db/`, and `src/.superpowers/`. They contain no tracked source files (at most `__pycache__/`).

---

## 3. File and Directory Reference

### 3.1 Root Files

| Path | Role |
| --- | --- |
| `.gitignore` | Excludes virtual environments (`.venv/`), Python bytecode/caches (`__pycache__/`, `*.py[cod]`, `.pytest_cache/`), packaging metadata (`*.egg-info/`), generated data/results (`retail_data/`, `retail_benchmark_data/`, `benchmark_results/`), and atomic-write temp files (`*.tmp`). |
| `AGENTS.md` | Agent workflow rules: check GitHub milestones/issues assigned to `@me`, branch per issue, write a detailed plan, keep code simple and readable, run tests, commit clearly, maintain `docs/ARCHITECTURE.md` and `docs/STUDENTS.md`, ignore `docs/architecture.md`, open a PR without merging, and keep branches. |
| `MANIFEST.in` | Tells `setuptools` to include `README.md`, `requirements.txt`, `docs/*.md`, `benchmarks/*.py`, and `workloads/*.py` in source distributions. |
| `README.md` | User-facing summary of M1/M2 features, quick-start instructions, CLI examples, synthetic data generation, and benchmark commands. |
| `pyproject.toml` | Defines the `smart-retail-db` package (`0.1.0`), Python `>=3.10`, zero runtime dependencies, `src/` package layout, and the `smartdb = "smartdb.cli:main"` console script. |
| `requirements.txt` | Lists the build-time dependency (`setuptools>=68`). |

### 3.2 `docs/` — Project Documentation

| Path | Role |
| --- | --- |
| `docs/ARCHITECTURE.md` | This document: authoritative detailed architecture, project structure, file/directory descriptions, and Mermaid diagrams. Must be kept updated whenever code or structure changes. |
| `docs/architecture.md` | Legacy short list of M1/M2 architecture decisions. Intentionally ignored in favor of `docs/ARCHITECTURE.md`. |
| `docs/milestone-checklist.md` | Checkbox tracker for M1 and M2 deliverables plus pre-submission reminders (run on target machine, record specs/seeds/commands, never invent numbers). |

### 3.3 `src/smartdb/` — Core Package

| Path | Role |
| --- | --- |
| `src/smartdb/__init__.py` | Convenience re-exports of the main public API: `SmartRetailDB`, `PAGE_SIZE`, `PageFile`, `BufferPool`, `BPlusTree`, `LSMTree`, and `choose_index_type`. |
| `src/smartdb/cli.py` | Interactive command-line shell (`smartdb`). Parses flags (`--db`, `--buffer-frames`, `--policy`, `--backend`) and handles regex-matched `CREATE TABLE`, `INSERT INTO ... VALUES (...)` (values parsed via `ast.literal_eval`), `CREATE INDEX ... USING AUTO|BPLUS|LSM [READS n WRITES n]`, `SELECT ...`, plus meta-commands `:explain`, `:stats`, `:help`, and `:quit` (`quit`, `exit`, `\q`). |
| `src/smartdb/engine.py` | Implements `SmartRetailDB` — the single high-level coordinator. Manages table schemas (`catalog.json`) and index definitions (`indexes.json`) using atomic `.tmp` + `replace` writes, opens `StorageTable` instances, routes `insert()` to storage and all existing indexes on that table, builds or reloads indexes, executes queries (index lookup with predicate re-check, or table scan fallback), formats `explain()` plans, exposes `buffer_stats()`, and implements context-manager cleanup (`close()`). |
| `src/smartdb/query.py` | Implements the `SelectQuery` frozen dataclass and `parse_select(sql)`. Uses a strict anchored regex (`SELECT * FROM <table> [WHERE <field> = <literal>]`) and parses the RHS literal with `ast.literal_eval`, rejecting compound SQL expressions (e.g. `OR 1=1`) and container literals (`list`, `dict`, `tuple`, `set`). |

### 3.4 `src/smartdb/storage/` — Storage Engine Subpackage

| Path | Role |
| --- | --- |
| `src/smartdb/storage/__init__.py` | Re-exports `PAGE_SIZE`, `PageFile`, `PageBackend`, `BufferPool`, `BufferStats`, `StorageTable`, `LocalObjectStore`, and `TransformingBackend`. |
| `src/smartdb/storage/page_file.py` | Defines `PAGE_SIZE = 4096`, the `PageBackend` structural `Protocol` (`read_page`, `write_page`, `allocate_page`, `page_count`, `close`), and `PageFile`, which stores fixed-size pages contiguously in a single binary file with bounds/size validation and `flush()` on every write/allocation/close. |
| `src/smartdb/storage/object_store.py` | Implements `LocalObjectStore`, conforming to `PageBackend`. Stores each fixed-size page as a separate file named `page_{page_id:012d}.obj` inside a directory. Intended as a local adapter demonstrating object-storage abstraction (not a network S3 client). |
| `src/smartdb/storage/encryption.py` | Implements `TransformingBackend`, a decorator around any `PageBackend` accepting paired, same-length `encrypt` and `decrypt` callables (defaults to identity). Verifies hooks always return exactly `PAGE_SIZE` bytes, and explicitly transforms the zero page on `allocate_page()`. Provides hooks only — **no built-in cryptography**. |
| `src/smartdb/storage/buffer_pool.py` | Implements `BufferStats` (`hits`, `misses`, `disk_reads`, `disk_writes`, `evictions`, `hit_rate`) and `BufferPool`. Uses an `OrderedDict[int, bytes]` for frame ordering (insertion order for `FIFO`; `move_to_end` on access for `LRU`) and a `_dirty: set[int]` for write-back on eviction, `flush()`, or `close()`. |
| `src/smartdb/storage/layouts.py` | Implements `encode_records()`, `decode_records()`, and `empty_page()`. Packs records as compact UTF-8 JSON inside a 4,096-byte page prefixed by a 4-byte big-endian payload length (`>I`) and zero-padded to the end. Supports `row` layout (list of dicts) and `column` layout (dict of column lists). Raises `OverflowError` when a payload exceeds 4,092 bytes. |
| `src/smartdb/storage/table.py` | Implements `StorageTable`. Selects `PageFile` (`backend_kind="page"`) or `LocalObjectStore` (`backend_kind="objects"`), optionally wraps it in `TransformingBackend`, and sits on top of `BufferPool`. Validates record field sets, appends to the last page (allocating a new page on `OverflowError`), returns stable `(page_id, row_offset)` locators, and provides `get_record()`, `iter_records()`, `scan()`, `flush()`, and `close()`. |

### 3.5 `src/smartdb/indexes/` — Indexing Subpackage

| Path | Role |
| --- | --- |
| `src/smartdb/indexes/__init__.py` | Re-exports `BPlusTree`, `LSMTree`, `IndexManager`, and `choose_index_type`. |
| `src/smartdb/indexes/bplus_tree.py` | Implements an in-memory educational `BPlusTree` (`order=16` by default, minimum 3). Internal nodes route via `bisect_right`; leaf nodes store sorted keys, duplicate-key locator lists (`values: list[list[Any]]`), and a `next` sibling pointer for `range_search(low, high)`. Rebuilt from table storage whenever `SmartRetailDB` reopens. |
| `src/smartdb/indexes/lsm_tree.py` | Implements `LSMTree`, persisting sorted JSON Lines run files (`run_{run_id:08d}.jsonl`). Writes go to an in-memory `memtable` dict; reaching `flush_threshold` (default 128 distinct keys) atomically writes a sorted run via `.tmp` + `replace`. Keys must be JSON scalars (`None`, `bool`, `int`, `float`, `str`), wrapped as `{"type": ..., "value": ...}`. Locator lists are converted back to tuples on load. `search()` and `range_search()` query both `memtable` and all runs. Automatically compacts into a single `run_00000000.jsonl` once `len(runs) >= 8`. `close()` flushes the remaining `memtable`. |
| `src/smartdb/indexes/manager.py` | Defines `choose_index_type(reads, writes)` (`"LSM"` when `writes > max(1, reads) * 2`, else `"BPLUS"`) and `IndexManager`, which holds active `(kind, index)` pairs keyed by `(table, field)`, normalizes aliases (`B+TREE`, `BPLUS`, `BPTREE`, `LSM`, `auto`), routes `add()`, `search()`, and `kind()`, and closes all indexes on shutdown. |

### 3.6 `tests/` — Automated Test Suite

Uses Python's standard `unittest` framework (run with `python -m unittest discover -s tests -v`).

| Path | Role |
| --- | --- |
| `tests/test_storage.py` | Tests `PageFile` allocation/write/reopen and bounds/size errors, `BufferPool` hits/misses/evictions, `row` and `column` layout round-trips, `TransformingBackend` with an XOR test hook, and `LocalObjectStore` round-trip. |
| `tests/test_indexes.py` | Tests `BPlusTree` insert/split/duplicate-key/point/range search, `LSMTree` flush and reload persistence, and `choose_index_type` heuristic decisions. |
| `tests/test_engine.py` | Integration tests for `SmartRetailDB`: full lifecycle (create, insert, table scan explain, `auto` index creation, index lookup explain, reopen), `LSM` index persistence + subsequent insert, `objects` backend persistence across reopen, and rejection of injection-like queries (`OR 1=1`). |

### 3.7 `benchmarks/` and `workloads/` — Evaluation & Data Generation

| Path | Role |
| --- | --- |
| `benchmarks/benchmark_storage.py` | Builds a deterministic page-access trace (80% hot set, 20% random cold pages) with a configurable `--seed`, `--pages`, `--accesses`, and `--capacity`, runs both `FIFO` and `LRU` on identical traces, and writes elapsed time plus `BufferPool.snapshot()` metrics to CSV (`benchmark_results/m1_buffer_pool.csv` by default). |
| `benchmarks/benchmark_indexes.py` | Shuffles integer keys with `--seed`, measures write and point-lookup throughput for `BPLUS` and `LSM` (calling `index.close()` on LSM after writes to include flush time), verifies every lookup result, repeats `--repeats` times (default 3), appends median summary rows, and writes CSV (`benchmark_results/m2_indexes.csv` by default). |
| `workloads/generate_retail_data.py` | Deterministically generates synthetic `Products`, `Customers`, and `Orders` rows using `SmartRetailDB` (default `page` backend, optional `--backend objects`). Checks matching schemas if tables already exist and continues IDs from `max(id) + 1` (appends rather than wiping). |

---

## 4. Detailed Subsystem Architecture

### 4.1 Storage Backend Class & Composition Diagram

All persistence layers satisfy the `PageBackend` protocol, allowing `BufferPool` and `StorageTable` to remain unaware of whether pages live in one binary file, individual object files, or behind transform hooks.

```mermaid
classDiagram
    class PageBackend {
        <<Protocol>>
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
        +backend PageBackend
        +capacity int
        +policy str
        -_frames OrderedDict
        -_dirty set
        +stats BufferStats
        +read_page(page_id) bytes
        +write_page(page_id, data) None
        +flush() None
        +snapshot() dict
    }

    class StorageTable {
        +fields list
        +layout str
        +backend_kind str
        +pool BufferPool
        +insert(record) tuple
        +get_record(locator) dict
        +iter_records() Iterator
        +scan(field, value) list
        +close() None
    }

    PageBackend <|.. PageFile
    PageBackend <|.. LocalObjectStore
    PageBackend <|.. TransformingBackend
    TransformingBackend o--> PageBackend : wraps
    BufferPool o--> PageBackend : caches
    StorageTable *--> BufferPool : owns
```

### 4.2 Fixed-Size Page Format & Row vs Column Layouts

Every page on disk is **exactly 4,096 bytes** (`PAGE_SIZE`):

```mermaid
flowchart LR
    H["Bytes 0..3: uint32 payload_len (big-endian)"] --> P["Bytes 4..(4+payload_len-1): UTF-8 JSON (max 4,092 B)"]
    P --> Z["Remaining bytes: zero padding (0x00)"]
```

- **Row layout JSON:** `{"layout":"row","records":[{"product_id":1,"name":"Book"},{"product_id":2,"name":"Pen"}]}`
- **Column layout JSON:** `{"layout":"column","columns":{"product_id":[1,2],"name":["Book","Pen"]}}`
- **Empty allocated page:** 4,096 zero bytes (`payload_len == 0` decodes to `[]`).
- **Locators:** `(page_id, row_offset)` identifies a record's position within its decoded page list. Because deletes/in-place updates do not exist yet, appended locators remain stable.

### 4.3 Buffer Pool Flow (FIFO / LRU & Dirty Write-Back)

```mermaid
flowchart TD
    REQ["read_page(page_id)"] --> HIT{"page_id in _frames?"}
    HIT -- Yes --> INC_H["stats.hits += 1"]
    INC_H --> TOUCH_H{"policy == LRU?"}
    TOUCH_H -- Yes --> MOVE["move_to_end(page_id)"]
    TOUCH_H -- No --> RET["Return cached bytes"]
    MOVE --> RET

    HIT -- No --> INC_M["stats.misses += 1, stats.disk_reads += 1"]
    INC_M --> READ["backend.read_page(page_id)"]
    READ --> EVICT{"len(_frames) >= capacity?"}
    EVICT -- No --> STORE["_frames[page_id] = data"]
    EVICT -- Yes --> POP["popitem(last=False)"]
    POP --> DIRTY{"evicted page in _dirty?"}
    DIRTY -- Yes --> WB["backend.write_page, disk_writes += 1, unmark dirty"]
    DIRTY -- No --> INC_E["stats.evictions += 1"]
    WB --> INC_E
    INC_E --> STORE
    STORE --> RET
```

`write_page()` validates `len(data) == 4096`, updates `_frames`, marks `page_id` in `_dirty`, and delays writing to the backend until eviction, `flush()`, or `close()`.

### 4.4 LSM Tree Lifecycle & Compaction

```mermaid
flowchart LR
    W["insert(key, locator)"] --> MT["memtable dict (key -> list of locators)"]
    MT --> FULL{"len(memtable) >= flush_threshold (128)?"}
    FULL -- Yes --> FL["flush(): sort keys, write .tmp, replace run_XXXXXXXX.jsonl"]
    CL["close()"] --> FL
    FL --> CHECK{"len(runs) >= 8?"}
    CHECK -- Yes --> CMP["compact(): merge runs + memtable into run_00000000.jsonl"]
    CHECK -- No --> READY["Runs ready for binary search"]
    CMP --> READY
```

- **B+ Tree (`BPlusTree`)** lives strictly in memory: `SmartRetailDB` records its metadata in `indexes.json` and rebuilds the tree from table pages on startup.
- **LSM Tree (`LSMTree`)** persists sorted JSONL runs on disk: on startup, `_load_runs()` reloads every `run_*.jsonl` file into parallel `(keys, values, path)` tuples, avoiding a full table rescan when runs already exist.

---

## 5. Core Runtime Flows

### 5.1 `INSERT` Sequence

```mermaid
sequenceDiagram
    participant Caller as CLI / Python Caller
    participant DB as SmartRetailDB
    participant ST as StorageTable
    participant BP as BufferPool
    participant IM as IndexManager

    Caller->>DB: insert(table_name, record)
    DB->>ST: insert(record)
    ST->>ST: validate exact field set
    ST->>BP: read_page(last_page_id)
    ST->>ST: decode_records + encode_records(layout)
    alt Fits in last page
        ST->>BP: write_page(last_page_id, encoded)
    else OverflowError
        ST->>BP: allocate_page()
        ST->>BP: write_page(new_page_id, encoded)
    end
    ST-->>DB: locator = (page_id, row_offset)
    loop For each field in table.fields
        DB->>IM: add(table_name, field, record[field], locator)
        Note over IM: Inserts only if an index exists on (table_name, field)
    end
    DB-->>Caller: locator
```

### 5.2 `SELECT` Execution Sequence

```mermaid
sequenceDiagram
    participant Caller as CLI / Python Caller
    participant DB as SmartRetailDB
    participant QP as parse_select
    participant IM as IndexManager
    participant ST as StorageTable

    Caller->>DB: execute(sql)
    DB->>QP: parse_select(sql)
    QP-->>DB: SelectQuery(table, field, value)
    alt field is None (no WHERE)
        DB->>ST: scan()
        ST-->>DB: all records
    else WHERE field = value
        DB->>IM: search(table, field, value)
        alt No index (returns None)
            DB->>ST: scan(field, value)
            ST-->>DB: matching records
        else Index returns locators
            loop For each locator
                DB->>ST: get_record(locator)
                ST-->>DB: record
                DB->>DB: re-check record.get(field) == value
            end
        end
    end
    DB-->>Caller: list[dict]
```

### 5.3 Database Startup & Shutdown Lifecycle

- **Startup (`SmartRetailDB.__init__`):**
  1. Ensures the database directory exists and creates `IndexManager(<db_dir>/index_data)`.
  2. `_load_catalog()` reads `catalog.json` into `self.schemas`.
  3. `_open_tables()` creates a `StorageTable` per schema (honoring each table's persisted `backend_kind` if present).
  4. `_load_indexes()` reads `indexes.json`, instantiates each index, skips scanning if an `LSM` index already has persisted `runs`, and otherwise scans the table to populate the index (`BPLUS` always rebuilds here; an empty `LSM` index rebuilds too).
- **Shutdown (`close()` / context manager exit):**
  1. `index_manager.close()` flushes every `LSMTree` memtable to disk.
  2. `table.close()` flushes all dirty pages in each table's `BufferPool` and closes its backend.

---

## 6. On-Disk Database Directory Layout

```mermaid
flowchart TD
    ROOT["db_dir/"] --> CAT["catalog.json (table schemas, layouts, backend_kind)"]
    ROOT --> ICAT["indexes.json (table, field, index type)"]
    ROOT --> TBL["tables/"]
    ROOT --> IDX["index_data/"]

    TBL --> PFILE["Table.pages (backend_kind = page)"]
    TBL --> ODIR["Table.pages.objects/ (backend_kind = objects)"]
    ODIR --> O1["page_000000000000.obj, page_000000000001.obj, ..."]

    IDX --> ITBL["Table/"]
    ITBL --> IFLD["field/"]
    IFLD --> RUN["run_00000000.jsonl, run_00000001.jsonl, ..."]
```

Both `catalog.json` and `indexes.json`, as well as LSM flush files, are written to a `.tmp` sibling and atomically swapped in via `Path.replace()`.

---

## 7. Current Scope & Planned Boundaries

Implemented in **M1/M2** only. The following are intentionally **not** present yet (scheduled across Milestones 3–6):

- Full SQL parser, projections, `ORDER BY`, `GROUP BY`, range predicates in SQL, joins, vectorized execution, cost-based optimizer, and TPC-H benchmarks (M3).
- `UPDATE` / `DELETE` operations, tombstones, transactions, MVCC, write-ahead logging (WAL), crash recovery, lock manager, and isolation levels (M4).
- Distributed nodes, sharding, replication/Raft, distributed transactions, and vector search (M5).
- Built-in cryptography (`TransformingBackend` provides same-length hooks only) and remote S3 networking (`LocalObjectStore` is local filesystem only).
