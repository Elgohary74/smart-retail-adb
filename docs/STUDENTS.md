# Smart Retail DB — Student Guide

Welcome! This guide walks through **every part of Smart Retail DB** in plain language so you can understand, modify, and explain the codebase easily during demos and discussions.

For diagrams and the exact file-by-file architecture reference, also see [ARCHITECTURE.md](ARCHITECTURE.md).

---

## 1. The Big Picture

Smart Retail DB is a **zero-dependency database built from scratch in Python**. It does not use SQLite, PostgreSQL, or any external database.

It is organized in **7 clean layers** from bottom (disk) to top (distributed nodes, CLI, and Python API):

1. **Disk Backends** (`page_file.py`, `object_store.py`, `encryption.py`) — store fixed 4,096-byte pages on disk.
2. **Buffer Pool** (`buffer_pool.py`) — keeps recently used pages in RAM and enforces the Write-Ahead Log rule before dirty writes.
3. **Schemas, Layouts & Tables** (`schema.py`, `layouts.py`, `table.py`) — validate rows and pack them into pages (row-by-row or column-by-column).
4. **Indexes** (`indexes/bplus_tree.py`, `indexes/lsm_tree.py`, `indexes/manager.py`) — speed up equality and range lookups without full scans.
5. **Engine, Query, Optimizer, Interfaces & ORM** (`engine.py`, `query.py`, `vectorized.py`, `joins.py`, `optimizer.py`, `explain.py`, `interfaces.py`, `orm.py`, `cli.py`) — parse, optimize, execute, and explain SQL-like queries plus a Python ORM API.
6. **Transactions & Recovery** (`txn/`) — ACID transactions, MVCC snapshots, Strict 2PL locking with deadlock detection, CRC32 WAL, and ARIES recovery.
7. **Vector Search & Distributed Layer** (`vector.py`, `distributed/`) — exact top-k similarity search, sharding, Raft replication, 2PC distributed transactions, and RPC transports.

---

## 2. Layer 1: Disk Backends (Fixed-Size Pages)

Databases don't read or write individual records from disk one byte at a time. They read and write fixed-size **pages** (here, `PAGE_SIZE = 4096` bytes = 4 KB).

### `src/smartdb/storage/page_file.py`
- Defines `PAGE_SIZE = 4096`.
- Defines the `PageBackend` protocol — the 5 things every storage backend must support: `page_size`, `page_count`, `allocate_page()`, `read_page(page_id)`, `write_page(page_id, data)`, and `close()`.
- Implements `PageFile`, which stores all pages side by side inside a single binary file (e.g., `tables/Products.pages`). Page `0` starts at byte `0`, page `1` starts at byte `4096`, and so on.

### `src/smartdb/storage/object_store.py`
- Implements `LocalObjectStore`, which follows the exact same `PageBackend` protocol.
- Instead of one big file, each page is stored as its own file: `page_000000000000.obj`, `page_000000000001.obj`, etc.
- This is a local simulation showing how the database could swap in a real object store (like S3) later without changing the buffer pool or table code.

### `src/smartdb/storage/encryption.py`
- Implements `TransformingBackend`, a wrapper around any `PageBackend`.
- You can pass custom same-length `encrypt` and `decrypt` functions (for example, an XOR transform in tests). By default it leaves bytes unchanged. It provides *hooks* only — it does not implement real cryptography.

---

## 3. Layer 2: Buffer Pool (`src/smartdb/storage/buffer_pool.py`)

Disk I/O is slow; RAM is fast. The `BufferPool` is a fixed-size cache of pages shared across all tables in `SmartRetailDB`.

- **Multi-stream keys:** Every cached page is keyed by `(stream_id, page_id)` so pages from different tables or column files never collide.
- **Hit vs. Miss:** If a requested page is already in memory (`_frames`), that's a **hit**. Otherwise it's a **miss**, and the pool reads it from disk (`disk_reads += 1`).
- **Eviction policies:** When the cache is full (`len(_frames) >= capacity`), it picks the oldest unpinned frame to evict:
  - **`FIFO`** (First In, First Out): evicts whichever page entered the cache earliest.
  - **`LRU`** (Least Recently Used): moves a page to the back whenever it is accessed, so it evicts whichever page hasn't been used for the longest time.
- **Dirty write-back:** `write_page()` updates the page in RAM and adds its key to `_dirty`. It waits to write to disk until the page is evicted, `flush()` is called, or the database closes.
- **Pinning:** `pin_page()` increments a pin counter so a page cannot be evicted while an operation is actively using it; `unpin_page()` releases it.
- **Stats:** `db.buffer_stats()` calls `pool.snapshot()` to report hits, misses, hit rate, disk reads, disk writes, and evictions.

---

## 4. Layer 3: Schemas, Layouts & Tables

### Schemas (`src/smartdb/storage/schema.py`)
A `TableSchema` defines the ordered list of `Column` objects for a table.
- Supported types (`VALID_DTYPES`): `"ANY"`, `"INT"`, `"FLOAT"`, `"STR"`, `"BOOL"`.
- `nullable=False` prevents `None` (SQL `NULL`) values.
- `validate_record(record)` checks that:
  - All required columns are present and no unknown columns were passed (`ValueError`).
  - No `NOT NULL` column is `None` (`ValueError`).
  - Each value matches its column type (`TypeError`, except `int` is converted to `float` for `FLOAT`, and `bool` is rejected for `INT`/`FLOAT`).

### Layouts (`src/smartdb/storage/layouts.py`)
Every table stores its data using one of two layouts:

1. **`RowLayout` (row-oriented)**
   - Stores complete records together inside JSON pages (`{"layout": "row", "records": [...]}`).
   - Each page starts with a **4-byte header** containing the payload length (`payload_len`), followed by UTF-8 JSON and zero padding to 4,096 bytes.
   - Each row has a **locator** `(page_id, slot_id)`.
   - **Delete:** Replaces the slot with `None` instead of shifting other rows. That way, all other rows keep the exact same `(page_id, slot_id)` locator!
   - **Update:** Updates the slot in place if it fits. If the updated row is too big for that page, it tombstones the old slot (`None`) and appends the new version to the end (returning the new locator).

2. **`ColumnLayout` (column-oriented)**
   - Stores **each column in its own separate page stream** (e.g., `tables/Products/price.pages`).
   - Each column page starts with an **8-byte header**: `(payload_len, item_count)`, followed by a JSON list of values for that column.
   - **Why it's cool:** When you only ask for `["name", "price"]`, the engine only reads the `name` and `price` files and completely skips all other columns!
   - Each row has a logical **locator** `(0, row_id)`.
   - **Delete:** Appends `row_id` to a `_tombstones` stream so deleted rows are skipped during scans.
   - **Update:** Modifies only the column pages whose values changed (or inserts a new row and tombstones the old one if a value overflows).

Both layouts also support `iter_batches(columns=..., batch_size=...)`, which yields columnar dictionaries (`{"col_a": [...], "col_b": [...]}`) used by vectorized execution (`src/smartdb/vectorized.py`).

### `StorageTable` (`src/smartdb/storage/table.py`)
`StorageTable` is the clean table facade that wraps:
- The chosen disk backend (`"page"` or `"objects"`)
- Optional `TransformingBackend` hooks
- The shared (or local) `BufferPool`
- Either `RowLayout` or `ColumnLayout`

It gives higher layers simple methods: `insert`, `get_record`, `update`, `delete`, `iter_records`, `iter_batches`, `scan`, `flush`, and `close`.

---

## 5. Layer 4: Indexing (`src/smartdb/indexes/`)

Without an index, finding `product_id = 42` means reading every page in the table (**table scan**). An index maps a column value (key) to the list of `(page_id, slot_id)` locators where matching rows live.

### B+ Tree (`bplus_tree.py`)
- Lives **in memory**.
- Internal nodes route searches using binary search (`bisect_right`).
- Leaf nodes store sorted keys, lists of locators (so duplicate keys work), and a `next` pointer to the right-hand leaf.
- That linked list of leaves makes `range_search(low, high)` fast: jump to `low`, then walk `leaf.next` until `key > high`.
- `remove(key, locator)` drops the locator from the bucket (without rebalancing).
- Rebuilt from live table rows whenever the database reopens.

### LSM Tree (`lsm_tree.py`)
- **Write-optimized** and **persisted on disk**.
- New writes go straight into an in-memory dictionary called the **memtable**.
- When the memtable reaches `flush_threshold` (default 128 distinct keys) — or when `close()` is called — it sorts the keys and atomically writes a run file (`run_00000000.jsonl`, `run_00000001.jsonl`, ...) using a `.tmp` file + rename.
- **Deletes (`remove`):** Instead of rewriting old immutable run files, it appends `(key, locator)` to `tombstones.jsonl` and stores it in `_tombstones`. Searches filter out tombstoned entries.
- **Compaction:** When there are 8 or more run files, `compact()` merges them all (plus the memtable) into one clean `run_00000000.jsonl` and drops all resolved tombstones.
- Supports both `search(key)` and `range_search(low, high)`.

### Auto-Selection & `IndexManager` (`manager.py`)
- `choose_index_type(reads, writes)` picks **`"LSM"`** if `writes > max(1, reads) * 2` (write-heavy), and **`"BPLUS"`** otherwise (read-heavy).
- `IndexManager` stores active `(kind, index)` pairs keyed by `(table, field)`.
- It provides the query engine with a unified interface:
  - `has_index(table, field)` — check if an index exists.
  - `indexed_fields(table)` — list indexed columns on a table.
  - `kind(table, field)` — `"BPLUS"`, `"LSM"`, or `None`.
  - `search(table, field, value)` — returns matching locators (or `None` if unindexed).
  - `range_search(table, field, low, high)` — returns `(key, locator)` pairs in range (or `None` if unindexed).

---

## 6. Layer 5: Engine, Interfaces & ORM

### `SmartRetailDB` (`src/smartdb/engine.py`)
This is the main coordinator you create to open or create a database directory:
- Loads `catalog.json` (table schemas, layouts, backends) and `indexes.json` (index definitions).
- Creates **one shared `BufferPool`** for all tables.
- Rebuilds every index on startup from live rows (resetting persisted LSM runs first so indexes can never disagree with storage).
- Keeps indexes up to date on every `insert()`, `update()`, and `delete()`.
- Runs simple SQL queries through `execute(sql)` (returns `list[dict]`) and `execute_result(sql)` (returns a structured `QueryResult`).
- Explains whether a query uses a `TABLE SCAN` or an `INDEX LOOKUP` via `explain(sql)`.
- Gives ORM access via `db.table("Products")`, plus `db.list_tables()` and `db.get_schema("Products")`.

### Query Parser & Evaluator (`src/smartdb/query.py`)
Smart Retail DB uses a clean recursive-descent parser (no external libraries) supporting a declared subset of SQL `SELECT`:

```sql
-- Column projection (only requested columns are read in ColumnLayout!)
SELECT name, price FROM Products;

-- Comparisons, IS [NOT] NULL, AND / OR / NOT, and parentheses
SELECT name, price
FROM Products
WHERE (category = 'Gear' AND price >= 20 AND price < 100)
   OR (price IS NULL AND NOT in_stock = TRUE);
```

- **Supported operators:** `=`, `!=` (and `<>`), `<`, `<=`, `>`, `>=`, `IS NULL`, `IS NOT NULL`.
- **Operator precedence:** `NOT` binds tightest, then `AND`, then `OR` — parentheses override precedence as usual.
- **3-valued `NULL` logic:** Comparing with `None` (`NULL`) returns "unknown" instead of `True`, so `WHERE price = 10` and `WHERE NOT (price > 10)` both exclude `NULL` rows. Use `IS NULL` or `IS NOT NULL` to match `NULL` values explicitly.
- **Safe parameterized queries:** Never glue user input directly into SQL strings! Use `?` (positional list/tuple) or `:name` (named dict):
  ```python
  db.execute("SELECT name FROM Products WHERE category = ? AND price >= ?", ["Gear", 20.0])
  db.execute_result("SELECT name, price FROM Products WHERE name = :n", {"n": "Cable"})
  ```
  Values like `"Cable' OR 1=1 --"` are stored directly inside AST nodes as plain data, so they can never alter query structure.
- **Index fast paths:** A single `=` comparison on an indexed column triggers `INDEX LOOKUP`, and a single `<`, `<=`, `>`, or `>=` comparison triggers `INDEX RANGE SCAN` (then re-checks the fetched row so strict `<`/`>` bounds are exact). Compound `WHERE` clauses fall back to a `TABLE SCAN` that reads only projected + filter columns.
- **Safety:** Unmatched parentheses, trailing statements (`; DROP TABLE ...`), invalid operators, and `OR 1=1` all raise `ValidationError`.

### Vectorized Query Execution (`src/smartdb/vectorized.py`)
Normally, a database evaluates `WHERE` conditions one row at a time — calling Python functions once per record. **Vectorized execution** processes a whole batch of rows (default `batch_size = 256`) at once in columnar lists (`RecordBatch`):

```text
StorageTable.iter_batches(read_cols, batch_size)
  -> RecordBatch({"price": [10.0, None, 50.0], "in_stock": [True, False, True]}, size=3)
  -> evaluate_batch_expr(where, batch)  # produces [True, None, False]
  -> batch.select(mask)                 # keeps only rows where mask[i] is True
  -> batch.project(output_cols)         # drops extra filter-only columns
  -> batch.to_rows(output_cols)         # converts surviving rows to dicts
```

You can turn it on for any `SELECT` scan:
```python
rows = db.execute(
    "SELECT name, price FROM Products WHERE price >= 20 AND in_stock = TRUE",
    vectorized=True,
    batch_size=256,
)
print(db.explain("SELECT name FROM Products WHERE price >= 20", vectorized=True, batch_size=256))
# VECTORIZED SCAN Products (layout=column, batch_size=256) FILTER price >= 20 PROJECT (name)
```

- Always produces the **exact same output** as row-by-row execution (including `NULL` handling and error checks).
- Works on empty tables, single-row tables, and large multi-page tables in both `row` and `column` layouts.
- To measure the speedup yourself:
  ```bash
  PYTHONPATH=src python benchmarks/benchmark_vectorized.py --records 5000 --batch-sizes 64,256,1024 --repeats 3
  ```
  Measured results are saved in `benchmarks/results/m3_vectorized.csv`.

### `INNER JOIN` Algorithms (`src/smartdb/joins.py`)
Smart Retail DB supports equality `INNER JOIN` across two tables:

```sql
SELECT Orders.order_id, Customers.name, total
FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id
WHERE total >= 50;
```

You can pick the algorithm explicitly with `join_algorithm=...` (default `"auto"`):
1. **`nested_loop`** — compares every left row against every right row (`O(N × M)`). Simple, zero extra hash memory, good for tiny tables and testing.
2. **`hash`** — builds a Python dict of `{key: [matching_right_rows]}` on the right table, then probes it for each left row (`O(N + M)`). Great general-purpose choice even when duplicate keys are skewed! (Pass `vectorized=True` with `join_algorithm="hash"` to use `vectorized_hash_join()`, which streams columnar batches from `iter_batches()` and probes key vectors before building left row dicts.)
3. **`index_nested_loop`** — scans the left table and looks up each key in the right table's `BPLUS` or `LSM` index. Best when the right side is indexed and the left side is small or selective (under heavy duplicate skew, repeated page fetches can make it slower than `hash`).
4. **`auto`** — picks `index_nested_loop` when an index exists on the right join key, otherwise `hash`.

Key rules to know for demos:
- **Duplicate keys** produce the full Cartesian product of matching rows (e.g., 2 left rows × 2 right rows with key `2` → 4 output rows).
- **`NULL` join keys** never match each other (standard SQL behavior).
- **Ambiguous columns** (a column present in both tables, like `customer_id`) must be qualified as `Orders.customer_id` or `Customers.customer_id`.
- **Current limitations:** two-table equality `INNER JOIN` only (no outer joins, non-equality `ON`, or unaliased self-joins). Existing M2 `BPLUS`/`LSM` indexes do not accept `NULL` keys.

To run the join benchmark yourself:
```bash
PYTHONPATH=src python benchmarks/benchmark_joins.py --repeats 3 --seed 42
```
Measured results are saved in `benchmarks/results/m3_joins.csv`.

### Cost-Based Query Optimizer (`src/smartdb/optimizer.py`)
Even when an index exists, using it isn't always faster! If a filter matches 60% of a table, chasing hundreds of index pointers is much slower than scanning the table straight through. The **cost-based optimizer** solves this by estimating how many rows each query will match and picking the cheapest valid plan:

1. **Collect stats** with `db.analyze()`: counts `row_count`, `page_count`, per-column `distinct_count` (NDV), `null_count`, `min_value`, `max_value`, and whether each column is indexed.
2. **Estimate selectivity** (`estimate_selectivity()`): guesses what fraction of rows pass `WHERE` (e.g., `=` uses `1 / NDV`, numeric `<`/`>` interpolates between `min` and `max`, `AND` multiplies probabilities).
3. **Price candidate plans:** scores `table_scan`, `vectorized_scan`, `index_lookup`/`index_range_scan` (for single-table queries) or `nested_loop`, `hash`, `index_nested_loop` (for joins).
4. **Pick the cheapest** plan and optionally measure it with `db.execute_optimized()`:

```python
db.analyze()  # refresh statistics
opt = db.optimize("SELECT product_id FROM Products WHERE flag = 'A'")
print(opt.selected.plan_type, opt.selected.estimated_cost)  # vectorized_scan beats index_lookup!

report = db.execute_optimized("SELECT product_id FROM Products WHERE product_id = 42")
print(report.optimization.selected.plan_type, report.actual_rows, report.actual_elapsed_seconds)
```

You can also pass `force_plan="table_scan"` (or `"hash"`, etc.) to compare estimated vs. actual times across plans. Run `PYTHONPATH=src python benchmarks/benchmark_optimizer.py --repeats 3 --seed 42` to reproduce the saved comparison in `benchmarks/results/m3_optimizer.csv`.

### `EXPLAIN` & Query Plan Visualization (`src/smartdb/explain.py`)
Want to see *how* the database plans to run your query without actually touching any data? Use `db.explain(..., format="tree"|"json")` or `db.explain_plan(sql)`:

```python
plan = db.explain_plan(
    "SELECT Orders.order_id, Customers.name "
    "FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id "
    "WHERE total >= 100"
)
print(plan.to_tree())
plan.export("order_join_plan.json", fmt="json")  # reproducible JSON export
```

Example output:
```text
Projection (columns=['Orders.order_id', 'Customers.name']) [est_rows=59.4, est_cost=8.8]
└── Filter (predicate=Orders.total >= 100) [est_rows=59.4, est_cost=8.8]
    └── HashJoin (algorithm=hash, on=Orders.customer_id = Customers.customer_id) [est_rows=59.4, est_cost=8.8]
        ├── TableScan (table=Orders, layout=row) [est_rows=150.0, est_cost=2.0]
        └── TableScan (table=Customers, layout=row) [est_rows=200.0, est_cost=2.0]
```

In the interactive CLI (`smartdb`), you can also type `EXPLAIN SELECT ...;` or `:explain-tree SELECT ...`. Data-modifying commands (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`) are rejected safely.

### Stable Interfaces & Data Models (`src/smartdb/interfaces.py`)
This file defines the contracts that connect storage, indexes, the query engine, and the ORM:

- **Protocols** (checked via Python's `@runtime_checkable` `Protocol` — no rigid base classes needed!):
  - `SchemaProtocol` — satisfied by `TableSchema`
  - `TableStorageProtocol` — satisfied by `StorageTable`
  - `IndexProtocol` — satisfied by `BPlusTree` and `LSMTree`
  - `IndexAccessProtocol` — satisfied by `IndexManager`
  - `QueryEngineProtocol` — satisfied by `SmartRetailDB`
- **Data Models:**
  - `Record(table, values, locator)` — represents a single row with dict-like access (`rec["name"]`, `rec.get("price")`, `"name" in rec`, `rec.to_dict()`).
  - `QueryResult(columns, rows, table, plan)` — represents query output with `len(res)`, iteration, indexing (`res[0]`), `res.first()`, `res.is_empty()`, `res.to_dicts()`, and the execution `plan` string.
- **Error Hierarchy:**
  Every custom error subclasses both `SmartDBError` and a built-in Python error (`KeyError` or `ValueError`), so old code catching `KeyError`/`ValueError` keeps working:
  - `TableNotFoundError` (`KeyError`)
  - `TableExistsError` (`ValueError`)
  - `ColumnNotFoundError` (`KeyError`)
  - `RecordNotFoundError` (`KeyError`)
  - `ValidationError` (`ValueError`)

### Lightweight ORM API (`src/smartdb/orm.py`)
The `Table` class lets you work with a table directly in Python without writing SQL strings:

```python
from smartdb import SmartRetailDB

with SmartRetailDB("my_retail_db") as db:
    db.create_table(
        "Products",
        [("product_id", "INT", False), ("name", "STR", False), ("price", "FLOAT", True)],
        layout="row",
    )
    products = db.table("Products")

    # Create (dict, keyword args, Record, or insert_many)
    r1 = products.insert(product_id=1, name="Keyboard", price=29.99)
    r2 = products.insert({"product_id": 2, "name": "Mouse", "price": 15.0})

    # Read by locator
    same_r1 = products.get(r1.locator)

    # Create an index (writes still stay in sync automatically!)
    products.create_index("product_id", "BPLUS")

    # Filter + project columns (returns QueryResult)
    res = products.find(columns=["name", "price"], product_id=1)
    print(res.plan)      # INDEX LOOKUP BPLUS ON Products.product_id -> FETCH PAGE/ROW
    print(res.first())   # {'name': 'Keyboard', 'price': 29.99}

    # Range query (inclusive bounds; None values are skipped)
    cheap = products.range("price", low=10.0, high=20.0, columns=["name"])
    print(cheap.to_dicts())  # [{'name': 'Mouse'}]

    # Partial update (merges with existing fields & re-validates schema)
    updated = products.update(r1, price=34.99)

    # Delete by Record or locator
    products.delete(r2)
    print(products.count())  # 1
```

**Important things to notice in `orm.py`:**
- Every write (`insert`, `update`, `delete`) goes through `SmartRetailDB`, so indexes and storage pages can never get out of sync.
- Reads (`find`, `find_records`, `range`) automatically check `db.index_manager.has_index(...)`: if an index exists on a filtered column, they use it and then re-check the full row; otherwise they fall back to a table scan.
- All inputs (column names, record shapes, locators, `batch_size`, range bounds) are validated up front with clear errors.

---

## 7. CLI, Data Generator & Benchmarks

### Interactive CLI (`src/smartdb/cli.py`)
Run `smartdb --db ./retail_data` (or `python -m smartdb.cli`). Type `:help` for supported commands, `:explain <SELECT>` to inspect a plan, `:stats` to inspect buffer pool hits/misses, and `:quit` to exit.

### TPC-H Subset & Query Benchmarks (`workloads/generate_tpch_subset.py`, `benchmarks/benchmark_tpch.py`)
TPC-H is the classic decision-support benchmark used to test database query engines. Because Smart Retail DB does not yet implement aggregates (`SUM`, `AVG`, `COUNT`), `GROUP BY`, `ORDER BY`, subqueries, or 3+-way joins, we include a **documented 5-query subset** (`Q1`, `Q3`, `Q6`, `Q12`, `Q19` filter/join stages) over 4 deterministic tables (`Customer`, `Orders`, `Lineitem`, `Part`):

- **How correctness is checked:** `reference_result()` computes the expected answer using plain Python loops and dicts completely outside Smart Retail DB. Every test and benchmark run asserts the database output matches that independent reference across *all* valid plans!
- **Reproduce the saved benchmark (`benchmarks/results/m3_tpch.csv`):**
  ```bash
  PYTHONPATH=src python benchmarks/benchmark_tpch.py --customers 200 --orders 600 --parts 200 --lineitems-per-order 3 --seed 42 --repeats 3
  ```
- **Unsupported TPC-H features (for now):** `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, aggregates, `CASE WHEN`, `LIKE`, `IN`, `BETWEEN`, subqueries, `EXISTS`, 3+-way joins, outer joins, and arithmetic expressions in `SELECT`/`WHERE`.

### Reproducible Benchmarks & Charts (`benchmarks/`)
All four M3 benchmarks (`benchmark_vectorized.py`, `benchmark_joins.py`, `benchmark_optimizer.py`, `benchmark_tpch.py`) follow the course measurement protocol:
- Run **1 warm-up pass** followed by **5 measured repeats** (`--repeats 5`).
- Report **`mean_ms`, `median_ms`, `p95_ms`, and `stdev_ms`** alongside raw per-repeat rows.
- Record machine/OS/CPU/RAM/Python metadata in `benchmarks/results/m3_environment.json`.
- Generate labeled SVG bar charts (zero dependencies) with:
  ```bash
  PYTHONPATH=src python benchmarks/generate_m3_charts.py
  ```
  Charts are saved in `benchmarks/results/charts/`.

### Synthetic Retail Workload (`workloads/generate_retail_data.py`)
Creates and populates all 5 retail tables (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`) with deterministic IDs and consistent order totals. Running it again appends new rows starting from `max(id) + 1` instead of wiping the database.

### Benchmarks (`benchmarks/`)
- `benchmark_storage.py`: compares `FIFO` vs `LRU` buffer-pool hit rates on identical hot/cold access traces.
- `benchmark_indexes.py`: compares `BPLUS` vs `LSM` (build time, index size, point/range lookup, read-heavy and write-heavy mixes) and indexed lookup vs full table scan, with 1 warm-up + 5 repeats. Results are committed in `benchmarks/results/`.

---

## 8. Running the Tests

From the repository root:

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```

| Test file | What it verifies |
| --- | --- |
| `tests/test_storage.py` | Page files, object store, transform hooks, shared buffer pool & pinning, schemas, row/column CRUD & projection savings |
| `tests/test_tpch.py` | Deterministic TPC-H subset generation & reference verification across all 5 queries, all valid plans, and both layouts |
| `tests/test_indexes.py` | B+ Tree splits/duplicates/range/remove, LSM flush/reload/tombstones/compaction/reset, auto-selection heuristic |
| `tests/test_benchmark_indexes.py` | Benchmark script sanity checks for M2 index comparisons |
| `tests/test_joins.py` | `nested_loop`, `hash`, `index_nested_loop`, and `auto` `INNER JOIN` equivalence, duplicates, empty inputs, `NULL` exclusion, error cases |
| `tests/test_optimizer.py` | Stats collection, selectivity estimation, distribution-driven plan selection, `force_plan`, `ExecutionReport`, error cases |
| `tests/test_engine.py` | `SmartRetailDB` persistence, index maintenance on update/delete, index rebuild on open, SQL safety, CLI parsing |
| `tests/test_explain.py` | `EXPLAIN` operator trees, join plans, JSON/text reproducibility & export, read-only rejection of DML/DDL |
| `tests/test_orm_and_interfaces.py` | Runtime `Protocol` checks, ORM `Table` CRUD/find/range/batches on both layouts, `QueryResult`, `execute_result()`, error handling |
| `tests/test_query.py` | `SELECT` projection, comparisons, `IS [NOT] NULL`, `AND`/`OR`/`NOT` precedence, 3-valued `NULL` logic, parameterized queries, index lookups/range scans, invalid query rejection |
| `tests/test_vectorized.py` | `RecordBatch` operations/validation, 3-valued vectorized filtering, equivalence with row-by-row across empty/large datasets and batch sizes, `explain`/`execute_result`, error handling |
| `tests/test_workload.py` | 5-table retail workload generator consistency and incremental appends |
| `tests/test_txn_lifecycle.py` | Transaction `begin`/`commit`/`rollback`, write sets, and state transitions (M4) |
| `tests/test_mvcc.py` | MVCC snapshots, `READ COMMITTED`/`REPEATABLE READ`, conflicts, and `vacuum()` (M4) |
| `tests/test_wal_recovery.py` | CRC32 WAL, checkpoints, crash injection, and 3-phase ARIES recovery (M4) |
| `tests/test_locks_deadlocks.py` | Strict 2PL `S`/`X` locks, upgrades, timeouts, and wait-for-graph deadlock detection (M4) |
| `tests/test_isolation_integration.py` | Transactional `SELECT`/`JOIN`, `SERIALIZABLE` write skew prevention, and M4 crash demo (M4) |
| `tests/test_distributed_arch.py` | `DatabaseNode` lifecycle, `InMemoryTransport` partitions, localhost HTTP RPC, and M5 demo (M5) |
| `tests/test_sharding.py` | Deterministic SHA-256 shard routing, CRUD across shards, and error handling (M5) |
| `tests/test_raft.py` | Raft leader election, quorum replication, failover, and restart catch-up (M5) |
| `tests/test_distributed_txn.py` | 2PC multi-shard commit/abort, crash recovery, and participant restart (M5) |
| `tests/test_vector_search.py` | Local exact top-k `VectorStore` persistence, validation, and reference baseline (M5) |
| `tests/test_distributed_vector.py` | Distributed exact top-k merging, deduplication, and strict/partial shard failure (M5) |
| `tests/test_integration.py` | End-to-end M1–M6 integration: protocols, exports, MVCC everywhere, WAL + B+Tree rebuild, Raft-replicated shards + SQL/indexes, 2PC updates/deletes, and multi-table distributed vector search (M6 #20) |
| `tests/test_retail_workflows.py` | `RetailStore` CRUD, transactional multi-item orders, rollbacks, multi-table JOINs on row/column layouts, persistence, and CLI demo (M6 #21) |
| `tests/test_benchmark_suite.py` | Unified `benchmarks/run_suite.py` registry, unknown-suite validation, `--quick` execution, manifest, and CSV correctness checks (M6 #22) |
| `tests/test_ann_search.py` | Bonus M7 `HashTextEmbedder`, `IVFIndex` Recall@k vs exact, hybrid SQL `WHERE` filtering, upserts/deletes, and persistence (M7 #25) |

---

## 9. How to Trace a Query End-to-End (Good for Demos!)

1. **User calls** `db.table("Products").find(product_id=1, columns=["name"])`.
2. **`Table.find`** checks that `"product_id"` and `"name"` exist in `TableSchema` (else raises `ColumnNotFoundError`).
3. **`Table`** asks `db.index_manager.has_index("Products", "product_id")`.
4. **If indexed:** calls `index_manager.search(...)` → B+ Tree or LSM returns matching `(page_id, slot_id)` locators → `StorageTable.get_record(locator)` fetches each row through `BufferPool` → re-checks filters → projects `["name"]`.
5. **If not indexed:** calls `StorageTable.iter_records(columns=["name", "product_id"])` (in `ColumnLayout`, only those two column files are read!) → filters rows → projects `["name"]`.
6. **Returns** `QueryResult(columns=("name",), rows=[...], table="Products", plan="...")`.

---

## 10. Layer 6 (M4): Transactions

A *transaction* groups several changes so they all happen or none do. Read [TRANSACTIONS.md](TRANSACTIONS.md) for the full story.

- `with db.begin() as tx:` starts a transaction; leaving the block commits, an exception rolls back.
- Each transaction remembers what it did (its **write set**). Rollback just undoes those steps in reverse order.
- We never overwrite a row. An update closes the old *version* (sets `xmax`) and adds a new one (`xmin`). Other transactions look at the ids to decide which version they may see. That is MVCC.
- Tests: `tests/test_txn_lifecycle.py`.
- **Isolation levels (#10):** READ COMMITTED re-reads the latest committed data for each statement; REPEATABLE READ keeps one snapshot for the whole transaction. Two transactions changing the same row cannot both win: the second gets `WriteConflictError`. `db.vacuum()` cleans old versions nobody can see. Tests: `tests/test_mvcc.py`.
- **WAL & Crash Recovery (#11):** every write is logged to `wal.log` before its data page can hit disk. On startup after a crash, `recovery.py` runs Analysis (find unfinished transactions), Redo (replay committed/logged changes), and Undo (roll back unfinished transactions with CLRs), then rebuilds indexes. Tests: `tests/test_wal_recovery.py`.
- **Lock Manager & Deadlocks (#12):** `lock_manager.py` coordinates concurrent writers with Shared (`S`) and Exclusive (`X`) locks. If two threads wait on each other in a cycle, the wait-for graph detects the deadlock and aborts the youngest transaction so the other finishes. Tests: `tests/test_locks_deadlocks.py`.
- **Isolation & Query Integration (#13):** `tx.execute('SELECT ...')` and `JOIN` queries respect your transaction's snapshot, and `SERIALIZABLE` adds table-level `S`/`X` locks to prevent write skew. Run `workloads/retail_order_txn.py` for a live crash-recovery demo. Tests: `tests/test_isolation_integration.py`.

---

## 11. Layer 7 (M5): Distributed Database & Vector Search

Milestone 5 puts multiple `SmartRetailDB` instances together into a distributed database and adds exact vector similarity search — still using **only Python's standard library**. See [DISTRIBUTED.md](DISTRIBUTED.md) for full details.

1. **Nodes & RPC (`src/smartdb/distributed/{protocol,transport,node}.py`, Issue #14):**
   - Each `DatabaseNode` wraps one local `SmartRetailDB` directory and handles JSON `RPCMessage` requests (`ping`, `status`, `create_table`, `insert`, `scan`, `update`, `delete`).
   - `InMemoryTransport` is used in fast unit tests and lets us simulate crashed nodes and network partitions. `HttpNodeServer` + `HttpTransport` run real localhost HTTP servers (`POST /rpc`).
   - `HttpTransport` uses `ProxyHandler({})` so local `127.0.0.1` traffic never gets accidentally routed through an `HTTP_PROXY` environment variable.
2. **Data Sharding (`src/smartdb/distributed/sharding.py`, Issue #15):**
   - `ShardRouter` hashes `f"{table}:{key}"` with **SHA-256** (not Python's random `hash()`) and takes `% len(node_ids)` so every node gets the same routing decision on every machine.
   - `Orders` and `OrderItems` both shard by `order_id` so related rows live on the same node.
3. **Replication & Raft Consensus (`src/smartdb/distributed/raft.py`, Issue #16):**
   - Replicas keep a persistent log in `raft_state.json` (plus `current_term`, `voted_for`, and `last_applied` so restarts never apply the same command twice).
   - A leader is elected by majority vote (`N // 2 + 1`). Only the leader accepts writes (`NotLeaderError` on followers), replicates entries to peers, commits once a majority has the entry, and applies them in order to `SmartRetailDB`.
   - If a minority of nodes go down, the cluster keeps committing; if a majority go down, writes fail cleanly instead of splitting history.
4. **Distributed Transactions — 2PC (`src/smartdb/distributed/txn_2pc.py`, Issue #18):**
   - When one update spans multiple shards, `TwoPhaseCommitCoordinator` runs **Two-Phase Commit**:
     - Phase 1 (`2pc_prepare`): every shard validates ops, checks locks for conflicts, saves `PREPARED` to `2pc_participant.json`, and votes commit or abort.
     - Phase 2: if everyone voted commit, the coordinator logs `COMMITTING` and sends `2pc_commit` (each shard applies inside a local `with db.begin() as tx:`); otherwise it logs `ABORTING` and sends `2pc_abort`.
   - `recover()` replays `2pc_coordinator.json` after crashes: presumed abort before the decision, redo commit after `COMMITTING`.
5. **Exact Top-k Vector Search (`src/smartdb/vector.py`, Issue #17):**
   - `VectorStore` stores fixed-length float vectors directly in a `SmartRetailDB` table (no separate database).
   - Rejects wrong dimensions, `bool`, `NaN`, and `Inf`. Zero vectors return `0.0` cosine similarity. Ties break deterministically by `record_id` ascending.
   - Tested against a pure-Python `full_scan_reference()` baseline for both `cosine` and `euclidean`.
6. **Distributed Vector Search (`src/smartdb/distributed/vector_cluster.py`, Issue #19):**
   - `DistributedVectorStore` shards vectors across nodes by `record_id`, asks every shard for its local top-`k`, and calls `merge_top_k()` to deduplicate IDs and pick the exact global top-`k`.
   - If a shard is down, `allow_partial=False` raises `NodeUnavailableError`, while `allow_partial=True` returns partial results with `is_partial=True` and `failed_shards`.

### Quick Demo Commands (M5)
```bash
PYTHONPATH=src python3 workloads/retail_distributed_demo.py
PYTHONPATH=src python3 -m unittest tests/test_distributed_arch.py tests/test_sharding.py tests/test_raft.py tests/test_distributed_txn.py tests/test_vector_search.py tests/test_distributed_vector.py -v
PYTHONPATH=src:. python3 benchmarks/benchmark_distributed.py
PYTHONPATH=src:. python3 benchmarks/benchmark_vector.py
PYTHONPATH=src:. python3 benchmarks/benchmark_distributed_vector.py
```

---

## 12. How Everything Fits Together (M6 Issue #20)

Milestone 6 Issue #20 connects all seven layers into one consistent database:

- **One visibility rule (MVCC) everywhere:** Once transactions are used (`len(db.txn.versions) > 0`), reads through SQL (`execute`/`execute_result`), the optimizer (`execute_optimized`/`collect_table_stats`), the ORM (`db.table(...)`), `VectorStore`, and `DatabaseNode` all hide uncommitted writes and old deleted versions.
- **Clean crash recovery for indexes:** `BPlusTree` now has `reset()`, so ARIES recovery clears old in-memory entries before rebuilding the tree (no duplicates or rolled-back keys). Nullable indexed columns skip `None` values cleanly.
- **Replicated shards (Sharding + Raft):** Think of **sharding** as splitting data across different boxes, and **Raft** as keeping backup copies of each box. Passing `raft_groups={"s0": group0, "s1": group1}` to `ShardedCluster` sends writes through each shard's Raft leader and reads from the current leader — so if a shard's leader crashes, a new leader takes over and that shard stays online. Plain single-node shards still work the same way.
- **SQL, indexes, and vector stores across the system:**
  - `db.vector_store("Emb", dim)` opens a local `VectorStore` directly from `SmartRetailDB`.
  - `DatabaseNode` and `ShardedCluster` support `create_index` and `execute` SQL queries in addition to CRUD.
  - Multiple `DistributedVectorStore` tables can share one cluster safely (each RPC passes its `table` and `dim`).
- **One set of contracts:** `src/smartdb/interfaces.py` defines runtime-checkable protocols for all major layers, and `import smartdb` re-exports key M4 and M5 classes alongside M1–M3.
- **End-to-end check:** Run `PYTHONPATH=src python3 -m unittest tests/test_integration.py -v` to watch every layer work together.

### End-to-End Smart Retail Workflows (M6 Issue #21)

`src/smartdb/retail.py` wraps the 5 retail tables (`Products`, `Customers`, `Orders`, `OrderItems`, `Inventory`) in a simple `RetailStore` class:
- `create_product` / `update_product` keep `Products.stock` and `Inventory.quantity_on_hand` in sync inside a transaction.
- `place_order` handles multi-item orders atomically — if the second item runs out of stock or an error happens mid-order, the whole transaction rolls back with no partial changes.
- `customer_orders`, `order_details`, and `product_inventory` run real multi-table SQL `INNER JOIN` queries.

Run the CLI walkthrough with:
```bash
PYTHONPATH=src python3 workloads/retail_workflow_demo.py
```

### Reproducible Benchmark Suite (M6 Issue #22)

Instead of running 10 benchmark scripts one by one, use `benchmarks/run_suite.py`:
```bash
PYTHONPATH=src python3 benchmarks/run_suite.py --list
PYTHONPATH=src python3 benchmarks/run_suite.py --quick --output-dir /tmp/smartdb_bench_smoke
```
It saves raw CSVs, charts, and a `m6_suite_manifest.json` recording your machine specs, git commit, seed, repeats, and exact commands. See [BENCHMARKS.md](BENCHMARKS.md) for how to run them, [EVALUATION.md](EVALUATION.md) for measured results and fault-tolerance analysis (M6 #23), and [FINAL_REPORT.md](FINAL_REPORT.md) for the complete technical report (M6 #24).

### One-Command Final Demo (M6 Issue #24)

```bash
PYTHONPATH=src python3 workloads/final_demo.py
```

### Bonus M7: Text Embeddings, IVF ANN & Hybrid Search (Issue #25)

`src/smartdb/ann.py` adds a zero-dependency `HashTextEmbedder` and a persistent `IVFIndex` (`db.ann_index(...)`) layered directly on top of `VectorStore`, plus optional SQL-like `where` filtering on both exact and approximate search. Run `PYTHONPATH=src python3 benchmarks/benchmark_ann.py` to compare Recall@k and latency against the exact baseline.

