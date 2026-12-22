# M1 / M2 / M3 Checklist

## M1 — Storage Engine Foundation
- [x] Custom persistent page file
- [x] Shared DB-wide buffer pool with configurable FIFO/LRU and page pinning
- [x] Row layout (slotted JSON pages + tombstones) and Column layout (per-column streams + projection)
- [x] Optional typed schemas (`INT`, `FLOAT`, `STR`, `BOOL`) and `insert`/`update`/`delete`/`scan`
- [x] Counters for cache hits/misses and disk activity
- [x] Reproducible multi-suite M1 benchmark script (warm-up + 5 repeats, mean/median/p95/stdev); results committed in `benchmarks/results/m1_storage.csv`
- [x] Automated storage, layout, and persistence tests

## M2 — Advanced Indexing System
- [x] Common page backend interface and local object-per-page backend
- [x] Optional encryption/decryption hooks (not encryption by default)
- [x] B+ Tree point/range lookup
- [x] LSM memtable, sorted disk runs, point/range lookup, compaction
- [x] Workload heuristic for selecting B+ Tree vs LSM
- [x] Simple indexed equality query path
- [x] B+ Tree/LSM unit tests and an index benchmark script\n- [x] M2 evidence: build cost + index size, point/range lookup, read-heavy/write-heavy mixes, indexed vs full scan (`benchmarks/results/m2_indexes.csv`)

## M3 — Query Processing Engine
- [x] `@runtime_checkable` component interfaces (`SchemaProtocol`, `TableStorageProtocol`, `IndexProtocol`, `IndexAccessProtocol`, `QueryEngineProtocol`)
- [x] Lightweight ORM API (`Table`, `Record`, `QueryResult`) reading/writing through the custom engine
- [x] Secure recursive-descent SQL-like `SELECT` parser with projection, comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, and `?`/`:name` parameters (injection rejected)
- [x] Vectorized batch `SELECT` filtering/projection (`RecordBatch`) and vectorized hash join (`vectorized_hash_join`)
- [x] Multiple `INNER JOIN` algorithms (`nested_loop`, `hash`, `vectorized_hash`, `index_nested_loop`) with duplicate-key, empty-input, and `NULL` handling
- [x] Basic cost-based optimizer (`TableStats`, selectivity estimation, plan selection, `execute_optimized`)
- [x] `EXPLAIN` query plan visualization (ASCII tree, reproducible JSON/text export, CLI support, DML/DDL rejection)
- [x] Deterministic 4-table, 5-query TPC-H subset with pure-Python reference verification
- [x] Reproducible M3 benchmarks (1 warm-up + 5 repeats, `mean_ms`/`median_ms`/`p95_ms`/`stdev_ms`), environment metadata (`m3_environment.json`), and labeled SVG charts (`benchmarks/results/charts/`)
- [x] Automated M3 unit & equivalence tests (67/67 passing overall)

## Declared scope\n- No `GROUP BY`/aggregates/`ORDER BY`; TPC-H subset = scan/filter/join cores of Q1, Q3, Q6, Q12, Q19 (see README).\n\n## Before formal submission
- [x] Record OS, Python version, machine specs, seed, commands, and repeated-run mean/median/p95/stdev for M3 (`benchmarks/results/m3_environment.json`)
- [x] Include actual output tables and labeled SVG charts (`benchmarks/results/charts/*.svg`); never invent benchmark measurements
- [ ] Re-run tests/benchmarks on the final target machine if different from the recorded environment
