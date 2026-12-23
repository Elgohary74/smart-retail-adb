# Performance, Scalability, and Fault-Tolerance Evaluation

All measurements in this report come from a single unified, reproducible run of `benchmarks/run_suite.py --seed 42 --repeats 5` (commit `aa0efdb`), with **1 warm-up pass + 5 measured repeats** and correctness assertions passing on every suite. Raw data lives in `benchmarks/results/` and `benchmarks/results/m6_suite_manifest.json`.

---

## 1. Experimental Setup & Reproducibility

| Parameter | Value |
| --- | --- |
| **OS** | `Linux-7.0.0-48-generic-x86_64-with-glibc2.43` |
| **CPU** | `AMD Ryzen 5 6600H with Radeon Graphics` (12 logical cores) |
| **RAM** | `6.45 GB` |
| **Python** | `3.14.4` (zero third-party runtime dependencies) |
| **Git Commit** | `aa0efdb` (`milestone-6`) |
| **Recorded (UTC)** | `2026-12-22T23:56:15+00:00` |
| **Protocol** | `--seed 42`, 1 warm-up + 5 measured repeats |

Reproduce all tables and charts:

```bash
PYTHONPATH=src python3 benchmarks/run_suite.py --seed 42 --repeats 5 --output-dir benchmarks/results
PYTHONPATH=src python3 benchmarks/generate_m3_charts.py
PYTHONPATH=src python3 benchmarks/generate_m6_charts.py
```

---

## 2. Storage & Indexing (Indexed vs. Full-Scan Baselines)

**Justified baselines:** `FIFO` vs `LRU` (standard page eviction baseline), `RowLayout` vs `ColumnLayout` (analytical projection vs OLTP point lookup), and `full_scan` vs `BPLUS`/`LSM` (verifying secondary index speedups and write overhead).

### 2.1 Storage Engine (`m1_storage.csv`)

Chart: [`m1_storage_latency.svg`](../benchmarks/results/charts/m1_storage_latency.svg)

| Suite | Variant | Ops | Median (ms) | p95 (ms) | Stdev (ms) | Throughput (ops/s) | Hit Rate / Notes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `buffer_policy` | `FIFO` | 10,000 | 45.32 | 62.43 | 9.75 | 201,736.2 | `71.2%` (`2,877` disk reads) |
| `buffer_policy` | `LRU` | 10,000 | 25.02 | 28.22 | 1.51 | 389,964.4 | `81.6%` (`1,843` disk reads) |
| `projection_scan` | `row` | 2,000 | 4.65 | 7.82 | 1.85 | 384,931.6 | `59` disk reads |
| `projection_scan` | `column` | 2,000 | 2.16 | 3.12 | 0.45 | 860,930.5 | `39` disk reads |
| `point_lookup` | `row` | 200 | 6.94 | 8.46 | 0.76 | 27,682.7 | `144` disk reads |
| `point_lookup` | `column` | 200 | 35.16 | 36.82 | 0.92 | 5,672.0 | `301` disk reads |
| `backend_insert` | `page_plain` | 500 | 23.08 | 24.61 | 1.24 | 21,897.0 | `15` disk writes |
| `backend_insert` | `objects_plain` | 500 | 26.67 | 27.75 | 1.58 | 19,087.6 | `15` disk writes |
| `backend_insert` | `page_xor_hook` | 500 | 25.38 | 26.93 | 0.91 | 19,628.4 | `15` disk writes |

- **Takeaways:** On the hot/cold trace, `LRU` cuts misses by `36%` and is **`1.81×` faster** than `FIFO` (median). `ColumnLayout` is **`2.15×` faster** on 2-of-5 column projection scans (`39` vs `59` disk reads), but **`5.07×` slower** on random full-row point lookups because it must fetch one page per column stream.

### 2.2 Indexing: `BPLUS` vs `LSM` vs `full_scan` (`m2_indexes.csv`)

Chart: [`m2_indexes_latency.svg`](../benchmarks/results/charts/m2_indexes_latency.svg)

| Scenario | Variant | Records / Ops | Median (ms) | p95 (ms) | Stdev (ms) | Throughput (ops/s) | Index Size (B) | Correct |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `build` | `BPLUS` | 10,000 / 10,000 | 35.59 | 37.78 | 3.71 | 280,986.5 | 1,667,112 | `True` |
| `build` | `LSM` | 10,000 / 10,000 | 1,583.10 | 1,632.60 | 29.25 | 6,316.7 | 557,780 | `True` |
| `point` | `BPLUS` | 10,000 / 5,000 | 5.39 | 7.51 | 1.05 | 928,367.2 | — | `True` |
| `point` | `LSM` | 10,000 / 5,000 | 7.74 | 8.52 | 0.74 | 645,944.8 | — | `True` |
| `range` | `BPLUS` | 10,000 / 200 | 9.27 | 15.45 | 3.46 | 21,569.2 | — | `True` |
| `range` | `LSM` | 10,000 / 200 | 99.47 | 104.22 | 2.75 | 2,010.6 | — | `True` |
| `read_heavy` | `BPLUS` | 10,000 / 5,000 | 4.53 | 6.64 | 0.95 | 1,104,240.3 | — | `True` |
| `read_heavy` | `LSM` | 10,000 / 5,000 | 39.80 | 40.09 | 1.48 | 125,634.1 | — | `True` |
| `write_heavy` | `BPLUS` | 10,000 / 5,000 | 7.73 | 8.38 | 1.29 | 646,755.2 | — | `True` |
| `write_heavy` | `LSM` | 10,000 / 5,000 | 182.68 | 194.38 | 7.51 | 27,369.9 | — | `True` |
| `engine_read` | `full_scan` | 2,000 / 200 | 293.13 | 300.36 | 4.39 | 682.3 | — | `True` |
| `engine_read` | `BPLUS` | 2,000 / 200 | 14.44 | 15.13 | 0.41 | 13,854.7 | — | `True` |
| `engine_read` | `LSM` | 2,000 / 200 | 15.58 | 16.15 | 0.59 | 12,833.1 | — | `True` |
| `engine_write` | `full_scan` | 2,000 / 2,000 | 117.83 | 123.01 | 3.24 | 16,974.0 | — | `True` |
| `engine_write` | `BPLUS` | 2,000 / 2,000 | 127.64 | 130.62 | 1.55 | 15,669.0 | — | `True` |
| `engine_write` | `LSM` | 2,000 / 2,000 | 148.58 | 152.06 | 2.19 | 13,460.6 | — | `True` |

- **Takeaways:** End-to-end indexed lookups are **`20.3×` faster** (`BPLUS`) and **`18.8×` faster** (`LSM`) than `full_scan`, at a modest insert overhead (`+8.3%` for `BPLUS`, `+26.1%` for `LSM`). `LSM` uses **`3.0×` less index space** (`558 KB` vs `1.67 MB`) and persists runs on disk, while the in-memory `BPLUS` wins on raw CPU speed — especially on range scans (`10.7×` faster) because `LSM` merges JSONL runs on disk without bloom filters or sparse fence pointers.

---

## 3. Query Execution, Join Algorithms & TPC-H Subset

### 3.1 Vectorized vs. Row-by-Row Scans (`m3_vectorized.csv`, 5,000 rows)

Chart: [`m3_vectorized_latency.svg`](../benchmarks/results/charts/m3_vectorized_latency.svg)

| Layout | Query | Row Median (ms) | Vectorized `batch=64` (ms) | `batch=256` (ms) | `batch=1024` (ms) | Best Speedup |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `row` | `selective_filter` | 9.61 | 8.61 | 8.16 | **7.42** | `1.29×` |
| `row` | `compound_boolean` | 12.16 | 10.32 | **9.43** | 9.68 | `1.29×` |
| `column` | `selective_filter` | 8.45 | 5.74 | **5.50** | 5.52 | `1.54×` |
| `column` | `compound_boolean` | 11.05 | 8.47 | 7.90 | **7.55** | `1.46×` |

Vectorized batch processing gives the largest gains on `ColumnLayout` (`1.46×–1.54×`, reaching `909,752.55 rows/s`), because columnar pages feed `RecordBatch` column lists directly with less dict overhead.

### 3.2 `INNER JOIN` Algorithms (`m3_joins.csv`)

Chart: [`m3_joins_latency.svg`](../benchmarks/results/charts/m3_joins_latency.svg)

| Distribution (L×R) | Output Rows | `nested_loop` (ms) | `hash` (ms) | `vectorized_hash` (ms) | `index_nested_loop` (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `unique` (200×200) | 200 | 4.62 | **0.59** | 0.69 | 6.04 |
| `unique` (800×800) | 800 | 73.32 | **2.35** | 3.50 | 24.73 |
| `skewed` (400×400) | 16,000 | 38.13 | 24.11 | **22.40** | 450.07 |
| `selective` (800×200) | 83 | 18.96 | 1.52 | **1.27** | 3.88 |

- On `unique` 800×800, `hash` is **`31.2×` faster** than `nested_loop` (`O(N+M)` vs `O(N×M)`).
- On `skewed` duplicates (16,000 output rows), `index_nested_loop` degrades sharply to `450.07 ms` (`20.1×` slower than `vectorized_hash`) due to repeated random page/row fetches for every duplicate key.

### 3.3 Adapted TPC-H Subset (`m3_tpch.csv`, 200 C / 600 O / 200 P / 1,800 L)

Chart: [`m3_tpch_latency.svg`](../benchmarks/results/charts/m3_tpch_latency.svg)

| Query | Optimizer Selected | Selected Median (ms) | Alternatives (Median ms) |
| --- | --- | ---: | --- |
| `TPCH_Q6_FILTER` | `vectorized_scan` | **3.71** | `table_scan`: 5.58 |
| `TPCH_Q1_FILTER` | `vectorized_scan` | 3.47 | `table_scan`: **3.16**, `index_range_scan`: 48.88 |
| `TPCH_Q19_FILTER` | `vectorized_scan` | **0.44** | `table_scan`: 0.63 |
| `TPCH_Q3_JOIN` | `hash` | **1.80** | `nested_loop`: 14.69, `index_nested_loop`: 16.39 |
| `TPCH_Q12_JOIN` | `hash` | **6.31** | `index_nested_loop`: 54.40, `nested_loop`: 122.27 |

The optimizer picks the fastest plan on 4 of 5 queries (and avoids the disastrous `48.88 ms` index range scan on `TPCH_Q1_FILTER`, which matches `1,688 / 1,800` rows).

---

## 4. Cost-Based Optimizer: Estimated vs. Measured (`m3_optimizer.csv`)

Chart: [`m3_optimizer_latency.svg`](../benchmarks/results/charts/m3_optimizer_latency.svg)

| Scenario | Selected Plan | Est. Rows | Actual Rows | Est. Cost | Selected Median (ms) | Worst Alternative (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `selective_eq` | `index_lookup` | 1.0 | 1 | 0.75 | **0.057** | `vectorized_scan`: 0.781 |
| `skewed_eq` | `vectorized_scan` | 500.0 | 600 | 17.05 | 0.978 | `index_lookup`: 20.817 |
| `narrow_range` | `index_range_scan` | 19.0 | 19 | 5.45 | **0.687** | `table_scan`: 0.780 |
| `wide_range` | `vectorized_scan` | 991.0 | 990 | 17.05 | 1.226 | `index_range_scan`: 35.587 |
| `join_small_left_indexed` | `index_nested_loop` | 20.0 | 20 | 16.00 | 0.559 (`hash`: **0.409**) | `nested_loop`: 1.745 |
| `join_skewed` | `hash` | 400.0 | 400 | 23.80 | **0.948** | `nested_loop`: 27.583 |

- **Accuracy & divergence:** Single-table cardinality estimates match actual rows closely (`1` vs `1`, `19` vs `19`, `991` vs `990`). The main divergence is string date ranges like `TPCH_Q1_FILTER`, where the optimizer falls back to a fixed `0.33` selectivity (`594` est. vs `1,688` actual) because linear interpolation only covers numeric bounds. On `join_small_left_indexed`, `index_nested_loop` (`16.00`) barely edged out `hash` (`16.24`) in the abstract cost model while `hash` ran slightly faster in memory (`0.409` vs `0.559 ms`).

---

## 5. Transactions, Concurrency & ARIES Recovery Overhead (`m4_txn.csv`)

Chart: [`m4_txn_recovery.svg`](../benchmarks/results/charts/m4_txn_recovery.svg)

| Suite | Variant | Ops | Median (ms) | p95 (ms) | Stdev (ms) | Throughput (ops/s) | Retries / WAL Records |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `concurrent_orders` | `1_threads` | 80 | 22.93 | 24.04 | 1.11 | 3,488.7 | `0` retries |
| `concurrent_orders` | `2_threads` | 80 | 26.26 | 28.44 | 1.48 | 3,045.9 | `1` retry |
| `concurrent_orders` | `4_threads` | 80 | 27.81 | 29.66 | 1.71 | 2,877.0 | `2` retries |
| `concurrent_orders` | `8_threads` | 80 | 31.65 | 39.38 | 4.01 | 2,527.4 | `19` retries |
| `wal_overhead` | `no_txn_baseline` | 100 | 4.60 | 6.15 | 0.71 | 21,730.6 | — |
| `wal_overhead` | `txn_wal_nosync` | 100 | 9.16 | 10.04 | 0.64 | 10,919.8 | — |
| `wal_overhead` | `txn_wal_fsync` | 25 | 1.36 | 1.55 | 0.10 | 18,394.5 | *(25-op run; note below)* |
| `crash_recovery` | `100_txns_no_ckpt` | 100 | 11.48 | 12.73 | 1.50 | 8,710.7 | `302` records scanned |
| `crash_recovery` | `500_txns_no_ckpt` | 500 | 61.51 | 74.91 | 6.34 | 8,129.1 | `1,502` records scanned |
| `crash_recovery` | `500_txns_with_ckpt` | 500 | **10.47** | 19.99 | 4.58 | 47,758.7 | `29` records scanned |

- **Takeaways:**
  - Multi-threaded throughput declines gently from `3,489` to `2,527 txn/s` at 8 threads because `SmartRetailDB._latch` serializes storage access and contention raises retries from `0` to `19`.
  - Checkpointing delivers a **`5.87×` faster ARIES recovery** on 500 transactions (`10.47 ms` vs `61.51 ms`), shrinking the WAL scan window by **`98.1%`** (`29` vs `1,502` records).
  - *Honest measurement note:* `benchmark_txn.py` caps `txn_wal_fsync` at `25` txns vs `100` for `txn_wal_nosync`, and on tmpfs/virtualized storage `os.fsync` is nearly free (`1.36 ms / 25 = 0.054 ms/op` vs `9.16 ms / 100 = 0.092 ms/op`). On physical rotational or uncached SSD storage, `fsync` per commit would dominate latency.

---

## 6. Distributed Scalability: Sharding, Raft & 2PC (`m5_distributed.csv`)

Chart: [`m5_distributed_latency.svg`](../benchmarks/results/charts/m5_distributed_latency.svg)

| Suite | Variant | Nodes | Ops | Median (ms) | p95 (ms) | Throughput (ops/s) | Correct |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `sharding_write` | `1_nodes` | 1 | 60 | 3.30 | 3.70 | 18,891.7 | `True` |
| `sharding_write` | `2_nodes` | 2 | 60 | 2.11 | 3.35 | 25,726.8 | `True` |
| `sharding_write` | `4_nodes` | 4 | 60 | **1.78** | 2.84 | **29,521.7** | `True` |
| `sharding_read` | `1_nodes` | 1 | 60 | 3.18 | 3.82 | 19,264.1 | `True` |
| `sharding_read` | `2_nodes` | 2 | 60 | 1.82 | 2.07 | 32,885.7 | `True` |
| `sharding_read` | `4_nodes` | 4 | 60 | **1.14** | 1.57 | **49,164.2** | `True` |
| `raft_replication` | `3_replicas` | 3 | 30 | 44.29 | 49.31 | 666.0 | `True` |
| `raft_replication` | `5_replicas` | 5 | 30 | 77.81 | 81.60 | 383.1 | `True` |
| `raft_failover` | `3_replicas` | 3 | 1 | 2.81 | 3.62 | 350.1 | `True` |
| `txn_2pc_vs_local` | `local_1_node` | 1 | 20 | 1.72 | 2.37 | 10,389.6 | `True` |
| `txn_2pc_vs_local` | `2pc_2_shards` | 2 | 20 | 31.83 | 34.27 | 635.8 | `True` |
| `txn_2pc_recovery` | `crash_after_commit` | 2 | 1 | 3.96 | 7.36 | 231.7 | `True` |

- **Takeaways:** Going from 1 to 4 shards improves read throughput **`2.55×`** (`19.3k → 49.2k ops/s`) and write throughput **`1.56×`** (`18.9k → 29.5k ops/s`) because smaller per-shard tables reduce scan/page work. Replication and distributed atomicity carry clear coordination costs: 5-node Raft takes **`1.76×` longer** than 3-node Raft (more RPCs + JSON state persistence), and 2PC is **`18.5×` slower** than a local transaction due to prepare/commit logging and RPC rounds. Failover (`2.81 ms`) and 2PC crash recovery (`3.96 ms`) complete quickly with `InMemoryTransport`.

---

## 7. Exact Vector Search & Distributed Vector Scaling

### 7.1 Single-Node Exact Top-k (`m5_vector.csv`, `dim=16`)

Chart: [`m5_vector_latency.svg`](../benchmarks/results/charts/m5_vector_latency.svg)

| Dataset Size (`N`) | Metric | `k=1` Median (ms) | `k=10` Median (ms) | `k=50` Median (ms) | vs `full_scan_reference` |
| ---: | --- | ---: | ---: | ---: | --- |
| 200 | `cosine` | 1.92 | 1.85 | 1.88 | `True` (all) |
| 200 | `euclidean` | 1.87 | 1.81 | 2.06 | `True` (all) |
| 1,000 | `cosine` | 10.26 | 10.39 | 10.58 | `True` (all) |
| 1,000 | `euclidean` | 10.24 | 10.58 | 10.39 | `True` (all) |
| 3,000 | `cosine` | 34.37 | 32.34 | 31.39 | `True` (all) |
| 3,000 | `euclidean` | 31.50 | 31.24 | 33.41 | `True` (all) |

Latency scales linearly with `N` (`~1.85 ms → ~10.4 ms → ~32 ms`, roughly `11 µs/vector` in pure Python) and is nearly flat in `k` because exact search always scans and scores every stored vector.

### 7.2 Distributed Exact Top-k (`m5_distributed_vector.csv`, `N=600`, `dim=16`, `k=10`)

Chart: [`m5_distributed_vector.svg`](../benchmarks/results/charts/m5_distributed_vector.svg)

| Nodes | Metric | Median (ms) | p95 (ms) | QPS | Correct vs Reference |
| ---: | --- | ---: | ---: | ---: | --- |
| 1 | `cosine` | 6.46 | 6.61 | 157.92 | `True` |
| 1 | `euclidean` | 6.22 | 6.40 | 160.78 | `True` |
| 2 | `cosine` | 6.19 | 7.09 | 159.13 | `True` |
| 2 | `euclidean` | 5.68 | 5.89 | 177.07 | `True` |
| 4 | `cosine` | **5.20** | 5.49 | **191.30** | `True` |
| 4 | `euclidean` | **5.21** | 6.30 | **188.30** | `True` |

Scaling from 1 to 4 shards improves throughput modestly (`157.9 → 191.3 QPS`, **`1.21×`**) because `DistributedVectorStore.search()` queries shards sequentially in Python rather than in parallel over real network sockets.

---

## 8. Fault-Tolerance Verification Matrix

Every fault-tolerance claim is backed by automated tests in the passing `140/140` `unittest` suite:

| Failure Mode | Verified Guarantee | Automated Test Evidence | Measured Time |
| --- | --- | --- | --- |
| Torn WAL tail / crash before flush | Truncates incomplete CRC32 tail cleanly | `tests/test_wal_recovery.py::test_wal_lsn_ordering_and_torn_tail_truncation` | — |
| STEAL dirty page + crash before commit | Loser txn undone; inventory restored | `tests/test_wal_recovery.py::test_crash_before_commit_undoes_order_and_restores_inventory` | `10.47 ms` (500 txns w/ ckpt) |
| Crash after commit before data flush | Winner txn redone from WAL | `tests/test_wal_recovery.py::test_crash_after_commit_before_data_flush_redoes_transaction` | — |
| Crash during recovery undo | Resumes idempotently via CLRs | `tests/test_wal_recovery.py::test_crash_during_recovery_undo_resumes_cleanly_via_clrs` | — |
| WAL recovery + `BPlusTree` / `LSMTree` | Clean rebuild, zero duplicates or loser keys | `tests/test_integration.py::test_wal_recovery_rebuilds_bplus_without_duplicates_or_loser_keys` | — |
| Raft minority / majority failure | Commits on majority; rejects without quorum | `tests/test_raft.py::test_minority_failure_commits_and_majority_failure_rejects` | — |
| Raft leader crash + follower restart | New leader elected; old leader catches up | `tests/test_raft.py::test_leader_failover_and_follower_restart_catchup` | `2.81 ms` (median) |
| Network partition | Partitioned RPCs raise `NodeUnavailableError` | `tests/test_distributed_arch.py::test_in_memory_transport_and_partitions` | — |
| 2PC abort / unreachable participant | No partial writes committed on any shard | `tests/test_distributed_txn.py::test_vote_abort_and_unreachable_prepare_leave_no_partial_writes` | — |
| 2PC coordinator crash after commit decision | `recover()` finishes commit idempotently | `tests/test_distributed_txn.py::test_coordinator_crash_before_decision_and_after_commit` | `3.96 ms` (median) |
| 2PC updates/deletes + sharded reads | Zero stale MVCC ghost rows returned | `tests/test_integration.py::test_2pc_update_and_delete_hide_old_mvcc_versions_on_sharded_reads` | — |
| Raft-replicated shard leader crash | Reads/writes/vectors continue on new leader | `tests/test_integration.py::test_replicated_shards_indexes_sql_failover_and_distributed_vectors` | — |
| Vector shard unavailable | Strict raises error; partial returns `is_partial=True` | `tests/test_distributed_vector.py::test_unavailable_shard_strict_vs_partial_results` | — |

---

## 9. Bottlenecks, Limitations & Design Trade-offs

1. **Global storage latch (`SmartRetailDB._latch`):** Simplifies thread safety for an educational DBMS, but caps multi-threaded scaling (`3,489 → 2,527 txn/s` at 8 threads with rising retries).
2. **In-memory `BPlusTree` vs. disk-persisted `LSMTree`:** `BPlusTree` is fast for point/range queries (`10.7×` faster ranges) but requires rebuilding from storage on open. `LSMTree` persists runs and uses `3.0×` less space, but lacks bloom filters and fence pointers so merges/ranges are much slower.
3. **Sequential distributed fan-out & `InMemoryTransport`:** Benchmarks use `InMemoryTransport` (isolating logic/persistence overhead without TCP latency); real network latency would amplify 2PC and Raft RTT costs. Sequential shard querying caps distributed vector search speedup at `1.21×` across 4 shards.
4. **MVCC read fallback:** When version metadata is active (`len(db.txn.versions) > 0`), single-table scans and joins fall back to row-by-row visibility filtering (reported honestly in `QueryResult.plan`).
5. **Exact linear vector scan:** Guarantees `100%` recall (`correctness_ok=True`) against `full_scan_reference`, but scales as `O(N × dim)` — an ANN index (e.g., HNSW/IVF) is tracked separately as optional bonus Issue #25.
6. **Optimizer string-range heuristic:** String date comparisons use a fixed `0.33` selectivity estimate, which can underestimate high-selectivity/low-selectivity date ranges such as `TPCH_Q1_FILTER`.
7. **SQL scope & static sharding:** SQL covers `SELECT`, two-table equality `INNER JOIN`, and `WHERE` (no `GROUP BY`, aggregates, `ORDER BY`, `LIMIT`, or SQL DML). `ShardedCluster` uses static SHA-256 modulo hashing (no live resharding).
