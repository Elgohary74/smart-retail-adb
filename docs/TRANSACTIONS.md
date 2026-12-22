# M4 — Transactions & Recovery

This document is built up issue by issue (#9–#13). Sections are marked with the issue that introduced them.

## 1. Transaction lifecycle (issue #9)

```python
with db.begin("REPEATABLE READ") as tx:          # BEGIN
    tx.insert("Orders", {...})
    rows = tx.find("Inventory", "sku = ?", [7])  # [(locator, record)]
    tx.update_where("Inventory", "sku = ?", [7], {"qty": rows[0][1]["qty"] - 1})
# leaving the block commits; an exception rolls everything back
```

| Call | Meaning |
| --- | --- |
| `db.begin(isolation)` | start a transaction, returns a `Transaction` |
| `tx.insert / update / delete` | change one row (by locator) |
| `tx.update_where / delete_where` | change all visible rows matching a `WHERE` string |
| `tx.find / get / scan` | read rows visible to this transaction |
| `tx.commit()` / `tx.rollback()` | end the transaction |

### State machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: begin()
    ACTIVE --> COMMITTED: commit()
    ACTIVE --> ABORTED: rollback() / exception / deadlock victim
    COMMITTED --> [*]
    ABORTED --> [*]
```

Any call on a finished transaction raises `TransactionStateError` (calling `rollback()` twice is allowed and does nothing).

### Atomicity

Each transaction keeps a **write set** of `("insert"|"delete", table, locator)`. Rollback undoes it newest-first:

* undo of an insert physically deletes the new row version (and its index entries);
* undo of a delete re-opens the old version (clears `xmax`).

An UPDATE is a delete of the old version plus an insert of a new version, so rollback of an update needs no special case. An error inside one statement (for example a type error) leaves the transaction open and usable; the caller decides whether to roll back.

### Durability

Until the write-ahead log is added (issue #10, section 3) a commit is only durable after the buffer pool is flushed (`db.close()`).

## 2. MVCC and visibility (issue #9 data model, completed in #10)

Every physical row is a *version* with `xmin` (creating transaction) and `xmax` (deleting transaction, 0 = none). Rows without metadata are *base rows* (`xmin = xmax = 0`) and are visible to everyone.

A snapshot is `(seq, xid)`: `seq` is the number of commits when it was taken. A transaction's effect (`x`) is visible to a snapshot when `x` is 0 or the owner itself, or `x` is not active and committed with sequence number `<= seq`. A version is visible when its `xmin` effect is visible and its `xmax` effect is **not**.

Because uncommitted transactions are never visible, **dirty reads are impossible at every level**.

### Isolation behaviour (issue #10)

| Anomaly | READ COMMITTED | REPEATABLE READ |
| --- | --- | --- |
| Dirty read | impossible | impossible |
| Non-repeatable read | **possible** (new snapshot per statement) | impossible (one snapshot per transaction) |
| Phantom read | **possible** | impossible (snapshot isolation is stronger than the ANSI definition) |
| Lost update | prevented: `update_where` re-reads the latest committed row | prevented: first updater wins, the later one gets `WriteConflictError` |

SERIALIZABLE is added in issue #12 with table locks; see section 5.

### Write-write conflicts

Updating or deleting a row whose `xmax` is already set by another transaction raises `WriteConflictError`. This covers both an *active* writer and a writer that *committed after our snapshot*. The caller should roll back and retry. (Issue #11 replaces the immediate failure for an active writer with a wait on a row lock.)

### Version cleanup

`db.vacuum()` removes a version only when its `xmax` committed at or before the oldest snapshot still in use (REPEATABLE READ / SERIALIZABLE transactions pin their snapshot; READ COMMITTED does not). Versions deleted by still-running transactions are never touched. Index entries of removed versions are removed with them. Commit-number bookkeeping at or below that horizon is pruned too.
## 3. Write-Ahead Logging and ARIES Recovery (issue #11)

`wal.py` stores length-prefixed, CRC32-checksummed JSON records in `<db>/wal.log`. Every record gets a monotonically increasing **LSN** (`1, 2, ...`) and links back to the transaction's previous record via `prev`.

* **Record types:** `BEGIN`, `INSERT`, `DELETE`, `COMMIT`, `ABORT`, `CLR`, `END`, `CHECKPOINT`.
* **Write-Ahead Rule (WAL):** `BufferPool.before_write` is wired to `wal.flush()`, so any dirty page eviction or flush forces the WAL buffer to disk (`flush` + `os.fsync`) *before* the data page is written.
* **Force-log-at-commit, Steal / No-Force:** `commit()` appends `COMMIT` and flushes the WAL; data pages may stay dirty in the buffer pool (No-Force) or be evicted before commit (Steal).
* **Checkpoints (`db.checkpoint()`):** logs `CHECKPOINT(active_txns, next_xid)`, flushes the WAL and all dirty buffer pool frames, and atomically writes `txn_meta.json`.
* **ARIES 3-Phase Recovery (`recovery.py`):** runs automatically when opening `SmartRetailDB`:
  1. **Analysis:** starts at the last `CHECKPOINT` (or LSN 1), rebuilds the active transaction table, and identifies **loser** transactions (active without `COMMIT` or `END`).
  2. **Redo (Repeating History):** replays `INSERT`, `DELETE`, and `CLR` records from after the last checkpoint using idempotent `redo_insert`/`redo_delete` on both `RowLayout` and `ColumnLayout`.
  3. **Undo:** rolls back losers in reverse LSN order, writing **CLRs** (`undo_next`) and `END` records so a crash *during* recovery resumes cleanly.
  4. **Index rebuild:** rebuilds secondary indexes from the recovered tables so tables and indexes stay consistent.
* **Simplifications from full ARIES:** record-level (physiological) redo/undo with idempotent apply instead of byte-level pageLSN diffs; checkpoints flush dirty pages rather than maintaining a separate Dirty Page Table across restarts.
* **Crash injection:** `db.txn.crash_points` supports `before_commit_record`, `after_commit_record_unflushed`, `after_commit_before_data_flush`, `mid_checkpoint`, and `during_recovery_undo`.
## 4. Lock Manager and Deadlock Detection (issue #12)

`lock_manager.py` implements Strict Two-Phase Locking (**Strict 2PL**) with **Shared (`S`)** and **Exclusive (`X`)** lock modes on table (`("table", name)`) and row (`("row", name, locator)`) resources:

| Held \ Requested | `S` | `X` |
| --- | --- | --- |
| `S` | Compatible | Conflict (wait) |
| `X` | Conflict (wait) | Conflict (wait) |

* **Re-entrancy & upgrades:** a transaction holding `X` may re-acquire `S`/`X` without waiting; holding `S` and requesting `X` upgrades immediately when sole holder or waits with upgrade priority.
* **Deadlock detection:** whenever a thread blocks, `LockManager` builds the **wait-for graph** (`waiter -> blockers`) and runs DFS cycle detection. If a cycle is found, the **youngest** transaction (largest `xid`) is chosen as the victim, receives `DeadlockError`, is automatically rolled back, and releases all locks so the remaining transactions finish.
* **Timeouts:** lock waits default to 5s and raise `LockTimeoutError` if exceeded.
## 5. Isolation Levels and Query Integration (issue #13)

| Anomaly | `READ COMMITTED` | `REPEATABLE READ` (Snapshot Isolation) | `SERIALIZABLE` (Snapshot + Strict 2PL Table Locks) |
| --- | --- | --- | --- |
| Dirty read | Prevented | Prevented | Prevented |
| Non-repeatable read | Allowed | Prevented | Prevented |
| Phantom read | Allowed | Prevented | Prevented |
| Lost update | Prevented (`update_where` re-reads) | Prevented (first-updater-wins) | Prevented (Strict 2PL) |
| Write skew | Allowed | Allowed | **Prevented** (table `S`/`X` locks + deadlock abort) |

* **Query integration:** `tx.execute(sql, params)` and `db.execute(sql, params, txn=tx)` run `SELECT`, indexed lookups (B+ Tree & LSM), and `INNER JOIN` queries under the transaction's MVCC snapshot. Auto-commit `db.execute()` uses a committed-only snapshot so uncommitted or MVCC-deleted versions never leak.
* **Worked retail demo:** `PYTHONPATH=src python workloads/retail_order_txn.py` runs an atomic order + inventory decrement, injects a crash before commit on a second order, and verifies ARIES recovery.
## 6. M4 Benchmark Results (1 warm-up + 5 repeats, seed=42)

Run `PYTHONPATH=src python benchmarks/benchmark_txn.py` (outputs in `benchmarks/results/m4_txn.csv` and `benchmarks/results/charts/m4_txn_recovery.svg`):

* **Concurrent retail orders (80 orders across 8 SKUs, `wal_sync=False`):** 1 thread = 1274 txn/s (0 retries), 2 threads = 1130 txn/s (2 retries), 4 threads = 1005 txn/s (12 retries), 8 threads = 858 txn/s (35 retries). The engine-level latch serializes storage calls (so throughput does not scale linearly with threads), while Strict 2PL + MVCC preserves the inventory invariant (`qty >= 0` and `qty == initial - sold`) on every run.
* **WAL overhead:** no-txn baseline = 6666 ops/s; transactional WAL without `fsync` = 3036 ops/s; transactional WAL with `fsync` = 1060 ops/s.
* **ARIES recovery duration:** 100 txns (no checkpoint) = 54.1 ms; 500 txns (no checkpoint) = 216.4 ms; 500 txns (with checkpoint) = 87.1 ms (~2.5× faster because Analysis/Redo start after the last checkpoint).