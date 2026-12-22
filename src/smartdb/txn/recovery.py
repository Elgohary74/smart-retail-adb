"""ARIES-style crash recovery (Analysis, Redo, Undo) and fuzzy checkpoints.

Simplifications from full ARIES (documented in docs/TRANSACTIONS.md):
* Record-level (physiological) redo/undo rather than byte-level pageLSN diffs.
  Redo is idempotent, so replaying an already-flushed change is a safe no-op.
* Checkpoint flushes all dirty pages and persists MVCC metadata atomically to
  ``txn_meta.json`` alongside a ``CHECKPOINT`` WAL record.
"""
from __future__ import annotations

import json
import os
import time
from typing import TYPE_CHECKING, Any

from . import wal as walmod

if TYPE_CHECKING:  # pragma: no cover
    from .manager import TransactionManager


def _save_meta(mgr: "TransactionManager", checkpoint_lsn: int) -> None:
    payload = {
        "next_xid": mgr.next_xid,
        "commit_seq": mgr.commit_seq,
        "checkpoint_lsn": checkpoint_lsn,
        "versions": [
            [table, [loc[0], loc[1]], xmin, xmax]
            for (table, loc), (xmin, xmax) in mgr.versions.items()
        ],
    }
    tmp = mgr.meta_path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
        f.flush()
        if mgr.wal.sync:
            os.fsync(f.fileno())
    tmp.replace(mgr.meta_path)


def _load_meta(mgr: "TransactionManager") -> int:
    if not mgr.meta_path.exists():
        return 0
    data = json.loads(mgr.meta_path.read_text(encoding="utf-8"))
    mgr.next_xid = max(mgr.next_xid, int(data.get("next_xid", 1)))
    mgr.commit_seq = max(mgr.commit_seq, int(data.get("commit_seq", 0)))
    entries = [
        ((table, (int(loc[0]), int(loc[1]))), [int(xmin), int(xmax)])
        for table, loc, xmin, xmax in data.get("versions", [])
    ]
    mgr.versions.replace_all(entries)
    return int(data.get("checkpoint_lsn", 0))


def checkpoint(mgr: "TransactionManager") -> int:
    """Write a CHECKPOINT WAL record, flush WAL + dirty pages, and persist metadata."""
    with mgr.db._latch:
        active_txns = {
            str(xid): txn.last_lsn
            for xid, txn in mgr.active.items()
            if txn.began
        }
        lsn = mgr.wal.append(
            {
                "type": walmod.CHECKPOINT,
                "active_txns": active_txns,
                "next_xid": mgr.next_xid,
            }
        )
        mgr.crash("mid_checkpoint")
        mgr.wal.flush()
        mgr.db.pool.flush()
        _save_meta(mgr, checkpoint_lsn=lsn)
        return lsn


def _apply_redo(mgr: "TransactionManager", rec: dict[str, Any]) -> bool:
    rtype = rec["type"]
    if rtype == walmod.INSERT:
        table_name = rec["table"]
        if table_name not in mgr.db.tables:
            return False
        loc = (int(rec["loc"][0]), int(rec["loc"][1]))
        mgr.db.tables[table_name].redo_insert(loc, rec["rec"])
        mgr.versions.add_insert(table_name, loc, int(rec["xid"]))
        return True
    if rtype == walmod.DELETE:
        table_name = rec["table"]
        if table_name not in mgr.db.tables:
            return False
        loc = (int(rec["loc"][0]), int(rec["loc"][1]))
        mgr.versions.set_xmax(table_name, loc, int(rec["xid"]))
        return True
    if rtype == walmod.CLR:
        table_name = rec["table"]
        if table_name not in mgr.db.tables:
            return False
        loc = (int(rec["loc"][0]), int(rec["loc"][1]))
        if rec["action"] == "undo_insert":
            mgr.versions.remove(table_name, loc)
            mgr.db.tables[table_name].redo_delete(loc)
        elif rec["action"] == "undo_delete":
            mgr.versions.clear_xmax(table_name, loc)
        return True
    return False


def recover(mgr: "TransactionManager") -> dict[str, Any]:
    """Run ARIES Analysis -> Redo -> Undo on startup. Idempotent across repeated runs."""
    t0 = time.perf_counter()
    _load_meta(mgr)
    records = mgr.wal.read_all()
    if not records:
        report = {
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            "records_scanned": 0,
            "redone": 0,
            "undone": 0,
            "losers": 0,
        }
        mgr.last_recovery = report
        return report

    by_lsn: dict[int, dict[str, Any]] = {int(r["lsn"]): r for r in records}

    # Find the last CHECKPOINT record in the WAL (if any).
    ckpt_idx = -1
    for i, rec in enumerate(records):
        if rec["type"] == walmod.CHECKPOINT:
            ckpt_idx = i

    # -- Phase 1: Analysis ---------------------------------------------------
    active: dict[int, int] = {}
    if ckpt_idx >= 0:
        ckpt = records[ckpt_idx]
        for xid_str, last_lsn in ckpt.get("active_txns", {}).items():
            active[int(xid_str)] = int(last_lsn)
        mgr.next_xid = max(mgr.next_xid, int(ckpt.get("next_xid", 1)))

    start_idx = ckpt_idx + 1
    scanned = records[start_idx:]
    for rec in scanned:
        xid = rec.get("xid")
        lsn = int(rec["lsn"])
        rtype = rec["type"]
        if xid is not None:
            xid = int(xid)
            mgr.next_xid = max(mgr.next_xid, xid + 1)
            if rtype in (walmod.BEGIN, walmod.INSERT, walmod.DELETE, walmod.ABORT, walmod.CLR):
                active[xid] = lsn
            elif rtype == walmod.COMMIT:
                active.pop(xid, None)
                mgr.commit_seq += 1
            elif rtype == walmod.END:
                active.pop(xid, None)

    losers_count = len(active)

    # -- Phase 2: Redo (repeating history) -----------------------------------
    redone = 0
    for rec in scanned:
        if _apply_redo(mgr, rec):
            redone += 1

    # -- Phase 3: Undo (rolling back loser transactions in reverse LSN order)
    undone = 0
    # Track each loser's latest written LSN for CLR prev-chaining.
    last_written: dict[int, int] = dict(active)
    while active:
        xid, lsn = max(active.items(), key=lambda item: item[1])
        rec = by_lsn.get(lsn)
        if rec is None or lsn <= 0:
            active.pop(xid, None)
            continue
        rtype = rec["type"]
        prev = int(rec.get("prev", 0))
        if rtype == walmod.CLR:
            undo_next = int(rec.get("undo_next", 0))
            if undo_next <= 0:
                end_lsn = mgr.wal.append({"type": walmod.END, "xid": xid, "prev": last_written[xid]})
                last_written[xid] = end_lsn
                active.pop(xid, None)
            else:
                active[xid] = undo_next
        elif rtype == walmod.INSERT:
            mgr.crash("during_recovery_undo")
            table_name = rec["table"]
            loc = (int(rec["loc"][0]), int(rec["loc"][1]))
            if table_name in mgr.db.tables:
                mgr.versions.remove(table_name, loc)
                mgr.db.tables[table_name].redo_delete(loc)
            clr_lsn = mgr.wal.append(
                {
                    "type": walmod.CLR,
                    "xid": xid,
                    "prev": last_written[xid],
                    "action": "undo_insert",
                    "table": table_name,
                    "loc": [loc[0], loc[1]],
                    "undo_next": prev,
                }
            )
            last_written[xid] = clr_lsn
            undone += 1
            active[xid] = prev
        elif rtype == walmod.DELETE:
            mgr.crash("during_recovery_undo")
            table_name = rec["table"]
            loc = (int(rec["loc"][0]), int(rec["loc"][1]))
            mgr.versions.clear_xmax(table_name, loc)
            clr_lsn = mgr.wal.append(
                {
                    "type": walmod.CLR,
                    "xid": xid,
                    "prev": last_written[xid],
                    "action": "undo_delete",
                    "table": table_name,
                    "loc": [loc[0], loc[1]],
                    "undo_next": prev,
                }
            )
            last_written[xid] = clr_lsn
            undone += 1
            active[xid] = prev
        elif rtype == walmod.BEGIN:
            end_lsn = mgr.wal.append({"type": walmod.END, "xid": xid, "prev": last_written[xid]})
            last_written[xid] = end_lsn
            active.pop(xid, None)
        else:
            active[xid] = prev

    mgr.wal.flush()
    mgr.db.pool.flush()
    # Rebuild secondary indexes so they match the recovered table state.
    for (table_name, field), (_, index) in mgr.db.index_manager.indexes.items():
        if table_name in mgr.db.tables:
            mgr.db._rebuild_index(table_name, field, index)
    _save_meta(mgr, checkpoint_lsn=mgr.wal.flushed_lsn)

    report = {
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        "records_scanned": len(scanned),
        "redone": redone,
        "undone": undone,
        "losers": losers_count,
    }
    mgr.last_recovery = report
    return report
