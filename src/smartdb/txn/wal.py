"""Write-ahead log: an append-only file of checksummed, length-prefixed JSON records.

Frame layout::

    +-----------+-----------+------------------+
    | length u32| crc32 u32 | JSON payload     |
    +-----------+-----------+------------------+

Records are first collected in an in-memory buffer (the *log tail*). ``flush``
writes the buffer and ``fsync``s it. Anything still in the buffer when the
process dies is lost - exactly like the OS page cache in a real crash. Reading
stops at the first incomplete or corrupt frame, so a torn tail is ignored.
"""
from __future__ import annotations

import json
import os
import struct
import zlib
from pathlib import Path
from typing import Any

_HEADER = struct.Struct(">II")

# Record types
BEGIN, INSERT, DELETE, COMMIT, ABORT, CLR, END, CHECKPOINT = (
    "BEGIN", "INSERT", "DELETE", "COMMIT", "ABORT", "CLR", "END", "CHECKPOINT",
)


class WriteAheadLog:
    def __init__(self, path: str | Path, sync: bool = True):
        self.path = Path(path)
        self.sync = sync  # fsync on flush (set False in benchmarks to measure its cost)
        self._buffer: list[bytes] = []
        self.next_lsn = 1
        self.flushed_lsn = 0
        self.flush_count = 0
        self._file = open(self.path, "ab")

    # -- writing ---------------------------------------------------------------
    def append(self, record: dict[str, Any]) -> int:
        """Assign the next LSN to ``record`` and buffer it. Returns the LSN."""
        lsn = self.next_lsn
        self.next_lsn += 1
        record = {"lsn": lsn, **record}
        payload = json.dumps(record, separators=(",", ":")).encode("utf-8")
        self._buffer.append(_HEADER.pack(len(payload), zlib.crc32(payload)) + payload)
        return lsn

    def flush(self) -> None:
        """Make every appended record durable (the write-ahead rule calls this)."""
        if not self._buffer:
            return
        self._file.write(b"".join(self._buffer))
        self._file.flush()
        if self.sync:
            os.fsync(self._file.fileno())
        self._buffer.clear()
        self.flushed_lsn = self.next_lsn - 1
        self.flush_count += 1

    def reset(self, next_lsn: int) -> None:
        """Truncate the log (after a checkpoint with no active transactions)."""
        self._buffer.clear()
        self._file.close()
        self._file = open(self.path, "wb")
        self._file.close()
        self._file = open(self.path, "ab")
        self.next_lsn = next_lsn
        self.flushed_lsn = next_lsn - 1

    # -- reading ---------------------------------------------------------------
    def read_all(self) -> list[dict[str, Any]]:
        """Return all durable records, stopping at a torn or corrupt tail."""
        records: list[dict[str, Any]] = []
        data = self.path.read_bytes() if self.path.exists() else b""
        pos = 0
        while pos + _HEADER.size <= len(data):
            length, crc = _HEADER.unpack_from(data, pos)
            start = pos + _HEADER.size
            payload = data[start:start + length]
            if len(payload) < length or zlib.crc32(payload) != crc:
                break
            records.append(json.loads(payload.decode("utf-8")))
            pos = start + length
        if pos < len(data):  # drop the torn tail so new records follow valid ones
            self._file.close()
            with open(self.path, "r+b") as f:
                f.truncate(pos)
            self._file = open(self.path, "ab")
        if records:
            self.next_lsn = max(self.next_lsn, records[-1]["lsn"] + 1)
            self.flushed_lsn = records[-1]["lsn"]
        return records

    # -- shutdown ----------------------------------------------------------------
    def close(self) -> None:
        self.flush()
        self._file.close()

    def abandon(self) -> None:
        """Simulate a crash: the unflushed tail is lost."""
        self._buffer.clear()
        self._file.close()
