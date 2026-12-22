"""MVCC record-version metadata and snapshot visibility rules.

Every physical row is one *version*. A version is described by two ids:

* ``xmin`` - the transaction that created it
* ``xmax`` - the transaction that deleted/replaced it (0 = not deleted)

Rows that have no entry in the store are *base rows* (written before MVCC or
by non-transactional calls): ``xmin = 0`` and ``xmax = 0``, visible to all.
An UPDATE never changes a row in place: it sets ``xmax`` on the old version
and inserts a new version.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

VersionKey = tuple[str, tuple[int, int]]


@dataclass(frozen=True)
class Snapshot:
    """A transaction's view of the database.

    ``seq`` is the commit sequence number when the snapshot was taken;
    ``xid`` is the owner (a transaction always sees its own changes).
    """

    seq: int
    xid: int


class VersionStore:
    """Maps (table, locator) -> [xmin, xmax] for versioned rows."""

    def __init__(self) -> None:
        self._versions: dict[VersionKey, list[int]] = {}

    @staticmethod
    def key(table: str, locator: Iterable[int]) -> VersionKey:
        page, slot = locator
        return table, (int(page), int(slot))

    def get(self, table: str, locator: Iterable[int]) -> tuple[int, int]:
        entry = self._versions.get(self.key(table, locator))
        return (entry[0], entry[1]) if entry else (0, 0)

    def add_insert(self, table: str, locator: Iterable[int], xid: int) -> None:
        self._versions[self.key(table, locator)] = [xid, 0]

    def set_xmax(self, table: str, locator: Iterable[int], xid: int) -> None:
        entry = self._versions.setdefault(self.key(table, locator), [0, 0])
        entry[1] = xid

    def clear_xmax(self, table: str, locator: Iterable[int]) -> None:
        key = self.key(table, locator)
        entry = self._versions.get(key)
        if entry is None:
            return
        entry[1] = 0
        if entry[0] == 0:
            del self._versions[key]

    def remove(self, table: str, locator: Iterable[int]) -> None:
        self._versions.pop(self.key(table, locator), None)

    def items(self) -> list[tuple[VersionKey, list[int]]]:
        return list(self._versions.items())

    def replace_all(self, entries: Iterable[tuple[VersionKey, list[int]]]) -> None:
        self._versions = {key: list(value) for key, value in entries}

    def __len__(self) -> int:
        return len(self._versions)
