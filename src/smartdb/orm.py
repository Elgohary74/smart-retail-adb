"""Lightweight ORM-style Table API over SmartRetailDB's custom engine."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterable, Iterator, Sequence

from .interfaces import (
    ColumnNotFoundError,
    Locator,
    QueryResult,
    Record,
    RecordNotFoundError,
    ValidationError,
)
from .storage.schema import TableSchema

if TYPE_CHECKING:
    from .engine import SmartRetailDB
    from .storage.table import StorageTable


def _extract_record_dict(
    record: dict[str, Any] | Record | None,
    kwargs: dict[str, Any],
    *,
    action: str,
) -> dict[str, Any]:
    if record is not None and kwargs:
        raise ValidationError(f"{action} accepts either a record mapping or keyword arguments, not both")
    if record is None and not kwargs:
        raise ValidationError(f"{action} requires record values")
    if record is None:
        return dict(kwargs)
    if isinstance(record, Record):
        return record.to_dict()
    if isinstance(record, dict):
        return dict(record)
    raise ValidationError(f"{action} expects a dict or Record, got {type(record).__name__}")


def _matches_filters(row: dict[str, Any], filters: dict[str, Any]) -> bool:
    return all(row.get(field) == expected for field, expected in filters.items())


def _project_row(row: dict[str, Any], columns: tuple[str, ...]) -> dict[str, Any]:
    return {col: row[col] for col in columns}


def _in_range(value: Any, low: Any | None, high: Any | None) -> bool:
    if value is None:
        return False
    try:
        if low is not None and value < low:
            return False
        if high is not None and value > high:
            return False
    except TypeError as exc:
        raise ValidationError(
            f"Cannot compare value {value!r} with range bounds ({low!r}, {high!r})"
        ) from exc
    return True


class Table:
    """ORM-style handle for reading and writing records in a single table.

    All writes go through SmartRetailDB so storage pages and secondary indexes
    stay synchronized. Reads reuse StorageTable and IndexManager directly.
    """

    def __init__(self, db: "SmartRetailDB", name: str):
        self._db = db
        self._name = name
        # Fail fast if the table does not exist.
        self._storage: "StorageTable" = db._get_table(name)

    @property
    def name(self) -> str:
        return self._name

    @property
    def schema(self) -> TableSchema:
        return self._storage.schema

    @property
    def fields(self) -> list[str]:
        return list(self._storage.fields)

    @property
    def layout(self) -> str:
        return self._storage.layout

    @property
    def indexed_fields(self) -> list[str]:
        return self._db.index_manager.indexed_fields(self._name)

    def _validate_field(self, field: str) -> str:
        if not isinstance(field, str) or field not in self._storage.fields:
            raise ColumnNotFoundError(f"Unknown field {field!r} in table {self._name!r}")
        return field

    def _validate_columns(self, columns: Sequence[str] | None) -> tuple[str, ...]:
        if columns is None:
            return tuple(self._storage.fields)
        if not isinstance(columns, (list, tuple)) or not columns:
            raise ValidationError("columns must be a non-empty list or tuple of column names")
        validated = tuple(self._validate_field(col) for col in columns)
        return validated

    def _validate_locator(self, target: Locator | Record) -> Locator:
        if isinstance(target, Record):
            if target.table != self._name:
                raise ValidationError(
                    f"Record belongs to table {target.table!r}, expected {self._name!r}"
                )
            if target.locator is None:
                raise ValidationError("Record has no storage locator")
            loc_raw: Any = target.locator
        else:
            loc_raw = target

        if not isinstance(loc_raw, (tuple, list)) or len(loc_raw) != 2:
            raise ValidationError(f"Invalid locator {loc_raw!r}; expected (page_id, slot_id)")
        page_id, slot_id = loc_raw
        if (
            isinstance(page_id, bool)
            or isinstance(slot_id, bool)
            or not isinstance(page_id, int)
            or not isinstance(slot_id, int)
            or page_id < 0
            or slot_id < 0
        ):
            raise ValidationError(
                f"Invalid locator {loc_raw!r}; page_id and slot_id must be non-negative integers"
            )
        return (page_id, slot_id)

    def _safe_get_raw(self, locator: Locator) -> dict[str, Any] | None:
        try:
            return self._storage.get_record(locator)
        except (KeyError, IndexError):
            return None

    def _mvcc_snapshot(self, txn: Any = None) -> tuple[bool, Any]:
        use_mvcc = len(self._db.txn.versions) > 0
        snap = self._db.txn.snapshot_for(txn) if use_mvcc else None
        return use_mvcc, snap

    # ------------------------------------------------------------------
    # Write operations (routed through SmartRetailDB)
    # ------------------------------------------------------------------

    def insert(self, record: dict[str, Any] | Record | None = None, **kwargs: Any) -> Record:
        data = _extract_record_dict(record, kwargs, action="insert")
        try:
            validated = self.schema.validate_record(data)
        except ValueError as exc:
            raise ValidationError(str(exc)) from exc
        locator = self._db.insert(self._name, validated)
        return Record(table=self._name, values=validated, locator=locator)

    def insert_many(self, records: Iterable[dict[str, Any] | Record]) -> list[Record]:
        return [self.insert(rec) for rec in records]

    def update(
        self,
        target: Locator | Record,
        values: dict[str, Any] | Record | None = None,
        **kwargs: Any,
    ) -> Record:
        locator = self._validate_locator(target)
        updates = _extract_record_dict(values, kwargs, action="update")
        for field in updates:
            self._validate_field(field)
        existing = self.get(locator)
        merged = {**existing.values, **updates}
        try:
            validated = self.schema.validate_record(merged)
        except ValueError as exc:
            raise ValidationError(str(exc)) from exc
        new_locator = self._db.update(self._name, locator, validated)
        return Record(table=self._name, values=validated, locator=new_locator)

    def delete(self, target: Locator | Record) -> None:
        locator = self._validate_locator(target)
        try:
            self._db.delete(self._name, locator)
        except (KeyError, IndexError) as exc:
            raise RecordNotFoundError(
                f"Record {locator} not found in table {self._name!r}"
            ) from exc

    # ------------------------------------------------------------------
    # Read / query operations
    # ------------------------------------------------------------------

    def get(self, locator: Locator, *, txn: Any = None) -> Record:
        loc = self._validate_locator(locator)
        use_mvcc, snap = self._mvcc_snapshot(txn)
        if use_mvcc and not self._db.txn.is_visible(self._name, loc, snap):
            raise RecordNotFoundError(f"Record {loc} not found in table {self._name!r}")
        raw = self._safe_get_raw(loc)
        if raw is None:
            raise RecordNotFoundError(f"Record {loc} not found in table {self._name!r}")
        return Record(table=self._name, values=raw, locator=loc)

    def iter_records(
        self, columns: Sequence[str] | None = None, *, txn: Any = None
    ) -> Iterator[Record]:
        cols = self._validate_columns(columns)
        use_mvcc, snap = self._mvcc_snapshot(txn)
        for locator, row in self._storage.iter_records(columns=cols):
            if use_mvcc and not self._db.txn.is_visible(self._name, locator, snap):
                continue
            yield Record(table=self._name, values=row, locator=locator)

    def iter_batches(
        self,
        columns: Sequence[str] | None = None,
        batch_size: int = 256,
        *,
        txn: Any = None,
    ) -> Iterator[dict[str, list[Any]]]:
        cols = self._validate_columns(columns)
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValidationError("batch_size must be a positive integer")
        use_mvcc, _ = self._mvcc_snapshot(txn)
        if not use_mvcc:
            yield from self._storage.iter_batches(columns=cols, batch_size=batch_size)
            return
        batch: dict[str, list[Any]] = {col: [] for col in cols}
        count = 0
        for rec in self.iter_records(columns=cols, txn=txn):
            for col in cols:
                batch[col].append(rec.values[col])
            count += 1
            if count >= batch_size:
                yield batch
                batch = {col: [] for col in cols}
                count = 0
        if count:
            yield batch

    def all(self, columns: Sequence[str] | None = None, *, txn: Any = None) -> QueryResult:
        cols = self._validate_columns(columns)
        use_mvcc, _ = self._mvcc_snapshot(txn)
        if use_mvcc:
            rows = [rec.values for rec in self.iter_records(columns=cols, txn=txn)]
        else:
            rows = self._storage.scan(columns=cols)
        return QueryResult(
            columns=cols,
            rows=rows,
            table=self._name,
            plan=f"TABLE SCAN {self._name} (layout={self.layout})",
        )

    def _choose_index_field(self, filters: dict[str, Any]) -> str | None:
        for field in filters:
            if self._db.index_manager.has_index(self._name, field):
                return field
        return None

    def _lookup_by_index(
        self, index_field: str, filters: dict[str, Any]
    ) -> tuple[list[tuple[Locator, dict[str, Any]]], str]:
        kind = self._db.index_manager.kind(self._name, index_field) or "INDEX"
        locators = self._db.index_manager.search(self._name, index_field, filters[index_field]) or []
        use_mvcc, snap = self._mvcc_snapshot(None)
        matches: list[tuple[Locator, dict[str, Any]]] = []
        seen: set[Locator] = set()
        for loc in locators:
            loc_key = (int(loc[0]), int(loc[1]))
            if loc_key in seen:
                continue
            seen.add(loc_key)
            if use_mvcc and not self._db.txn.is_visible(self._name, loc_key, snap):
                continue
            row = self._safe_get_raw(loc_key)
            if row is not None and _matches_filters(row, filters):
                matches.append((loc_key, row))
        return matches, f"INDEX LOOKUP {kind} ON {self._name}.{index_field} -> FETCH PAGE/ROW"

    def find_records(self, **filters: Any) -> list[Record]:
        for field in filters:
            self._validate_field(field)
        if not filters:
            return list(self.iter_records())

        index_field = self._choose_index_field(filters)
        if index_field is not None:
            matches, _ = self._lookup_by_index(index_field, filters)
            return [Record(table=self._name, values=row, locator=loc) for loc, row in matches]

        use_mvcc, snap = self._mvcc_snapshot(None)
        return [
            Record(table=self._name, values=row, locator=loc)
            for loc, row in self._storage.iter_records()
            if (not use_mvcc or self._db.txn.is_visible(self._name, loc, snap))
            and _matches_filters(row, filters)
        ]

    def find(self, columns: Sequence[str] | None = None, **filters: Any) -> QueryResult:
        cols = self._validate_columns(columns)
        for field in filters:
            self._validate_field(field)
        if not filters:
            return self.all(columns=cols)

        index_field = self._choose_index_field(filters)
        if index_field is not None:
            matches, plan = self._lookup_by_index(index_field, filters)
            rows = [_project_row(row, cols) for _, row in matches]
            return QueryResult(columns=cols, rows=rows, table=self._name, plan=plan)

        read_cols = list(cols)
        for field in filters:
            if field not in read_cols:
                read_cols.append(field)
        use_mvcc, snap = self._mvcc_snapshot(None)
        rows = [
            _project_row(row, cols)
            for loc, row in self._storage.iter_records(columns=read_cols)
            if (not use_mvcc or self._db.txn.is_visible(self._name, loc, snap))
            and _matches_filters(row, filters)
        ]
        filter_desc = " AND ".join(f"{k} = {v!r}" for k, v in filters.items())
        return QueryResult(
            columns=cols,
            rows=rows,
            table=self._name,
            plan=f"TABLE SCAN {self._name} FILTER {filter_desc}",
        )

    def find_one(self, **filters: Any) -> Record | None:
        matches = self.find_records(**filters)
        return matches[0] if matches else None

    def range(
        self,
        field: str,
        low: Any = None,
        high: Any = None,
        columns: Sequence[str] | None = None,
        *,
        txn: Any = None,
    ) -> QueryResult:
        self._validate_field(field)
        cols = self._validate_columns(columns)
        if low is not None and high is not None:
            try:
                empty = low > high
            except TypeError as exc:
                raise ValidationError(
                    f"Range bounds ({low!r}, {high!r}) are not comparable"
                ) from exc
            if empty:
                kind = self._db.index_manager.kind(self._name, field)
                plan = (
                    f"INDEX RANGE SCAN {kind} ON {self._name}.{field}"
                    if kind
                    else f"TABLE SCAN {self._name} RANGE {field}"
                )
                return QueryResult(columns=cols, rows=[], table=self._name, plan=plan)

        use_mvcc, snap = self._mvcc_snapshot(txn)
        if self._db.index_manager.has_index(self._name, field):
            kind = self._db.index_manager.kind(self._name, field) or "INDEX"
            entries = self._db.index_manager.range_search(self._name, field, low=low, high=high) or []
            rows: list[dict[str, Any]] = []
            seen: set[Locator] = set()
            for _, loc in entries:
                loc_key = (int(loc[0]), int(loc[1]))
                if loc_key in seen:
                    continue
                seen.add(loc_key)
                if use_mvcc and not self._db.txn.is_visible(self._name, loc_key, snap):
                    continue
                row = self._safe_get_raw(loc_key)
                if row is not None and _in_range(row.get(field), low, high):
                    rows.append(_project_row(row, cols))
            return QueryResult(
                columns=cols,
                rows=rows,
                table=self._name,
                plan=f"INDEX RANGE SCAN {kind} ON {self._name}.{field}",
            )

        read_cols = list(cols) if field in cols else list(cols) + [field]
        rows = [
            _project_row(row, cols)
            for loc, row in self._storage.iter_records(columns=read_cols)
            if (not use_mvcc or self._db.txn.is_visible(self._name, loc, snap))
            and _in_range(row.get(field), low, high)
        ]
        return QueryResult(
            columns=cols,
            rows=rows,
            table=self._name,
            plan=f"TABLE SCAN {self._name} RANGE {field}",
        )

    def count(self, **filters: Any) -> int:
        return len(self.find_records(**filters))

    def create_index(
        self,
        field: str,
        index_type: str = "auto",
        reads: int = 100,
        writes: int = 10,
    ) -> str:
        return self._db.create_index(self._name, field, index_type=index_type, reads=reads, writes=writes)
