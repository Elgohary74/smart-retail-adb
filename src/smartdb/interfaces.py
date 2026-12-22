"""Stable interfaces, data models, and error types for the query engine and ORM."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator, Protocol, Sequence, runtime_checkable

# Shared type aliases across storage, indexing, query engine, and ORM layers.
Locator = tuple[int, int]
RecordData = dict[str, Any]


# ---------------------------------------------------------------------------
# Error hierarchy
# ---------------------------------------------------------------------------
# Each specific error subclasses both SmartDBError and the matching built-in
# exception (KeyError / ValueError) so existing callers catching built-ins
# continue to work unchanged.


class SmartDBError(Exception):
    """Base exception for Smart Retail DB errors."""


class TableNotFoundError(SmartDBError, KeyError):
    """Raised when a referenced table does not exist."""

    def __str__(self) -> str:
        return Exception.__str__(self)


class TableExistsError(SmartDBError, ValueError):
    """Raised when attempting to create a table that already exists."""


class ColumnNotFoundError(SmartDBError, KeyError):
    """Raised when a referenced column does not exist in a table schema."""

    def __str__(self) -> str:
        return Exception.__str__(self)


class RecordNotFoundError(SmartDBError, KeyError):
    """Raised when a record locator does not refer to a live record."""

    def __str__(self) -> str:
        return Exception.__str__(self)


class ValidationError(SmartDBError, ValueError):
    """Raised when API inputs, records, locators, or query arguments are invalid."""


# ---------------------------------------------------------------------------
# Lightweight data models
# ---------------------------------------------------------------------------


@dataclass
class Record:
    """A single row returned or accepted by the lightweight ORM API."""

    table: str
    values: dict[str, Any]
    locator: Locator | None = None

    def __getitem__(self, key: str) -> Any:
        return self.values[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self.values

    def keys(self):
        return self.values.keys()

    def items(self):
        return self.values.items()

    def to_dict(self) -> dict[str, Any]:
        """Return a shallow copy of the record's field values."""
        return dict(self.values)


@dataclass
class QueryResult:
    """Structured result returned by query engine and ORM read operations."""

    columns: tuple[str, ...]
    rows: list[dict[str, Any]]
    table: str | None = None
    plan: str | None = None

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.rows)

    def __getitem__(self, index: int) -> dict[str, Any]:
        return self.rows[index]

    def first(self) -> dict[str, Any] | None:
        """Return the first row dict, or None when the result is empty."""
        return self.rows[0] if self.rows else None

    def is_empty(self) -> bool:
        """Return True if the query returned zero rows."""
        return len(self.rows) == 0

    def to_dicts(self) -> list[dict[str, Any]]:
        """Return shallow copies of all row dictionaries."""
        return [dict(row) for row in self.rows]


# ---------------------------------------------------------------------------
# Component interface contracts (structural Protocols)
# ---------------------------------------------------------------------------


@runtime_checkable
class SchemaProtocol(Protocol):
    """Contract describing a table schema used by storage, engine, and ORM."""

    columns: tuple[Any, ...]

    @property
    def field_names(self) -> list[str]: ...

    def validate_record(self, record: dict[str, Any]) -> dict[str, Any]: ...

    def to_dict(self) -> list[dict[str, Any]]: ...


@runtime_checkable
class TableStorageProtocol(Protocol):
    """Contract between the query engine/ORM and a table storage backend."""

    schema: SchemaProtocol
    fields: list[str]
    layout: str

    def insert(self, record: dict[str, Any]) -> Locator: ...

    def get_record(self, locator: Locator | list[int]) -> dict[str, Any]: ...

    def update(self, locator: Locator | list[int], record: dict[str, Any]) -> Locator: ...

    def delete(self, locator: Locator | list[int]) -> None: ...

    def iter_records(
        self, columns: Sequence[str] | None = None
    ) -> Iterator[tuple[Locator, dict[str, Any]]]: ...

    def iter_batches(
        self, columns: Sequence[str] | None = None, batch_size: int = 256
    ) -> Iterator[dict[str, list[Any]]]: ...

    def scan(
        self,
        field: str | None = None,
        value: Any = None,
        columns: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]: ...

    def redo_insert(self, locator: Locator | list[int], record: dict[str, Any]) -> None: ...

    def redo_delete(self, locator: Locator | list[int]) -> None: ...


@runtime_checkable
class IndexProtocol(Protocol):
    """Contract implemented by individual index structures (B+ Tree, LSM Tree)."""

    def insert(self, key: Any, value: Any) -> None: ...

    def remove(self, key: Any, value: Any) -> bool: ...

    def search(self, key: Any) -> list[Any]: ...

    def range_search(self, low: Any | None = None, high: Any | None = None) -> list[tuple[Any, Any]]: ...

    def reset(self) -> None: ...


@runtime_checkable
class IndexAccessProtocol(Protocol):
    """Contract describing how the query engine inspects and queries indexes."""

    def has_index(self, table: str, field: str) -> bool: ...

    def kind(self, table: str, field: str) -> str | None: ...

    def indexed_fields(self, table: str) -> list[str]: ...

    def search(self, table: str, field: str, value: Any) -> list[Locator] | None: ...

    def range_search(
        self,
        table: str,
        field: str,
        low: Any | None = None,
        high: Any | None = None,
    ) -> list[tuple[Any, Locator]] | None: ...


@runtime_checkable
class QueryEngineProtocol(Protocol):
    """High-level query execution and explanation contract."""

    def execute(self, sql: str, params: Any = None) -> list[dict[str, Any]]: ...

    def execute_result(self, sql: str, params: Any = None) -> QueryResult: ...

    def explain(self, sql: str, params: Any = None) -> str: ...


@runtime_checkable
class TransactionProtocol(Protocol):
    """Contract implemented by ACID database transactions."""

    xid: int
    isolation: Any
    state: Any

    def get(self, table: str, locator: Locator) -> dict[str, Any]: ...

    def find(self, table: str, where: str | None = None, params: Any = None) -> list[tuple[Locator, dict[str, Any]]]: ...

    def scan(self, table: str) -> list[dict[str, Any]]: ...

    def execute(self, sql: str, params: Any = None) -> list[dict[str, Any]]: ...

    def insert(self, table: str, record: dict[str, Any]) -> Locator: ...

    def update(self, table: str, locator: Locator, record: dict[str, Any]) -> Locator: ...

    def delete(self, table: str, locator: Locator) -> None: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...


@runtime_checkable
class VectorStoreProtocol(Protocol):
    """Contract implemented by fixed-dimensional exact vector stores."""

    table_name: str
    dim: int

    def add(self, record_id: str, vector: Sequence[float], metadata: dict[str, Any] | None = None) -> Any: ...

    def get(self, record_id: str) -> dict[str, Any] | None: ...

    def delete(self, record_id: str) -> bool: ...

    def count(self) -> int: ...

    def search(self, query: Sequence[float], k: int, metric: str = "cosine") -> Any: ...


@runtime_checkable
class ClusterProtocol(Protocol):
    """Contract implemented by sharded (optionally Raft-replicated) database clusters."""

    def create_table(self, name: str, fields: Any, shard_key: str | None = None, layout: str = "row") -> None: ...

    def insert(self, table: str, record: dict[str, Any]) -> str: ...

    def get(self, table: str, key_value: Any) -> list[dict[str, Any]]: ...

    def update(self, table: str, key_value: Any, updates: dict[str, Any]) -> int: ...

    def delete(self, table: str, key_value: Any) -> int: ...

    def scan(self, table: str, allow_partial: bool = False) -> list[dict[str, Any]]: ...
