"""High-level Smart Retail DB engine integrating custom storage and indexes."""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any, Mapping, Sequence

from .indexes.manager import IndexManager
from .interfaces import (
    ColumnNotFoundError,
    QueryResult,
    RecordNotFoundError,
    TableExistsError,
    TableNotFoundError,
    ValidationError,
)
from .explain import QueryPlan, build_query_plan
from .joins import execute_join, format_join_plan, resolve_join_plan
from .optimizer import (
    CostBasedOptimizer,
    ExecutionReport,
    OptimizationResult,
    TableStats,
    collect_database_stats,
    collect_table_stats,
)
from .orm import Table
from .query import (
    Comparison,
    Parameter,
    SelectQuery,
    bind_parameters,
    evaluate_where,
    format_expr,
    parse_select,
    referenced_columns,
)
from .storage.buffer_pool import BufferPool
from .storage.schema import ColumnSpec, TableSchema
from .storage.table import StorageTable
from .txn import Isolation, LockMode, Snapshot, Transaction, TransactionManager
from .vectorized import DEFAULT_BATCH_SIZE, execute_vectorized_scan, validate_batch_size


class SmartRetailDB:
    def __init__(
        self,
        directory: str | Path,
        buffer_frames: int = 16,
        replacement_policy: str = "LRU",
        backend_kind: str = "page",
        encrypt_page=None,
        decrypt_page=None,
        wal_sync: bool = True,
        crash_points: set[str] | None = None,
    ):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.buffer_frames = buffer_frames
        self.replacement_policy = replacement_policy
        self.backend_kind = backend_kind
        self.encrypt_page = encrypt_page
        self.decrypt_page = decrypt_page
        self.pool = BufferPool(capacity=buffer_frames, policy=replacement_policy)
        self.catalog_path = self.directory / "catalog.json"
        self.index_catalog_path = self.directory / "indexes.json"
        self.tables: dict[str, StorageTable] = {}
        self.schemas: dict[str, dict[str, Any]] = {}
        self._stats_cache: dict[str, TableStats] = {}
        self.index_manager = IndexManager(self.directory / "index_data")
        self._latch = threading.RLock()  # serializes storage access between transactions
        self._load_catalog()
        self._open_tables()
        self._load_indexes()
        try:
            self.txn = TransactionManager(self, wal_sync=wal_sync, crash_points=crash_points)
        except Exception:
            self.pool.abandon()
            raise

    @staticmethod
    def _normal_name(name: str) -> str:
        if not name or not name.isidentifier():
            raise ValidationError(f"Invalid identifier: {name!r}")
        return name

    def _load_catalog(self) -> None:
        if self.catalog_path.exists():
            data = json.loads(self.catalog_path.read_text(encoding="utf-8"))
            self.schemas = data.get("tables", {})
        else:
            self.schemas = {}

    def _save_catalog(self) -> None:
        temp = self.catalog_path.with_suffix(".tmp")
        temp.write_text(json.dumps({"tables": self.schemas}, indent=2), encoding="utf-8")
        temp.replace(self.catalog_path)

    def _open_tables(self) -> None:
        for name, entry in self.schemas.items():
            raw_schema = entry.get("columns") or entry["fields"]
            schema = TableSchema.from_dict(raw_schema)
            self.tables[name] = StorageTable(
                self.directory / "tables" / f"{name}.pages",
                fields=schema,
                layout=entry["layout"],
                backend_kind=entry.get("backend_kind", self.backend_kind),
                encrypt_page=self.encrypt_page,
                decrypt_page=self.decrypt_page,
                pool=self.pool,
                stream_prefix=name,
            )

    def create_table(
        self,
        name: str,
        fields: TableSchema | Sequence[ColumnSpec],
        layout: str = "row",
    ) -> None:
        self._normal_name(name)
        if name in self.tables:
            raise TableExistsError(f"Table {name} already exists")
        normalized_layout = layout.lower()
        if normalized_layout not in {"row", "column"}:
            raise ValidationError("layout must be 'row' or 'column'")
        schema = fields if isinstance(fields, TableSchema) else TableSchema.from_spec(fields)
        entry = {
            "columns": schema.to_dict(),
            "fields": schema.field_names,
            "layout": normalized_layout,
            "backend_kind": self.backend_kind,
        }
        table = StorageTable(
            self.directory / "tables" / f"{name}.pages",
            fields=schema,
            layout=normalized_layout,
            backend_kind=self.backend_kind,
            encrypt_page=self.encrypt_page,
            decrypt_page=self.decrypt_page,
            pool=self.pool,
            stream_prefix=name,
        )
        self.tables[name] = table
        self.schemas[name] = entry
        self._save_catalog()

    def insert(self, table_name: str, record: dict[str, Any]) -> tuple[int, int]:
        table = self._get_table(table_name)
        locator = table.insert(record)
        for field in table.fields:
            self.index_manager.add(table_name, field, record[field], locator)
        return locator

    def update(self, table_name: str, locator: tuple[int, int], record: dict[str, Any]) -> tuple[int, int]:
        table = self._get_table(table_name)
        old_locator = (int(locator[0]), int(locator[1]))
        try:
            previous = table.get_record(old_locator)
        except (KeyError, IndexError) as exc:
            raise RecordNotFoundError(f"Record {old_locator} not found in table {table_name!r}") from exc
        new_locator = table.update(old_locator, record)
        for field in table.fields:
            if new_locator == old_locator and previous[field] == record[field]:
                continue
            self.index_manager.remove(table_name, field, previous[field], old_locator)
            self.index_manager.add(table_name, field, record[field], new_locator)
        return new_locator

    def delete(self, table_name: str, locator: tuple[int, int]) -> None:
        table = self._get_table(table_name)
        try:
            record = table.get_record(locator)
        except (KeyError, IndexError) as exc:
            raise RecordNotFoundError(f"Record {locator} not found in table {table_name!r}") from exc
        table.delete(locator)
        for field in table.fields:
            self.index_manager.remove(table_name, field, record[field], locator)

    def create_index(
        self,
        table_name: str,
        field: str,
        index_type: str = "auto",
        reads: int = 100,
        writes: int = 10,
    ) -> str:
        table = self._get_table(table_name)
        if field not in table.fields:
            raise ColumnNotFoundError(f"Unknown field {field!r} in table {table_name!r}")
        kind, index = self.index_manager.create(table_name, field, index_type, reads, writes)
        self._rebuild_index(table_name, field, index)
        self._save_indexes_catalog()
        return kind

    def _rebuild_index(self, table_name: str, field: str, index: Any) -> None:
        """Rebuild an index from live rows, discarding any persisted LSM runs."""
        reset = getattr(index, "reset", None)
        if reset is not None:
            reset()
        for locator, record in self.tables[table_name].iter_records():
            if record[field] is not None:
                index.insert(record[field], locator)

    def _save_indexes_catalog(self) -> None:
        items = []
        for (table, field), (kind, _) in self.index_manager.indexes.items():
            items.append({"table": table, "field": field, "type": kind})
        temp = self.index_catalog_path.with_suffix(".tmp")
        temp.write_text(json.dumps({"indexes": items}, indent=2), encoding="utf-8")
        temp.replace(self.index_catalog_path)

    def _load_indexes(self) -> None:
        if not self.index_catalog_path.exists():
            return
        data = json.loads(self.index_catalog_path.read_text(encoding="utf-8"))
        for item in data.get("indexes", []):
            table_name, field, kind = item["table"], item["field"], item["type"]
            if table_name not in self.tables or field not in self.tables[table_name].fields:
                continue
            _, index = self.index_manager.create(table_name, field, kind)
            self._rebuild_index(table_name, field, index)

    @staticmethod
    def _safe_get_record(table: StorageTable, locator: tuple[int, int]) -> dict[str, Any] | None:
        try:
            return table.get_record(locator)
        except (KeyError, IndexError):
            return None

    def _validate_query_columns(self, table: StorageTable, query: SelectQuery) -> tuple[str, ...]:
        output_cols = query.columns if query.columns is not None else tuple(table.fields)
        for col in output_cols:
            if col not in table.fields:
                raise ColumnNotFoundError(f"Unknown field {col!r} in table {query.table!r}")
        for col in referenced_columns(query.where):
            if col not in table.fields:
                raise ColumnNotFoundError(f"Unknown field {col!r} in table {query.table!r}")
        return output_cols

    def _run_select(
        self,
        table: StorageTable,
        query: SelectQuery,
        output_cols: tuple[str, ...],
        *,
        vectorized: bool = False,
        batch_size: int = DEFAULT_BATCH_SIZE,
        use_index: bool = True,
        snapshot: Snapshot | None = None,
    ) -> list[dict[str, Any]]:
        if vectorized:
            validate_batch_size(batch_size)
        where = query.where
        use_mvcc = snapshot is not None and len(self.txn.versions) > 0
        # Fast path 1: single equality lookup via secondary index.
        if (
            use_index
            and isinstance(where, Comparison)
            and where.op == "="
            and where.value is not None
            and self.index_manager.has_index(query.table, where.field)
        ):
            locators = self.index_manager.search(query.table, where.field, where.value) or []
            return self._fetch_matching_rows(
                table,
                locators,
                where,
                output_cols,
                table_name=query.table,
                snapshot=snapshot if use_mvcc else None,
            )

        # Fast path 2: single range comparison via secondary index.
        if (
            use_index
            and isinstance(where, Comparison)
            and where.op in {"<", "<=", ">", ">="}
            and where.value is not None
            and self.index_manager.has_index(query.table, where.field)
        ):
            low = where.value if where.op in {">", ">="} else None
            high = where.value if where.op in {"<", "<="} else None
            try:
                entries = self.index_manager.range_search(query.table, where.field, low=low, high=high) or []
            except TypeError as exc:
                raise ValidationError(
                    f"Cannot compare column {where.field!r} with {where.value!r}"
                ) from exc
            locators = [loc for _, loc in entries]
            return self._fetch_matching_rows(
                table,
                locators,
                where,
                output_cols,
                table_name=query.table,
                snapshot=snapshot if use_mvcc else None,
            )

        if vectorized and not use_mvcc:
            return execute_vectorized_scan(table, query, output_cols, batch_size=batch_size)

        # Fallback (and MVCC-filtered scan): row-by-row table scan reading only projected and filter columns.
        read_cols = list(output_cols)
        for col in referenced_columns(where):
            if col not in read_cols:
                read_cols.append(col)
        results: list[dict[str, Any]] = []
        for loc, record in table.iter_records(columns=read_cols):
            if use_mvcc and not self.txn.is_visible(query.table, loc, snapshot):  # type: ignore[arg-type]
                continue
            if evaluate_where(where, record):
                results.append({col: record[col] for col in output_cols})
        return results

    def _fetch_matching_rows(
        self,
        table: StorageTable,
        locators: list[tuple[int, int]],
        where: Comparison,
        output_cols: tuple[str, ...],
        *,
        table_name: str | None = None,
        snapshot: Snapshot | None = None,
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        seen_locators: set[tuple[int, int]] = set()
        for loc in locators:
            loc_key = (int(loc[0]), int(loc[1]))
            if loc_key in seen_locators:
                continue
            seen_locators.add(loc_key)
            if snapshot is not None and table_name is not None:
                if not self.txn.is_visible(table_name, loc_key, snapshot):
                    continue
            record = self._safe_get_record(table, loc_key)
            if record is not None and evaluate_where(where, record):
                results.append({col: record[col] for col in output_cols})
        return results

    def _acquire_read_locks(self, query: SelectQuery, txn: Transaction | None) -> None:
        if txn is None:
            return
        txn._require_active()
        if txn.isolation is Isolation.SERIALIZABLE:
            self.txn.acquire_lock(txn, ("table", query.table), LockMode.S)
            if query.join is not None:
                self.txn.acquire_lock(txn, ("table", query.join.table), LockMode.S)

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        vectorized: bool = False,
        batch_size: int = DEFAULT_BATCH_SIZE,
        join_algorithm: str = "auto",
        txn: Transaction | None = None,
    ) -> list[dict[str, Any]]:
        query = bind_parameters(parse_select(sql), params)
        self._acquire_read_locks(query, txn)
        with self._latch:
            snap = self.txn.snapshot_for(txn)
            if query.join is not None:
                _, rows, _ = execute_join(
                    self,
                    query,
                    join_algorithm=join_algorithm,
                    vectorized=vectorized,
                    batch_size=batch_size,
                    snapshot=snap,
                )
                return rows
            table = self._get_table(query.table)
            output_cols = self._validate_query_columns(table, query)
            return self._run_select(
                table,
                query,
                output_cols,
                vectorized=vectorized,
                batch_size=batch_size,
                snapshot=snap,
            )

    def execute_result(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        vectorized: bool = False,
        batch_size: int = DEFAULT_BATCH_SIZE,
        join_algorithm: str = "auto",
        txn: Transaction | None = None,
    ) -> QueryResult:
        query = bind_parameters(parse_select(sql), params)
        self._acquire_read_locks(query, txn)
        with self._latch:
            snap = self.txn.snapshot_for(txn)
            if query.join is not None:
                output_cols, rows, plan = execute_join(
                    self,
                    query,
                    join_algorithm=join_algorithm,
                    vectorized=vectorized,
                    batch_size=batch_size,
                    snapshot=snap,
                )
                return QueryResult(
                    columns=output_cols,
                    rows=rows,
                    table=f"{query.table} JOIN {query.join.table}",
                    plan=plan,
                )
            table = self._get_table(query.table)
            output_cols = self._validate_query_columns(table, query)
            rows = self._run_select(
                table,
                query,
                output_cols,
                vectorized=vectorized,
                batch_size=batch_size,
                snapshot=snap,
            )
            use_mvcc = snap is not None and len(self.txn.versions) > 0
            return QueryResult(
                columns=output_cols,
                rows=rows,
                table=query.table,
                plan=self._format_plan(
                    table,
                    query,
                    vectorized=vectorized and not use_mvcc,
                    batch_size=batch_size,
                ),
            )

    def _format_plan(
        self,
        table: StorageTable,
        query: SelectQuery,
        *,
        vectorized: bool = False,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> str:
        where = query.where
        proj = f" PROJECT ({', '.join(query.columns)})" if query.columns is not None else ""
        if where is None:
            if vectorized:
                return f"VECTORIZED SCAN {query.table} (layout={table.layout}, batch_size={batch_size}){proj}"
            return f"TABLE SCAN {query.table} (layout={table.layout}){proj}"
        if isinstance(where, Comparison) and not isinstance(where.value, Parameter) and where.value is not None:
            kind = self.index_manager.kind(query.table, where.field)
            if kind and where.op == "=":
                return f"INDEX LOOKUP {kind} ON {query.table}.{where.field} -> FETCH PAGE/ROW{proj}"
            if kind and where.op in {"<", "<=", ">", ">="}:
                return f"INDEX RANGE SCAN {kind} ON {query.table}.{where.field} -> FETCH PAGE/ROW{proj}"
        if vectorized:
            return (
                f"VECTORIZED SCAN {query.table} (layout={table.layout}, batch_size={batch_size}) "
                f"FILTER {format_expr(where)}{proj}"
            )
        return f"TABLE SCAN {query.table} FILTER {format_expr(where)}{proj}"

    def explain_plan(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        force_plan: str | None = None,
    ) -> QueryPlan:
        return build_query_plan(self, sql, params=params, batch_size=batch_size, force_plan=force_plan)

    def explain(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        vectorized: bool = False,
        batch_size: int = DEFAULT_BATCH_SIZE,
        join_algorithm: str = "auto",
        format: str = "summary",
    ) -> str:
        fmt = format.lower()
        if fmt == "tree":
            return self.explain_plan(sql, params=params, batch_size=batch_size).to_tree()
        if fmt == "json":
            return self.explain_plan(sql, params=params, batch_size=batch_size).to_json()
        if fmt != "summary":
            raise ValidationError(
                f"Unsupported explain format {format!r}; expected 'summary', 'tree', or 'json'"
            )
        query = parse_select(sql)
        if params is not None:
            query = bind_parameters(query, params)
        if query.join is not None:
            if vectorized:
                validate_batch_size(batch_size)
            return format_join_plan(
                resolve_join_plan(self, query, join_algorithm=join_algorithm),
                vectorized=vectorized,
                batch_size=batch_size,
            )
        if vectorized:
            validate_batch_size(batch_size)
        table = self._get_table(query.table)
        self._validate_query_columns(table, query)
        return self._format_plan(table, query, vectorized=vectorized, batch_size=batch_size)

    def analyze(self, table_name: str | None = None) -> dict[str, TableStats]:
        if table_name is not None:
            stats = collect_table_stats(self, table_name)
            self._stats_cache[table_name] = stats
            return {table_name: stats}
        all_stats = collect_database_stats(self)
        self._stats_cache.update(all_stats)
        return all_stats

    def optimize(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> OptimizationResult:
        return CostBasedOptimizer(self).optimize(sql, params=params, batch_size=batch_size)

    def execute_optimized(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        force_plan: str | None = None,
        txn: Transaction | None = None,
    ) -> ExecutionReport:
        return CostBasedOptimizer(self).execute_plan(
            sql, params=params, batch_size=batch_size, force_plan=force_plan, txn=txn
        )

    def vector_store(self, table_name: str, dim: int):
        """Open or create a fixed-dimensional VectorStore backed by this database."""
        from .vector import VectorStore

        return VectorStore(self, table_name, dim)

    def ann_index(
        self,
        table_name: str,
        dim: int,
        *,
        n_lists: int = 16,
        metric: str = "cosine",
        seed: int = 42,
    ):
        """Open or create an IVFIndex over a VectorStore in this database (Bonus M7)."""
        from .ann import IVFIndex

        return IVFIndex(self.vector_store(table_name, dim), n_lists=n_lists, metric=metric, seed=seed)

    def begin(self, isolation: Isolation | str = Isolation.REPEATABLE_READ) -> Transaction:
        """Start a transaction. Use as ``with db.begin() as tx:`` (commit/rollback automatic)."""
        return self.txn.begin(isolation)

    def checkpoint(self) -> int:
        """Flush WAL and dirty pages, record a CHECKPOINT, and persist MVCC metadata."""
        return self.txn.checkpoint()

    def simulate_crash(self) -> None:
        """Abruptly drop unflushed WAL and dirty buffer pool pages without clean close."""
        self.txn.abandon()
        self.pool.abandon()

    def vacuum(self) -> int:
        """Remove row versions that no running transaction can see; returns the count."""
        return self.txn.vacuum()

    def table(self, name: str) -> Table:
        return Table(self, name)

    def list_tables(self) -> list[str]:
        return list(self.tables.keys())

    def get_schema(self, name: str) -> TableSchema:
        return self._get_table(name).schema

    def buffer_stats(self) -> dict[str, float | int | str]:
        return self.pool.snapshot()

    def _get_table(self, name: str) -> StorageTable:
        if name not in self.tables:
            raise TableNotFoundError(f"Unknown table {name!r}")
        return self.tables[name]

    def close(self) -> None:
        self.txn.close()
        self.index_manager.close()
        for table in self.tables.values():
            table.close()
        self.pool.close()

    def __enter__(self) -> "SmartRetailDB":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
