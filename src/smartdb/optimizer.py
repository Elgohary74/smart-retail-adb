"""Simple cost-based query optimizer over Smart Retail DB statistics and indexes."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from .interfaces import QueryResult, ValidationError
from .joins import execute_join, format_join_plan, resolve_join_plan
from .query import (
    Comparison,
    Expr,
    LogicalOp,
    NotOp,
    Parameter,
    SelectQuery,
    bind_parameters,
    format_expr,
    parse_select,
    referenced_columns,
)
from .vectorized import DEFAULT_BATCH_SIZE, validate_batch_size

if TYPE_CHECKING:
    from .engine import SmartRetailDB

# ---------------------------------------------------------------------------
# Cost model constants (abstract cost units combining I/O and CPU estimates)
# ---------------------------------------------------------------------------
PAGE_IO_COST = 1.0
CPU_ROW_COST = 0.01
VECTORIZED_CPU_ROW_COST = 0.006
VECTORIZED_SETUP_COST = 0.05
INDEX_LOOKUP_COST = 0.5
INDEX_FETCH_COST = 0.25
HASH_BUILD_COST = 0.015
HASH_PROBE_COST = 0.012
NLJ_COMPARE_COST = 0.002
_DEFAULT_RANGE_SELECTIVITY = 0.33
_DEFAULT_PARAM_SELECTIVITY = 0.1


# ---------------------------------------------------------------------------
# Statistics dataclasses & collectors
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ColumnStats:
    """Basic statistics collected for a single table column."""

    name: str
    distinct_count: int
    null_count: int
    min_value: Any = None
    max_value: Any = None
    indexed: bool = False
    index_kind: str | None = None


@dataclass(frozen=True)
class TableStats:
    """Table-level cardinality, page count, layout, and column statistics."""

    table: str
    row_count: int
    page_count: int
    layout: str
    columns: dict[str, ColumnStats]


def _hashable_marker(value: Any) -> tuple[str, Any]:
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("num", value)
    return (type(value).__name__, value)


def collect_table_stats(db: "SmartRetailDB", table_name: str, txn: Any = None) -> TableStats:
    """Scan live rows of a table once to collect basic cardinality and value bounds."""
    table = db._get_table(table_name)
    fields = table.fields
    row_count = 0
    null_counts = {col: 0 for col in fields}
    distinct_sets: dict[str, set[tuple[str, Any]]] = {col: set() for col in fields}
    mins: dict[str, Any] = {col: None for col in fields}
    maxs: dict[str, Any] = {col: None for col in fields}
    comparable = {col: True for col in fields}
    use_mvcc = len(db.txn.versions) > 0
    snap = db.txn.snapshot_for(txn) if use_mvcc else None

    for loc, record in table.iter_records():
        if use_mvcc and not db.txn.is_visible(table_name, loc, snap):  # type: ignore[arg-type]
            continue
        row_count += 1
        for col in fields:
            val = record.get(col)
            if val is None:
                null_counts[col] += 1
                continue
            try:
                distinct_sets[col].add(_hashable_marker(val))
            except TypeError:
                pass
            if comparable[col]:
                if mins[col] is None:
                    mins[col] = val
                    maxs[col] = val
                else:
                    try:
                        if val < mins[col]:
                            mins[col] = val
                        if val > maxs[col]:
                            maxs[col] = val
                    except TypeError:
                        comparable[col] = False
                        mins[col] = None
                        maxs[col] = None

    page_count = sum(db.pool.stream_page_count(s) for s in table._streams)
    col_stats: dict[str, ColumnStats] = {}
    for col in fields:
        kind = db.index_manager.kind(table_name, col)
        col_stats[col] = ColumnStats(
            name=col,
            distinct_count=len(distinct_sets[col]),
            null_count=null_counts[col],
            min_value=mins[col],
            max_value=maxs[col],
            indexed=kind is not None,
            index_kind=kind,
        )

    return TableStats(
        table=table_name,
        row_count=row_count,
        page_count=page_count,
        layout=table.layout,
        columns=col_stats,
    )


def collect_database_stats(db: "SmartRetailDB") -> dict[str, TableStats]:
    """Collect statistics for every table currently registered in the database."""
    return {name: collect_table_stats(db, name) for name in db.list_tables()}


# ---------------------------------------------------------------------------
# Selectivity estimation
# ---------------------------------------------------------------------------


def _is_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _clamp(value: float) -> float:
    return 0.0 if value < 0.0 else (1.0 if value > 1.0 else value)


def _lookup_col_stats(field: str, stats: TableStats) -> ColumnStats | None:
    if field in stats.columns:
        return stats.columns[field]
    if "." in field:
        _, bare = field.split(".", 1)
        return stats.columns.get(bare)
    return None


def _estimate_range_fraction(op: str, value: Any, col: ColumnStats | None) -> float:
    if col is None or not (_is_number(col.min_value) and _is_number(col.max_value) and _is_number(value)):
        return _DEFAULT_RANGE_SELECTIVITY
    lo = float(col.min_value)
    hi = float(col.max_value)
    v = float(value)
    if hi <= lo:
        if op in {"<=", ">="}:
            return 1.0 if (v >= hi if op == "<=" else v <= lo) else 0.0
        if op == "<":
            return 1.0 if v > hi else 0.0
        return 1.0 if v < lo else 0.0
    if op in {"<", "<="}:
        return _clamp((v - lo) / (hi - lo))
    return _clamp((hi - v) / (hi - lo))


def estimate_selectivity(expr: Expr | None, stats: TableStats) -> float:
    """Estimate fraction of rows matching a WHERE expression under uniformity & independence."""
    if expr is None:
        return 1.0
    if stats.row_count == 0:
        return 0.0

    if isinstance(expr, Comparison):
        col = _lookup_col_stats(expr.field, stats)
        null_frac = (col.null_count / stats.row_count) if col is not None else 0.0
        non_null_frac = _clamp(1.0 - null_frac)

        if expr.op == "IS NULL":
            return _clamp(null_frac)
        if expr.op == "IS NOT NULL":
            return non_null_frac
        if isinstance(expr.value, Parameter):
            return _clamp(_DEFAULT_PARAM_SELECTIVITY * non_null_frac)
        if expr.value is None:
            return 0.0

        ndv = max(1, col.distinct_count) if col is not None else 1
        if expr.op == "=":
            return _clamp((1.0 / ndv) * non_null_frac)
        if expr.op == "!=":
            return _clamp(max(0.0, 1.0 - (1.0 / ndv)) * non_null_frac)
        if expr.op in {"<", "<=", ">", ">="}:
            return _clamp(_estimate_range_fraction(expr.op, expr.value, col) * non_null_frac)
        return _clamp(_DEFAULT_PARAM_SELECTIVITY * non_null_frac)

    if isinstance(expr, NotOp):
        return _clamp(1.0 - estimate_selectivity(expr.expr, stats))

    left_sel = estimate_selectivity(expr.left, stats)
    right_sel = estimate_selectivity(expr.right, stats)
    if expr.op == "AND":
        return _clamp(left_sel * right_sel)
    return _clamp(left_sel + right_sel - left_sel * right_sel)


def _estimate_multi_table_selectivity(expr: Expr | None, stats_map: dict[str, TableStats]) -> float:
    if expr is None:
        return 1.0
    if isinstance(expr, Comparison):
        if "." in expr.field:
            tbl, _ = expr.field.split(".", 1)
            if tbl in stats_map:
                return estimate_selectivity(expr, stats_map[tbl])
        return _DEFAULT_PARAM_SELECTIVITY
    if isinstance(expr, NotOp):
        return _clamp(1.0 - _estimate_multi_table_selectivity(expr.expr, stats_map))
    left_sel = _estimate_multi_table_selectivity(expr.left, stats_map)
    right_sel = _estimate_multi_table_selectivity(expr.right, stats_map)
    if expr.op == "AND":
        return _clamp(left_sel * right_sel)
    return _clamp(left_sel + right_sel - left_sel * right_sel)


# ---------------------------------------------------------------------------
# Plan & report dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PlanCandidate:
    """A single valid physical execution plan with estimated cardinality and cost."""

    plan_type: str
    description: str
    estimated_rows: float
    estimated_cost: float
    details: dict[str, Any]


@dataclass(frozen=True)
class OptimizationResult:
    """Selected lowest-cost plan alongside all considered alternatives."""

    selected: PlanCandidate
    candidates: tuple[PlanCandidate, ...]
    stats_used: dict[str, TableStats]


@dataclass(frozen=True)
class ExecutionReport:
    """Actual execution metrics paired with the optimizer's estimates."""

    result: QueryResult
    optimization: OptimizationResult
    actual_rows: int
    actual_elapsed_seconds: float
    buffer_reads_delta: int
    buffer_hits_delta: int


# ---------------------------------------------------------------------------
# Cost-based optimizer
# ---------------------------------------------------------------------------


class CostBasedOptimizer:
    """Generates candidate physical plans, estimates costs, and picks the cheapest."""

    def __init__(self, db: "SmartRetailDB"):
        self._db = db

    def _get_stats(self, table_name: str) -> TableStats:
        if table_name not in self._db._stats_cache:
            self._db._stats_cache[table_name] = collect_table_stats(self._db, table_name)
        return self._db._stats_cache[table_name]

    def _effective_pages(self, stats: TableStats, needed_cols: set[str]) -> float:
        if stats.page_count == 0:
            return 0.0
        if stats.layout == "column" and stats.columns:
            ratio = min(1.0, max(1, len(needed_cols)) / len(stats.columns))
            return stats.page_count * ratio
        return float(stats.page_count)

    def _optimize_single_table(
        self, query: SelectQuery, batch_size: int
    ) -> OptimizationResult:
        table = self._db._get_table(query.table)
        output_cols = self._db._validate_query_columns(table, query)
        stats = self._get_stats(query.table)
        needed_cols = set(output_cols) | referenced_columns(query.where)
        io_pages = self._effective_pages(stats, needed_cols)

        sel = estimate_selectivity(query.where, stats)
        est_rows = round(stats.row_count * sel, 2)
        proj = f" PROJECT ({', '.join(query.columns)})" if query.columns is not None else ""
        filter_str = f" FILTER {format_expr(query.where)}" if query.where is not None else ""

        candidates: list[PlanCandidate] = [
            PlanCandidate(
                plan_type="table_scan",
                description=f"TABLE SCAN {query.table} (layout={table.layout}){filter_str}{proj}",
                estimated_rows=est_rows,
                estimated_cost=round(io_pages * PAGE_IO_COST + stats.row_count * CPU_ROW_COST, 4),
                details={"io_pages": round(io_pages, 2), "selectivity": round(sel, 4)},
            ),
            PlanCandidate(
                plan_type="vectorized_scan",
                description=(
                    f"VECTORIZED SCAN {query.table} (layout={table.layout}, batch_size={batch_size})"
                    f"{filter_str}{proj}"
                ),
                estimated_rows=est_rows,
                estimated_cost=round(
                    io_pages * PAGE_IO_COST
                    + stats.row_count * VECTORIZED_CPU_ROW_COST
                    + VECTORIZED_SETUP_COST,
                    4,
                ),
                details={
                    "io_pages": round(io_pages, 2),
                    "selectivity": round(sel, 4),
                    "batch_size": batch_size,
                },
            ),
        ]

        where = query.where
        if (
            isinstance(where, Comparison)
            and not isinstance(where.value, Parameter)
            and where.value is not None
            and self._db.index_manager.has_index(query.table, where.field)
        ):
            kind = self._db.index_manager.kind(query.table, where.field) or "INDEX"
            if where.op == "=":
                cost = INDEX_LOOKUP_COST + est_rows * INDEX_FETCH_COST
                candidates.append(
                    PlanCandidate(
                        plan_type="index_lookup",
                        description=(
                            f"INDEX LOOKUP {kind} ON {query.table}.{where.field} -> FETCH PAGE/ROW{proj}"
                        ),
                        estimated_rows=est_rows,
                        estimated_cost=round(cost, 4),
                        details={"index_kind": kind, "selectivity": round(sel, 4)},
                    )
                )
            elif where.op in {"<", "<=", ">", ">="}:
                cost = INDEX_LOOKUP_COST + est_rows * (INDEX_FETCH_COST + CPU_ROW_COST)
                candidates.append(
                    PlanCandidate(
                        plan_type="index_range_scan",
                        description=(
                            f"INDEX RANGE SCAN {kind} ON {query.table}.{where.field} -> FETCH PAGE/ROW{proj}"
                        ),
                        estimated_rows=est_rows,
                        estimated_cost=round(cost, 4),
                        details={"index_kind": kind, "selectivity": round(sel, 4)},
                    )
                )

        ordered = tuple(sorted(candidates, key=lambda c: c.estimated_cost))
        return OptimizationResult(
            selected=ordered[0],
            candidates=ordered,
            stats_used={query.table: stats},
        )

    def _optimize_join(self, query: SelectQuery) -> OptimizationResult:
        base_plan = resolve_join_plan(self._db, query, join_algorithm="hash")
        left_stats = self._get_stats(base_plan.left_name)
        right_stats = self._get_stats(base_plan.right_name)
        stats_map = {base_plan.left_name: left_stats, base_plan.right_name: right_stats}

        left_n = left_stats.row_count
        right_n = right_stats.row_count
        left_ndv = max(1, left_stats.columns[base_plan.left_key].distinct_count) if left_n else 1
        right_ndv = max(1, right_stats.columns[base_plan.right_key].distinct_count) if right_n else 1
        join_rows = (left_n * right_n) / max(left_ndv, right_ndv) if (left_n and right_n) else 0.0
        avg_right_matches = (right_n / right_ndv) if right_n else 0.0
        post_sel = _estimate_multi_table_selectivity(base_plan.qualified_where, stats_map)
        est_rows = round(join_rows * post_sel, 2)

        left_pages = self._effective_pages(left_stats, set(base_plan.left_read_cols))
        right_pages = self._effective_pages(right_stats, set(base_plan.right_read_cols))

        def _desc(algo: str) -> str:
            kind = (
                self._db.index_manager.kind(base_plan.right_name, base_plan.right_key)
                if algo == "index_nested_loop"
                else None
            )
            plan_copy = type(base_plan)(
                left_name=base_plan.left_name,
                right_name=base_plan.right_name,
                left_key=base_plan.left_key,
                right_key=base_plan.right_key,
                algorithm=algo,
                right_index_kind=kind,
                output_specs=base_plan.output_specs,
                left_read_cols=base_plan.left_read_cols,
                right_read_cols=base_plan.right_read_cols,
                qualified_where=base_plan.qualified_where,
                has_explicit_projection=base_plan.has_explicit_projection,
            )
            return format_join_plan(plan_copy)

        candidates: list[PlanCandidate] = [
            PlanCandidate(
                plan_type="nested_loop",
                description=_desc("nested_loop"),
                estimated_rows=est_rows,
                estimated_cost=round(
                    (left_pages + right_pages) * PAGE_IO_COST
                    + left_n * right_n * NLJ_COMPARE_COST,
                    4,
                ),
                details={"left_rows": left_n, "right_rows": right_n, "post_selectivity": round(post_sel, 4)},
            ),
            PlanCandidate(
                plan_type="hash",
                description=_desc("hash"),
                estimated_rows=est_rows,
                estimated_cost=round(
                    (left_pages + right_pages) * PAGE_IO_COST
                    + right_n * HASH_BUILD_COST
                    + left_n * HASH_PROBE_COST,
                    4,
                ),
                details={"left_rows": left_n, "right_rows": right_n, "post_selectivity": round(post_sel, 4)},
            ),
        ]

        if self._db.index_manager.has_index(base_plan.right_name, base_plan.right_key):
            kind = self._db.index_manager.kind(base_plan.right_name, base_plan.right_key)
            candidates.append(
                PlanCandidate(
                    plan_type="index_nested_loop",
                    description=_desc("index_nested_loop"),
                    estimated_rows=est_rows,
                    estimated_cost=round(
                        left_pages * PAGE_IO_COST
                        + left_n * (INDEX_LOOKUP_COST + avg_right_matches * INDEX_FETCH_COST),
                        4,
                    ),
                    details={
                        "index_kind": kind,
                        "avg_right_matches": round(avg_right_matches, 2),
                        "post_selectivity": round(post_sel, 4),
                    },
                )
            )

        ordered = tuple(sorted(candidates, key=lambda c: c.estimated_cost))
        return OptimizationResult(
            selected=ordered[0],
            candidates=ordered,
            stats_used=stats_map,
        )

    def optimize(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> OptimizationResult:
        """Parse, validate, estimate costs for all valid candidate plans, and pick the cheapest."""
        validate_batch_size(batch_size)
        query = parse_select(sql)
        if params is not None:
            query = bind_parameters(query, params)
        if query.join is not None:
            return self._optimize_join(query)
        return self._optimize_single_table(query, batch_size=batch_size)

    def execute_plan(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        force_plan: str | None = None,
        txn: Any = None,
    ) -> ExecutionReport:
        """Execute a query using the optimizer's selected (or forced) plan and record actual cost."""
        opt = self.optimize(sql, params=params, batch_size=batch_size)
        chosen = opt.selected
        if force_plan is not None:
            match = next((c for c in opt.candidates if c.plan_type == force_plan), None)
            if match is None:
                valid = [c.plan_type for c in opt.candidates]
                raise ValidationError(
                    f"Plan {force_plan!r} is not valid for this query; valid plans: {valid}"
                )
            chosen = match
            opt = OptimizationResult(
                selected=chosen,
                candidates=opt.candidates,
                stats_used=opt.stats_used,
            )

        query = bind_parameters(parse_select(sql), params)
        self._db._acquire_read_locks(query, txn)
        reads_before = self._db.pool.stats.disk_reads
        hits_before = self._db.pool.stats.hits
        start = time.perf_counter()

        with self._db._latch:
            snap = self._db.txn.snapshot_for(txn)
            use_mvcc = len(self._db.txn.versions) > 0
            if query.join is not None:
                output_cols, rows, plan_str = execute_join(
                    self._db, query, join_algorithm=chosen.plan_type, snapshot=snap
                )
                table_label = f"{query.table} JOIN {query.join.table}"
            else:
                table = self._db._get_table(query.table)
                output_cols = self._db._validate_query_columns(table, query)
                is_vec = chosen.plan_type == "vectorized_scan"
                use_idx = chosen.plan_type in {"index_lookup", "index_range_scan"}
                rows = self._db._run_select(
                    table,
                    query,
                    output_cols,
                    vectorized=is_vec,
                    batch_size=batch_size,
                    use_index=use_idx,
                    snapshot=snap,
                )
                table_label = query.table
                plan_str = (
                    self._db._format_plan(table, query, vectorized=False, batch_size=batch_size)
                    if use_mvcc and is_vec
                    else chosen.description
                )

        elapsed = time.perf_counter() - start
        reads_delta = self._db.pool.stats.disk_reads - reads_before
        hits_delta = self._db.pool.stats.hits - hits_before

        return ExecutionReport(
            result=QueryResult(
                columns=output_cols,
                rows=rows,
                table=table_label,
                plan=plan_str,
            ),
            optimization=opt,
            actual_rows=len(rows),
            actual_elapsed_seconds=elapsed,
            buffer_reads_delta=reads_delta,
            buffer_hits_delta=hits_delta,
        )
