"""INNER JOIN algorithms over Smart Retail DB storage and secondary indexes."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Sequence

from .interfaces import (
    ColumnNotFoundError,
    IndexAccessProtocol,
    TableNotFoundError,
    TableStorageProtocol,
    ValidationError,
)
from .query import (
    Comparison,
    Expr,
    LogicalOp,
    NotOp,
    SelectQuery,
    _is_bool_num_mismatch,
    evaluate_where,
    format_expr,
)
from .vectorized import DEFAULT_BATCH_SIZE, validate_batch_size

if TYPE_CHECKING:
    from .engine import SmartRetailDB

VALID_JOIN_ALGORITHMS = frozenset({"auto", "nested_loop", "hash", "index_nested_loop"})


def _join_keys_equal(left_val: Any, right_val: Any) -> bool:
    """SQL equality semantics for join keys: NULL never matches, bool != int."""
    if left_val is None or right_val is None:
        return False
    if _is_bool_num_mismatch(left_val, right_val):
        return False
    return left_val == right_val


def _hash_key(value: Any) -> tuple[bool, Any]:
    """Keep booleans distinct from integers while preserving int == float hashing."""
    return (type(value) is bool, value)


def nested_loop_join(
    left_rows: Sequence[dict[str, Any]],
    right_rows: Sequence[dict[str, Any]],
    left_key: str,
    right_key: str,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Classic O(N * M) nested-loop INNER JOIN on key equality."""
    matches: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for lrow in left_rows:
        lval = lrow.get(left_key)
        if lval is None:
            continue
        for rrow in right_rows:
            if _join_keys_equal(lval, rrow.get(right_key)):
                matches.append((lrow, rrow))
    return matches


def hash_join(
    left_rows: Sequence[dict[str, Any]],
    right_rows: Sequence[dict[str, Any]],
    left_key: str,
    right_key: str,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """O(N + M) in-memory hash INNER JOIN (build on right, probe with left)."""
    if not left_rows or not right_rows:
        return []
    buckets: dict[tuple[bool, Any], list[dict[str, Any]]] = {}
    for rrow in right_rows:
        rval = rrow.get(right_key)
        if rval is None:
            continue
        buckets.setdefault(_hash_key(rval), []).append(rrow)

    matches: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for lrow in left_rows:
        lval = lrow.get(left_key)
        if lval is None:
            continue
        for rrow in buckets.get(_hash_key(lval), ()):
            if _join_keys_equal(lval, rrow.get(right_key)):
                matches.append((lrow, rrow))
    return matches


def vectorized_hash_join(
    left_table: TableStorageProtocol,
    right_table: TableStorageProtocol,
    left_key: str,
    right_key: str,
    left_cols: Sequence[str] | None = None,
    right_cols: Sequence[str] | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Batch-oriented hash INNER JOIN streaming columnar batches from iter_batches()."""
    validate_batch_size(batch_size)
    r_cols = list(right_cols) if right_cols is not None else list(right_table.fields)
    if right_key not in r_cols:
        r_cols.append(right_key)
    l_cols = list(left_cols) if left_cols is not None else list(left_table.fields)
    if left_key not in l_cols:
        l_cols.append(left_key)

    buckets: dict[tuple[bool, Any], list[dict[str, Any]]] = {}
    for rbatch in right_table.iter_batches(columns=r_cols, batch_size=batch_size):
        rkeys = rbatch.get(right_key, [])
        if not rkeys:
            continue
        rvecs = [rbatch[col] for col in r_cols]
        for idx, rval in enumerate(rkeys):
            if rval is None:
                continue
            rrow = {col: rvecs[c_idx][idx] for c_idx, col in enumerate(r_cols)}
            buckets.setdefault(_hash_key(rval), []).append(rrow)

    if not buckets:
        return []

    matches: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for lbatch in left_table.iter_batches(columns=l_cols, batch_size=batch_size):
        lkeys = lbatch.get(left_key, [])
        if not lkeys:
            continue
        lvecs = [lbatch[col] for col in l_cols]
        # Probe the key vector first; materialize left row dicts only on hits.
        for idx, lval in enumerate(lkeys):
            if lval is None:
                continue
            bucket = buckets.get(_hash_key(lval))
            if not bucket:
                continue
            lrow = {col: lvecs[c_idx][idx] for c_idx, col in enumerate(l_cols)}
            for rrow in bucket:
                if _join_keys_equal(lval, rrow.get(right_key)):
                    matches.append((lrow, rrow))
    return matches


def index_nested_loop_join(
    left_table: TableStorageProtocol,
    right_table: TableStorageProtocol,
    right_table_name: str,
    left_key: str,
    right_key: str,
    index_manager: IndexAccessProtocol,
    left_cols: Sequence[str] | None = None,
    right_cols: Sequence[str] | None = None,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Index nested-loop INNER JOIN probing a secondary index on the right table."""
    if not index_manager.has_index(right_table_name, right_key):
        raise ValidationError(
            f"index_nested_loop requires an index on {right_table_name}.{right_key}"
        )
    matches: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for _, lrow in left_table.iter_records(columns=left_cols):
        lval = lrow.get(left_key)
        if lval is None:
            continue
        locators = index_manager.search(right_table_name, right_key, lval) or []
        seen: set[tuple[int, int]] = set()
        for loc in locators:
            loc_key = (int(loc[0]), int(loc[1]))
            if loc_key in seen:
                continue
            seen.add(loc_key)
            try:
                rrow = right_table.get_record(loc_key)
            except (KeyError, IndexError):
                continue
            if _join_keys_equal(lval, rrow.get(right_key)):
                if right_cols is not None:
                    rrow = {col: rrow[col] for col in right_cols}
                matches.append((lrow, rrow))
    return matches


def choose_join_algorithm(
    index_manager: IndexAccessProtocol,
    right_table_name: str,
    right_key: str,
    requested: str = "auto",
) -> str:
    """Resolve 'auto' to index_nested_loop (if right key is indexed) or hash join."""
    algo = requested.lower() if isinstance(requested, str) else ""
    if algo not in VALID_JOIN_ALGORITHMS:
        raise ValidationError(
            f"Unsupported join_algorithm {requested!r}; expected one of {sorted(VALID_JOIN_ALGORITHMS)}"
        )
    if algo == "auto":
        return "index_nested_loop" if index_manager.has_index(right_table_name, right_key) else "hash"
    if algo == "index_nested_loop" and not index_manager.has_index(right_table_name, right_key):
        raise ValidationError(
            f"index_nested_loop requires an index on {right_table_name}.{right_key}"
        )
    return algo


@dataclass(frozen=True)
class JoinPlan:
    """Resolved column references, read projections, and algorithm for an INNER JOIN."""

    left_name: str
    right_name: str
    left_key: str
    right_key: str
    algorithm: str
    right_index_kind: str | None
    output_specs: tuple[tuple[str, str, str], ...]  # (output_name, table_name, col_name)
    left_read_cols: tuple[str, ...]
    right_read_cols: tuple[str, ...]
    qualified_where: Expr | None
    has_explicit_projection: bool


def _resolve_column_ref(
    ref: str,
    left_name: str,
    left_fields: Sequence[str],
    right_name: str,
    right_fields: Sequence[str],
) -> tuple[str, str]:
    if "." in ref:
        tbl, col = ref.split(".", 1)
        if tbl == left_name:
            if col not in left_fields:
                raise ColumnNotFoundError(f"Unknown field {col!r} in table {left_name!r}")
            return left_name, col
        if tbl == right_name:
            if col not in right_fields:
                raise ColumnNotFoundError(f"Unknown field {col!r} in table {right_name!r}")
            return right_name, col
        raise TableNotFoundError(f"Unknown table {tbl!r} in JOIN query")

    in_left = ref in left_fields
    in_right = ref in right_fields
    if in_left and in_right:
        raise ValidationError(
            f"Ambiguous column {ref!r}; qualify it as {left_name}.{ref} or {right_name}.{ref}"
        )
    if in_left:
        return left_name, ref
    if in_right:
        return right_name, ref
    raise ColumnNotFoundError(f"Unknown field {ref!r} in JOIN tables {left_name!r}, {right_name!r}")


def _qualify_where(
    expr: Expr | None,
    resolve_fn,
    needed_left: list[str],
    needed_right: list[str],
    left_name: str,
) -> Expr | None:
    if expr is None:
        return None
    if isinstance(expr, Comparison):
        tbl, col = resolve_fn(expr.field)
        target = needed_left if tbl == left_name else needed_right
        if col not in target:
            target.append(col)
        return Comparison(field=f"{tbl}.{col}", op=expr.op, value=expr.value)
    if isinstance(expr, NotOp):
        return NotOp(expr=_qualify_where(expr.expr, resolve_fn, needed_left, needed_right, left_name))  # type: ignore[arg-type]
    return LogicalOp(
        op=expr.op,
        left=_qualify_where(expr.left, resolve_fn, needed_left, needed_right, left_name),  # type: ignore[arg-type]
        right=_qualify_where(expr.right, resolve_fn, needed_left, needed_right, left_name),  # type: ignore[arg-type]
    )


def resolve_join_plan(
    db: "SmartRetailDB",
    query: SelectQuery,
    join_algorithm: str = "auto",
) -> JoinPlan:
    if query.join is None:
        raise ValidationError("Query does not contain a JOIN clause")
    join = query.join
    left_name = query.table
    right_name = join.table
    left_table = db._get_table(left_name)
    right_table = db._get_table(right_name)
    if left_name == right_name:
        raise ValidationError("Self-joins without table aliases are not supported")

    def resolve(ref: str) -> tuple[str, str]:
        return _resolve_column_ref(ref, left_name, left_table.fields, right_name, right_table.fields)

    a_tbl, a_col = resolve(join.left_col)
    b_tbl, b_col = resolve(join.right_col)
    if a_tbl == b_tbl:
        raise ValidationError("JOIN ON condition must reference one column from each table")
    if a_tbl == left_name:
        left_key, right_key = a_col, b_col
    else:
        left_key, right_key = b_col, a_col

    algorithm = choose_join_algorithm(
        db.index_manager, right_name, right_key, requested=join_algorithm
    )
    right_index_kind = db.index_manager.kind(right_name, right_key) if algorithm == "index_nested_loop" else None

    if query.columns is None:
        output_specs = tuple(
            [(f"{left_name}.{c}", left_name, c) for c in left_table.fields]
            + [(f"{right_name}.{c}", right_name, c) for c in right_table.fields]
        )
        has_explicit_projection = False
    else:
        specs = []
        for ref in query.columns:
            tbl, col = resolve(ref)
            specs.append((ref, tbl, col))
        output_specs = tuple(specs)
        has_explicit_projection = True

    left_read: list[str] = [left_key]
    right_read: list[str] = [right_key]
    for _, tbl, col in output_specs:
        target = left_read if tbl == left_name else right_read
        if col not in target:
            target.append(col)

    qualified_where = _qualify_where(query.where, resolve, left_read, right_read, left_name)
    return JoinPlan(
        left_name=left_name,
        right_name=right_name,
        left_key=left_key,
        right_key=right_key,
        algorithm=algorithm,
        right_index_kind=right_index_kind,
        output_specs=output_specs,
        left_read_cols=tuple(left_read),
        right_read_cols=tuple(right_read),
        qualified_where=qualified_where,
        has_explicit_projection=has_explicit_projection,
    )


def format_join_plan(
    plan: JoinPlan,
    *,
    vectorized: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> str:
    """Format a readable EXPLAIN plan string for a resolved INNER JOIN."""
    if plan.algorithm == "nested_loop":
        label = "NESTED LOOP JOIN"
    elif plan.algorithm == "hash":
        label = f"VECTORIZED HASH JOIN (batch_size={batch_size})" if vectorized else "HASH JOIN"
    else:
        idx = f" ({plan.right_index_kind})" if plan.right_index_kind else ""
        label = f"INDEX NESTED LOOP JOIN{idx}"

    parts = [
        f"{label} {plan.left_name} INNER JOIN {plan.right_name} "
        f"ON {plan.left_name}.{plan.left_key} = {plan.right_name}.{plan.right_key}"
    ]
    if plan.qualified_where is not None:
        parts.append(f"FILTER {format_expr(plan.qualified_where)}")
    if plan.has_explicit_projection:
        cols = ", ".join(name for name, _, _ in plan.output_specs)
        parts.append(f"PROJECT ({cols})")
    return " ".join(parts)


def execute_join(
    db: "SmartRetailDB",
    query: SelectQuery,
    join_algorithm: str = "auto",
    *,
    vectorized: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
    snapshot: Any = None,
) -> tuple[tuple[str, ...], list[dict[str, Any]], str]:
    """Execute an INNER JOIN query and return (column_names, rows, plan_str)."""
    if vectorized:
        validate_batch_size(batch_size)
    plan = resolve_join_plan(db, query, join_algorithm=join_algorithm)
    left_table = db._get_table(plan.left_name)
    right_table = db._get_table(plan.right_name)
    use_mvcc = snapshot is not None and len(db.txn.versions) > 0

    if use_mvcc:
        left_rows = [
            row
            for loc, row in left_table.iter_records(columns=plan.left_read_cols)
            if db.txn.is_visible(plan.left_name, loc, snapshot)
        ]
        right_rows = [
            row
            for loc, row in right_table.iter_records(columns=plan.right_read_cols)
            if db.txn.is_visible(plan.right_name, loc, snapshot)
        ]
        actual_algo = "nested_loop" if plan.algorithm == "nested_loop" else "hash"
        if actual_algo == "nested_loop":
            pairs = nested_loop_join(left_rows, right_rows, plan.left_key, plan.right_key)
        else:
            pairs = hash_join(left_rows, right_rows, plan.left_key, plan.right_key)
        actual_plan = JoinPlan(
            left_name=plan.left_name,
            right_name=plan.right_name,
            left_key=plan.left_key,
            right_key=plan.right_key,
            algorithm=actual_algo,
            right_index_kind=None,
            output_specs=plan.output_specs,
            left_read_cols=plan.left_read_cols,
            right_read_cols=plan.right_read_cols,
            qualified_where=plan.qualified_where,
            has_explicit_projection=plan.has_explicit_projection,
        )
        plan_str = format_join_plan(actual_plan, vectorized=False, batch_size=batch_size)
    elif plan.algorithm == "index_nested_loop":
        pairs = index_nested_loop_join(
            left_table=left_table,
            right_table=right_table,
            right_table_name=plan.right_name,
            left_key=plan.left_key,
            right_key=plan.right_key,
            index_manager=db.index_manager,
            left_cols=plan.left_read_cols,
            right_cols=plan.right_read_cols,
        )
        plan_str = format_join_plan(plan, vectorized=vectorized, batch_size=batch_size)
    elif plan.algorithm == "hash" and vectorized:
        pairs = vectorized_hash_join(
            left_table=left_table,
            right_table=right_table,
            left_key=plan.left_key,
            right_key=plan.right_key,
            left_cols=plan.left_read_cols,
            right_cols=plan.right_read_cols,
            batch_size=batch_size,
        )
        plan_str = format_join_plan(plan, vectorized=vectorized, batch_size=batch_size)
    else:
        left_rows = [row for _, row in left_table.iter_records(columns=plan.left_read_cols)]
        right_rows = [row for _, row in right_table.iter_records(columns=plan.right_read_cols)]
        if plan.algorithm == "nested_loop":
            pairs = nested_loop_join(left_rows, right_rows, plan.left_key, plan.right_key)
        else:
            pairs = hash_join(left_rows, right_rows, plan.left_key, plan.right_key)
        plan_str = format_join_plan(plan, vectorized=vectorized, batch_size=batch_size)

    left_prefix = f"{plan.left_name}."
    right_prefix = f"{plan.right_name}."
    output_cols = tuple(out_name for out_name, _, _ in plan.output_specs)
    rows: list[dict[str, Any]] = []
    for lrow, rrow in pairs:
        merged: dict[str, Any] = {}
        for col, val in lrow.items():
            merged[left_prefix + col] = val
        for col, val in rrow.items():
            merged[right_prefix + col] = val
        if evaluate_where(plan.qualified_where, merged):
            rows.append({out_name: merged[f"{tbl}.{col}"] for out_name, tbl, col in plan.output_specs})

    return output_cols, rows, plan_str
