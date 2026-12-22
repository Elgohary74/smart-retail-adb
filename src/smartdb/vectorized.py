"""Pure-Python vectorized batch execution for SELECT filtering and projection."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from .interfaces import ColumnNotFoundError, TableStorageProtocol, ValidationError
from .query import (
    Comparison,
    Expr,
    LogicalOp,
    NotOp,
    Parameter,
    SelectQuery,
    _is_bool_num_mismatch,
    referenced_columns,
)

DEFAULT_BATCH_SIZE = 256


def validate_batch_size(batch_size: int) -> int:
    """Validate that batch_size is a positive, non-boolean integer."""
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
        raise ValidationError("batch_size must be a positive integer")
    return batch_size


@dataclass
class RecordBatch:
    """Columnar batch of records represented as equal-length Python lists."""

    columns: dict[str, list[Any]]
    size: int

    def __post_init__(self) -> None:
        if isinstance(self.size, bool) or not isinstance(self.size, int) or self.size < 0:
            raise ValidationError("RecordBatch size must be a non-negative integer")
        for name, values in self.columns.items():
            if len(values) != self.size:
                raise ValidationError(
                    f"Column {name!r} has length {len(values)}, expected batch size {self.size}"
                )

    @classmethod
    def from_column_dict(cls, data: dict[str, list[Any]]) -> "RecordBatch":
        if not data:
            return cls(columns={}, size=0)
        first_len = len(next(iter(data.values())))
        return cls(columns=data, size=first_len)

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(self.columns.keys())

    def is_empty(self) -> bool:
        return self.size == 0

    def project(self, columns: Sequence[str]) -> "RecordBatch":
        """Return a new RecordBatch referencing only the requested columns."""
        projected: dict[str, list[Any]] = {}
        for col in columns:
            if col not in self.columns:
                raise ColumnNotFoundError(f"Unknown column {col!r} in RecordBatch")
            projected[col] = self.columns[col]
        return RecordBatch(columns=projected, size=self.size)

    def select(self, mask: list[bool | None]) -> "RecordBatch":
        """Keep only rows where mask[i] is True (NULL/None and False are dropped)."""
        if len(mask) != self.size:
            raise ValidationError(
                f"Selection mask has length {len(mask)}, expected batch size {self.size}"
            )
        indices = [i for i, keep in enumerate(mask) if keep is True]
        if len(indices) == self.size:
            return self
        if not indices:
            return RecordBatch(columns={name: [] for name in self.columns}, size=0)
        selected = {name: [values[i] for i in indices] for name, values in self.columns.items()}
        return RecordBatch(columns=selected, size=len(indices))

    def to_rows(self, columns: Sequence[str] | None = None) -> list[dict[str, Any]]:
        """Materialize the batch into a list of row dicts."""
        cols = tuple(self.columns.keys()) if columns is None else tuple(columns)
        for col in cols:
            if col not in self.columns:
                raise ColumnNotFoundError(f"Unknown column {col!r} in RecordBatch")
        if self.size == 0 or not cols:
            return []
        vecs = [self.columns[col] for col in cols]
        return [dict(zip(cols, row_vals)) for row_vals in zip(*vecs)]


def _eval_comparison_batch(expr: Comparison, batch: RecordBatch) -> list[bool | None]:
    if expr.field not in batch.columns:
        raise ColumnNotFoundError(f"Unknown column {expr.field!r} in RecordBatch")
    col = batch.columns[expr.field]
    op = expr.op

    if op == "IS NULL":
        return [v is None for v in col]
    if op == "IS NOT NULL":
        return [v is not None for v in col]

    right = expr.value
    if isinstance(right, Parameter):
        raise ValidationError(f"Unbound parameter {right} in query")
    if right is None:
        return [None] * batch.size

    right_is_bool = isinstance(right, bool)
    right_is_num = isinstance(right, (int, float)) and not right_is_bool

    if op == "=":
        return [
            None if v is None else (False if _is_bool_num_mismatch(v, right) else v == right)
            for v in col
        ]
    if op == "!=":
        return [
            None if v is None else (True if _is_bool_num_mismatch(v, right) else v != right)
            for v in col
        ]

    # Ordering operators (<, <=, >, >=) with NULL and type-mismatch checks.
    mask: list[bool | None] = []
    for v in col:
        if v is None:
            mask.append(None)
            continue
        if (right_is_bool and isinstance(v, (int, float)) and not isinstance(v, bool)) or (
            right_is_num and isinstance(v, bool)
        ):
            raise ValidationError(f"Cannot compare {v!r} and {right!r} with operator {op!r}")
        try:
            if op == "<":
                mask.append(v < right)
            elif op == "<=":
                mask.append(v <= right)
            elif op == ">":
                mask.append(v > right)
            elif op == ">=":
                mask.append(v >= right)
            else:
                raise ValidationError(f"Unsupported operator: {op!r}")
        except TypeError as exc:
            raise ValidationError(
                f"Cannot compare {v!r} and {right!r} with operator {op!r}"
            ) from exc
    return mask


def evaluate_batch_expr(expr: Expr, batch: RecordBatch) -> list[bool | None]:
    """Evaluate a WHERE AST over a RecordBatch using SQL 3-valued logic."""
    if isinstance(expr, Comparison):
        return _eval_comparison_batch(expr, batch)
    if isinstance(expr, NotOp):
        inner = evaluate_batch_expr(expr.expr, batch)
        return [None if v is None else (not v) for v in inner]

    left_mask = evaluate_batch_expr(expr.left, batch)
    right_mask = evaluate_batch_expr(expr.right, batch)
    if expr.op == "AND":
        return [
            False
            if (l is False or r is False)
            else (True if (l is True and r is True) else None)
            for l, r in zip(left_mask, right_mask)
        ]
    return [
        True
        if (l is True or r is True)
        else (False if (l is False and r is False) else None)
        for l, r in zip(left_mask, right_mask)
    ]


def filter_batch(batch: RecordBatch, where: Expr | None) -> RecordBatch:
    """Filter a RecordBatch using a WHERE expression (returns batch if where is None)."""
    if where is None or batch.is_empty():
        return batch
    return batch.select(evaluate_batch_expr(where, batch))


def execute_vectorized_scan(
    table: TableStorageProtocol,
    query: SelectQuery,
    output_cols: tuple[str, ...],
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> list[dict[str, Any]]:
    """Scan a table in columnar batches, apply vectorized filter & projection, return row dicts."""
    validate_batch_size(batch_size)
    read_cols = list(output_cols)
    for col in referenced_columns(query.where):
        if col not in read_cols:
            read_cols.append(col)

    results: list[dict[str, Any]] = []
    for raw_batch in table.iter_batches(columns=read_cols, batch_size=batch_size):
        batch = RecordBatch.from_column_dict(raw_batch)
        filtered = filter_batch(batch, query.where)
        if not filtered.is_empty():
            results.extend(filtered.project(output_cols).to_rows(output_cols))
    return results
