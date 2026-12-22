"""Structured EXPLAIN query plan trees, ASCII visualization, and JSON/text export."""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from .interfaces import ValidationError
from .joins import resolve_join_plan
from .query import Comparison, bind_parameters, format_expr, parse_select
from .vectorized import DEFAULT_BATCH_SIZE

if TYPE_CHECKING:
    from .engine import SmartRetailDB

_JOIN_OPERATOR_NAMES = {
    "hash": "HashJoin",
    "nested_loop": "NestedLoopJoin",
    "index_nested_loop": "IndexNestedLoopJoin",
}


@dataclass(frozen=True)
class PlanNode:
    """Single operator node in a query execution plan tree."""

    operator: str
    details: dict[str, Any]
    estimated_rows: float | None = None
    estimated_cost: float | None = None
    children: tuple["PlanNode", ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "operator": self.operator,
            "details": dict(self.details),
            "estimated_rows": self.estimated_rows,
            "estimated_cost": self.estimated_cost,
            "children": [child.to_dict() for child in self.children],
        }


def _format_node_line(node: PlanNode) -> str:
    detail_str = ", ".join(f"{k}={v}" for k, v in node.details.items())
    head = f"{node.operator} ({detail_str})" if detail_str else node.operator
    metrics: list[str] = []
    if node.estimated_rows is not None:
        metrics.append(f"est_rows={node.estimated_rows}")
    if node.estimated_cost is not None:
        metrics.append(f"est_cost={node.estimated_cost}")
    return f"{head} [{', '.join(metrics)}]" if metrics else head


def format_plan_tree(node: PlanNode) -> str:
    """Render a PlanNode hierarchy as a readable, deterministic ASCII tree."""
    lines = [_format_node_line(node)]

    def _walk(children: tuple[PlanNode, ...], prefix: str) -> None:
        for idx, child in enumerate(children):
            is_last = idx == len(children) - 1
            connector = "└── " if is_last else "├── "
            lines.append(f"{prefix}{connector}{_format_node_line(child)}")
            next_prefix = prefix + ("    " if is_last else "│   ")
            _walk(child.children, next_prefix)

    _walk(node.children, "")
    return "\n".join(lines)


@dataclass(frozen=True)
class QueryPlan:
    """Complete EXPLAIN result with operator tree, cost summary, and alternatives."""

    sql: str
    root: PlanNode
    selected_plan_type: str
    estimated_rows: float
    estimated_cost: float
    alternatives: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "sql": self.sql,
            "selected_plan_type": self.selected_plan_type,
            "estimated_rows": self.estimated_rows,
            "estimated_cost": self.estimated_cost,
            "plan": self.root.to_dict(),
            "alternatives": [dict(alt) for alt in self.alternatives],
        }

    def to_tree(self) -> str:
        return format_plan_tree(self.root)

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    def export(self, path: str | Path, fmt: str = "json") -> Path:
        """Write the query plan to disk in a reproducible format ('json' or 'tree')."""
        normalized = fmt.lower()
        if normalized == "json":
            content = self.to_json() + "\n"
        elif normalized in {"tree", "text"}:
            content = self.to_tree() + "\n"
        else:
            raise ValidationError(
                f"Unsupported export format {fmt!r}; expected 'json', 'tree', or 'text'"
            )
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        return target


def build_query_plan(
    db: "SmartRetailDB",
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    force_plan: str | None = None,
) -> QueryPlan:
    """Build a read-only QueryPlan tree from the optimizer without modifying data."""
    query = parse_select(sql)
    if params is not None:
        query = bind_parameters(query, params)

    opt = db.optimize(sql, params=params, batch_size=batch_size)
    chosen = opt.selected
    if force_plan is not None:
        match = next((c for c in opt.candidates if c.plan_type == force_plan), None)
        if match is None:
            valid = [c.plan_type for c in opt.candidates]
            raise ValidationError(
                f"Plan {force_plan!r} is not valid for this query; valid plans: {valid}"
            )
        chosen = match

    if query.join is not None:
        join_info = resolve_join_plan(db, query, join_algorithm=chosen.plan_type)
        left_stats = opt.stats_used[join_info.left_name]
        right_stats = opt.stats_used[join_info.right_name]

        left_node = PlanNode(
            operator="TableScan",
            details={"table": join_info.left_name, "layout": left_stats.layout},
            estimated_rows=float(left_stats.row_count),
            estimated_cost=round(float(left_stats.page_count), 4),
        )
        if chosen.plan_type == "index_nested_loop":
            right_node = PlanNode(
                operator="IndexLookup",
                details={
                    "table": join_info.right_name,
                    "column": join_info.right_key,
                    "index": join_info.right_index_kind or "INDEX",
                },
                estimated_rows=chosen.details.get("avg_right_matches"),
                estimated_cost=None,
            )
        else:
            right_node = PlanNode(
                operator="TableScan",
                details={"table": join_info.right_name, "layout": right_stats.layout},
                estimated_rows=float(right_stats.row_count),
                estimated_cost=round(float(right_stats.page_count), 4),
            )

        node = PlanNode(
            operator=_JOIN_OPERATOR_NAMES[chosen.plan_type],
            details={
                "algorithm": chosen.plan_type,
                "on": f"{join_info.left_name}.{join_info.left_key} = {join_info.right_name}.{join_info.right_key}",
            },
            estimated_rows=chosen.estimated_rows,
            estimated_cost=chosen.estimated_cost,
            children=(left_node, right_node),
        )
        if join_info.qualified_where is not None:
            node = PlanNode(
                operator="Filter",
                details={"predicate": format_expr(join_info.qualified_where)},
                estimated_rows=chosen.estimated_rows,
                estimated_cost=chosen.estimated_cost,
                children=(node,),
            )
        if join_info.has_explicit_projection:
            node = PlanNode(
                operator="Projection",
                details={"columns": [name for name, _, _ in join_info.output_specs]},
                estimated_rows=chosen.estimated_rows,
                estimated_cost=chosen.estimated_cost,
                children=(node,),
            )
    else:
        stats = opt.stats_used[query.table]
        if chosen.plan_type == "index_lookup" and isinstance(query.where, Comparison):
            node = PlanNode(
                operator="IndexLookup",
                details={
                    "table": query.table,
                    "column": query.where.field,
                    "index": chosen.details.get("index_kind", "INDEX"),
                    "predicate": format_expr(query.where),
                },
                estimated_rows=chosen.estimated_rows,
                estimated_cost=chosen.estimated_cost,
            )
        elif chosen.plan_type == "index_range_scan" and isinstance(query.where, Comparison):
            node = PlanNode(
                operator="IndexRangeScan",
                details={
                    "table": query.table,
                    "column": query.where.field,
                    "index": chosen.details.get("index_kind", "INDEX"),
                    "predicate": format_expr(query.where),
                },
                estimated_rows=chosen.estimated_rows,
                estimated_cost=chosen.estimated_cost,
            )
        elif chosen.plan_type == "vectorized_scan":
            node = PlanNode(
                operator="VectorizedScan",
                details={
                    "table": query.table,
                    "layout": stats.layout,
                    "batch_size": batch_size,
                },
                estimated_rows=float(stats.row_count),
                estimated_cost=chosen.estimated_cost,
            )
            if query.where is not None:
                node = PlanNode(
                    operator="Filter",
                    details={"predicate": format_expr(query.where)},
                    estimated_rows=chosen.estimated_rows,
                    estimated_cost=chosen.estimated_cost,
                    children=(node,),
                )
        else:
            node = PlanNode(
                operator="TableScan",
                details={"table": query.table, "layout": stats.layout},
                estimated_rows=float(stats.row_count),
                estimated_cost=chosen.estimated_cost,
            )
            if query.where is not None:
                node = PlanNode(
                    operator="Filter",
                    details={"predicate": format_expr(query.where)},
                    estimated_rows=chosen.estimated_rows,
                    estimated_cost=chosen.estimated_cost,
                    children=(node,),
                )

        if query.columns is not None:
            node = PlanNode(
                operator="Projection",
                details={"columns": list(query.columns)},
                estimated_rows=chosen.estimated_rows,
                estimated_cost=chosen.estimated_cost,
                children=(node,),
            )

    alternatives = tuple(
        {
            "plan_type": c.plan_type,
            "estimated_rows": c.estimated_rows,
            "estimated_cost": c.estimated_cost,
            "selected": c.plan_type == chosen.plan_type,
        }
        for c in opt.candidates
    )
    return QueryPlan(
        sql=sql.strip(),
        root=node,
        selected_plan_type=chosen.plan_type,
        estimated_rows=chosen.estimated_rows,
        estimated_cost=chosen.estimated_cost,
        alternatives=alternatives,
    )
