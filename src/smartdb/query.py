"""Parser, AST, parameter binder, and evaluator for SQL-like SELECT queries.

Declared grammar:
    query       := "SELECT" select_list "FROM" identifier [ join_clause ] [ "WHERE" expr ] [ ";" ]
    select_list := "*" | col_ref ( "," col_ref )*
    join_clause := [ "INNER" ] "JOIN" identifier "ON" col_ref "=" col_ref
    col_ref     := identifier [ "." identifier ]
    expr        := or_expr
    or_expr     := and_expr ( "OR" and_expr )*
    and_expr    := not_expr ( "AND" not_expr )*
    not_expr    := "NOT" not_expr | primary
    primary     := "(" expr ")" | comparison
    comparison  := col_ref comp_op value
                 | col_ref "IS" [ "NOT" ] "NULL"
    comp_op     := "=" | "!=" | "<>" | "<" | "<=" | ">" | ">="
    value       := literal | placeholder
    literal     := [ "-" ] number | string | "TRUE" | "FALSE" | "NULL" | "NONE"
    placeholder := "?" | ":" identifier
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from .interfaces import ValidationError

_RESERVED_KEYWORDS = frozenset(
    {
        "SELECT",
        "FROM",
        "INNER",
        "JOIN",
        "ON",
        "WHERE",
        "AND",
        "OR",
        "NOT",
        "IS",
        "NULL",
        "NONE",
        "TRUE",
        "FALSE",
    }
)
_TWO_CHAR_OPS = {"!=", "<>", "<=", ">="}
_ONE_CHAR_OPS = {"=", "<", ">"}
_PUNCT = {"(", ")", ",", ";", "*", "?", "."}


# ---------------------------------------------------------------------------
# AST nodes
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Parameter:
    """Placeholder in a WHERE clause (`?` positional or `:name` named)."""

    name: str | None = None
    index: int | None = None

    def __str__(self) -> str:
        return f":{self.name}" if self.name is not None else "?"


@dataclass(frozen=True)
class Comparison:
    """Single predicate comparing a column against a scalar literal or parameter."""

    field: str
    op: str  # "=", "!=", "<", "<=", ">", ">=", "IS NULL", "IS NOT NULL"
    value: Any = None


@dataclass(frozen=True)
class LogicalOp:
    """Binary boolean combination (`AND` or `OR`)."""

    op: str  # "AND" | "OR"
    left: "Expr"
    right: "Expr"


@dataclass(frozen=True)
class NotOp:
    """Unary boolean negation (`NOT`)."""

    expr: "Expr"


Expr = Comparison | LogicalOp | NotOp


@dataclass(frozen=True)
class JoinClause:
    """INNER JOIN ... ON left_col = right_col specification."""

    table: str
    left_col: str
    right_col: str
    join_type: str = "INNER"


@dataclass(frozen=True)
class SelectQuery:
    """Structured representation of a parsed SELECT query."""

    table: str
    columns: tuple[str, ...] | None = None  # None means SELECT *
    where: Expr | None = None
    join: JoinClause | None = None

    @property
    def field(self) -> str | None:
        if isinstance(self.where, Comparison) and self.where.op == "=":
            return self.where.field
        return None

    @property
    def value(self) -> Any:
        if isinstance(self.where, Comparison) and self.where.op == "=":
            return self.where.value
        return None


# ---------------------------------------------------------------------------
# Tokenizer
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Token:
    kind: str  # IDENT, NUMBER, STRING, OP, PUNCT, PARAM, MINUS, EOF
    value: str
    pos: int


def _tokenize(sql: str) -> list[_Token]:
    if not isinstance(sql, str) or not sql.strip():
        raise ValidationError("Query must be a non-empty string")
    tokens: list[_Token] = []
    n = len(sql)
    i = 0

    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue

        if ch in _PUNCT:
            tokens.append(_Token("PUNCT", ch, i))
            i += 1
            continue

        if i + 1 < n and sql[i : i + 2] in _TWO_CHAR_OPS:
            tokens.append(_Token("OP", sql[i : i + 2], i))
            i += 2
            continue

        if ch in _ONE_CHAR_OPS:
            tokens.append(_Token("OP", ch, i))
            i += 1
            continue

        if ch == "-":
            tokens.append(_Token("MINUS", "-", i))
            i += 1
            continue

        if ch == ":":
            start = i
            i += 1
            if i >= n or not (sql[i].isalpha() or sql[i] == "_"):
                raise ValidationError(f"Expected parameter name after ':' at position {start}")
            name_start = i
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(_Token("PARAM", sql[name_start:i], start))
            continue

        if ch in {"'", '"'}:
            quote = ch
            start = i
            i += 1
            chars: list[str] = []
            closed = False
            while i < n:
                cur = sql[i]
                if cur == "\\":
                    if i + 1 >= n:
                        raise ValidationError(f"Unterminated string literal at position {start}")
                    nxt = sql[i + 1]
                    if nxt in {"\\", "'", '"'}:
                        chars.append(nxt)
                    else:
                        chars.append("\\" + nxt)
                    i += 2
                    continue
                if cur == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        chars.append(quote)
                        i += 2
                        continue
                    closed = True
                    i += 1
                    break
                chars.append(cur)
                i += 1
            if not closed:
                raise ValidationError(f"Unterminated string literal at position {start}")
            tokens.append(_Token("STRING", "".join(chars), start))
            continue

        if ch.isdigit():
            start = i
            dots = 0
            while i < n and (sql[i].isdigit() or sql[i] == "."):
                if sql[i] == ".":
                    dots += 1
                    if dots > 1:
                        raise ValidationError(f"Invalid number literal at position {start}")
                i += 1
            num = sql[start:i]
            if num.endswith("."):
                raise ValidationError(f"Invalid number literal {num!r} at position {start}")
            tokens.append(_Token("NUMBER", num, start))
            continue

        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(_Token("IDENT", sql[start:i], start))
            continue

        raise ValidationError(f"Unexpected character {ch!r} at position {i}")

    tokens.append(_Token("EOF", "", n))
    return tokens


# ---------------------------------------------------------------------------
# Recursive-descent parser
# ---------------------------------------------------------------------------


class _SelectParser:
    def __init__(self, tokens: list[_Token]):
        self.tokens = tokens
        self.pos = 0
        self.next_param_index = 0

    def _peek(self) -> _Token:
        return self.tokens[self.pos]

    def _advance(self) -> _Token:
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def _match_keyword(self, keyword: str) -> bool:
        tok = self._peek()
        if tok.kind == "IDENT" and tok.value.upper() == keyword:
            self.pos += 1
            return True
        return False

    def _expect_keyword(self, keyword: str) -> _Token:
        tok = self._peek()
        if tok.kind == "IDENT" and tok.value.upper() == keyword:
            return self._advance()
        raise ValidationError(f"Expected keyword {keyword} at position {tok.pos}")

    def _expect_identifier(self, role: str) -> str:
        tok = self._peek()
        if tok.kind != "IDENT":
            raise ValidationError(f"Expected {role} identifier at position {tok.pos}")
        if tok.value.upper() in _RESERVED_KEYWORDS:
            raise ValidationError(
                f"Unexpected keyword {tok.value!r} where {role} identifier was expected"
            )
        self._advance()
        return tok.value

    def _parse_column_ref(self) -> str:
        first = self._expect_identifier("column")
        if self._peek().kind == "PUNCT" and self._peek().value == ".":
            self._advance()
            second = self._expect_identifier("column")
            return f"{first}.{second}"
        return first

    def _parse_join_clause(self) -> JoinClause:
        right_table = self._expect_identifier("table")
        self._expect_keyword("ON")
        left_col = self._parse_column_ref()
        tok = self._peek()
        if tok.kind != "OP" or tok.value != "=":
            raise ValidationError(f"JOIN ON supports only equality '=' at position {tok.pos}")
        self._advance()
        right_col = self._parse_column_ref()
        return JoinClause(table=right_table, left_col=left_col, right_col=right_col, join_type="INNER")

    def parse(self) -> SelectQuery:
        self._expect_keyword("SELECT")
        columns = self._parse_select_list()
        self._expect_keyword("FROM")
        table = self._expect_identifier("table")

        join: JoinClause | None = None
        if self._match_keyword("INNER"):
            self._expect_keyword("JOIN")
            join = self._parse_join_clause()
        elif self._match_keyword("JOIN"):
            join = self._parse_join_clause()

        where: Expr | None = None
        if self._match_keyword("WHERE"):
            where = self._parse_or()

        if self._peek().kind == "PUNCT" and self._peek().value == ";":
            self._advance()

        if self._peek().kind != "EOF":
            tok = self._peek()
            raise ValidationError(
                f"Unexpected token {tok.value!r} at position {tok.pos}"
            )
        return SelectQuery(table=table, columns=columns, where=where, join=join)

    def _parse_select_list(self) -> tuple[str, ...] | None:
        tok = self._peek()
        if tok.kind == "PUNCT" and tok.value == "*":
            self._advance()
            return None
        cols = [self._parse_column_ref()]
        while self._peek().kind == "PUNCT" and self._peek().value == ",":
            self._advance()
            cols.append(self._parse_column_ref())
        return tuple(cols)

    def _parse_or(self) -> Expr:
        expr = self._parse_and()
        while self._match_keyword("OR"):
            expr = LogicalOp(op="OR", left=expr, right=self._parse_and())
        return expr

    def _parse_and(self) -> Expr:
        expr = self._parse_not()
        while self._match_keyword("AND"):
            expr = LogicalOp(op="AND", left=expr, right=self._parse_not())
        return expr

    def _parse_not(self) -> Expr:
        if self._match_keyword("NOT"):
            return NotOp(expr=self._parse_not())
        return self._parse_primary()

    def _parse_primary(self) -> Expr:
        tok = self._peek()
        if tok.kind == "PUNCT" and tok.value == "(":
            self._advance()
            expr = self._parse_or()
            closing = self._peek()
            if closing.kind != "PUNCT" or closing.value != ")":
                raise ValidationError(f"Expected ')' at position {closing.pos}")
            self._advance()
            return expr
        return self._parse_comparison()

    def _parse_comparison(self) -> Comparison:
        field = self._parse_column_ref()
        if self._match_keyword("IS"):
            is_not = self._match_keyword("NOT")
            self._expect_keyword("NULL")
            return Comparison(field=field, op="IS NOT NULL" if is_not else "IS NULL")

        tok = self._peek()
        if tok.kind != "OP":
            raise ValidationError(
                f"Expected comparison operator after column {field!r} at position {tok.pos}"
            )
        op = self._advance().value
        if op == "<>":
            op = "!="
        value = self._parse_value()
        return Comparison(field=field, op=op, value=value)

    def _parse_value(self) -> Any:
        tok = self._peek()
        if tok.kind == "PUNCT" and tok.value == "?":
            self._advance()
            idx = self.next_param_index
            self.next_param_index += 1
            return Parameter(index=idx)
        if tok.kind == "PARAM":
            self._advance()
            return Parameter(name=tok.value)
        if tok.kind == "STRING":
            self._advance()
            return tok.value
        if tok.kind == "MINUS":
            self._advance()
            num_tok = self._peek()
            if num_tok.kind != "NUMBER":
                raise ValidationError(f"Expected number after '-' at position {tok.pos}")
            self._advance()
            raw = "-" + num_tok.value
            return float(raw) if "." in raw else int(raw)
        if tok.kind == "NUMBER":
            self._advance()
            return float(tok.value) if "." in tok.value else int(tok.value)
        if tok.kind == "IDENT":
            upper = tok.value.upper()
            if upper == "TRUE":
                self._advance()
                return True
            if upper == "FALSE":
                self._advance()
                return False
            if upper in {"NULL", "NONE"}:
                self._advance()
                return None
        raise ValidationError(f"Expected literal or parameter at position {tok.pos}")


def parse_select(sql: str) -> SelectQuery:
    """Parse a SQL-like SELECT query string into a SelectQuery AST."""
    return _SelectParser(_tokenize(sql)).parse()


# ---------------------------------------------------------------------------
# Parameter binding
# ---------------------------------------------------------------------------


def _validate_scalar(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise ValidationError(
        f"Parameter value must be a scalar (None, bool, int, float, str); got {type(value).__name__}"
    )


def _collect_parameters(expr: Expr | None) -> list[Parameter]:
    if expr is None:
        return []
    if isinstance(expr, Comparison):
        return [expr.value] if isinstance(expr.value, Parameter) else []
    if isinstance(expr, NotOp):
        return _collect_parameters(expr.expr)
    return _collect_parameters(expr.left) + _collect_parameters(expr.right)


def _replace_parameters(expr: Expr | None, resolver) -> Expr | None:
    if expr is None:
        return None
    if isinstance(expr, Comparison):
        if isinstance(expr.value, Parameter):
            return Comparison(field=expr.field, op=expr.op, value=resolver(expr.value))
        return expr
    if isinstance(expr, NotOp):
        return NotOp(expr=_replace_parameters(expr.expr, resolver))  # type: ignore[arg-type]
    return LogicalOp(
        op=expr.op,
        left=_replace_parameters(expr.left, resolver),  # type: ignore[arg-type]
        right=_replace_parameters(expr.right, resolver),  # type: ignore[arg-type]
    )


def bind_parameters(
    query: SelectQuery,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
) -> SelectQuery:
    """Safely bind positional (`?`) or named (`:name`) parameters into a query AST."""
    placeholders = _collect_parameters(query.where)
    if not placeholders:
        if params is None:
            return query
        if isinstance(params, (list, tuple, dict)):
            if len(params) == 0:
                return query
            raise ValidationError("Query has no placeholders, but parameters were provided")
        raise ValidationError("params must be a sequence, dict, or None")

    positional = [p for p in placeholders if p.index is not None]
    named = [p for p in placeholders if p.name is not None]
    if positional and named:
        raise ValidationError("Cannot mix positional '?' and named ':name' placeholders")

    if positional:
        if not isinstance(params, (list, tuple)):
            raise ValidationError("Positional '?' placeholders require a list or tuple of params")
        if len(params) != len(positional):
            raise ValidationError(
                f"Expected {len(positional)} positional parameter(s), got {len(params)}"
            )
        bound = [_validate_scalar(v) for v in params]
        where = _replace_parameters(query.where, lambda p: bound[p.index])
        return SelectQuery(table=query.table, columns=query.columns, where=where, join=query.join)

    if not isinstance(params, dict):
        raise ValidationError("Named ':name' placeholders require a dict of params")
    missing = sorted({p.name for p in named if p.name not in params})  # type: ignore[misc]
    if missing:
        raise ValidationError(f"Missing named parameter(s): {', '.join(missing)}")
    bound_map = {p.name: _validate_scalar(params[p.name]) for p in named}  # type: ignore[index]
    where = _replace_parameters(query.where, lambda p: bound_map[p.name])
    return SelectQuery(table=query.table, columns=query.columns, where=where, join=query.join)


# ---------------------------------------------------------------------------
# Inspection & evaluation
# ---------------------------------------------------------------------------


def referenced_columns(expr: Expr | None) -> set[str]:
    """Return the set of column names referenced inside a WHERE expression."""
    if expr is None:
        return set()
    if isinstance(expr, Comparison):
        return {expr.field}
    if isinstance(expr, NotOp):
        return referenced_columns(expr.expr)
    return referenced_columns(expr.left) | referenced_columns(expr.right)


def format_expr(expr: Expr) -> str:
    """Format a WHERE AST node into a readable string for EXPLAIN plans."""
    if isinstance(expr, Comparison):
        if expr.op in {"IS NULL", "IS NOT NULL"}:
            return f"{expr.field} {expr.op}"
        val_str = str(expr.value) if isinstance(expr.value, Parameter) else repr(expr.value)
        return f"{expr.field} {expr.op} {val_str}"
    if isinstance(expr, NotOp):
        inner = format_expr(expr.expr)
        return f"NOT ({inner})" if isinstance(expr.expr, LogicalOp) else f"NOT {inner}"
    left = format_expr(expr.left)
    right = format_expr(expr.right)
    if isinstance(expr.left, LogicalOp) and expr.left.op != expr.op:
        left = f"({left})"
    if isinstance(expr.right, LogicalOp) and expr.right.op != expr.op:
        right = f"({right})"
    return f"{left} {expr.op} {right}"


def _is_bool_num_mismatch(left: Any, right: Any) -> bool:
    return (isinstance(left, bool) and isinstance(right, (int, float)) and not isinstance(right, bool)) or (
        isinstance(right, bool) and isinstance(left, (int, float)) and not isinstance(left, bool)
    )


def evaluate_expr(expr: Expr, row: dict[str, Any]) -> bool | None:
    """Evaluate a WHERE expression with SQL 3-valued logic (True, False, None)."""
    if isinstance(expr, Comparison):
        left = row.get(expr.field)
        if expr.op == "IS NULL":
            return left is None
        if expr.op == "IS NOT NULL":
            return left is not None

        right = expr.value
        if isinstance(right, Parameter):
            raise ValidationError(f"Unbound parameter {right} in query")
        if left is None or right is None:
            return None

        if _is_bool_num_mismatch(left, right):
            if expr.op == "=":
                return False
            if expr.op == "!=":
                return True
            raise ValidationError(f"Cannot compare {left!r} and {right!r} with operator {expr.op!r}")

        if expr.op == "=":
            return left == right
        if expr.op == "!=":
            return left != right
        try:
            if expr.op == "<":
                return left < right
            if expr.op == "<=":
                return left <= right
            if expr.op == ">":
                return left > right
            if expr.op == ">=":
                return left >= right
        except TypeError as exc:
            raise ValidationError(
                f"Cannot compare {left!r} and {right!r} with operator {expr.op!r}"
            ) from exc
        raise ValidationError(f"Unsupported operator: {expr.op!r}")

    if isinstance(expr, NotOp):
        inner = evaluate_expr(expr.expr, row)
        return None if inner is None else not inner

    left_val = evaluate_expr(expr.left, row)
    right_val = evaluate_expr(expr.right, row)
    if expr.op == "AND":
        if left_val is False or right_val is False:
            return False
        if left_val is True and right_val is True:
            return True
        return None
    if left_val is True or right_val is True:
        return True
    if left_val is False and right_val is False:
        return False
    return None


def evaluate_where(expr: Expr | None, row: dict[str, Any]) -> bool:
    """Return True if a row satisfies the WHERE expression (NULL evaluates to False)."""
    if expr is None:
        return True
    return evaluate_expr(expr, row) is True
