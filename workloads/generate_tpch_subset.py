"""Deterministic TPC-H subset generator, adapted queries, and reference evaluators."""
from __future__ import annotations

import argparse
import random
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from smartdb import SmartRetailDB

CUSTOMER_SCHEMA = [
    ("c_custkey", "INT", False),
    ("c_name", "STR", False),
    ("c_mktsegment", "STR", False),
    ("c_acctbal", "FLOAT", False),
]
ORDERS_SCHEMA = [
    ("o_orderkey", "INT", False),
    ("o_custkey", "INT", False),
    ("o_orderstatus", "STR", False),
    ("o_totalprice", "FLOAT", False),
    ("o_orderdate", "STR", False),
    ("o_shippriority", "INT", False),
]
LINEITEM_SCHEMA = [
    ("l_orderkey", "INT", False),
    ("l_partkey", "INT", False),
    ("l_quantity", "FLOAT", False),
    ("l_extendedprice", "FLOAT", False),
    ("l_discount", "FLOAT", False),
    ("l_shipdate", "STR", False),
    ("l_returnflag", "STR", False),
]
PART_SCHEMA = [
    ("p_partkey", "INT", False),
    ("p_name", "STR", False),
    ("p_brand", "STR", False),
    ("p_type", "STR", False),
    ("p_size", "INT", False),
    ("p_retailprice", "FLOAT", False),
]

TPCH_SCHEMAS = (
    ("Customer", CUSTOMER_SCHEMA),
    ("Orders", ORDERS_SCHEMA),
    ("Lineitem", LINEITEM_SCHEMA),
    ("Part", PART_SCHEMA),
)

TPCH_INDEXES = (
    ("Customer", "c_custkey"),
    ("Orders", "o_orderkey"),
    ("Orders", "o_custkey"),
    ("Lineitem", "l_shipdate"),
    ("Part", "p_partkey"),
)

# Adapted TPC-H subset expressible in Smart Retail DB's SQL-like grammar.
# Aggregates, GROUP BY, ORDER BY, arithmetic, subqueries, and 3+-way joins
# are intentionally excluded and documented in docs/ARCHITECTURE.md.
TPCH_QUERIES: tuple[tuple[str, str, str], ...] = (
    (
        "TPCH_Q6_FILTER",
        "SELECT l_orderkey, l_extendedprice, l_discount FROM Lineitem "
        "WHERE l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01' "
        "AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24",
        "Range + multi-predicate AND filter + projection (TPC-H Q6 scan stage)",
    ),
    (
        "TPCH_Q1_FILTER",
        "SELECT l_returnflag, l_quantity, l_extendedprice, l_discount FROM Lineitem "
        "WHERE l_shipdate <= '1998-09-02'",
        "Indexed date range filter + projection (TPC-H Q1 scan stage)",
    ),
    (
        "TPCH_Q19_FILTER",
        "SELECT p_partkey, p_brand, p_size, p_retailprice FROM Part "
        "WHERE (p_brand = 'Brand#12' AND p_size >= 1 AND p_size <= 5) "
        "OR (p_brand = 'Brand#23' AND p_size >= 1 AND p_size <= 10)",
        "Parenthesized OR/AND predicates + projection (TPC-H Q19 filter stage)",
    ),
    (
        "TPCH_Q3_JOIN",
        "SELECT Orders.o_orderkey, Orders.o_orderdate, Orders.o_shippriority, Customer.c_mktsegment "
        "FROM Orders INNER JOIN Customer ON Orders.o_custkey = Customer.c_custkey "
        "WHERE Customer.c_mktsegment = 'BUILDING' AND Orders.o_orderdate < '1995-03-15'",
        "Two-table INNER JOIN + post-join filter + qualified projection (TPC-H Q3 core join)",
    ),
    (
        "TPCH_Q12_JOIN",
        "SELECT Lineitem.l_orderkey, Orders.o_orderstatus, Lineitem.l_shipdate "
        "FROM Lineitem INNER JOIN Orders ON Lineitem.l_orderkey = Orders.o_orderkey "
        "WHERE Lineitem.l_shipdate >= '1994-01-01' AND Lineitem.l_shipdate < '1995-01-01'",
        "Fact-to-dimension INNER JOIN + date range filter (TPC-H Q12 core join)",
    ),
)

_SEGMENTS = ("BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD", "FURNITURE")
_BRANDS = ("Brand#12", "Brand#23", "Brand#34", "Brand#45")
_PART_TYPES = ("STANDARD ANODIZED TIN", "ECONOMY BURNISHED BRASS", "PROMO PLATED STEEL")
_ORDER_STATUSES = ("O", "F", "P")
_RETURN_FLAGS = ("R", "A", "N")
_START_DATE = date(1992, 1, 1)
_DATE_SPAN_DAYS = (date(1998, 12, 1) - _START_DATE).days


def _random_date(rng: random.Random) -> date:
    return _START_DATE + timedelta(days=rng.randint(0, _DATE_SPAN_DAYS))


def generate_tpch_subset(
    db_dir: str | Path,
    *,
    customers: int = 200,
    orders: int = 600,
    parts: int = 200,
    lineitems_per_order: int = 3,
    seed: int = 42,
    layout: str = "row",
    create_indexes: bool = True,
) -> dict[str, list[dict[str, Any]]]:
    """Generate a deterministic 4-table TPC-H subset inside SmartRetailDB and return raw rows."""
    rng = random.Random(seed)
    raw: dict[str, list[dict[str, Any]]] = {
        "Customer": [],
        "Orders": [],
        "Lineitem": [],
        "Part": [],
    }

    for cid in range(1, customers + 1):
        raw["Customer"].append(
            {
                "c_custkey": cid,
                "c_name": f"Customer#{cid:06d}",
                "c_mktsegment": rng.choice(_SEGMENTS),
                "c_acctbal": round(rng.uniform(-999.0, 9999.0), 2),
            }
        )

    for pid in range(1, parts + 1):
        raw["Part"].append(
            {
                "p_partkey": pid,
                "p_name": f"Part-{pid}",
                "p_brand": rng.choice(_BRANDS),
                "p_type": rng.choice(_PART_TYPES),
                "p_size": rng.randint(1, 50),
                "p_retailprice": round(rng.uniform(10.0, 2000.0), 2),
            }
        )

    part_prices = {p["p_partkey"]: p["p_retailprice"] for p in raw["Part"]}
    for oid in range(1, orders + 1):
        odate = _random_date(rng)
        order_total = 0.0
        for _ in range(lineitems_per_order):
            partkey = rng.randint(1, parts)
            qty = float(rng.randint(1, 50))
            ext_price = round(qty * part_prices[partkey], 2)
            discount = round(rng.randint(0, 10) * 0.01, 2)
            shipdate = min(date(1998, 12, 31), odate + timedelta(days=rng.randint(1, 120)))
            raw["Lineitem"].append(
                {
                    "l_orderkey": oid,
                    "l_partkey": partkey,
                    "l_quantity": qty,
                    "l_extendedprice": ext_price,
                    "l_discount": discount,
                    "l_shipdate": shipdate.isoformat(),
                    "l_returnflag": rng.choice(_RETURN_FLAGS),
                }
            )
            order_total += ext_price * (1.0 - discount)
        raw["Orders"].append(
            {
                "o_orderkey": oid,
                "o_custkey": rng.randint(1, customers),
                "o_orderstatus": rng.choice(_ORDER_STATUSES),
                "o_totalprice": round(order_total, 2),
                "o_orderdate": odate.isoformat(),
                "o_shippriority": rng.choice((0, 1, 2)),
            }
        )

    with SmartRetailDB(db_dir, buffer_frames=128) as db:
        for table_name, schema in TPCH_SCHEMAS:
            db.create_table(table_name, schema, layout=layout)
            for row in raw[table_name]:
                db.insert(table_name, row)
        if create_indexes:
            for table_name, col in TPCH_INDEXES:
                db.create_index(table_name, col, "BPLUS")
        db.analyze()

    return raw


def reference_result(query_name: str, raw: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Independent pure-Python reference evaluator for each adapted TPC-H query."""
    if query_name == "TPCH_Q6_FILTER":
        return [
            {
                "l_orderkey": r["l_orderkey"],
                "l_extendedprice": r["l_extendedprice"],
                "l_discount": r["l_discount"],
            }
            for r in raw["Lineitem"]
            if "1994-01-01" <= r["l_shipdate"] < "1995-01-01"
            and 0.05 <= r["l_discount"] <= 0.07
            and r["l_quantity"] < 24
        ]
    if query_name == "TPCH_Q1_FILTER":
        return [
            {
                "l_returnflag": r["l_returnflag"],
                "l_quantity": r["l_quantity"],
                "l_extendedprice": r["l_extendedprice"],
                "l_discount": r["l_discount"],
            }
            for r in raw["Lineitem"]
            if r["l_shipdate"] <= "1998-09-02"
        ]
    if query_name == "TPCH_Q19_FILTER":
        return [
            {
                "p_partkey": r["p_partkey"],
                "p_brand": r["p_brand"],
                "p_size": r["p_size"],
                "p_retailprice": r["p_retailprice"],
            }
            for r in raw["Part"]
            if (r["p_brand"] == "Brand#12" and 1 <= r["p_size"] <= 5)
            or (r["p_brand"] == "Brand#23" and 1 <= r["p_size"] <= 10)
        ]
    if query_name == "TPCH_Q3_JOIN":
        cust_by_id = {c["c_custkey"]: c for c in raw["Customer"]}
        rows = []
        for o in raw["Orders"]:
            c = cust_by_id.get(o["o_custkey"])
            if c is not None and c["c_mktsegment"] == "BUILDING" and o["o_orderdate"] < "1995-03-15":
                rows.append(
                    {
                        "Orders.o_orderkey": o["o_orderkey"],
                        "Orders.o_orderdate": o["o_orderdate"],
                        "Orders.o_shippriority": o["o_shippriority"],
                        "Customer.c_mktsegment": c["c_mktsegment"],
                    }
                )
        return rows
    if query_name == "TPCH_Q12_JOIN":
        orders_by_id = {o["o_orderkey"]: o for o in raw["Orders"]}
        rows = []
        for li in raw["Lineitem"]:
            o = orders_by_id.get(li["l_orderkey"])
            if o is not None and "1994-01-01" <= li["l_shipdate"] < "1995-01-01":
                rows.append(
                    {
                        "Lineitem.l_orderkey": li["l_orderkey"],
                        "Orders.o_orderstatus": o["o_orderstatus"],
                        "Lineitem.l_shipdate": li["l_shipdate"],
                    }
                )
        return rows
    raise ValueError(f"Unknown TPC-H subset query: {query_name}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a deterministic TPC-H subset database")
    parser.add_argument("--db", default="tpch_subset_data")
    parser.add_argument("--customers", type=int, default=200)
    parser.add_argument("--orders", type=int, default=600)
    parser.add_argument("--parts", type=int, default=200)
    parser.add_argument("--lineitems-per-order", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--layout", choices=["row", "column"], default="row")
    args = parser.parse_args()

    raw = generate_tpch_subset(
        args.db,
        customers=args.customers,
        orders=args.orders,
        parts=args.parts,
        lineitems_per_order=args.lineitems_per_order,
        seed=args.seed,
        layout=args.layout,
    )
    print(
        f"Generated TPC-H subset in {args.db} (seed={args.seed}, layout={args.layout}): "
        + ", ".join(f"{name}={len(rows)}" for name, rows in raw.items())
    )


if __name__ == "__main__":
    main()
