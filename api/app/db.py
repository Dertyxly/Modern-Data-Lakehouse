from datetime import date
from typing import Any

import trino
from trino.dbapi import Connection

from app.config import settings


def get_connection() -> Connection:
    return trino.dbapi.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        catalog=settings.catalog,
        schema=settings.schema_name,
    )


def _build_where_clause(conditions: list[tuple[str, Any]]) -> tuple[str, list[Any]]:
    if not conditions:
        return "", []
    clauses = [sql_expr for sql_expr, _ in conditions]
    params = [val for _, val in conditions if val is not None]
    # На случай если у условия 2 параметра (например BETWEEN или пара дат)
    flat_params: list[Any] = []
    for _, val in conditions:
        if val is None:
            continue
        if isinstance(val, tuple):
            flat_params.extend(val)
        else:
            flat_params.append(val)
    return " WHERE " + " AND ".join(clauses), flat_params


def fetch_paginated(
    table: str,
    columns: list[str],
    order_by: str,
    conditions: list[tuple[str, Any]],
    limit: int,
    offset: int,
) -> tuple[list[dict[str, Any]], int]:
    full_table = f"{settings.catalog}.{settings.schema_name}.{table}"
    cols_sql = ", ".join(columns)
    where_sql, where_params = _build_where_clause(conditions)

    count_sql = f"SELECT COUNT(*) FROM {full_table}{where_sql}"
    data_sql = (
        f"SELECT {cols_sql} FROM {full_table}{where_sql} "
        f"ORDER BY {order_by} OFFSET ? LIMIT ?"
    )

    with get_connection() as conn:
        cur = conn.cursor()

        cur.execute(count_sql, where_params)
        total_row = cur.fetchone()
        total = int(total_row[0]) if total_row else 0

        cur.execute(data_sql, [*where_params, offset, limit])
        rows = cur.fetchall()
        col_names = [desc[0] for desc in cur.description]

    items = [dict(zip(col_names, row)) for row in rows]
    return items, total


def build_date_range_conditions(
    column: str,
    date_from: date | None,
    date_to: date | None,
) -> list[tuple[str, Any]]:
    conds: list[tuple[str, Any]] = []
    if date_from is not None:
        conds.append((f"{column} >= ?", date_from))
    if date_to is not None:
        conds.append((f"{column} <= ?", date_to))
    return conds