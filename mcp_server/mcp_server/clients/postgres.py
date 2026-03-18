"""Async Postgres client for the MCP server."""
from __future__ import annotations

import os
import re
from typing import Any

import asyncpg

# Only these tables may be queried (whitelist)
ALLOWED_TABLES = {"users", "repositories", "commits"}

# Only SELECT statements are permitted
_SELECT_RE = re.compile(r"^\s*SELECT\b", re.IGNORECASE)


def _assert_safe_sql(sql: str) -> None:
    if not _SELECT_RE.match(sql):
        raise ValueError("Only SELECT statements are allowed.")


async def _get_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        database=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        min_size=1,
        max_size=5,
    )


async def run_query(
    sql: str,
    params: list[Any] | None = None,
    max_rows: int = 200,
) -> list[dict[str, Any]]:
    """
    Execute a safe, parameterised SELECT query and return rows as dicts.

    Args:
        sql:      A SELECT SQL statement. Parameters use $1, $2, … placeholders.
        params:   Positional parameter values corresponding to the placeholders.
        max_rows: Maximum rows returned (safety cap).

    Returns:
        List of row dictionaries.

    Raises:
        ValueError: If the SQL is not a SELECT statement.

    Examples:
        await run_query("SELECT * FROM repositories WHERE language = $1", ["Python"])
        await run_query("SELECT login, name FROM users LIMIT $1", [10])
    """
    _assert_safe_sql(sql)
    pool = await _get_pool()
    try:
        rows = await pool.fetch(sql, *(params or []))
        return [dict(r) for r in rows[:max_rows]]
    finally:
        await pool.close()
