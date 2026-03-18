"""Neo4j client for the MCP server."""
from __future__ import annotations

import os
from typing import Any

from neo4j import AsyncGraphDatabase


def _get_driver():
    return AsyncGraphDatabase.driver(
        os.environ.get("NEO4J_URI", "bolt://localhost:7687"),
        auth=(
            os.environ.get("NEO4J_USER", "neo4j"),
            os.environ.get("NEO4J_PASSWORD", "changeme"),
        ),
    )


async def run_cypher(
    query: str,
    params: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """
    Execute a read-only Cypher query against Neo4j and return results.

    Args:
        query:  A Cypher MATCH/RETURN statement.
        params: Optional parameter dict for the Cypher statement.

    Returns:
        List of result dicts.

    Examples:
        await run_cypher("MATCH (u:User) RETURN u.login, u.name LIMIT 10")
        await run_cypher(
            "MATCH (r:Repository {language: $lang}) RETURN r.full_name LIMIT 20",
            {"lang": "Python"}
        )
    """
    params = params or {}
    driver = _get_driver()
    try:
        async with driver.session() as session:
            result = await session.run(query, parameters=params)
            records = [dict(r) async for r in result]
        return records
    finally:
        await driver.close()


async def get_datasource_info(name: str) -> dict[str, Any] | None:
    """Fetch DataSource node properties by name."""
    results = await run_cypher(
        "MATCH (ds:DataSource {name: $name}) RETURN properties(ds) AS props",
        {"name": name},
    )
    if results:
        return results[0].get("props")
    return None
