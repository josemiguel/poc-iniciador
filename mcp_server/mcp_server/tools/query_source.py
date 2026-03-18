"""Tool 1: query_source — direct queries against Postgres or Qdrant."""
from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

from mcp_server.clients import postgres as pg_client
from mcp_server.clients import qdrant as qdrant_client


# ── Input models ──────────────────────────────────────────────────────────────

class PostgresQuery(BaseModel):
    """Parameters for a Postgres SELECT query."""
    sql: str = Field(
        description=(
            "A parameterised SELECT SQL statement. "
            "Use $1, $2, … for positional parameters. "
            "Example: 'SELECT * FROM repositories WHERE language = $1 LIMIT 20'"
        )
    )
    params: list[Any] = Field(
        default_factory=list,
        description="Positional parameter values corresponding to $1, $2, … in the SQL.",
    )


class VectorQuery(BaseModel):
    """Parameters for a Qdrant vector search."""
    text: str = Field(
        description=(
            "Free-text query to embed and search semantically. "
            "Example: 'Python library for machine learning'"
        )
    )
    filters: Optional[dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional payload field filters as key-value pairs. "
            "Example: {\"entity_type\": \"repository\"}"
        ),
    )
    limit: int = Field(
        default=10,
        ge=1,
        le=50,
        description="Maximum number of results to return (1–50, default 10).",
    )


class QuerySourceInput(BaseModel):
    """
    Input schema for the query_source tool.

    Use this tool to run low-level, source-oriented queries directly against
    the underlying data stores (Postgres or Qdrant vector database).

    Examples:
      # Fetch the 10 most-starred Python repos
      {
        "source_type": "postgres",
        "target": "repositories",
        "query": {
          "sql": "SELECT full_name, stargazers_count FROM repositories WHERE language = $1 ORDER BY stargazers_count DESC LIMIT 10",
          "params": ["Python"]
        }
      }

      # Semantic search for commits about security fixes
      {
        "source_type": "vector_db",
        "target": "github_commits",
        "query": {
          "text": "fix security vulnerability authentication bypass",
          "limit": 5
        }
      }
    """
    source_type: Literal["postgres", "vector_db"] = Field(
        description="Data store to query: 'postgres' for SQL queries, 'vector_db' for semantic search."
    )
    target: str = Field(
        description=(
            "For postgres: table name (users | repositories | commits). "
            "For vector_db: collection name (github_users | github_repos | github_commits)."
        )
    )
    query: PostgresQuery | VectorQuery = Field(
        description="Query parameters. Shape depends on source_type."
    )


# ── Tool implementation ───────────────────────────────────────────────────────

async def query_source(input: QuerySourceInput) -> dict[str, Any]:
    """
    Run a direct query against Postgres (SQL) or Qdrant (vector search).

    For Postgres: executes a safe, parameterised SELECT and returns structured rows.
    For Qdrant: embeds the query text and returns results with similarity scores.

    Returns a dict with keys:
      - source_type: the store queried
      - target: table or collection name
      - count: number of results
      - results: list of rows (Postgres) or [{id, score, payload}] (Qdrant)
    """
    if input.source_type == "postgres":
        if not isinstance(input.query, PostgresQuery):
            raise ValueError("Postgres queries require 'sql' and optional 'params' fields.")
        rows = await pg_client.run_query(
            sql=input.query.sql,
            params=input.query.params or None,
        )
        return {
            "source_type": "postgres",
            "target": input.target,
            "count": len(rows),
            "results": rows,
        }

    # vector_db
    if not isinstance(input.query, VectorQuery):
        raise ValueError("Vector DB queries require a 'text' field.")
    results = qdrant_client.search(
        collection=input.target,
        text=input.query.text,
        filters=input.query.filters,
        limit=input.query.limit,
    )
    return {
        "source_type": "vector_db",
        "target": input.target,
        "count": len(results),
        "results": results,
    }
