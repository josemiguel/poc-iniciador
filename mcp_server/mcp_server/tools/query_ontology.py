"""Tool 2: query_ontology — federated queries via the Neo4j ontology."""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field

from mcp_server.clients import neo4j as neo4j_client
from mcp_server.clients import postgres as pg_client
from mcp_server.clients import qdrant as qdrant_client


# ── Input model ───────────────────────────────────────────────────────────────

class QueryOntologyInput(BaseModel):
    """
    Input schema for the query_ontology tool.

    Use this tool to query the Neo4j virtual ontology instead of querying
    individual stores directly. It traverses relationships between entities,
    resolves which backing data stores hold the data, and returns a unified
    structured response.

    Examples:
      # Find all Python repositories owned by a specific user
      {
        "intent": "Find repositories owned by user octocat written in Python",
        "entity_types": ["Repository"],
        "relations": ["OWNS"],
        "filters": {"login": "octocat", "language": "Python"}
      }

      # Semantic search: find commits similar to a description, with full details
      {
        "intent": "Find commits related to fixing authentication bugs",
        "entity_types": ["Commit"],
        "relations": ["BELONGS_TO", "AUTHORED"],
        "semantic_query": "authentication bug fix security"
      }

      # Explore relationships between a user and their contributions
      {
        "intent": "What repositories did user torvalds contribute to?",
        "entity_types": ["User", "Repository", "Commit"],
        "relations": ["AUTHORED", "BELONGS_TO"],
        "filters": {"login": "torvalds"}
      }
    """
    intent: str = Field(
        description=(
            "Natural language description of what you are looking for. "
            "Used to build Cypher queries and guide federation."
        )
    )
    entity_types: list[str] = Field(
        description=(
            "One or more entity types to return: User, Repository, Commit. "
            "Example: [\"Repository\", \"Commit\"]"
        )
    )
    relations: Optional[list[str]] = Field(
        default=None,
        description=(
            "Relationship types to traverse: OWNS, AUTHORED, BELONGS_TO, "
            "HAS_EMBEDDING, STORED_IN. Example: [\"BELONGS_TO\", \"AUTHORED\"]"
        ),
    )
    filters: Optional[dict[str, Any]] = Field(
        default=None,
        description=(
            "Property filters to apply to entities (key = property name). "
            "Example: {\"language\": \"Python\", \"login\": \"octocat\"}"
        ),
    )
    semantic_query: Optional[str] = Field(
        default=None,
        description=(
            "Optional free-text for semantic (vector) search. When provided, "
            "Qdrant is searched first and matching IDs are used to filter Neo4j results. "
            "Example: 'fix memory leak in C++ parser'"
        ),
    )


# ── Helpers ───────────────────────────────────────────────────────────────────

_ENTITY_TO_COLLECTION = {
    "Repository": "github_repos",
    "Commit": "github_commits",
    "User": "github_users",
}

_ENTITY_TO_DATASOURCE = {
    "Repository": "postgres_repositories",
    "Commit": "postgres_commits",
    "User": "postgres_users",
}


def _build_cypher(
    entity_types: list[str],
    relations: list[str] | None,
    filters: dict[str, Any] | None,
    pg_id_whitelist: dict[str, list] | None = None,
) -> tuple[str, dict[str, Any]]:
    """
    Dynamically build a Cypher MATCH/RETURN query based on inputs.
    Returns (cypher_string, params_dict).
    """
    params: dict[str, Any] = {}
    match_clauses: list[str] = []
    where_clauses: list[str] = []
    return_parts: list[str] = []

    primary_type = entity_types[0]
    var = primary_type.lower()[0]  # e.g. "r" for Repository

    # Start: MATCH primary entity
    match_clauses.append(f"MATCH ({var}:{primary_type})")
    return_parts.append(f"{var}")

    # Add property filters on primary entity
    if filters:
        for i, (k, v) in enumerate(filters.items()):
            param_name = f"filter_{k}"
            where_clauses.append(f"{var}.{k} = ${param_name}")
            params[param_name] = v

    # Optionally restrict to semantic search results
    if pg_id_whitelist and primary_type in pg_id_whitelist:
        wl = pg_id_whitelist[primary_type]
        if wl:
            params["pg_id_whitelist"] = wl
            where_clauses.append(f"{var}.pg_id IN $pg_id_whitelist OR {var}.sha IN $pg_id_whitelist")

    # Traverse relations if specified
    if relations and len(entity_types) > 1:
        for i, rel in enumerate(relations[: len(entity_types) - 1]):
            next_type = entity_types[i + 1]
            next_var = next_type.lower()[0] + str(i + 1)
            match_clauses.append(
                f"MATCH ({var})-[:{rel}]-({next_var}:{next_type})"
            )
            return_parts.append(next_var)

    cypher = " ".join(match_clauses)
    if where_clauses:
        cypher += " WHERE " + " AND ".join(where_clauses)
    cypher += " RETURN " + ", ".join(f"properties({p}) AS {p}" for p in return_parts)
    cypher += " LIMIT 100"
    return cypher, params


async def _fetch_pg_details(
    entity_type: str,
    pg_ids: list[Any],
) -> list[dict[str, Any]]:
    """Fetch full Postgres records for a list of primary keys."""
    if not pg_ids:
        return []
    ds_name = _ENTITY_TO_DATASOURCE.get(entity_type)
    if not ds_name:
        return []

    ds = await neo4j_client.get_datasource_info(ds_name)
    if not ds:
        return []

    table = ds.get("table", entity_type.lower() + "s")
    key_col = ds.get("key_column", "id")

    placeholders = ", ".join(f"${i + 1}" for i in range(len(pg_ids)))
    sql = f"SELECT * FROM {table} WHERE {key_col} IN ({placeholders})"
    return await pg_client.run_query(sql, pg_ids)


# ── Tool implementation ───────────────────────────────────────────────────────

async def query_ontology(input: QueryOntologyInput) -> dict[str, Any]:
    """
    Query the Neo4j virtual ontology to find entities and their relationships,
    then federate to Postgres / Qdrant to enrich results.

    Workflow:
      1. If semantic_query is provided, search Qdrant first to get matching IDs.
      2. Build and execute a Cypher query using entity_types, relations, and filters.
      3. For each matched entity, fetch full records from Postgres.
      4. Return a unified response with entity data, relationships, and provenance.

    Returns a dict with keys:
      - intent: echoed from input
      - sources_consulted: list of data stores used
      - entities: dict of entity_type → list of full records
      - neo4j_graph: raw Neo4j results
    """
    sources_consulted: list[str] = ["neo4j"]
    pg_id_whitelist: dict[str, list] = {}

    # ── Step 1: Optional semantic search ─────────────────────────────────────
    if input.semantic_query:
        for entity_type in input.entity_types:
            collection = _ENTITY_TO_COLLECTION.get(entity_type)
            if collection:
                qdrant_results = qdrant_client.search(
                    collection=collection,
                    text=input.semantic_query,
                    limit=20,
                )
                sources_consulted.append(f"qdrant:{collection}")
                pg_ids = [r["payload"].get("postgres_id") for r in qdrant_results if r.get("payload")]
                if pg_ids:
                    pg_id_whitelist[entity_type] = pg_ids

    # ── Step 2: Cypher query against Neo4j ───────────────────────────────────
    cypher, params = _build_cypher(
        entity_types=input.entity_types,
        relations=input.relations,
        filters=input.filters,
        pg_id_whitelist=pg_id_whitelist if pg_id_whitelist else None,
    )
    neo4j_rows = await neo4j_client.run_cypher(cypher, params)

    # ── Step 3: Fetch full Postgres records ───────────────────────────────────
    enriched: dict[str, list[dict[str, Any]]] = {}
    primary_type = input.entity_types[0]
    primary_var = primary_type.lower()[0]

    # Collect pg_ids / shas from Neo4j results
    neo4j_ids = []
    for row in neo4j_rows:
        props = row.get(primary_var, {})
        pk = props.get("pg_id") or props.get("sha")
        if pk:
            neo4j_ids.append(pk)

    if neo4j_ids:
        pg_records = await _fetch_pg_details(primary_type, neo4j_ids)
        enriched[primary_type] = pg_records
        if pg_records:
            sources_consulted.append(f"postgres:{_ENTITY_TO_DATASOURCE.get(primary_type, primary_type.lower() + 's')}")

    return {
        "intent": input.intent,
        "sources_consulted": list(dict.fromkeys(sources_consulted)),  # deduplicated
        "entities": enriched,
        "neo4j_graph": neo4j_rows[:50],  # cap raw graph output
        "total_neo4j_matches": len(neo4j_rows),
    }
