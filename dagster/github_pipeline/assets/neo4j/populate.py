"""Dagster assets: build the Neo4j ontology graph."""
from __future__ import annotations

import os
from pathlib import Path

from dagster import AssetExecutionContext, asset

from github_pipeline.models.github import GitHubCommit, GitHubRepository, GitHubUser
from github_pipeline.resources.neo4j import Neo4jResource


@asset(
    group_name="neo4j",
    description=(
        "Run the Neo4j schema migration: constraints, indexes, and DataSource nodes. "
        "Must run before any entity nodes are created."
    ),
    compute_kind="neo4j",
)
def setup_neo4j_schema(
    context: AssetExecutionContext,
    neo4j: Neo4jResource,
) -> None:
    """Execute the Cypher schema file to set up constraints and DataSource nodes."""
    schema_path = Path(__file__).parents[5] / "migrations" / "neo4j" / "001_schema.cypher"
    if not schema_path.exists():
        context.log.warning(f"Schema file not found at {schema_path}, skipping.")
        return

    cypher_text = schema_path.read_text()
    # Split on semicolons to execute each statement separately
    statements = [s.strip() for s in cypher_text.split(";") if s.strip() and not s.strip().startswith("//")]

    with neo4j.get_driver() as driver:
        with driver.session() as session:
            for stmt in statements:
                if stmt:
                    session.run(stmt)

    context.log.info(f"Executed {len(statements)} Neo4j schema statement(s).")
    context.add_output_metadata({"statements_run": len(statements)})


@asset(
    group_name="neo4j",
    description="Create/merge User, Repository, and Commit nodes in Neo4j.",
    compute_kind="neo4j",
)
def populate_neo4j_nodes(
    context: AssetExecutionContext,
    neo4j: Neo4jResource,
    setup_neo4j_schema: None,
    upsert_users: list[GitHubUser],
    upsert_repositories: list[GitHubRepository],
    upsert_commits: list[GitHubCommit],
) -> None:
    """Merge all entity nodes into Neo4j."""
    with neo4j.get_driver() as driver:
        with driver.session() as session:
            # Users
            for user in upsert_users:
                session.run(
                    """
                    MERGE (u:User {pg_id: $pg_id})
                    SET u.login = $login,
                        u.name  = $name
                    """,
                    pg_id=user.id,
                    login=user.login,
                    name=user.name,
                )

            # Repositories
            for repo in upsert_repositories:
                session.run(
                    """
                    MERGE (r:Repository {pg_id: $pg_id})
                    SET r.full_name        = $full_name,
                        r.language         = $language,
                        r.stargazers_count = $stargazers_count
                    """,
                    pg_id=repo.id,
                    full_name=repo.full_name,
                    language=repo.language,
                    stargazers_count=repo.stargazers_count,
                )

            # Commits
            for commit in upsert_commits:
                session.run(
                    """
                    MERGE (c:Commit {sha: $sha})
                    SET c.author_login  = $author_login,
                        c.author_date   = $author_date,
                        c.repository_id = $repository_id
                    """,
                    sha=commit.sha,
                    author_login=commit.author_login,
                    author_date=commit.author_date.isoformat(),
                    repository_id=commit.repository_id,
                )

    context.add_output_metadata({
        "users": len(upsert_users),
        "repositories": len(upsert_repositories),
        "commits": len(upsert_commits),
    })


@asset(
    group_name="neo4j",
    description=(
        "Create all relationships in Neo4j: OWNS, AUTHORED, BELONGS_TO, "
        "STORED_IN, HAS_EMBEDDING."
    ),
    compute_kind="neo4j",
)
def populate_neo4j_relationships(
    context: AssetExecutionContext,
    neo4j: Neo4jResource,
    populate_neo4j_nodes: None,
    upsert_users: list[GitHubUser],
    upsert_repositories: list[GitHubRepository],
    upsert_commits: list[GitHubCommit],
) -> None:
    """Wire up all relationships and STORED_IN / HAS_EMBEDDING pointers."""
    with neo4j.get_driver() as driver:
        with driver.session() as session:

            # (User)-[:OWNS]->(Repository)
            for repo in upsert_repositories:
                session.run(
                    """
                    MATCH (u:User {pg_id: $owner_id}), (r:Repository {pg_id: $repo_id})
                    MERGE (u)-[:OWNS]->(r)
                    """,
                    owner_id=repo.owner_id,
                    repo_id=repo.id,
                )

            # (Commit)-[:BELONGS_TO]->(Repository)
            # (User)-[:AUTHORED]->(Commit)
            for commit in upsert_commits:
                session.run(
                    """
                    MATCH (c:Commit {sha: $sha}), (r:Repository {pg_id: $repo_id})
                    MERGE (c)-[:BELONGS_TO]->(r)
                    """,
                    sha=commit.sha,
                    repo_id=commit.repository_id,
                )
                if commit.author_login:
                    session.run(
                        """
                        MATCH (u:User {login: $login}), (c:Commit {sha: $sha})
                        MERGE (u)-[:AUTHORED]->(c)
                        """,
                        login=commit.author_login,
                        sha=commit.sha,
                    )

            # STORED_IN links to DataSource nodes (Postgres)
            for user in upsert_users:
                session.run(
                    """
                    MATCH (u:User {pg_id: $pg_id}), (ds:DataSource {name: 'postgres_users'})
                    MERGE (u)-[:STORED_IN]->(ds)
                    """,
                    pg_id=user.id,
                )
            for repo in upsert_repositories:
                session.run(
                    """
                    MATCH (r:Repository {pg_id: $pg_id}), (ds:DataSource {name: 'postgres_repositories'})
                    MERGE (r)-[:STORED_IN]->(ds)
                    """,
                    pg_id=repo.id,
                )
            for commit in upsert_commits:
                session.run(
                    """
                    MATCH (c:Commit {sha: $sha}), (ds:DataSource {name: 'postgres_commits'})
                    MERGE (c)-[:STORED_IN]->(ds)
                    """,
                    sha=commit.sha,
                )

            # HAS_EMBEDDING links to Qdrant DataSource nodes
            for user in upsert_users:
                session.run(
                    """
                    MATCH (u:User {pg_id: $pg_id}), (ds:DataSource {name: 'qdrant_github_users'})
                    MERGE (u)-[:HAS_EMBEDDING]->(ds)
                    """,
                    pg_id=user.id,
                )
            for repo in upsert_repositories:
                session.run(
                    """
                    MATCH (r:Repository {pg_id: $pg_id}), (ds:DataSource {name: 'qdrant_github_repos'})
                    MERGE (r)-[:HAS_EMBEDDING]->(ds)
                    """,
                    pg_id=repo.id,
                )
            for commit in upsert_commits:
                session.run(
                    """
                    MATCH (c:Commit {sha: $sha}), (ds:DataSource {name: 'qdrant_github_commits'})
                    MERGE (c)-[:HAS_EMBEDDING]->(ds)
                    """,
                    sha=commit.sha,
                )

    context.add_output_metadata({
        "owns_relationships": len(upsert_repositories),
        "belongs_to_relationships": len(upsert_commits),
    })
