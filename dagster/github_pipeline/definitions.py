"""Top-level Dagster Definitions object for the github_pipeline code location."""
from __future__ import annotations

import os

from dagster import Definitions, EnvVar

from github_pipeline.assets.embeddings.generate import (
    create_qdrant_collections,
    upsert_commit_embeddings,
    upsert_repo_embeddings,
    upsert_user_embeddings,
)
from github_pipeline.assets.github.commits import github_commits
from github_pipeline.assets.github.repositories import github_repositories
from github_pipeline.assets.github.users import github_users
from github_pipeline.assets.neo4j.populate import (
    populate_neo4j_nodes,
    populate_neo4j_relationships,
    setup_neo4j_schema,
)
from github_pipeline.assets.postgres.upsert import (
    upsert_commits,
    upsert_repositories,
    upsert_users,
)
from github_pipeline.jobs.pipeline import (
    embedding_refresh_job,
    full_pipeline_job,
    github_ingestion_job,
)
from github_pipeline.resources.github import GitHubResource
from github_pipeline.resources.neo4j import Neo4jResource
from github_pipeline.resources.postgres import PostgresResource
from github_pipeline.resources.qdrant import QdrantResource
from github_pipeline.schedules.daily import daily_ingestion_schedule

defs = Definitions(
    assets=[
        # GitHub ingestion
        github_users,
        github_repositories,
        github_commits,
        # Postgres persistence
        upsert_users,
        upsert_repositories,
        upsert_commits,
        # Embeddings
        create_qdrant_collections,
        upsert_repo_embeddings,
        upsert_commit_embeddings,
        upsert_user_embeddings,
        # Neo4j
        setup_neo4j_schema,
        populate_neo4j_nodes,
        populate_neo4j_relationships,
    ],
    jobs=[
        full_pipeline_job,
        github_ingestion_job,
        embedding_refresh_job,
    ],
    schedules=[
        daily_ingestion_schedule,
    ],
    resources={
        "github": GitHubResource(
            token=EnvVar("GITHUB_TOKEN"),
            org=EnvVar("GITHUB_ORG"),
            max_pages=int(os.getenv("GITHUB_MAX_PAGES", "10")),
        ),
        "postgres": PostgresResource(
            host=EnvVar("POSTGRES_HOST"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=EnvVar("POSTGRES_DB"),
            user=EnvVar("POSTGRES_USER"),
            password=EnvVar("POSTGRES_PASSWORD"),
        ),
        "qdrant": QdrantResource(
            host=EnvVar("QDRANT_HOST"),
            port=int(os.getenv("QDRANT_PORT", "6333")),
        ),
        "neo4j": Neo4jResource(
            uri=EnvVar("NEO4J_URI"),
            user=EnvVar("NEO4J_USER"),
            password=EnvVar("NEO4J_PASSWORD"),
        ),
    },
)
