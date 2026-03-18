"""Dagster assets: persist GitHub data into Postgres."""
from __future__ import annotations

from dagster import AssetExecutionContext, asset

from github_pipeline.models.github import GitHubCommit, GitHubRepository, GitHubUser
from github_pipeline.resources.postgres import PostgresResource


@asset(
    group_name="postgres",
    description="Upsert GitHub users into Postgres.",
    compute_kind="postgres",
)
def upsert_users(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    github_users: list[GitHubUser],
) -> list[GitHubUser]:
    count = postgres.upsert_users(github_users)
    context.add_output_metadata({"upserted_count": count})
    return github_users


@asset(
    group_name="postgres",
    description="Upsert GitHub repositories into Postgres.",
    compute_kind="postgres",
)
def upsert_repositories(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    github_repositories: list[GitHubRepository],
) -> list[GitHubRepository]:
    count = postgres.upsert_repositories(github_repositories)
    context.add_output_metadata({"upserted_count": count})
    return github_repositories


@asset(
    group_name="postgres",
    description="Upsert GitHub commits into Postgres.",
    compute_kind="postgres",
)
def upsert_commits(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    github_commits: list[GitHubCommit],
) -> list[GitHubCommit]:
    count = postgres.upsert_commits(github_commits)
    context.add_output_metadata({"upserted_count": count})
    return github_commits
