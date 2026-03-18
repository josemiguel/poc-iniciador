"""Dagster asset: ingest GitHub org members."""
from __future__ import annotations

from dagster import AssetExecutionContext, asset

from github_pipeline.models.github import GitHubUser
from github_pipeline.resources.github import GitHubResource


@asset(
    group_name="github",
    description="Fetch all members of the configured GitHub organisation.",
    compute_kind="github_api",
)
def github_users(
    context: AssetExecutionContext,
    github: GitHubResource,
) -> list[GitHubUser]:
    users = github.get_org_members()
    context.add_output_metadata({"user_count": len(users)})
    return users
