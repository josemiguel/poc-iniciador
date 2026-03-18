"""Dagster asset: ingest GitHub org repositories."""
from __future__ import annotations

from dagster import AssetExecutionContext, asset

from github_pipeline.models.github import GitHubRepository
from github_pipeline.resources.github import GitHubResource


@asset(
    group_name="github",
    description="Fetch all repositories belonging to the configured GitHub organisation.",
    compute_kind="github_api",
)
def github_repositories(
    context: AssetExecutionContext,
    github: GitHubResource,
) -> list[GitHubRepository]:
    repos = github.get_repositories()
    context.add_output_metadata({"repo_count": len(repos)})
    return repos
