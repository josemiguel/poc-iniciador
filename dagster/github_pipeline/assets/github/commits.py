"""Dagster asset: ingest commits for all ingested repositories."""
from __future__ import annotations

from dagster import AssetExecutionContext, asset

from github_pipeline.models.github import GitHubCommit, GitHubRepository
from github_pipeline.resources.github import GitHubResource


@asset(
    group_name="github",
    description="Fetch recent commits for every ingested repository.",
    compute_kind="github_api",
)
def github_commits(
    context: AssetExecutionContext,
    github: GitHubResource,
    github_repositories: list[GitHubRepository],
) -> list[GitHubCommit]:
    all_commits: list[GitHubCommit] = []
    for repo in github_repositories:
        commits = github.get_commits(
            repo_full_name=repo.full_name,
            repository_id=repo.id,
        )
        all_commits.extend(commits)
        context.log.info(f"[{repo.full_name}] {len(commits)} commits collected.")

    context.add_output_metadata({"total_commits": len(all_commits)})
    return all_commits
