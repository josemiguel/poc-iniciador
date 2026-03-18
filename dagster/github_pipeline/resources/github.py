"""Dagster configurable resource for the GitHub REST API."""
from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Iterator, Optional

import requests
from dagster import ConfigurableResource, get_dagster_logger

from github_pipeline.models.github import GitHubCommit, GitHubRepository, GitHubUser


class GitHubResource(ConfigurableResource):
    """Authenticated GitHub REST API client with pagination and rate-limit handling."""

    token: str
    org: str
    max_pages: int = 10
    per_page: int = 100

    # ── Helpers ──────────────────────────────────────────────────────────────

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def _get(self, url: str, params: Optional[dict] = None) -> requests.Response:
        log = get_dagster_logger()
        params = params or {}
        while True:
            resp = requests.get(url, headers=self._headers(), params=params, timeout=30)
            if resp.status_code == 429 or (
                resp.status_code == 403
                and "rate limit" in resp.text.lower()
            ):
                retry_after = int(resp.headers.get("Retry-After", 60))
                log.warning(f"Rate limited. Sleeping {retry_after}s…")
                time.sleep(retry_after)
                continue
            resp.raise_for_status()
            return resp

    def _paginate(self, url: str, params: Optional[dict] = None) -> Iterator[dict]:
        """Yield all items across paginated responses."""
        params = {**(params or {}), "per_page": self.per_page, "page": 1}
        page = 1
        while page <= self.max_pages:
            resp = self._get(url, params={**params, "page": page})
            items = resp.json()
            if not items:
                break
            yield from items
            # GitHub uses Link header to indicate more pages
            if "next" not in resp.links:
                break
            page += 1

    # ── Public API ────────────────────────────────────────────────────────────

    def get_org_members(self) -> list[GitHubUser]:
        """Fetch all public members of the configured GitHub org."""
        log = get_dagster_logger()
        raw_members = list(self._paginate(
            f"https://api.github.com/orgs/{self.org}/members"
        ))
        log.info(f"Fetched {len(raw_members)} org member(s). Enriching user details…")

        users: list[GitHubUser] = []
        for member in raw_members:
            detail = self._get(
                f"https://api.github.com/users/{member['login']}"
            ).json()
            users.append(GitHubUser(
                id=detail["id"],
                login=detail["login"],
                name=detail.get("name"),
                email=detail.get("email"),
                bio=detail.get("bio"),
                company=detail.get("company"),
                location=detail.get("location"),
                avatar_url=detail["avatar_url"],
                html_url=detail["html_url"],
                public_repos=detail.get("public_repos", 0),
                followers=detail.get("followers", 0),
                following=detail.get("following", 0),
                created_at=datetime.fromisoformat(
                    detail["created_at"].replace("Z", "+00:00")
                ),
                updated_at=datetime.fromisoformat(
                    detail["updated_at"].replace("Z", "+00:00")
                ),
            ))
        return users

    def get_repositories(self) -> list[GitHubRepository]:
        """Fetch all repositories for the configured GitHub org."""
        log = get_dagster_logger()
        raw_repos = list(self._paginate(
            f"https://api.github.com/orgs/{self.org}/repos",
            params={"type": "all", "sort": "updated"},
        ))
        log.info(f"Fetched {len(raw_repos)} repo(s).")

        repos: list[GitHubRepository] = []
        for r in raw_repos:
            # Fetch topics separately (requires separate Accept header)
            topic_resp = self._get(
                f"https://api.github.com/repos/{r['full_name']}/topics"
            )
            topics = topic_resp.json().get("names", [])

            repos.append(GitHubRepository(
                id=r["id"],
                name=r["name"],
                full_name=r["full_name"],
                description=r.get("description"),
                html_url=r["html_url"],
                clone_url=r["clone_url"],
                language=r.get("language"),
                stargazers_count=r.get("stargazers_count", 0),
                forks_count=r.get("forks_count", 0),
                open_issues_count=r.get("open_issues_count", 0),
                topics=topics,
                owner_id=r["owner"]["id"],
                default_branch=r.get("default_branch", "main"),
                created_at=datetime.fromisoformat(
                    r["created_at"].replace("Z", "+00:00")
                ),
                updated_at=datetime.fromisoformat(
                    r["updated_at"].replace("Z", "+00:00")
                ),
                pushed_at=(
                    datetime.fromisoformat(r["pushed_at"].replace("Z", "+00:00"))
                    if r.get("pushed_at")
                    else None
                ),
            ))
        return repos

    def get_commits(
        self,
        repo_full_name: str,
        repository_id: int,
        since: Optional[datetime] = None,
    ) -> list[GitHubCommit]:
        """Fetch commits for a single repository, optionally filtered by date."""
        log = get_dagster_logger()
        params: dict = {}
        if since:
            params["since"] = since.astimezone(timezone.utc).isoformat()

        raw_commits = list(self._paginate(
            f"https://api.github.com/repos/{repo_full_name}/commits",
            params=params,
        ))
        log.info(f"[{repo_full_name}] Fetched {len(raw_commits)} commit(s). Enriching…")

        commits: list[GitHubCommit] = []
        for c in raw_commits:
            # Fetch full commit details to get stats
            detail = self._get(
                f"https://api.github.com/repos/{repo_full_name}/commits/{c['sha']}"
            ).json()
            stats = detail.get("stats", {})
            commit_data = detail["commit"]
            author = commit_data.get("author", {})
            committer = commit_data.get("committer", {})
            gh_author = detail.get("author") or {}

            commits.append(GitHubCommit(
                sha=detail["sha"],
                repository_id=repository_id,
                message=commit_data.get("message", ""),
                author_login=gh_author.get("login"),
                author_name=author.get("name", ""),
                author_email=author.get("email", ""),
                author_date=datetime.fromisoformat(
                    author["date"].replace("Z", "+00:00")
                ) if author.get("date") else datetime.now(timezone.utc),
                committer_name=committer.get("name", ""),
                committer_email=committer.get("email", ""),
                committer_date=datetime.fromisoformat(
                    committer["date"].replace("Z", "+00:00")
                ) if committer.get("date") else datetime.now(timezone.utc),
                html_url=detail["html_url"],
                additions=stats.get("additions", 0),
                deletions=stats.get("deletions", 0),
                changed_files=len(detail.get("files", [])),
            ))
        return commits
