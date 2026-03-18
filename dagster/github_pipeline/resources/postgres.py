"""Dagster configurable resource for PostgreSQL."""
from __future__ import annotations

from contextlib import contextmanager
from typing import Generator

import psycopg2
import psycopg2.extras
from dagster import ConfigurableResource, get_dagster_logger

from github_pipeline.models.github import GitHubCommit, GitHubRepository, GitHubUser


class PostgresResource(ConfigurableResource):
    """Postgres connection manager with upsert helpers for GitHub entities."""

    host: str
    port: int = 5432
    database: str
    user: str
    password: str

    @contextmanager
    def get_connection(self) -> Generator[psycopg2.extensions.connection, None, None]:
        conn = psycopg2.connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            password=self.password,
        )
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ── Upsert helpers ────────────────────────────────────────────────────────

    def upsert_users(self, users: list[GitHubUser]) -> int:
        log = get_dagster_logger()
        if not users:
            return 0
        sql = """
            INSERT INTO users (
                id, login, name, email, bio, company, location,
                avatar_url, html_url, public_repos, followers, following,
                created_at, updated_at, ingested_at
            ) VALUES %s
            ON CONFLICT (id) DO UPDATE SET
                login         = EXCLUDED.login,
                name          = EXCLUDED.name,
                email         = EXCLUDED.email,
                bio           = EXCLUDED.bio,
                company       = EXCLUDED.company,
                location      = EXCLUDED.location,
                avatar_url    = EXCLUDED.avatar_url,
                html_url      = EXCLUDED.html_url,
                public_repos  = EXCLUDED.public_repos,
                followers     = EXCLUDED.followers,
                following     = EXCLUDED.following,
                updated_at    = EXCLUDED.updated_at,
                ingested_at   = NOW()
        """
        rows = [
            (
                u.id, u.login, u.name, u.email, u.bio, u.company, u.location,
                u.avatar_url, u.html_url, u.public_repos, u.followers, u.following,
                u.created_at, u.updated_at, None,
            )
            for u in users
        ]
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(cur, sql, rows)
        log.info(f"Upserted {len(users)} user(s) into Postgres.")
        return len(users)

    def upsert_repositories(self, repos: list[GitHubRepository]) -> int:
        log = get_dagster_logger()
        if not repos:
            return 0
        sql = """
            INSERT INTO repositories (
                id, name, full_name, description, html_url, clone_url,
                language, stargazers_count, forks_count, open_issues_count,
                topics, owner_id, default_branch, created_at, updated_at,
                pushed_at, ingested_at
            ) VALUES %s
            ON CONFLICT (id) DO UPDATE SET
                name              = EXCLUDED.name,
                full_name         = EXCLUDED.full_name,
                description       = EXCLUDED.description,
                html_url          = EXCLUDED.html_url,
                clone_url         = EXCLUDED.clone_url,
                language          = EXCLUDED.language,
                stargazers_count  = EXCLUDED.stargazers_count,
                forks_count       = EXCLUDED.forks_count,
                open_issues_count = EXCLUDED.open_issues_count,
                topics            = EXCLUDED.topics,
                owner_id          = EXCLUDED.owner_id,
                default_branch    = EXCLUDED.default_branch,
                updated_at        = EXCLUDED.updated_at,
                pushed_at         = EXCLUDED.pushed_at,
                ingested_at       = NOW()
        """
        rows = [
            (
                r.id, r.name, r.full_name, r.description, r.html_url, r.clone_url,
                r.language, r.stargazers_count, r.forks_count, r.open_issues_count,
                r.topics, r.owner_id, r.default_branch, r.created_at, r.updated_at,
                r.pushed_at, None,
            )
            for r in repos
        ]
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(cur, sql, rows)
        log.info(f"Upserted {len(repos)} repository(ies) into Postgres.")
        return len(repos)

    def upsert_commits(self, commits: list[GitHubCommit]) -> int:
        log = get_dagster_logger()
        if not commits:
            return 0
        sql = """
            INSERT INTO commits (
                sha, repository_id, message, author_login, author_name,
                author_email, author_date, committer_name, committer_email,
                committer_date, html_url, additions, deletions, changed_files,
                ingested_at
            ) VALUES %s
            ON CONFLICT (sha) DO UPDATE SET
                repository_id   = EXCLUDED.repository_id,
                message         = EXCLUDED.message,
                author_login    = EXCLUDED.author_login,
                author_name     = EXCLUDED.author_name,
                author_email    = EXCLUDED.author_email,
                author_date     = EXCLUDED.author_date,
                committer_name  = EXCLUDED.committer_name,
                committer_email = EXCLUDED.committer_email,
                committer_date  = EXCLUDED.committer_date,
                html_url        = EXCLUDED.html_url,
                additions       = EXCLUDED.additions,
                deletions       = EXCLUDED.deletions,
                changed_files   = EXCLUDED.changed_files,
                ingested_at     = NOW()
        """
        rows = [
            (
                c.sha, c.repository_id, c.message, c.author_login, c.author_name,
                c.author_email, c.author_date, c.committer_name, c.committer_email,
                c.committer_date, c.html_url, c.additions, c.deletions,
                c.changed_files, None,
            )
            for c in commits
        ]
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(cur, sql, rows)
        log.info(f"Upserted {len(commits)} commit(s) into Postgres.")
        return len(commits)
