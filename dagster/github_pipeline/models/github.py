"""Pydantic models representing the GitHub data domain."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class GitHubUser(BaseModel):
    """Represents a GitHub user or organization member."""

    id: int
    login: str
    name: Optional[str] = None
    email: Optional[str] = None
    bio: Optional[str] = None
    company: Optional[str] = None
    location: Optional[str] = None
    avatar_url: str
    html_url: str
    public_repos: int = 0
    followers: int = 0
    following: int = 0
    created_at: datetime
    updated_at: datetime

    @property
    def embedding_text(self) -> str:
        """Text used for generating semantic embeddings."""
        parts = [self.login]
        if self.name:
            parts.append(self.name)
        if self.bio:
            parts.append(self.bio)
        if self.company:
            parts.append(self.company)
        return " ".join(parts)


class GitHubRepository(BaseModel):
    """Represents a GitHub repository."""

    id: int
    name: str
    full_name: str
    description: Optional[str] = None
    html_url: str
    clone_url: str
    language: Optional[str] = None
    stargazers_count: int = 0
    forks_count: int = 0
    open_issues_count: int = 0
    topics: list[str] = Field(default_factory=list)
    owner_id: int
    default_branch: str = "main"
    created_at: datetime
    updated_at: datetime
    pushed_at: Optional[datetime] = None

    @property
    def embedding_text(self) -> str:
        """Text used for generating semantic embeddings."""
        parts = [self.full_name]
        if self.description:
            parts.append(self.description)
        if self.language:
            parts.append(self.language)
        if self.topics:
            parts.extend(self.topics)
        return " ".join(parts)


class GitHubCommit(BaseModel):
    """Represents a single commit in a GitHub repository."""

    sha: str
    repository_id: int
    message: str
    author_login: Optional[str] = None
    author_name: str
    author_email: str
    author_date: datetime
    committer_name: str
    committer_email: str
    committer_date: datetime
    html_url: str
    additions: int = 0
    deletions: int = 0
    changed_files: int = 0

    @property
    def embedding_text(self) -> str:
        """Text used for generating semantic embeddings."""
        return self.message
