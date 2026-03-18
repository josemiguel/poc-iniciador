"""Dagster assets: generate and store embeddings in Qdrant."""
from __future__ import annotations

import uuid
from typing import Any

from dagster import AssetExecutionContext, asset
from qdrant_client.models import PointStruct
from sentence_transformers import SentenceTransformer

from github_pipeline.models.github import GitHubCommit, GitHubRepository, GitHubUser
from github_pipeline.resources.qdrant import QdrantResource

# ── Collection names ──────────────────────────────────────────────────────────
COLLECTION_REPOS = "github_repos"
COLLECTION_COMMITS = "github_commits"
COLLECTION_USERS = "github_users"

_NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")  # UUID5 namespace


def _make_point_id(entity_type: str, pk: str | int) -> str:
    """Generate a deterministic UUID for a Qdrant point."""
    return str(uuid.uuid5(_NAMESPACE, f"{entity_type}:{pk}"))


def _encode_batch(model: SentenceTransformer, texts: list[str]) -> list[list[float]]:
    return model.encode(texts, batch_size=64, show_progress_bar=False).tolist()


# ─────────────────────────────────────────────────────────────────────────────

@asset(
    group_name="embeddings",
    description="Ensure the three Qdrant collections exist (repos, commits, users).",
    compute_kind="qdrant",
)
def create_qdrant_collections(
    context: AssetExecutionContext,
    qdrant: QdrantResource,
) -> None:
    for collection in (COLLECTION_REPOS, COLLECTION_COMMITS, COLLECTION_USERS):
        qdrant.ensure_collection(collection)
    context.add_output_metadata({"collections": [COLLECTION_REPOS, COLLECTION_COMMITS, COLLECTION_USERS]})


@asset(
    group_name="embeddings",
    description="Embed repository name+description and upsert into Qdrant.",
    compute_kind="qdrant",
)
def upsert_repo_embeddings(
    context: AssetExecutionContext,
    qdrant: QdrantResource,
    upsert_repositories: list[GitHubRepository],
    create_qdrant_collections: None,
) -> None:
    if not upsert_repositories:
        context.log.info("No repositories to embed.")
        return

    model = SentenceTransformer(qdrant.model_name)
    texts = [r.embedding_text for r in upsert_repositories]
    vectors = _encode_batch(model, texts)

    points = [
        PointStruct(
            id=_make_point_id("repository", repo.id),
            vector=vector,
            payload={
                "postgres_id": repo.id,
                "entity_type": "repository",
                "text": text,
                "metadata": {
                    "full_name": repo.full_name,
                    "language": repo.language,
                    "stargazers_count": repo.stargazers_count,
                    "topics": repo.topics,
                },
            },
        )
        for repo, text, vector in zip(upsert_repositories, texts, vectors)
    ]
    count = qdrant.upsert_embeddings(COLLECTION_REPOS, points)
    context.add_output_metadata({"upserted_count": count})


@asset(
    group_name="embeddings",
    description="Embed commit messages and upsert into Qdrant.",
    compute_kind="qdrant",
)
def upsert_commit_embeddings(
    context: AssetExecutionContext,
    qdrant: QdrantResource,
    upsert_commits: list[GitHubCommit],
    create_qdrant_collections: None,
) -> None:
    if not upsert_commits:
        context.log.info("No commits to embed.")
        return

    model = SentenceTransformer(qdrant.model_name)
    texts = [c.embedding_text for c in upsert_commits]
    vectors = _encode_batch(model, texts)

    points = [
        PointStruct(
            id=_make_point_id("commit", commit.sha),
            vector=vector,
            payload={
                "postgres_id": commit.sha,
                "entity_type": "commit",
                "text": text,
                "metadata": {
                    "sha": commit.sha,
                    "repository_id": commit.repository_id,
                    "author_login": commit.author_login,
                    "author_date": commit.author_date.isoformat(),
                },
            },
        )
        for commit, text, vector in zip(upsert_commits, texts, vectors)
    ]
    count = qdrant.upsert_embeddings(COLLECTION_COMMITS, points)
    context.add_output_metadata({"upserted_count": count})


@asset(
    group_name="embeddings",
    description="Embed user login+bio and upsert into Qdrant.",
    compute_kind="qdrant",
)
def upsert_user_embeddings(
    context: AssetExecutionContext,
    qdrant: QdrantResource,
    upsert_users: list[GitHubUser],
    create_qdrant_collections: None,
) -> None:
    if not upsert_users:
        context.log.info("No users to embed.")
        return

    model = SentenceTransformer(qdrant.model_name)
    texts = [u.embedding_text for u in upsert_users]
    vectors = _encode_batch(model, texts)

    points = [
        PointStruct(
            id=_make_point_id("user", user.id),
            vector=vector,
            payload={
                "postgres_id": user.id,
                "entity_type": "user",
                "text": text,
                "metadata": {
                    "login": user.login,
                    "name": user.name,
                    "company": user.company,
                    "location": user.location,
                },
            },
        )
        for user, text, vector in zip(upsert_users, texts, vectors)
    ]
    count = qdrant.upsert_embeddings(COLLECTION_USERS, points)
    context.add_output_metadata({"upserted_count": count})
