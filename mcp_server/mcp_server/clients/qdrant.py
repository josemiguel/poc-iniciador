"""Qdrant client for the MCP server."""
from __future__ import annotations

import os
from typing import Any

from qdrant_client import QdrantClient
from qdrant_client.models import Filter, FieldCondition, MatchValue
from sentence_transformers import SentenceTransformer

_MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
_model: SentenceTransformer | None = None


def _get_model() -> SentenceTransformer:
    global _model
    if _model is None:
        _model = SentenceTransformer(_MODEL_NAME)
    return _model


def _get_client() -> QdrantClient:
    return QdrantClient(
        host=os.environ.get("QDRANT_HOST", "localhost"),
        port=int(os.environ.get("QDRANT_PORT", "6333")),
    )


def search(
    collection: str,
    text: str,
    filters: dict[str, Any] | None = None,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """
    Perform a semantic search in a Qdrant collection.

    Args:
        collection: Collection name — one of 'github_repos', 'github_commits', 'github_users'.
        text:       Free-text query to embed and search.
        filters:    Optional dict of payload field → exact value filters.
        limit:      Maximum number of results to return (default 10, max 50).

    Returns:
        List of dicts with keys: id, score, payload.

    Examples:
        search("github_repos", "machine learning Python library", limit=5)
        search("github_commits", "fix memory leak", filters={"entity_type": "commit"})
    """
    limit = min(limit, 50)
    model = _get_model()
    query_vector = model.encode(text).tolist()
    client = _get_client()

    qdrant_filter: Filter | None = None
    if filters:
        conditions = [
            FieldCondition(key=k, match=MatchValue(value=v))
            for k, v in filters.items()
        ]
        qdrant_filter = Filter(must=conditions)

    results = client.search(
        collection_name=collection,
        query_vector=query_vector,
        query_filter=qdrant_filter,
        limit=limit,
        with_payload=True,
    )
    return [
        {"id": str(r.id), "score": r.score, "payload": r.payload}
        for r in results
    ]
