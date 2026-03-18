"""Models for embedding payloads stored in Qdrant."""
from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel


EntityType = Literal["repository", "commit", "user"]


class EmbeddingPayload(BaseModel):
    """Metadata stored alongside each vector in Qdrant."""

    postgres_id: str | int
    entity_type: EntityType
    text: str
    metadata: dict[str, Any]


class EmbeddingPoint(BaseModel):
    """A fully resolved embedding point ready for upsert into Qdrant."""

    point_id: str       # UUID derived from the entity's primary key
    vector: list[float]
    payload: EmbeddingPayload
