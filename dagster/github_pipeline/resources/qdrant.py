"""Dagster configurable resource for Qdrant vector database."""
from __future__ import annotations

from typing import Optional

from dagster import ConfigurableResource, get_dagster_logger
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams


EMBEDDING_DIM = 384  # sentence-transformers/all-MiniLM-L6-v2


class QdrantResource(ConfigurableResource):
    """Qdrant client wrapper with collection management and batched upserts."""

    host: str
    port: int = 6333
    model_name: str = "sentence-transformers/all-MiniLM-L6-v2"

    def get_client(self) -> QdrantClient:
        return QdrantClient(host=self.host, port=self.port)

    def ensure_collection(
        self,
        name: str,
        vector_size: int = EMBEDDING_DIM,
        recreate: bool = False,
    ) -> None:
        """Create the collection if it does not already exist."""
        log = get_dagster_logger()
        client = self.get_client()
        existing = {c.name for c in client.get_collections().collections}

        if recreate and name in existing:
            client.delete_collection(name)
            existing.discard(name)

        if name not in existing:
            client.create_collection(
                collection_name=name,
                vectors_config=VectorParams(
                    size=vector_size,
                    distance=Distance.COSINE,
                ),
            )
            log.info(f"Created Qdrant collection '{name}'.")
        else:
            log.info(f"Qdrant collection '{name}' already exists, skipping creation.")

    def upsert_embeddings(
        self,
        collection: str,
        points: list[PointStruct],
        batch_size: int = 100,
    ) -> int:
        """Upsert embedding points in batches."""
        log = get_dagster_logger()
        client = self.get_client()
        total = 0
        for i in range(0, len(points), batch_size):
            batch = points[i : i + batch_size]
            client.upsert(collection_name=collection, points=batch)
            total += len(batch)
        log.info(f"Upserted {total} point(s) into Qdrant collection '{collection}'.")
        return total
