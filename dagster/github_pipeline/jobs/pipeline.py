"""Dagster job definitions."""
from __future__ import annotations

from dagster import AssetSelection, define_asset_job

# Full end-to-end pipeline: ingest → persist → embed → graph
full_pipeline_job = define_asset_job(
    name="full_pipeline_job",
    selection=AssetSelection.all(),
    description=(
        "Run the complete pipeline: GitHub ingestion → Postgres persistence → "
        "Qdrant embeddings → Neo4j ontology population."
    ),
)

# Ingestion-only job (skips embedding and Neo4j)
github_ingestion_job = define_asset_job(
    name="github_ingestion_job",
    selection=AssetSelection.groups("github", "postgres"),
    description="Ingest GitHub data and persist it to Postgres only.",
)

# Embedding refresh job (re-embeds existing Postgres data)
embedding_refresh_job = define_asset_job(
    name="embedding_refresh_job",
    selection=AssetSelection.groups("embeddings"),
    description="Re-generate and upsert all embeddings into Qdrant.",
)
