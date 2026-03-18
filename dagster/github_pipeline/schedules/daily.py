"""Dagster schedule definitions."""
from __future__ import annotations

from dagster import ScheduleDefinition

from github_pipeline.jobs.pipeline import full_pipeline_job

daily_ingestion_schedule = ScheduleDefinition(
    job=full_pipeline_job,
    cron_schedule="0 2 * * *",  # 02:00 UTC every day
    name="daily_ingestion_schedule",
    description="Run the full GitHub ingestion pipeline every day at 02:00 UTC.",
)
