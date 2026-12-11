"""Kafka message schemas (ARCHITECTURE.md §5). JSON-encoded, UTF-8."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class SubmissionChunk(BaseModel):
    """api -> scheduler on crawl.submissions."""

    submission_id: UUID
    chunk_no: int
    urls: list[str] = Field(max_length=500)
    max_depth: int = 0


class JobMessage(BaseModel):
    """scheduler -> workers on crawl.jobs. A hint only; PostgreSQL is authoritative."""

    job_id: int
    url: str
    depth: int = 0
    enqueued_at: datetime


class DiscoveredLinks(BaseModel):
    """worker/scheduler -> scheduler on crawl.discovered."""

    parent_job_id: int
    submission_id: UUID | None = None
    domain: str
    depth: int  # depth the new jobs will have
    max_depth: int
    urls: list[str]


class DeadLetter(BaseModel):
    """-> crawl.dlq when a job is permanently FAILED."""

    job_id: int
    url: str
    attempts: int
    last_error: str | None
    failed_at: datetime
    source: str  # worker | reaper


def encode(model: BaseModel) -> bytes:
    return model.model_dump_json().encode("utf-8")
