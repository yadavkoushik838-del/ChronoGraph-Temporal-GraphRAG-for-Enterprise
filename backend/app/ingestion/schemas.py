from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field


SupportedSourceType = Literal["slack", "github", "jira", "document"]


class NormalizedRecord(BaseModel):
    """Canonical validated source record with full provenance ready for extraction & graph storage."""

    id: str = Field(min_length=1, max_length=200)
    source: SupportedSourceType
    source_name: str = Field(default="Enterprise Log", max_length=200)
    original_ref: str = Field(default="", max_length=300)
    timestamp: str = Field(min_length=10, max_length=64)
    text: str = Field(min_length=1, max_length=20000)
    author: str | None = None
    team: str | None = None
    title: str | None = None
    synthetic: bool = False
    references: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    content_hash: str = Field(min_length=16, max_length=128)
    valid_from: str | None = Field(default=None, max_length=64)
    valid_to: str | None = Field(default=None, max_length=64)
    transaction_time: str | None = Field(default=None, max_length=64)
    supersedes_source_id: str | None = Field(default=None, max_length=200)
    correction_type: Literal["amendment", "retraction", "state_transition"] | None = None


class IngestionError(BaseModel):
    index: int
    record_id: str | None = None
    reason: str


class IngestionBatchResult(BaseModel):
    run_id: str
    dataset_name: str
    records_received: int
    records_valid: int
    records_updated: int = 0
    records_duplicates: int
    records_failed: int
    updated_record_ids: list[str] = Field(default_factory=list)
    normalized_records: list[NormalizedRecord] = Field(default_factory=list)
    errors: list[IngestionError] = Field(default_factory=list)
    started_at: str
    completed_at: str
