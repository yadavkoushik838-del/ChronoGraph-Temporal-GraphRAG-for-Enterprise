from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

from app.ingestion.adapters import AdapterRegistry
from app.ingestion.schemas import (
    IngestionBatchResult,
    IngestionError,
    NormalizedRecord,
)


class IngestionPipeline:
    """Validates, normalizes, and deduplicates Slack, GitHub, Jira, and generic records."""

    def __init__(
        self,
        registry: AdapterRegistry | None = None,
        existing_ids: Iterable[str] | None = None,
        existing_hashes: Iterable[str] | None = None,
        existing_id_hashes: dict[str, str] | None = None,
    ):
        self.registry = registry or AdapterRegistry()
        self.id_hashes: dict[str, str] = dict(existing_id_hashes or {})
        self.seen_ids: set[str] = set(existing_ids or ()) | set(self.id_hashes.keys())
        self.seen_hashes: set[str] = set(existing_hashes or ()) | {
            h for h in self.id_hashes.values() if h
        }

    def process_batch(
        self,
        raw_records: list[dict[str, Any]],
        dataset_name: str = "custom_batch",
        allow_overwrite_ids: bool = False,
        allow_content_updates: bool = False,
    ) -> IngestionBatchResult:
        started_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        run_id = f"run-{uuid.uuid4().hex[:10]}"

        normalized: list[NormalizedRecord] = []
        updated_ids: list[str] = []
        errors: list[IngestionError] = []
        duplicates = 0
        updated = 0

        for idx, raw in enumerate(raw_records):
            record_id = str(raw.get("id")) if isinstance(raw, dict) and raw.get("id") else None
            try:
                record = self.registry.normalize(raw, index=idx)
            except Exception as exc:
                errors.append(IngestionError(index=idx, record_id=record_id, reason=str(exc)))
                continue

            known_id = record.id in self.seen_ids
            known_hash = record.content_hash in self.seen_hashes
            prev_hash = self.id_hashes.get(record.id)

            if allow_overwrite_ids:
                if known_id:
                    updated += 1
                    updated_ids.append(record.id)
                self.seen_ids.add(record.id)
                self.seen_hashes.add(record.content_hash)
                self.id_hashes[record.id] = record.content_hash
                normalized.append(record)
                continue

            if known_id:
                if allow_content_updates and prev_hash != record.content_hash:
                    updated += 1
                    updated_ids.append(record.id)
                    self.seen_hashes.add(record.content_hash)
                    self.id_hashes[record.id] = record.content_hash
                    normalized.append(record)
                    continue
                duplicates += 1
                continue

            if known_hash:
                duplicates += 1
                continue

            self.seen_ids.add(record.id)
            self.seen_hashes.add(record.content_hash)
            self.id_hashes[record.id] = record.content_hash
            normalized.append(record)

        completed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return IngestionBatchResult(
            run_id=run_id,
            dataset_name=dataset_name,
            records_received=len(raw_records),
            records_valid=len(normalized),
            records_updated=updated,
            records_duplicates=duplicates,
            records_failed=len(errors),
            updated_record_ids=updated_ids,
            normalized_records=normalized,
            errors=errors,
            started_at=started_at,
            completed_at=completed_at,
        )
