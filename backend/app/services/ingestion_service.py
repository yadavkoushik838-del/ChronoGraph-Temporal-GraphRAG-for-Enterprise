from __future__ import annotations

import inspect
import logging
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from app.config import settings
from app.auth import TenantContext, enforce_default_workspace_data_plane, get_current_tenant_context, tenant_context_scope
from app.extraction.extractor import extract_structured_record
from app.extraction.ollama_client import OllamaClientManager
from app.ingestion.pipeline import IngestionPipeline
from app.observability import MetricsRegistry, get_correlation_id, redact_secrets

logger = logging.getLogger("chronograph.ingestion")

# Unique per-process identifier so startup recovery can distinguish crashed-process
# 'processing' states from active in-process threads.
RUNTIME_INSTANCE_ID = f"rt-{uuid.uuid4().hex[:10]}"
DEFAULT_RECOVERY_MAX_ATTEMPTS = 3


class _SourceLockRegistry:
    """Thread-safe per-source_id lock registry preventing concurrent duplicate ingestion."""

    def __init__(self) -> None:
        self._guard = threading.Lock()
        self._locks: dict[str, threading.RLock] = {}

    @contextmanager
    def lock(self, source_id: str) -> Iterator[None]:
        key = source_id or "__anon__"
        with self._guard:
            lock_obj = self._locks.get(key)
            if lock_obj is None:
                lock_obj = threading.RLock()
                self._locks[key] = lock_obj
        with lock_obj:
            yield


_SOURCE_LOCKS = _SourceLockRegistry()


def _stage_pending(
    graph_store: Any,
    records: list[dict[str, Any]],
    *,
    run_id: str,
    dataset_name: str,
    allow_overwrite: bool,
) -> None:
    fn = getattr(graph_store, "stage_pending_records", None)
    if callable(fn) and records:
        fn(
            records,
            run_id=run_id,
            dataset_name=dataset_name,
            runtime_id=RUNTIME_INSTANCE_ID,
            allow_overwrite=allow_overwrite,
        )


def _begin_record(
    graph_store: Any,
    record: dict[str, Any],
    *,
    run_id: str,
    dataset_name: str,
    allow_overwrite: bool,
    allow_content_updates: bool,
) -> tuple[bool, bool]:
    fn = getattr(graph_store, "begin_record_ingestion", None)
    if not callable(fn):
        return True, allow_overwrite
    should_process, is_update, _state = fn(
        record,
        run_id=run_id,
        dataset_name=dataset_name,
        runtime_id=RUNTIME_INSTANCE_ID,
        allow_overwrite=allow_overwrite,
        allow_content_updates=allow_content_updates,
    )
    return bool(should_process), bool(is_update)


def _mark_failed(
    graph_store: Any,
    record: dict[str, Any],
    *,
    run_id: str,
    dataset_name: str,
    error: str,
) -> None:
    fn = getattr(graph_store, "mark_record_failed", None)
    if not callable(fn):
        return
    try:
        fn(
            str(record.get("id") or ""),
            content_hash=str(record.get("content_hash") or ""),
            run_id=run_id,
            dataset_name=dataset_name,
            error=error,
            payload=record,
            runtime_id=RUNTIME_INSTANCE_ID,
        )
    except Exception as state_exc:
        logger.warning(
            "Unable to persist failed ingestion state for %s: %s",
            record.get("id"),
            type(state_exc).__name__,
        )


def persist_normalized_records(
    normalized_records: list[dict[str, Any]],
    *,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
    run_id: str,
    dataset_name: str,
    records_received: int,
    records_valid: int,
    records_updated: int = 0,
    records_duplicates: int = 0,
    records_failed: int = 0,
    started_at: str = "",
    completed_at: str = "",
    extraction_mode: str | None = None,
    updated_record_ids: set[str] | None = None,
    allow_overwrite: bool = False,
    allow_content_updates: bool = False,
    record_indices: dict[str, int] | None = None,
    tenant_context: TenantContext | None = None,
) -> dict[str, Any]:
    """Extract entities/relationships and persist atomic source+graph state for normalized records.

    Transaction boundary & recovery contract:
    1. All normalized candidates are staged as durable ':IngestionState {status: "pending"}'
       nodes (or LocalGraphStore state entries) with payload_json BEFORE extraction starts.
    2. Each record acquires an in-process per-source_id lock and atomically transitions
       its state to 'processing' after re-checking completed ':Source' state to block
       concurrent duplicate work.
    3. Extraction runs without writing ':Source' ahead of time. Only after extraction succeeds
       does write_extraction() commit ':Source' (with content_hash and ingestion_status='completed'),
       extracted entities/relationships, and ':IngestionState {status: "completed"}' together.
    4. Any extraction or persistence failure leaves ':Source' untouched (or unchanged on updates)
       and records ':IngestionState {status: "failed"}' with payload_json so retries/recovery
       re-process the record idempotently.
    """
    updated_set = updated_record_ids or set()
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    index_lookup = record_indices or {}
    stored_neo4j = 0
    entities_count = 0
    relationships_count = 0
    modes_used: set[str] = set()

    succeeded_ids: list[str] = []
    succeeded_updates = 0
    concurrent_duplicates = 0
    failed_records: list[dict[str, Any]] = []
    processing_errors: list[dict[str, Any]] = []

    _stage_pending(
        graph_store,
        normalized_records,
        run_id=run_id,
        dataset_name=dataset_name,
        allow_overwrite=allow_overwrite,
    )

    effective_allow_updates = allow_content_updates or bool(updated_set)
    for pos, record_dict in enumerate(normalized_records):
        rid = str(record_dict.get("id") or "")
        orig_index = index_lookup.get(rid, pos)

        with _SOURCE_LOCKS.lock(rid):
            try:
                should_process, state_is_update = _begin_record(
                    graph_store,
                    record_dict,
                    run_id=run_id,
                    dataset_name=dataset_name,
                    allow_overwrite=allow_overwrite,
                    allow_content_updates=effective_allow_updates,
                )
            except Exception as exc:
                msg = f"state_transition_error: {exc}"
                _mark_failed(
                    graph_store,
                    record_dict,
                    run_id=run_id,
                    dataset_name=dataset_name,
                    error=msg,
                )
                failed_records.append(
                    {
                        "index": orig_index,
                        "record_id": rid,
                        "record": record_dict,
                        "stage": "state_transition",
                        "reason": str(exc),
                    }
                )
                processing_errors.append(
                    {"index": orig_index, "record_id": rid, "reason": msg}
                )
                continue

            if not should_process:
                concurrent_duplicates += 1
                continue

            is_update = allow_overwrite or state_is_update or (rid in updated_set)

            try:
                extraction = extract_structured_record(
                    record_dict,
                    mode=extraction_mode,
                    ollama_manager=ollama_manager,
                )
            except Exception as exc:
                msg = f"extraction_error: {redact_secrets(str(exc))}"
                _mark_failed(
                    graph_store,
                    record_dict,
                    run_id=run_id,
                    dataset_name=dataset_name,
                    error=msg,
                )
                logger.warning(
                    "Record extraction failed source_id=%s stage=extraction error_type=%s",
                    rid,
                    type(exc).__name__,
                    extra={
                        "event": "ingestion.record.failed",
                        "context": {"run_id": run_id, "source_id": rid, "stage": "extraction", "error_type": type(exc).__name__},
                    },
                )
                failed_records.append(
                    {
                        "index": orig_index,
                        "record_id": rid,
                        "record": record_dict,
                        "stage": "extraction",
                        "reason": str(exc),
                    }
                )
                processing_errors.append(
                    {"index": orig_index, "record_id": rid, "reason": msg}
                )
                continue

            try:
                persisted_neo4j = _call_write_extraction(
                    graph_store,
                    extraction,
                    source_record=record_dict,
                    replace_source_edges=is_update,
                    mark_completed=True,
                )
            except Exception as exc:
                msg = f"graph_persistence_error: {redact_secrets(str(exc))}"
                _mark_failed(
                    graph_store,
                    record_dict,
                    run_id=run_id,
                    dataset_name=dataset_name,
                    error=msg,
                )
                logger.warning(
                    "Record persistence failed source_id=%s stage=graph_persistence error_type=%s",
                    rid,
                    type(exc).__name__,
                    extra={
                        "event": "ingestion.record.failed",
                        "context": {"run_id": run_id, "source_id": rid, "stage": "graph_persistence", "error_type": type(exc).__name__},
                    },
                )
                failed_records.append(
                    {
                        "index": orig_index,
                        "record_id": rid,
                        "record": record_dict,
                        "stage": "graph_persistence",
                        "reason": str(exc),
                    }
                )
                processing_errors.append(
                    {"index": orig_index, "record_id": rid, "reason": msg}
                )
                continue

            modes_used.add(extraction.extraction_mode)
            entities_count += len(extraction.entities)
            relationships_count += len(extraction.relationships)
            if persisted_neo4j:
                stored_neo4j += 1
            succeeded_ids.append(rid)
            if is_update:
                succeeded_updates += 1

    final_valid = len(succeeded_ids)
    final_updated = succeeded_updates if normalized_records else records_updated
    final_duplicates = records_duplicates + concurrent_duplicates
    final_failed = records_failed + len(failed_records)

    resolved_mode = (
        ", ".join(sorted(modes_used))
        if modes_used
        else (extraction_mode or settings.extraction_mode)
    )
    run_summary = {
        "run_id": run_id,
        "dataset_name": dataset_name,
        "records_received": records_received,
        "records_valid": final_valid,
        "records_updated": final_updated,
        "records_duplicates": final_duplicates,
        "records_failed": final_failed,
        "entities_extracted": entities_count,
        "relationships_extracted": relationships_count,
        "extraction_mode": resolved_mode,
        "started_at": started_at,
        "completed_at": completed_at,
        "neo4j_persisted": graph_store.available,
    }
    graph_store.record_ingestion_run(run_summary)

    return {
        "stored_in_neo4j": stored_neo4j,
        "entities_extracted": entities_count,
        "relationships_extracted": relationships_count,
        "extraction_mode": resolved_mode,
        "records_valid": final_valid,
        "records_updated": final_updated,
        "records_duplicates": final_duplicates,
        "records_failed": final_failed,
        "succeeded_records": succeeded_ids,
        "failed_records": failed_records,
        "processing_errors": processing_errors,
    }


def ingest_records_batch(
    raw_records: list[dict[str, Any]],
    *,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
    dataset_name: str = "custom_batch",
    extraction_mode: str | None = None,
    allow_overwrite: bool = False,
    allow_content_updates: bool = False,
    metrics: MetricsRegistry | None = None,
    tenant_context: TenantContext | None = None,
) -> dict[str, Any]:
    """Validate, deduplicate/reconcile, extract structured knowledge, and persist with failure-safe state."""
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    with tenant_context_scope(ctx):
        started_perf = time.monotonic()
        if hasattr(graph_store, "get_seen_id_hashes"):
            seen_id_hashes = graph_store.get_seen_id_hashes()
            seen_ids = set(seen_id_hashes.keys())
            seen_hashes = {h for h in seen_id_hashes.values() if h}
        else:
            seen_ids, seen_hashes = graph_store.get_seen_keys()
            seen_id_hashes = {}

        pipeline = IngestionPipeline(
            existing_ids=seen_ids,
            existing_hashes=seen_hashes,
            existing_id_hashes=seen_id_hashes,
        )
        batch = pipeline.process_batch(
            raw_records,
            dataset_name=dataset_name,
            allow_overwrite_ids=allow_overwrite,
            allow_content_updates=allow_content_updates,
        )

        normalized_dicts = [record.model_dump() for record in batch.normalized_records]
        record_indices: dict[str, int] = {}
        for idx, raw in enumerate(raw_records):
            if isinstance(raw, dict) and raw.get("id"):
                record_indices.setdefault(str(raw["id"]), idx)

        persisted = persist_normalized_records(
            normalized_dicts,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            run_id=batch.run_id,
            dataset_name=dataset_name,
            records_received=batch.records_received,
            records_valid=batch.records_valid,
            records_updated=getattr(batch, "records_updated", 0),
            records_duplicates=batch.records_duplicates,
            records_failed=batch.records_failed,
            started_at=batch.started_at,
            completed_at=batch.completed_at,
            extraction_mode=extraction_mode,
            updated_record_ids=set(getattr(batch, "updated_record_ids", [])),
            allow_overwrite=allow_overwrite,
            allow_content_updates=allow_content_updates,
            record_indices=record_indices,
        )

        combined_errors = [e.model_dump() for e in batch.errors] + persisted["processing_errors"]
        failed_records = [
            {
                "index": err.index,
                "record_id": err.record_id or "",
                "record": raw_records[err.index] if 0 <= err.index < len(raw_records) else {},
                "stage": "validation",
                "reason": err.reason,
            }
            for err in batch.errors
        ] + persisted["failed_records"]

        duration_sec = time.monotonic() - started_perf
        dataset_cat = dataset_name.split("_", 1)[0] if dataset_name.startswith("connector_") else (
            "sample" if dataset_name.startswith("sample_") else "batch"
        )
        if metrics is not None:
            metrics.record_ingestion(
                dataset_category=dataset_cat,
                valid=persisted["records_valid"],
                updated=persisted["records_updated"],
                duplicates=persisted["records_duplicates"],
                failed=persisted["records_failed"],
                duration_seconds=duration_sec,
            )
        logger.info(
            "Ingestion batch completed run_id=%s dataset=%s valid=%d updated=%d dup=%d failed=%d duration_ms=%.1f",
            batch.run_id,
            dataset_name,
            persisted["records_valid"],
            persisted["records_updated"],
            persisted["records_duplicates"],
            persisted["records_failed"],
            duration_sec * 1000.0,
            extra={
                "event": "ingestion.batch.completed",
                "context": {
                    "run_id": batch.run_id,
                    "dataset": dataset_cat,
                    "records_received": batch.records_received,
                    "records_valid": persisted["records_valid"],
                    "records_updated": persisted["records_updated"],
                    "records_duplicates": persisted["records_duplicates"],
                    "records_failed": persisted["records_failed"],
                    "duration_ms": round(duration_sec * 1000.0, 2),
                    "neo4j_persisted": graph_store.available,
                    "org_id": ctx.org_id if ctx else None,
                    "workspace_id": ctx.workspace_id if ctx else None,
                },
            },
        )

        return {
            "batch": batch,
            "run_id": batch.run_id,
            "correlation_id": ctx.correlation_id if ctx else get_correlation_id(),
            "records_received": batch.records_received,
            "records_valid": persisted["records_valid"],
            "records_updated": persisted["records_updated"],
            "records_duplicates": persisted["records_duplicates"],
            "records_failed": persisted["records_failed"],
            "records_loaded": persisted["records_valid"],
            "records_stored_in_neo4j": persisted["stored_in_neo4j"],
            "entities_extracted": persisted["entities_extracted"],
            "relationships_extracted": persisted["relationships_extracted"],
            "extraction_mode": persisted["extraction_mode"],
            "demo_mode": not graph_store.available,
            "errors": combined_errors,
            "succeeded_records": persisted["succeeded_records"],
            "failed_records": failed_records,
        }


def recover_incomplete_ingestions(
    *,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
    include_failed: bool = True,
    max_attempts: int = DEFAULT_RECOVERY_MAX_ATTEMPTS,
    extraction_mode: str | None = None,
) -> dict[str, Any]:
    """Recover interrupted ('pending' or stale 'processing') and retryable 'failed' records."""
    list_fn = getattr(graph_store, "list_incomplete_ingestion_states", None)
    if not callable(list_fn):
        return {
            "recovered_attempted": 0,
            "recovered_succeeded": 0,
            "recovered_failed": 0,
            "skipped_duplicates": 0,
        }

    candidates = list_fn(
        exclude_runtime_id=RUNTIME_INSTANCE_ID,
        include_failed=include_failed,
        max_attempts=max_attempts,
    )
    if not candidates:
        return {
            "recovered_attempted": 0,
            "recovered_succeeded": 0,
            "recovered_failed": 0,
            "skipped_duplicates": 0,
        }

    records_to_recover = [dict(st["payload"]) for st in candidates if isinstance(st.get("payload"), dict)]
    if not records_to_recover:
        return {
            "recovered_attempted": 0,
            "recovered_succeeded": 0,
            "recovered_failed": 0,
            "skipped_duplicates": 0,
        }

    res = persist_normalized_records(
        records_to_recover,
        graph_store=graph_store,
        ollama_manager=ollama_manager,
        run_id=f"recovery-{uuid.uuid4().hex[:10]}",
        dataset_name="crash_recovery",
        records_received=len(records_to_recover),
        records_valid=len(records_to_recover),
        extraction_mode=extraction_mode,
        allow_content_updates=True,
    )
    return {
        "recovered_attempted": len(records_to_recover),
        "recovered_succeeded": res["records_valid"],
        "recovered_failed": res["records_failed"],
        "skipped_duplicates": res["records_duplicates"],
        "errors": res["processing_errors"],
    }


def _call_write_extraction(
    graph_store: Any,
    extraction: Any,
    *,
    source_record: dict[str, Any] | None = None,
    replace_source_edges: bool = False,
    mark_completed: bool = True,
) -> bool:
    fn = graph_store.write_extraction
    kwargs: dict[str, Any] = {
        "source_record": source_record,
        "replace_source_edges": replace_source_edges,
        "mark_completed": mark_completed,
    }
    try:
        sig = inspect.signature(fn)
        accepts_var_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
        if not accepts_var_kw:
            kwargs = {k: v for k, v in kwargs.items() if k in sig.parameters}
    except (ValueError, TypeError):
        pass
    return bool(fn(extraction, **kwargs))
