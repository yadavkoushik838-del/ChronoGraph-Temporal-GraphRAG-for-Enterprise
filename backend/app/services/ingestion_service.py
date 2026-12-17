from __future__ import annotations

from typing import Any

from app.config import settings
from app.extraction.extractor import extract_structured_record
from app.extraction.ollama_client import OllamaClientManager
from app.ingestion.pipeline import IngestionPipeline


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
) -> dict[str, Any]:
    """Extract entities/relationships and persist full source provenance for pre-normalized records."""
    updated_set = updated_record_ids or set()
    stored_neo4j = 0
    entities_count = 0
    relationships_count = 0
    modes_used: set[str] = set()

    for record_dict in normalized_records:
        rid = str(record_dict.get("id") or "")
        is_update = allow_overwrite or (rid in updated_set)
        graph_store.write_source_metadata(record_dict)
        extraction = extract_structured_record(
            record_dict,
            mode=extraction_mode,
            ollama_manager=ollama_manager,
        )
        modes_used.add(extraction.extraction_mode)
        entities_count += len(extraction.entities)
        relationships_count += len(extraction.relationships)
        if _call_write_extraction(graph_store, extraction, replace_source_edges=is_update):
            stored_neo4j += 1

    resolved_mode = (
        ", ".join(sorted(modes_used))
        if modes_used
        else (extraction_mode or settings.extraction_mode)
    )
    run_summary = {
        "run_id": run_id,
        "dataset_name": dataset_name,
        "records_received": records_received,
        "records_valid": records_valid,
        "records_updated": records_updated,
        "records_duplicates": records_duplicates,
        "records_failed": records_failed,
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
) -> dict[str, Any]:
    """Validate, deduplicate/reconcile, extract structured knowledge, and persist with provenance."""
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

    persisted = persist_normalized_records(
        [record.model_dump() for record in batch.normalized_records],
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
    )

    return {
        "batch": batch,
        "run_id": batch.run_id,
        "records_received": batch.records_received,
        "records_valid": batch.records_valid,
        "records_updated": getattr(batch, "records_updated", 0),
        "records_duplicates": batch.records_duplicates,
        "records_failed": batch.records_failed,
        "records_loaded": batch.records_valid,
        "records_stored_in_neo4j": persisted["stored_in_neo4j"],
        "entities_extracted": persisted["entities_extracted"],
        "relationships_extracted": persisted["relationships_extracted"],
        "extraction_mode": persisted["extraction_mode"],
        "demo_mode": not graph_store.available,
        "errors": [e.model_dump() for e in batch.errors],
    }


def _call_write_extraction(
    graph_store: Any,
    extraction: Any,
    *,
    replace_source_edges: bool,
) -> bool:
    try:
        return bool(
            graph_store.write_extraction(
                extraction,
                replace_source_edges=replace_source_edges,
            )
        )
    except TypeError:
        return bool(graph_store.write_extraction(extraction))
