"""Apache Airflow DAG for scheduled ChronoGraph sample dataset ingestion.

Scope & Integration Notice:
- This DAG orchestrates periodic ingestion of the local synthetic sample
  corpus (`data/sample_records.json` and `data/samples/*.json`) and staged
  JSON export files into ChronoGraph's temporal knowledge graph.
- Live Slack Web API, GitHub REST/Webhook, and Jira REST API connectors are
  NOT implemented in this repository; treat this workflow strictly as a
  reproducible local/staged JSON ingestion pipeline.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import sys
from typing import Any

# Ensure ChronoGraph backend app is importable when Airflow runs in container or locally
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_BACKEND_DIR = _PROJECT_ROOT / "backend"
if str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # pragma: no cover - lightweight stub for non-Airflow test environments
    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id: str, **kwargs):
            self.dag_id = dag_id
            self.tags = kwargs.get("tags", [])
            self.description = kwargs.get("description", "")
            self.kwargs = kwargs
            self.tasks: list[Any] = []

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    class PythonOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, python_callable, dag=None, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.downstream_task_ids: list[str] = []

        def __rshift__(self, other):
            self.downstream_task_ids.append(other.task_id)
            return other


def task_load_sources(**context) -> list[dict[str, Any]]:
    """Load synthetic JSON sample records and annotate staging provenance."""
    from app.ingestion.loader import load_all_sample_records

    records = load_all_sample_records()
    for rec in records:
        rec["synthetic"] = True
        rec.setdefault("ingested_via", "airflow_sample_dag")
    return records


def task_validate_and_normalize(graph_store: Any = None, **context) -> dict[str, Any]:
    """Validate, normalize UTC timestamps, and incrementally deduplicate against the graph store."""
    from app.graph.neo4j_store import GraphStore
    from app.ingestion.pipeline import IngestionPipeline

    ti = context.get("ti")
    raw_records = ti.xcom_pull(task_ids="load_staged_sample_datasets") if ti else None
    if raw_records is None:
        raw_records = task_load_sources()

    owns_store = graph_store is None
    store = graph_store or GraphStore()
    try:
        seen_ids, seen_hashes = store.get_seen_keys()
    finally:
        if owns_store:
            store.close()

    pipeline = IngestionPipeline(existing_ids=seen_ids, existing_hashes=seen_hashes)
    batch = pipeline.process_batch(
        raw_records,
        dataset_name="airflow_synthetic_sample_sync",
    )
    return {
        "run_id": batch.run_id,
        "dataset_name": batch.dataset_name,
        "records_received": batch.records_received,
        "records_valid": batch.records_valid,
        "records_duplicates": batch.records_duplicates,
        "records_failed": batch.records_failed,
        "started_at": batch.started_at,
        "completed_at": batch.completed_at,
        "records": [record.model_dump() for record in batch.normalized_records],
    }


def task_extract_and_load_graph(
    graph_store: Any = None,
    extraction_mode: str | None = None,
    **context,
) -> dict[str, Any]:
    """Persist full source provenance/metadata and extracted temporal graph triples."""
    from app.extraction.extractor import extract_structured_record
    from app.graph.neo4j_store import GraphStore

    ti = context.get("ti")
    payload = ti.xcom_pull(task_ids="validate_and_deduplicate") if ti else None

    owns_store = graph_store is None
    store = graph_store or GraphStore()
    try:
        if payload is None:
            payload = task_validate_and_normalize(graph_store=store)

        normalized = payload.get("records", [])
        stored_count = 0
        entities_count = 0
        relationships_count = 0
        modes_used: set[str] = set()

        for record in normalized:
            # Preserve source_name, original_ref, author, team, synthetic, content_hash, and metadata
            store.write_source_metadata(record)
            extraction = extract_structured_record(record, mode=extraction_mode)
            modes_used.add(extraction.extraction_mode)
            entities_count += len(extraction.entities)
            relationships_count += len(extraction.relationships)
            if store.write_extraction(extraction):
                stored_count += 1

        run_summary = {
            "run_id": payload.get("run_id", "airflow-manual"),
            "dataset_name": payload.get("dataset_name", "airflow_synthetic_sample_sync"),
            "records_received": payload.get("records_received", len(normalized)),
            "records_valid": payload.get("records_valid", len(normalized)),
            "records_duplicates": payload.get("records_duplicates", 0),
            "records_failed": payload.get("records_failed", 0),
            "entities_extracted": entities_count,
            "relationships_extracted": relationships_count,
            "extraction_mode": ", ".join(sorted(modes_used)) if modes_used else (extraction_mode or "none"),
            "started_at": payload.get("started_at", ""),
            "completed_at": payload.get("completed_at", ""),
            "neo4j_persisted": store.available,
        }
        store.record_ingestion_run(run_summary)

        return {
            "processed": len(normalized),
            "duplicates_skipped": payload.get("records_duplicates", 0),
            "stored_in_neo4j": stored_count,
            "entities_extracted": entities_count,
            "relationships_extracted": relationships_count,
            "neo4j_available": store.available,
        }
    finally:
        if owns_store:
            store.close()


default_args = {
    "owner": "chronograph-data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="chronograph_temporal_graph_ingestion",
    default_args=default_args,
    description=(
        "Scheduled ingestion of synthetic Slack/GitHub/Jira sample JSON fixtures "
        "into ChronoGraph with full provenance preservation (live SaaS APIs not enabled)."
    ),
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["chronograph", "sample-dataset", "synthetic-data", "forensics"],
) as dag:
    t1 = PythonOperator(
        task_id="load_staged_sample_datasets",
        python_callable=task_load_sources,
    )
    t2 = PythonOperator(
        task_id="validate_and_deduplicate",
        python_callable=task_validate_and_normalize,
    )
    t3 = PythonOperator(
        task_id="persist_metadata_and_temporal_graph",
        python_callable=task_extract_and_load_graph,
    )

    t1 >> t2 >> t3
