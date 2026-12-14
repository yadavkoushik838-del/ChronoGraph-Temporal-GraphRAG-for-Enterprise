"""Apache Airflow DAG for scheduled ChronoGraph enterprise forensics ingestion.

Orchestrates periodic extraction, validation/normalization, deduplication,
LLM temporal entity/relationship extraction, and Neo4j graph persistence.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import sys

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


def task_load_sources(**context) -> list[dict]:
    from app.ingestion.loader import load_all_sample_records

    records = load_all_sample_records()
    return records


def task_validate_and_normalize(**context) -> list[dict]:
    from app.ingestion.pipeline import IngestionPipeline
    from app.ingestion.loader import load_all_sample_records

    ti = context.get("ti")
    raw_records = ti.xcom_pull(task_ids="load_enterprise_sources") if ti else load_all_sample_records()
    pipeline = IngestionPipeline()
    batch = pipeline.process_batch(raw_records, dataset_name="airflow_scheduled_sync")
    return [record.model_dump() for record in batch.normalized_records]


def task_extract_and_load_graph(**context) -> dict:
    from app.extraction.extractor import extract_structured_record
    from app.graph.neo4j_store import GraphStore
    from app.ingestion.loader import load_all_sample_records
    from app.ingestion.pipeline import IngestionPipeline

    ti = context.get("ti")
    normalized = ti.xcom_pull(task_ids="validate_and_normalize") if ti else None
    if not normalized:
        batch = IngestionPipeline().process_batch(load_all_sample_records())
        normalized = [r.model_dump() for r in batch.normalized_records]

    store = GraphStore()
    stored_count = 0
    try:
        for record in normalized:
            extraction = extract_structured_record(record)
            if store.write_extraction(extraction):
                stored_count += 1
        return {
            "processed": len(normalized),
            "stored_in_neo4j": stored_count,
            "neo4j_available": store.available,
        }
    finally:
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
    description="Ingest Slack, GitHub, and Jira logs into ChronoGraph Neo4j Temporal Knowledge Graph",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["chronograph", "graphrag", "forensics"],
) as dag:
    t1 = PythonOperator(
        task_id="load_enterprise_sources",
        python_callable=task_load_sources,
    )
    t2 = PythonOperator(
        task_id="validate_and_normalize",
        python_callable=task_validate_and_normalize,
    )
    t3 = PythonOperator(
        task_id="extract_and_load_temporal_graph",
        python_callable=task_extract_and_load_graph,
    )

    t1 >> t2 >> t3
