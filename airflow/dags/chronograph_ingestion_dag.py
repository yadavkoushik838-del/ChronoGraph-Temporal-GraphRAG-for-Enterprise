"""Apache Airflow DAG for scheduled ChronoGraph ingestion.

Supports:
1. Scheduled incremental ingestion of local synthetic sample datasets (`data/sample_records.json`
   and `data/samples/*.json`) with full source metadata & provenance persistence.
2. Optional live SaaS connector incremental sync (Slack, GitHub, Jira) whenever credentials
   (`SLACK_BOT_TOKEN`, `GITHUB_TOKEN`, `JIRA_API_TOKEN`) are configured in the environment.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os
from pathlib import Path
import sys
from typing import Any

logger = logging.getLogger("airflow.task")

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
            self.max_active_runs = kwargs.get("max_active_runs")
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


def _resolve_dag_tenant_context(
    context: dict[str, Any],
    *,
    org_id: str | None = None,
    workspace_id: str | None = None,
    correlation_id: str | None = None,
):
    from app.auth import ROLE_WS_ADMIN, RBACService
    from app.config import settings

    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) if dag_run is not None else None
    conf_dict = conf if isinstance(conf, dict) else {}
    eff_org = (org_id or conf_dict.get("org_id") or settings.default_org_id or "default-org").strip()
    eff_ws = (
        workspace_id or conf_dict.get("workspace_id") or settings.default_workspace_id or "default-workspace"
    ).strip()
    return RBACService.build_tenant_context(
        org_id=eff_org,
        workspace_id=eff_ws,
        principal_id="airflow:scheduler",
        principal_type="service_account",
        org_role=None,
        ws_role=ROLE_WS_ADMIN,
        correlation_id=correlation_id or "airflow-dag",
    )


def _on_task_failure(context: dict[str, Any]) -> None:
    from app.observability import redact_secrets

    ti = context.get("ti")
    exc = context.get("exception")
    safe_exc = redact_secrets(str(exc)) if exc else "unknown"
    logger.error("ChronoGraph Airflow task %s failed: %s", getattr(ti, "task_id", "unknown"), safe_exc)


def _should_ingest_samples(context: dict[str, Any]) -> bool:
    """Enable sample fixture loading by default in non-production, unless explicitly disabled."""
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) if dag_run is not None else None
    if isinstance(conf, dict) and "ingest_samples" in conf:
        return bool(conf["ingest_samples"])
    raw = os.getenv("CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES")
    if raw is not None and raw.strip() != "":
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    app_env = (os.getenv("APP_ENV") or "development").strip().lower()
    return app_env not in {"prod", "production"}


def task_load_sources(**context) -> list[dict[str, Any]]:
    """Load synthetic JSON sample records and annotate staging provenance."""
    from app.ingestion.loader import load_all_sample_records

    if not _should_ingest_samples(context):
        logger.info("Skipping synthetic sample dataset ingestion based on runtime configuration.")
        return []

    records = load_all_sample_records()
    for rec in records:
        rec["synthetic"] = True
        rec.setdefault("ingested_via", "airflow_sample_dag")
    logger.info("Loaded %d staged sample records for ChronoGraph ingestion.", len(records))
    return records


def task_validate_and_normalize(
    graph_store: Any = None,
    *,
    org_id: str | None = None,
    workspace_id: str | None = None,
    **context,
) -> dict[str, Any]:
    """Validate, normalize UTC timestamps, and incrementally deduplicate against the graph store."""
    from app.auth import tenant_context_scope
    from app.graph.neo4j_store import GraphStore
    from app.ingestion.pipeline import IngestionPipeline

    ctx = _resolve_dag_tenant_context(context, org_id=org_id, workspace_id=workspace_id)
    ti = context.get("ti")
    raw_records = ti.xcom_pull(task_ids="load_staged_sample_datasets") if ti else None
    if raw_records is None:
        raw_records = task_load_sources(**context)

    owns_store = graph_store is None
    store = graph_store or GraphStore()
    try:
        with tenant_context_scope(ctx):
            if hasattr(store, "get_seen_id_hashes"):
                seen_id_hashes = store.get_seen_id_hashes(tenant_context=ctx)
                seen_ids = set(seen_id_hashes.keys())
                seen_hashes = {h for h in seen_id_hashes.values() if h}
            else:
                seen_ids, seen_hashes = store.get_seen_keys(tenant_context=ctx)
                seen_id_hashes = {}
    finally:
        if owns_store:
            store.close()

    pipeline = IngestionPipeline(
        existing_ids=seen_ids,
        existing_hashes=seen_hashes,
        existing_id_hashes=seen_id_hashes,
    )
    batch = pipeline.process_batch(
        raw_records,
        dataset_name="airflow_synthetic_sample_sync",
    )
    logger.info(
        "Validated batch %s for workspace %s/%s: valid=%d, duplicates=%d, failed=%d",
        batch.run_id,
        ctx.org_id,
        ctx.workspace_id,
        batch.records_valid,
        batch.records_duplicates,
        batch.records_failed,
    )
    return {
        "run_id": batch.run_id,
        "org_id": ctx.org_id,
        "workspace_id": ctx.workspace_id,
        "dataset_name": batch.dataset_name,
        "records_received": batch.records_received,
        "records_valid": batch.records_valid,
        "records_updated": getattr(batch, "records_updated", 0),
        "records_duplicates": batch.records_duplicates,
        "records_failed": batch.records_failed,
        "updated_record_ids": list(getattr(batch, "updated_record_ids", [])),
        "started_at": batch.started_at,
        "completed_at": batch.completed_at,
        "records": [record.model_dump() for record in batch.normalized_records],
    }


def task_extract_and_load_graph(
    graph_store: Any = None,
    extraction_mode: str | None = None,
    *,
    org_id: str | None = None,
    workspace_id: str | None = None,
    **context,
) -> dict[str, Any]:
    """Persist full source provenance/metadata and extracted temporal graph triples."""
    from app.auth import tenant_context_scope
    from app.graph.neo4j_store import GraphStore
    from app.observability import correlation_context, redact_secrets
    from app.services.ingestion_service import persist_normalized_records

    ti = context.get("ti")
    payload = ti.xcom_pull(task_ids="validate_and_deduplicate") if ti else None

    owns_store = graph_store is None
    store = graph_store or GraphStore()
    try:
        if payload is None:
            payload = task_validate_and_normalize(
                graph_store=store,
                org_id=org_id,
                workspace_id=workspace_id,
                **context,
            )

        run_id = payload.get("run_id", "airflow-manual")
        ctx = _resolve_dag_tenant_context(
            context,
            org_id=org_id or payload.get("org_id"),
            workspace_id=workspace_id or payload.get("workspace_id"),
            correlation_id=run_id,
        )
        with correlation_context(run_id), tenant_context_scope(ctx):
            normalized = payload.get("records", [])
            persisted = persist_normalized_records(
                normalized,
                graph_store=store,
                run_id=run_id,
                dataset_name=payload.get("dataset_name", "airflow_synthetic_sample_sync"),
                records_received=payload.get("records_received", len(normalized)),
                records_valid=payload.get("records_valid", len(normalized)),
                records_updated=payload.get("records_updated", 0),
                records_duplicates=payload.get("records_duplicates", 0),
                records_failed=payload.get("records_failed", 0),
                started_at=payload.get("started_at", ""),
                completed_at=payload.get("completed_at", ""),
                extraction_mode=extraction_mode,
                updated_record_ids=set(payload.get("updated_record_ids", [])),
                tenant_context=ctx,
            )
            if persisted.get("records_failed", 0) > 0:
                raise RuntimeError(
                    f"ChronoGraph persistence failed for {persisted['records_failed']} record(s): "
                    f"{redact_secrets(str(persisted.get('processing_errors') or []))}"
                )
            stored_count = persisted["stored_in_neo4j"]
            entities_count = persisted["entities_extracted"]
            relationships_count = persisted["relationships_extracted"]
            logger.info(
                "Completed graph persistence for %s/%s: processed=%d neo4j_stored=%d entities=%d relationships=%d",
                ctx.org_id,
                ctx.workspace_id,
                persisted.get("records_valid", len(normalized)),
                stored_count,
                entities_count,
                relationships_count,
            )

            return {
                "org_id": ctx.org_id,
                "workspace_id": ctx.workspace_id,
                "processed": persisted.get("records_valid", len(normalized)),
                "duplicates_skipped": persisted.get("records_duplicates", payload.get("records_duplicates", 0)),
                "stored_in_neo4j": stored_count,
                "entities_extracted": entities_count,
                "relationships_extracted": relationships_count,
                "neo4j_available": store.available,
            }
    finally:
        if owns_store:
            store.close()


def task_sync_configured_connectors(
    graph_store: Any = None,
    *,
    org_id: str | None = None,
    workspace_id: str | None = None,
    **context,
) -> dict[str, Any]:
    """Incrementally sync configured Slack, GitHub, and Jira connectors (no-op if unconfigured)."""
    from app.auth import tenant_context_scope
    from app.connectors.manager import ConnectorManager
    from app.graph.neo4j_store import GraphStore
    from app.observability import correlation_context, redact_secrets

    ctx = _resolve_dag_tenant_context(
        context,
        org_id=org_id,
        workspace_id=workspace_id,
        correlation_id="airflow-connectors",
    )
    owns_store = graph_store is None
    store = graph_store or GraphStore()
    manager = ConnectorManager()
    results: dict[str, Any] = {}
    failures: list[str] = []
    try:
        with correlation_context("airflow-connectors"), tenant_context_scope(ctx):
            for provider, connector in manager.connectors.items():
                if not connector.is_configured():
                    logger.info("Skipping %s connector sync: credentials not configured.", provider)
                    results[provider] = {"skipped": True, "reason": "not_configured"}
                    continue
                try:
                    sync_res = manager.sync_connector(
                        provider,
                        graph_store=store,
                        tenant_context=ctx,
                    )
                    results[provider] = sync_res
                    if sync_res.get("records_failed", 0) > 0 or sync_res.get("target_errors"):
                        failures.append(
                            f"{provider}: failed_records={sync_res.get('records_failed', 0)} "
                            f"target_errors={sync_res.get('target_errors') or {}}"
                        )
                except Exception as exc:
                    safe_err = redact_secrets(str(exc))
                    logger.error("Connector %s sync encountered error: %s", provider, safe_err)
                    results[provider] = {"error": safe_err}
                    failures.append(f"{provider}: {safe_err}")
            if failures:
                raise RuntimeError("Connector sync failures: " + "; ".join(failures))
            return results
    finally:
        manager.close()
        if owns_store:
            store.close()


default_args = {
    "owner": "chronograph-data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="chronograph_temporal_graph_ingestion",
    default_args=default_args,
    description=(
        "Scheduled incremental ingestion of synthetic Slack/GitHub/Jira sample fixtures "
        "and configured live SaaS connectors into ChronoGraph Neo4j."
    ),
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["chronograph", "sample-dataset", "connectors", "forensics"],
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
    t4 = PythonOperator(
        task_id="sync_configured_saas_connectors",
        python_callable=task_sync_configured_connectors,
    )

    t1 >> t2 >> t3 >> t4
