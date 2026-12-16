# ChronoGraph Apache Airflow Orchestration Guide

ChronoGraph includes a containerized Apache Airflow setup (`docker-compose.yml` profile `with-airflow`) and a DAG at `airflow/dags/chronograph_ingestion_dag.py` (`dag_id="chronograph_temporal_graph_ingestion"`).

> **Environment Note**: Apache Airflow requires a POSIX runtime (Docker Linux containers on Windows) to execute its scheduler and webserver. The DAG task pipeline is unit-tested in Python via `backend/tests/test_ingestion.py` AND live-verified via Docker Compose (`with-airflow` profile) running `apache/airflow:2.10.4-python3.11`, PostgreSQL 15, healthy webserver (`http://localhost:8080/health`), healthy scheduler, live DAG execution (`chronograph_temporal_graph_ingestion`), Neo4j `:IngestionRun` / `:Source` persistence, and idempotent duplicate skipping.

---

## DAG Architecture

Schedule: `@hourly` (with `retries=2`, `retry_delay=5m`, structured `airflow.task` logging, and `_on_task_failure` callback).

```
[t1: load_staged_sample_datasets]
        │  Loads data/sample_records.json + data/samples/*.json
        ▼
[t2: validate_and_deduplicate]
        │  Normalizes UTC timestamps, computes SHA-256 content hashes, checks seen keys in Neo4j/DemoStore
        ▼
[t3: persist_metadata_and_temporal_graph]
        │  Preserves full source provenance (author, team, source_name, original_ref, synthetic=true),
        │  extracts entities & relationships, persists idempotently via MERGE, logs IngestionRun
        ▼
[t4: sync_configured_saas_connectors]
           Checks SLACK_BOT_TOKEN / GITHUB_TOKEN / JIRA_* credentials.
           Configured connectors run incremental sync with persistent cursors; unconfigured providers skip cleanly.
```

---

## Sample Dataset vs Live SaaS Clarification

- **Tasks `t1` → `t3`** explicitly schedule the repository's **synthetic** enterprise forensics fixtures (`dataset_name="airflow_synthetic_sample_sync"`). Re-running the DAG skips duplicate records automatically via content hash and source ID checks.
- **Task `t4`** invokes `ConnectorManager` (`backend/app/connectors/manager.py`). If `SLACK_BOT_TOKEN`, `GITHUB_TOKEN`, or `JIRA_BASE_URL`/`JIRA_API_TOKEN` are set in `.env`, `t4` performs real incremental API synchronization; otherwise each unconfigured connector logs a skip status and produces **zero fabricated records**.

---

## Container Configuration (`with-airflow` Profile)

- **`airflow/Dockerfile`**: Extends `apache/airflow:2.10.4-python3.11`, installs `airflow/requirements-airflow.txt`, copies `backend/app`, `data`, and `airflow/dags`, and sets `PYTHONPATH=/opt/chronograph/backend` and `DATA_DIR=/opt/chronograph/data`.
- **Metadata Database**: Dedicated `postgres:15-alpine` (`airflow-postgres`) initialized by `airflow-init` (`airflow db migrate` + Admin user creation).
- **Shared State Volume**: Both `backend` and Airflow services mount `backend_state` so incremental connector cursors remain consistent across API requests and scheduled DAG runs.

## Starting Airflow with Docker Compose

```powershell
# Launch core stack + Airflow PostgreSQL, webserver, and scheduler
docker compose --profile with-airflow up --build -d

# Trigger a manual DAG run via Airflow CLI inside the scheduler container
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags trigger chronograph_temporal_graph_ingestion
```

Airflow Web UI: `http://localhost:8080` (default credentials configured via `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` in `.env`).
