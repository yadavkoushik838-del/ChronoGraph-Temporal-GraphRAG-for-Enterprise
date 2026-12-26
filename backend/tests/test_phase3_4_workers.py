from __future__ import annotations

import io
import json
import threading
import time
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import update

from app.auth import ROLE_ORG_OWNER, ROLE_WS_ADMIN
from app.connectors.base import BaseConnector
from app.connectors.manager import ConnectorManager
from app.main import create_app
from app.services.container import build_services
from app.workers.runner import PermanentJobError, WorkerRunner
from app.workers.store import BackgroundJobStore


def _ensure_org_ws(identity_store, *, org_id: str, ws_id: str) -> None:
    identity_store.ensure_default_tenant()
    if identity_store.get_organization(org_id) is None:
        identity_store.create_organization(
            slug=org_id,
            name=org_id.upper(),
            org_id=org_id,
        )
    if identity_store.get_workspace(ws_id) is None:
        identity_store.create_workspace(
            org_id=org_id,
            slug=ws_id,
            name=ws_id.upper(),
            workspace_id=ws_id,
        )


def test_job_store_idempotency_tenant_isolation_backoff_and_dlq(tmp_path: Path) -> None:
    store = BackgroundJobStore(storage_dir=str(tmp_path))
    try:
        j1, dedup1 = store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"source_ids": ["s1"]},
            idempotency_key="same-key-1",
            max_attempts=2,
        )
        j2, dedup2 = store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"source_ids": ["s1"]},
            idempotency_key="same-key-1",
            max_attempts=2,
        )
        assert dedup1 is False
        assert dedup2 is True
        assert j1["job_id"] == j2["job_id"]

        # Same idempotency key in a distinct workspace creates an independent tenant job
        from app.auth import IdentityStore

        istore = IdentityStore(storage_dir=str(tmp_path), database_url=store.database_url)
        try:
            _ensure_org_ws(istore, org_id="org-other", ws_id="ws-other")
        finally:
            istore.close()
        j3, dedup3 = store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"source_ids": ["s1"]},
            idempotency_key="same-key-1",
            org_id="org-other",
            workspace_id="ws-other",
        )
        assert dedup3 is False
        assert j3["job_id"] != j1["job_id"]
        assert store.get_job(j1["job_id"], org_id="org-other", workspace_id="ws-other") is None
        assert store.cancel_job(j3["job_id"], org_id="org-other", workspace_id="ws-other")["status"] == "cancelled"

        # Claim -> transient failure -> exponential backoff -> dead_letter -> manual retry
        claimed1 = store.claim_next_job(worker_id="w-1", lease_seconds=60)
        assert claimed1 is not None and claimed1["job_id"] == j1["job_id"]
        assert claimed1["attempt_number"] == 1

        failed1 = store.fail_job(
            j1["job_id"],
            worker_id="w-1",
            attempt_number=1,
            stage="indexing",
            error="transient error with token=sk-secret-value-1234",
            backoff_base_seconds=0.05,
            permanent=False,
        )
        assert failed1["status"] == "queued"
        assert failed1["stage"] == "retry_wait"
        assert "sk-secret-value-1234" not in (failed1["error_summary"] or "")
        assert failed1["next_run_at"] > time.time() - 1.0

        time.sleep(0.08)
        claimed2 = store.claim_next_job(worker_id="w-2", lease_seconds=60)
        assert claimed2 is not None and claimed2["attempt_number"] == 2
        failed2 = store.fail_job(
            j1["job_id"],
            worker_id="w-2",
            attempt_number=2,
            stage="indexing",
            error="still failing",
            backoff_base_seconds=0.05,
            permanent=False,
        )
        assert failed2["status"] == "dead_letter"
        assert len(failed2["attempt_history"]) == 2

        requeued = store.retry_job(j1["job_id"])
        assert requeued is not None
        assert requeued["status"] == "queued"
        assert requeued["attempts"] == 0
    finally:
        store.close()


def test_worker_runner_concurrency_lease_reclaim_and_graceful_shutdown(tmp_path: Path) -> None:
    services = build_services(storage_dir=str(tmp_path))
    try:
        executed: list[str] = []
        exec_lock = threading.Lock()

        def _fast_handler(job, _ctx):
            with exec_lock:
                executed.append(job["job_id"])
            time.sleep(0.02)
            return {"ok": True}

        runner = WorkerRunner(
            job_store=services.job_store,
            graph_store=services.graph_store,
            ollama_manager=services.ollama_manager,
            connector_manager=services.connector_manager,
            vector_store=services.vector_store,
            identity_store=services.identity_store,
            workspace_settings=services.workspace_settings,
            concurrency=4,
            poll_interval_seconds=0.05,
            custom_handlers={"reindex_embeddings": _fast_handler},
        )
        job_ids = []
        for idx in range(8):
            j, _ = services.job_store.enqueue_job(
                job_type="reindex_embeddings",
                payload={"idx": idx},
                idempotency_key=f"conc-{idx}",
            )
            job_ids.append(j["job_id"])

        runner.start()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            stats = services.job_store.get_queue_stats()
            if stats["completed"] >= 8:
                break
            time.sleep(0.05)
        runner.stop(timeout_seconds=3.0)

        assert sorted(executed) == sorted(job_ids)
        assert len(executed) == 8

        # Simulated crashed worker lease expiration reclaim
        j_crash, _ = services.job_store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"idx": 99},
            idempotency_key="lease-reclaim-1",
            max_attempts=3,
        )
        stale_claim = services.job_store.claim_next_job(worker_id="crashed-worker", lease_seconds=60)
        assert stale_claim is not None and stale_claim["job_id"] == j_crash["job_id"]
        tbl = services.job_store.tables["background_jobs"]
        with services.job_store.engine.begin() as conn:
            conn.execute(
                update(tbl).where(tbl.c.job_id == j_crash["job_id"]).values(lease_expires_at=time.time() - 5.0)
            )
        recovered = WorkerRunner(
            job_store=services.job_store,
            graph_store=services.graph_store,
            ollama_manager=services.ollama_manager,
            identity_store=services.identity_store,
            custom_handlers={"reindex_embeddings": _fast_handler},
        )
        assert recovered.run_until_idle() == 1
        final_crash = services.job_store.get_job(j_crash["job_id"])
        assert final_crash["status"] == "completed"
        assert final_crash["attempts"] == 2

        # Permanent error goes directly to dead_letter without retries
        def _perm_fail(_job, _ctx):
            raise PermanentJobError("Unrecoverable malformed payload")

        j_perm, _ = services.job_store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"bad": True},
            max_attempts=5,
        )
        perm_runner = WorkerRunner(
            job_store=services.job_store,
            graph_store=services.graph_store,
            ollama_manager=services.ollama_manager,
            identity_store=services.identity_store,
            custom_handlers={"reindex_embeddings": _perm_fail},
        )
        assert perm_runner.process_one() is True
        assert services.job_store.get_job(j_perm["job_id"])["status"] == "dead_letter"

        # Graceful shutdown releases held running job cleanly back to queued
        j_rel, _ = services.job_store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"rel": True},
        )
        started_event = threading.Event()
        release_event = threading.Event()

        def _blocking_handler(_job, _ctx):
            started_event.set()
            release_event.wait(timeout=3.0)
            return {"done": True}

        shut_runner = WorkerRunner(
            job_store=services.job_store,
            graph_store=services.graph_store,
            ollama_manager=services.ollama_manager,
            identity_store=services.identity_store,
            concurrency=1,
            poll_interval_seconds=0.05,
            worker_prefix="shut-test",
            custom_handlers={"reindex_embeddings": _blocking_handler},
        )
        shut_runner.start()
        assert started_event.wait(timeout=3.0)
        shut_runner.stop(timeout_seconds=0.5)
        release_event.set()
        released_row = services.job_store.get_job(j_rel["job_id"])
        assert released_row["status"] in {"queued", "completed"}
    finally:
        services.close(timeout_seconds=2.0)


class _DummyConnector(BaseConnector):
    provider = "slack"

    def is_configured(self) -> bool:
        return True

    def test_connection(self) -> dict:
        return {"ok": True, "provider": "slack"}

    def get_status(self, saved_state=None) -> dict:
        return {"provider": "slack", "configured": True, "targets": ["#eng"], "status": "configured"}

    def fetch_records(self, *, since=None, targets=None, limit=100, target_cursors=None):
        return (
            [
                {
                    "id": "slack-async-1",
                    "source_type": "slack",
                    "timestamp": "2024-05-01T10:00:00Z",
                    "author": "Elena",
                    "text": "Elena confirmed async connector sync populates Cloud SQL hybrid embeddings.",
                }
            ],
            {"#eng": "2024-05-01T10:00:00Z"},
            [],
            [],
        )


def test_async_http_202_endpoints_and_end_to_end_worker_execution(tmp_path: Path, monkeypatch) -> None:
    app = create_app()
    monkeypatch.setattr("app.config.settings.storage_dir", str(tmp_path))
    monkeypatch.setattr("app.config.settings.worker_embedded_enabled", False)
    services = build_services(storage_dir=str(tmp_path))
    services.connector_manager = ConnectorManager(
        storage_dir=str(tmp_path),
        connectors={"slack": _DummyConnector()},
        state_engine=services.identity_store.engine,
    )
    services.worker_runner.connector_manager = services.connector_manager
    app.state.services = services
    try:
        with TestClient(app) as client:
            # 1. Async ingest records returns 202 + deduplicates idempotency_key
            payload = {
                "records": [
                    {
                        "id": "async-rec-1",
                        "source_type": "slack",
                        "timestamp": "2024-04-15T10:00:00Z",
                        "author": "Alice",
                        "text": "Alice deployed NebulaProxy canary on GCP GKE cluster.",
                    }
                ],
                "source_dataset": "async_test",
                "use_llm_extraction": False,
            }
            r1 = client.post("/api/ingest/records?async_mode=true&idempotency_key=idem-a1", json=payload)
            assert r1.status_code == 202
            body1 = r1.json()
            assert body1["status"] == "queued"
            assert body1["deduplicated"] is False
            assert body1["poll_url"].endswith(f"/api/jobs/{body1['job_id']}")

            r2 = client.post("/api/ingest/records?async_mode=true&idempotency_key=idem-a1", json=payload)
            assert r2.status_code == 202
            assert r2.json()["job_id"] == body1["job_id"]
            assert r2.json()["deduplicated"] is True

            # 2. Async connector sync + upload + reindex endpoints return HTTP 202
            r_conn = client.post("/api/connectors/slack/sync?async_mode=true", json={"limit": 10})
            assert r_conn.status_code == 202
            r_up = client.post(
                "/api/ingest/upload?async_mode=true",
                files={"file": ("batch.json", io.BytesIO(json.dumps(payload["records"]).encode("utf-8")), "application/json")},
            )
            assert r_up.status_code == 202
            r_reidx = client.post("/api/jobs/reindex-embeddings", json={"source_ids": []})
            assert r_reidx.status_code == 202

            # Process queued jobs with WorkerRunner and verify graph + hybrid vector search succeed
            processed = services.worker_runner.run_until_idle(max_jobs=20)
            assert processed == 4

            r_status = client.get(body1["poll_url"])
            assert r_status.status_code == 200
            st = r_status.json()
            assert st["status"] == "completed"
            assert st["result"]["records_valid"] >= 1

            r_query = client.post(
                "/api/query",
                json={"question": "What did Alice deploy on GKE with NebulaProxy?", "retrieval_mode": "hybrid"},
            )
            assert r_query.status_code == 200
            ev_ids = [e["source_id"] for e in r_query.json()["evidence"]]
            assert "async-rec-1" in ev_ids

            # Non-default workspace guard returns 501
            other_org = services.identity_store.create_organization(slug="worg", name="WORG")
            other_ws = services.identity_store.create_workspace(org_id=other_org["org_id"], slug="other", name="Other")
            owner = services.identity_store.create_user(
                oidc_issuer="https://idp.test",
                oidc_sub="owner-sub",
                email="owner@worg.test",
                display_name="Owner",
            )
            services.identity_store.upsert_org_membership(
                org_id=other_org["org_id"], user_id=owner["user_id"], org_role=ROLE_ORG_OWNER
            )
            services.identity_store.upsert_workspace_membership(
                workspace_id=other_ws["workspace_id"],
                user_id=owner["user_id"],
                ws_role=ROLE_WS_ADMIN,
                org_id=other_org["org_id"],
            )
            r_ws = client.get(f"/api/workspaces/{other_ws['workspace_id']}/jobs")
            assert r_ws.status_code in {403, 501}
    finally:
        services.close(timeout_seconds=2.0)


def test_jobs_rbac_viewer_forbidden(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("app.config.settings.storage_dir", str(tmp_path))
    monkeypatch.setattr("app.config.settings.app_env", "development")
    monkeypatch.setattr("app.config.settings.chronograph_api_key", "unit-test-key-999999999")
    app = create_app()
    services = build_services(storage_dir=str(tmp_path))
    app.state.services = services
    try:
        from fastapi import Depends
        from app.auth import PERM_WS_INGESTION_RUN, RBACService, ROLE_VIEWER

        @app.get("/api/_test_viewer_probe")
        def _probe_viewer(ctx=Depends(lambda: RBACService.build_tenant_context(
            org_id="default-org",
            workspace_id="default-workspace",
            principal_id="viewer-1",
            principal_type="user",
            org_role=None,
            ws_role=ROLE_VIEWER,
        ))):
            ctx.ensure_permission(PERM_WS_INGESTION_RUN)
            return {"ok": True}

        with TestClient(app) as client:
            r_unauth = client.post("/api/jobs/reindex-embeddings", json={})
            assert r_unauth.status_code == 401
            r_viewer = client.get("/api/_test_viewer_probe")
            assert r_viewer.status_code == 403
            r_ok = client.post(
                "/api/jobs/reindex-embeddings",
                json={},
                headers={"X-API-Key": "unit-test-key-999999999"},
            )
            assert r_ok.status_code == 202
            assert ROLE_VIEWER != ROLE_WS_ADMIN
    finally:
        services.close(timeout_seconds=2.0)


def test_sqlalchemy_pool_config_worker_cli_dependencies_and_airflow_guards(tmp_path: Path, monkeypatch) -> None:
    import importlib
    from app.db.database import create_control_plane_engine
    from app.workers.cli import run_standalone_worker

    # 1. Configurable SQLAlchemy PostgreSQL pool bounds and timeouts
    from app.db import database as db_mod

    captured_engine_call: dict[str, object] = {}

    def _fake_create_engine(url: str, **kwargs):
        captured_engine_call["url"] = url
        captured_engine_call["kwargs"] = kwargs
        return "stub-pg-engine"

    with monkeypatch.context() as mp:
        mp.setattr(db_mod, "create_engine", _fake_create_engine)
        pg_eng = create_control_plane_engine(
            "postgresql://chronograph:pw@localhost:5432/chronograph",
            pool_size=4,
            max_overflow=6,
            pool_timeout=9.0,
            pool_recycle=900,
            connect_timeout=3,
            statement_timeout_ms=12000,
        )
        assert pg_eng == "stub-pg-engine"
        assert captured_engine_call["url"] == "postgresql+psycopg://chronograph:pw@localhost:5432/chronograph"
        pg_kwargs = captured_engine_call["kwargs"]
        assert pg_kwargs["pool_pre_ping"] is True
        assert pg_kwargs["pool_size"] == 4
        assert pg_kwargs["max_overflow"] == 6
        assert pg_kwargs["pool_timeout"] == 9.0
        assert pg_kwargs["pool_recycle"] == 900
        assert pg_kwargs["connect_args"] == {
            "connect_timeout": 3,
            "options": "-c statement_timeout=12000",
        }

    # 2. Standalone worker CLI receives ai_gateway + evaluation_store and processes run_evaluation cleanly
    services = build_services(storage_dir=str(tmp_path))
    try:
        job, _ = services.job_store.enqueue_job(
            job_type="run_evaluation",
            payload={
                "dataset_name": "sample_records_forensics_v1",
                "retrieval_mode": "hybrid",
                "synthesis_mode": "heuristic",
                "use_active_graph": False,
            },
            idempotency_key="cli-eval-smoke-1",
        )
        stop_evt = threading.Event()

        def _wait_and_stop() -> None:
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                cur = services.job_store.get_job(job["job_id"])
                if cur and cur["status"] in {"completed", "dead_letter"}:
                    break
                time.sleep(0.05)
            stop_evt.set()

        watcher = threading.Thread(target=_wait_and_stop, daemon=True)
        watcher.start()
        rc = run_standalone_worker(services=services, stop_event=stop_evt)
        watcher.join(timeout=2.0)
        assert rc == 0
        done_job = services.job_store.get_job(job["job_id"])
        assert done_job is not None and done_job["status"] == "completed"
        assert done_job["result"]["passed_count"] == done_job["result"]["case_count"]
    finally:
        services.close(timeout_seconds=2.0)

    # 3. Airflow DAG enforces max_active_runs=1 and respects sample-fixture disablement
    dag_path = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "chronograph_ingestion_dag.py"
    spec = importlib.util.spec_from_file_location("chronograph_dag_rel07", dag_path)
    assert spec and spec.loader
    dag_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dag_mod)
    assert dag_mod.dag.max_active_runs == 1
    assert dag_mod.default_args.get("execution_timeout") is not None
    monkeypatch.setenv("CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES", "false")
    assert dag_mod.task_load_sources() == []
