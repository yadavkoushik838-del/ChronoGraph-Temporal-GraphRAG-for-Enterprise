from __future__ import annotations

import concurrent.futures
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
from fastapi.testclient import TestClient

from app.api.deps import get_services
from app.config import settings
from app.connectors.base import ConnectorStateStore
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.main import create_app
from app.observability import (
    BackgroundTaskManager,
    MetricsRegistry,
    RedactingLogFilter,
    StructuredJsonFormatter,
    correlation_context,
    redact_secrets,
    sanitize_log_value,
    write_json_atomic,
)
from app.services.container import ServiceContainer


def _isolated_ops_client(
    tmp_path: Path,
    *,
    graph_store: GraphStore | None = None,
    ollama_manager: OllamaClientManager | None = None,
    connector_manager: ConnectorManager | None = None,
) -> tuple[TestClient, ServiceContainer]:
    app = create_app()
    services = ServiceContainer(
        graph_store=graph_store or GraphStore(uri="", storage_dir=str(tmp_path)),
        conversations=ConversationStore(tmp_path),
        ollama_manager=ollama_manager or OllamaClientManager(
            base_url="http://127.0.0.1:11434",
            model="llama3.2:3b",
            transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"models": []})),
        ),
        connector_manager=connector_manager or ConnectorManager(storage_dir=str(tmp_path)),
    )
    app.state.services = services
    app.dependency_overrides[get_services] = lambda: services
    return TestClient(app), services


def test_structured_logging_redaction_and_correlation_propagation(tmp_path):
    # 1. Secret string & nested dict redaction
    fake_slack_tok = "xoxb-" + "1234567890-abcdef"
    fake_gh_tok = "ghp_" + "secretvalue12345"
    raw_msg = (
        "Connecting to bolt://neo4j:supersecretpw@db.internal:7687 with "
        "Authorization: Bearer tok_live_abc123456 and X-API-Key=chronograph-secret-val "
        f"{fake_slack_tok}"
    )
    masked = redact_secrets(raw_msg, extra_secrets=("chronograph-secret-val",))
    assert "supersecretpw" not in masked
    assert "tok_live_abc123456" not in masked
    assert "chronograph-secret-val" not in masked
    assert fake_slack_tok not in masked
    assert "bolt://***:***@db.internal:7687" in masked

    sanitized_dict = sanitize_log_value(
        {
            "provider": "jira",
            "api_auth_enabled": True,
            "neo4j_password_configured": True,
            "api_key": "raw-api-key-val",
            "jira_email": "ops@example.com",
            "nested": {"authorization": "Bearer secret_abc", "records_valid": 4},
        }
    )
    assert sanitized_dict["api_auth_enabled"] is True
    assert sanitized_dict["neo4j_password_configured"] is True
    assert sanitized_dict["api_key"] == "[REDACTED]"
    assert sanitized_dict["jira_email"] == "[REDACTED]"
    assert sanitized_dict["nested"]["authorization"] == "[REDACTED]"
    assert sanitized_dict["nested"]["records_valid"] == 4

    # 2. StructuredJsonFormatter + RedactingLogFilter correlation ID formatting
    formatter = StructuredJsonFormatter()
    log_filter = RedactingLogFilter()
    with correlation_context("cid-test-999"):
        record = logging.LogRecord(
            name="chronograph.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="Failed with password=hidden_pw",
            args=(),
            exc_info=None,
        )
        record.event = "test.event"
        record.context = {"token": fake_gh_tok, "count": 3}
        assert log_filter.filter(record)
        parsed = json.loads(formatter.format(record))
        assert parsed["correlation_id"] == "cid-test-999"
        assert parsed["event"] == "test.event"
        assert "hidden_pw" not in parsed["message"]
        assert parsed["context"]["token"] == "[REDACTED]"
        assert parsed["context"]["count"] == 3

    # 3. HTTP correlation header creation, propagation, sanitization, and SSE propagation
    client, _ = _isolated_ops_client(tmp_path)
    with client:
        r_auto = client.get("/api/live")
        assert r_auto.status_code == 200
        assert r_auto.headers.get("X-Correlation-ID", "").startswith("req-")

        r_custom = client.get("/api/live", headers={"X-Correlation-ID": "trace-ops-42"})
        assert r_custom.headers.get("X-Correlation-ID") == "trace-ops-42"

        # Unsafe control characters in correlation header are replaced
        r_unsafe = client.get("/api/live", headers={"X-Correlation-ID": "bad id;rm -rf /"})
        assert r_unsafe.headers.get("X-Correlation-ID") != "bad id;rm -rf /"
        assert r_unsafe.headers.get("X-Correlation-ID", "").startswith("req-")

        ing = client.post(
            "/api/ingest/sample?include_all=false&extraction_mode=heuristic",
            headers={"X-Correlation-ID": "trace-ingest-1"},
        )
        assert ing.status_code == 200
        assert ing.headers.get("X-Correlation-ID") == "trace-ingest-1"
        assert ing.json()["correlation_id"] == "trace-ingest-1"

        q_res = client.post(
            "/api/query",
            json={"question": "Why did the company migrate from AWS to GCP?"},
            headers={"X-Correlation-ID": "trace-query-1"},
        )
        assert q_res.status_code == 200
        assert q_res.headers.get("X-Correlation-ID") == "trace-query-1"
        assert q_res.json()["correlation_id"] == "trace-query-1"

        err_res = client.post(
            "/api/query",
            json={"question": "Who?", "as_of": "not-a-date"},
            headers={"X-Correlation-ID": "trace-err-1"},
        )
        assert err_res.status_code == 400
        assert err_res.headers.get("X-Correlation-ID") == "trace-err-1"
        assert err_res.json()["correlation_id"] == "trace-err-1"


def test_separated_health_readiness_optional_ollama_timeouts_and_sanitization(tmp_path):
    orig_ext = settings.extraction_mode
    orig_syn = settings.synthesis_mode
    orig_timeout = settings.readiness_probe_timeout_seconds
    orig_key = settings.chronograph_api_key
    try:
        # Mock healthy Neo4j driver while asserting get_analytics is NOT called by /api/health or /api/ready
        mock_driver = MagicMock()
        mock_driver.verify_connectivity.return_value = None
        mock_session = MagicMock()
        mock_session.run.return_value.single.return_value = {"c": 4}
        mock_driver.session.return_value.__enter__.return_value = mock_session

        store = GraphStore(
            uri="bolt://neo4j:secret_pw_in_uri@internal.neo4j:7687",
            username="neo4j",
            password="secret_pw_in_uri",
            storage_dir=str(tmp_path),
            driver=mock_driver,
        )
        analytics_calls = 0

        def _forbid_analytics():
            nonlocal analytics_calls
            analytics_calls += 1
            raise AssertionError("Health/readiness probes must not trigger expensive get_analytics()")

        store.get_analytics = _forbid_analytics  # type: ignore[method-assign]

        ready_ollama = OllamaClientManager(
            base_url="http://ollama.internal:11434",
            model="llama3.2:3b",
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json={"models": [{"name": "llama3.2:3b"}]})
            ),
        )
        client, _ = _isolated_ops_client(tmp_path, graph_store=store, ollama_manager=ready_ollama)
        with client:
            live = client.get("/api/live")
            assert live.status_code == 200
            assert live.json()["probe_type"] == "liveness"
            assert analytics_calls == 0

            health = client.get("/api/health")
            assert health.status_code == 200
            h_json = health.json()
            assert h_json["probe_type"] == "liveness"
            assert h_json["totals"]["source_records"] == 4
            assert "secret_pw_in_uri" not in health.text
            assert "internal.neo4j" not in health.text
            assert "ollama.internal" not in health.text
            assert analytics_calls == 0

            ready = client.get("/api/ready")
            assert ready.status_code == 200
            r_json = ready.json()
            assert r_json["probe_type"] == "readiness"
            assert r_json["ready"] is True
            assert r_json["totals"] is None
            assert analytics_calls == 0

        # Exiting TestClient closes injected GraphStore cleanly
        assert store.driver is None

        # Heuristic-only mode makes Ollama optional on /api/ready
        settings.extraction_mode = "heuristic"
        settings.synthesis_mode = "heuristic"
        store_heur = GraphStore(
            uri="bolt://neo4j:secret_pw_in_uri@internal.neo4j:7687",
            username="neo4j",
            password="secret_pw_in_uri",
            storage_dir=str(tmp_path),
            driver=mock_driver,
        )
        down_ollama = OllamaClientManager(
            base_url="http://127.0.0.1:11434",
            model="llama3.2:3b",
            transport=httpx.MockTransport(
                lambda req: (_ for _ in ()).throw(
                    httpx.ConnectError("secret_internal_host_leak connection refused", request=req)
                )
            ),
        )
        client_heur, _ = _isolated_ops_client(tmp_path, graph_store=store_heur, ollama_manager=down_ollama)
        with client_heur:
            r_heur = client_heur.get("/api/ready")
            assert r_heur.status_code == 200
            payload_heur = r_heur.json()
            assert payload_heur["ready"] is True
            assert payload_heur["ollama_required"] is False
            assert "ollama_unavailable" in payload_heur["warnings"]
            assert payload_heur["blockers"] == []
            assert "secret_internal_host_leak" not in r_heur.text

        # Auto mode with unavailable Ollama fails strict readiness cleanly and sanitizes error
        settings.extraction_mode = "auto"
        settings.synthesis_mode = "auto"
        store_auto = GraphStore(
            uri="bolt://neo4j:secret_pw_in_uri@internal.neo4j:7687",
            username="neo4j",
            password="secret_pw_in_uri",
            storage_dir=str(tmp_path),
            driver=mock_driver,
        )
        client_auto, _ = _isolated_ops_client(tmp_path, graph_store=store_auto, ollama_manager=down_ollama)
        with client_auto:
            r_auto = client_auto.get("/api/ready")
            assert r_auto.status_code == 503
            p_auto = r_auto.json()
            assert p_auto["ready"] is False
            assert "ollama_unavailable" in p_auto["blockers"]
            assert "secret_internal_host_leak" not in r_auto.text
            assert p_auto["ollama_error"] == "Service unreachable."

            # allow_demo recovers 200 degraded
            assert client_auto.get("/api/ready?allow_demo=true").status_code == 200

        # Timeout-bounded /api/ready check when dependency stalls
        settings.readiness_probe_timeout_seconds = 0.2
        release_stall = threading.Event()

        def _stalled_ollama(req: httpx.Request) -> httpx.Response:
            release_stall.wait(timeout=3.0)
            return httpx.Response(200, json={"models": []})

        stalled_mgr = OllamaClientManager(
            base_url="http://127.0.0.1:11434",
            model="llama3.2:3b",
            transport=httpx.MockTransport(_stalled_ollama),
        )
        store_timeout = GraphStore(
            uri="bolt://neo4j:secret_pw_in_uri@internal.neo4j:7687",
            username="neo4j",
            password="secret_pw_in_uri",
            storage_dir=str(tmp_path),
            driver=mock_driver,
        )
        client_timeout, services_timeout = _isolated_ops_client(
            tmp_path,
            graph_store=store_timeout,
            ollama_manager=stalled_mgr,
        )
        with client_timeout:
            t0 = time.monotonic()
            r_timeout = client_timeout.get("/api/ready")
            elapsed = time.monotonic() - t0
            release_stall.set()
            assert r_timeout.status_code == 503
            assert elapsed < 1.5
            t_json = r_timeout.json()
            assert "ollama_probe_timeout" in t_json["blockers"]
            assert t_json["ollama"]["timed_out"] is True
            snap = services_timeout.metrics.snapshot()
            task_entries = snap["counters"].get("chronograph_background_tasks_total", [])
            assert any(
                e["labels"] == {"outcome": "timeout", "task_type": "health_probe"}
                for e in task_entries
            )
    finally:
        settings.extraction_mode = orig_ext
        settings.synthesis_mode = orig_syn
        settings.readiness_probe_timeout_seconds = orig_timeout
        settings.chronograph_api_key = orig_key


def test_metrics_endpoint_registration_cardinality_and_security(tmp_path):
    orig_key = settings.chronograph_api_key
    settings.chronograph_api_key = ""
    client, services = _isolated_ops_client(tmp_path)
    try:
        with client:
            client.post("/api/ingest/sample?include_all=false&extraction_mode=heuristic")
            client.post(
                "/api/query",
                json={"question": "Why did the company migrate from AWS to GCP?"},
            )
            # Dynamic source lookup uses route template label instead of raw high-cardinality ID
            client.get("/api/sources/slack-nonexistent-99999")

            # Also record a synthetic connector sync error metric via manager
            services.metrics.record_connector_sync(
                provider="github",
                outcome="partial_failure",
                duration_seconds=0.12,
                failed_targets=1,
            )

            # Unauthenticated check fails when API key configured
            settings.chronograph_api_key = "metrics-prod-secret-123"
            assert client.get("/api/metrics").status_code == 401

            metrics_res = client.get(
                "/api/metrics",
                headers={"X-API-Key": "metrics-prod-secret-123"},
            )
            assert metrics_res.status_code == 200
            m_json = metrics_res.json()
            assert "gauges" in m_json
            assert m_json["gauges"]["graph_available"] in {0, 1}
            counters = m_json["counters"]
            assert "chronograph_http_requests_total" in counters
            assert "chronograph_ingestion_batches_total" in counters
            assert "chronograph_ingestion_records_total" in counters
            assert "chronograph_queries_total" in counters
            assert "chronograph_connector_syncs_total" in counters
            assert "chronograph_connector_failures_total" in counters

            # High-cardinality source IDs and raw query text must never appear in metric labels
            serialized_metrics = json.dumps(m_json)
            assert "slack-nonexistent-99999" not in serialized_metrics
            assert "migrate from AWS" not in serialized_metrics
            assert "/api/sources/{source_id}" in serialized_metrics

            # Prometheus exposition format
            prom_res = client.get(
                "/api/metrics?format=prometheus",
                headers={"Authorization": "Bearer metrics-prod-secret-123"},
            )
            assert prom_res.status_code == 200
            assert "chronograph_http_requests_total" in prom_res.text
            assert "chronograph_query_duration_seconds_bucket" in prom_res.text
            assert "# TYPE chronograph_graph_available gauge" in prom_res.text
    finally:
        settings.chronograph_api_key = orig_key


def test_graceful_shutdown_task_cleanup_and_failure_isolation(tmp_path):
    # 1. Warmup cancellation & shutdown
    stall = threading.Event()

    def _slow_ollama_tags(req: httpx.Request) -> httpx.Response:
        stall.wait(timeout=3.0)
        return httpx.Response(200, json={"models": []})

    ollama_mgr = OllamaClientManager(
        base_url="http://127.0.0.1:11434",
        model="llama3.2:3b",
        transport=httpx.MockTransport(_slow_ollama_tags),
    )
    # Seed dummy cached LLM object to confirm cache release on shutdown
    ollama_mgr._llm_cache[("k", False, 10, 10)] = object()
    th = ollama_mgr.warm_up_async(force=True)
    assert th is not None and th.is_alive()
    stall.set()
    ollama_mgr.shutdown(timeout=1.5)
    assert not th.is_alive()
    assert ollama_mgr._llm_cache == {}
    assert ollama_mgr.warm_up_async(force=True) is None

    # 2. BackgroundTaskManager cancellation, failure capture & secret redaction
    metrics = MetricsRegistry()
    btm = BackgroundTaskManager(metrics=metrics)

    def _failing_bg(_stop: threading.Event) -> None:
        raise RuntimeError("boom with token=secret_bg_tok")

    fail_th = btm.spawn("bad-bg", _failing_bg, task_type="test_job", correlation_id="bg-fail-1")
    assert fail_th is not None
    fail_th.join(timeout=2.0)
    assert len(btm.recent_failures) == 1
    assert btm.recent_failures[0]["correlation_id"] == "bg-fail-1"
    assert "secret_bg_tok" not in btm.recent_failures[0]["error"]

    cancel_observed = threading.Event()

    def _wait_for_stop(stop: threading.Event) -> None:
        stop.wait(timeout=2.0)
        cancel_observed.set()

    wait_th = btm.spawn("cancellable-bg", _wait_for_stop, task_type="test_wait")
    assert wait_th is not None
    shutdown_summary = btm.shutdown(timeout=1.5)
    assert cancel_observed.is_set()
    assert shutdown_summary["timed_out"] == 0

    # 3. Cleanup failure isolation + double-close idempotency
    mock_driver = MagicMock()
    mock_driver.verify_connectivity.return_value = None
    store = GraphStore(
        uri="bolt://localhost:7687",
        storage_dir=str(tmp_path),
        driver=mock_driver,
    )
    failing_ollama = OllamaClientManager(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"models": []})))
    failing_ollama.shutdown = lambda timeout=2.0: (_ for _ in ()).throw(RuntimeError("ollama close fault"))  # type: ignore[method-assign]

    container = ServiceContainer(
        graph_store=store,
        conversations=ConversationStore(tmp_path),
        ollama_manager=failing_ollama,
        connector_manager=ConnectorManager(storage_dir=str(tmp_path)),
    )
    first_close = container.close(timeout_seconds=1.0)
    assert first_close["already_closed"] is False
    assert any("ollama_manager.shutdown" in e for e in first_close["errors"])
    assert mock_driver.close.call_count == 1
    assert store.driver is None

    second_close = container.close(timeout_seconds=1.0)
    assert second_close["already_closed"] is True
    assert mock_driver.close.call_count == 1

    # 4. During shutdown: /api/ready returns 503 and operational routes reject new work with 503
    client, runtime_services = _isolated_ops_client(tmp_path)
    with client:
        assert runtime_services.try_begin_operation() is True
        release_done = threading.Event()

        def _finish_inflight():
            time.sleep(0.08)
            runtime_services.end_operation()
            release_done.set()

        t = threading.Thread(target=_finish_inflight)
        t.start()
        rem = runtime_services.begin_shutdown(drain_timeout=1.5)
        t.join(timeout=1.0)
        assert rem == 0
        assert release_done.is_set()

        assert client.get("/api/live").status_code == 200
        assert client.get("/api/live").json()["shutting_down"] is True
        ready_sd = client.get("/api/ready?allow_demo=true")
        assert ready_sd.status_code == 503
        assert "service_shutting_down" in ready_sd.json()["blockers"]

        rejected = client.post(
            "/api/query",
            json={"question": "Why GCP?"},
            headers={"X-Correlation-ID": "cid-during-sd"},
        )
        assert rejected.status_code == 503
        assert rejected.headers.get("X-Correlation-ID") == "cid-during-sd"


def test_concurrent_atomic_persistence_and_store_thread_safety(tmp_path):
    # 1. Parallel write_json_atomic leaves valid JSON and zero leftover .tmp artifacts
    json_path = tmp_path / "atomic_test.json"

    def _writer(idx: int) -> None:
        write_json_atomic(json_path, {"worker": idx, "ok": True})

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(_writer, range(30)))

    parsed = json.loads(json_path.read_text(encoding="utf-8"))
    assert parsed["ok"] is True
    assert list(tmp_path.glob("*.tmp")) == []

    # 2. Concurrent ConversationStore mutations
    conv_store = ConversationStore(tmp_path)
    sess = conv_store.create_session("Concurrent Investigation")
    sid = sess["session_id"]

    def _add_turn(idx: int) -> None:
        conv_store.append_turn(
            sid,
            f"Question {idx}",
            {"answer": f"Answer {idx}", "citations": [], "evidence": [], "subgraph": {}},
        )
        _ = conv_store.list_sessions()

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(_add_turn, range(12)))

    loaded_sess = conv_store.get_session(sid)
    assert loaded_sess is not None
    assert len(loaded_sess["messages"]) == 24

    # 3. Concurrent ConnectorStateStore updates
    conn_state = ConnectorStateStore(tmp_path)

    def _update_conn(idx: int) -> None:
        conn_state.update(
            "github",
            {"target_cursors": {f"org/repo-{idx % 4}#issues": f"2024-01-{(idx % 20) + 1:02d}T00:00:00Z"}},
        )
        _ = conn_state.get("github")

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(_update_conn, range(16)))
    assert len(conn_state.get("github")["target_cursors"]) == 4

    # 4. Concurrent GraphStore reads + writes on LocalGraphStore without RuntimeError or duplicates
    store = GraphStore(uri="", storage_dir=str(tmp_path))
    from app.services.ingestion_service import ingest_records_batch

    records = [
        {
            "id": f"conc-{i}",
            "source": "slack",
            "channel": "#platform",
            "user": "Alice",
            "ts": f"2023-05-{(i % 20) + 1:02d}T10:00:00Z",
            "text": f"Alice discussed GCP Kubernetes rollout batch item {i}.",
        }
        for i in range(12)
    ]

    def _worker_ingest_and_read(batch_idx: int) -> dict[str, Any]:
        res = ingest_records_batch(
            records,
            graph_store=store,
            dataset_name=f"conc_worker_{batch_idx}",
            extraction_mode="heuristic",
        )
        _ = store.get_analytics()
        _ = store.get_graph_view()
        _ = store.get_timeline()
        _ = store.get_health_totals()
        return res

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        results = list(ex.map(_worker_ingest_and_read, range(4)))

    assert sum(r["records_valid"] for r in results) == 12
    assert store.get_health_totals()["source_records"] == 12


def test_database_readiness_available_unavailable_and_timeout(tmp_path):
    from contextlib import contextmanager

    orig_ext = settings.extraction_mode
    orig_syn = settings.synthesis_mode
    orig_timeout = settings.readiness_probe_timeout_seconds
    orig_key = settings.chronograph_api_key
    settings.extraction_mode = "heuristic"
    settings.synthesis_mode = "heuristic"
    settings.chronograph_api_key = ""
    try:
        mock_driver = MagicMock()
        mock_driver.verify_connectivity.return_value = None
        store = GraphStore(uri="bolt://neo4j.internal:7687", storage_dir=str(tmp_path), driver=mock_driver)

        # 1. Control-plane database healthy -> /api/ready passes and reports database telemetry
        client_ok, services_ok = _isolated_ops_client(tmp_path, graph_store=store)
        with client_ok:
            res_ok = client_ok.get("/api/ready")
            assert res_ok.status_code == 200
            payload_ok = res_ok.json()
            assert payload_ok["database_available"] is True
            assert payload_ok["database"]["available"] is True
            assert payload_ok["database"]["configured"] is True
            assert payload_ok["database"]["timed_out"] is False
            assert payload_ok["database_error"] is None

        # 2. Control-plane database unavailable -> /api/ready and /api/ready?allow_demo=true both return 503
        store_down = GraphStore(uri="bolt://neo4j.internal:7687", storage_dir=str(tmp_path), driver=mock_driver)
        client_down, services_down = _isolated_ops_client(tmp_path, graph_store=store_down)

        def _broken_connect():
            raise RuntimeError("postgresql://chronograph:super_secret_pg_pw@pg.internal:5432/prod connection refused")

        services_down.identity_store.engine.connect = _broken_connect  # type: ignore[method-assign]
        with client_down:
            live = client_down.get("/api/live")
            assert live.status_code == 200

            res_down = client_down.get("/api/ready")
            assert res_down.status_code == 503
            p_down = res_down.json()
            assert p_down["ready"] is False
            assert p_down["database_available"] is False
            assert "database_unavailable" in p_down["blockers"]
            assert p_down["database_error"] == "Service unreachable."
            assert "super_secret_pg_pw" not in res_down.text
            assert "pg.internal" not in res_down.text

            # Broken database must NOT be bypassed by ?allow_demo=true
            res_demo = client_down.get("/api/ready?allow_demo=true")
            assert res_demo.status_code == 503

        # 3. Control-plane database timeout -> bounded /api/ready 503 + timeout metric
        settings.readiness_probe_timeout_seconds = 0.2
        release_db = threading.Event()
        store_stall = GraphStore(uri="bolt://neo4j.internal:7687", storage_dir=str(tmp_path), driver=mock_driver)
        client_stall, services_stall = _isolated_ops_client(tmp_path, graph_store=store_stall)

        @contextmanager
        def _stalled_connect():
            release_db.wait(timeout=3.0)
            yield MagicMock()

        services_stall.identity_store.engine.connect = _stalled_connect  # type: ignore[method-assign]
        with client_stall:
            t0 = time.monotonic()
            res_to = client_stall.get("/api/ready")
            elapsed = time.monotonic() - t0
            release_db.set()
            assert res_to.status_code == 503
            assert elapsed < 1.5
            p_to = res_to.json()
            assert p_to["database_available"] is False
            assert p_to["database"]["timed_out"] is True
            assert "database_probe_timeout" in p_to["blockers"]
            snap = services_stall.metrics.snapshot()
            task_entries = snap["counters"].get("chronograph_background_tasks_total", [])
            assert any(
                e["labels"] == {"outcome": "timeout", "task_type": "health_probe"}
                for e in task_entries
            )
    finally:
        settings.extraction_mode = orig_ext
        settings.synthesis_mode = orig_syn
        settings.readiness_probe_timeout_seconds = orig_timeout
        settings.chronograph_api_key = orig_key
