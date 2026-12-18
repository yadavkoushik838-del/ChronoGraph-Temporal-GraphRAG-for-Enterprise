from __future__ import annotations

import importlib.util
from pathlib import Path

from app.ingestion.loader import load_all_sample_records, load_sample_records
from app.ingestion.normalizer import normalize_timestamp
from app.ingestion.pipeline import IngestionPipeline


def test_timestamp_normalization_variants():
    assert normalize_timestamp("2023-01-12T10:00:00Z") == "2023-01-12T10:00:00Z"
    assert normalize_timestamp("2023-01-12T15:30:00+05:30") == "2023-01-12T10:00:00Z"
    assert normalize_timestamp("1673517600.000100") == "2023-01-12T10:00:00Z"
    assert normalize_timestamp(1673517600) == "2023-01-12T10:00:00Z"


def test_ingestion_adapters_validation_and_dedup():
    raw_records = [
        {
            "id": "slack-test-1",
            "source": "slack",
            "channel": "#platform",
            "user": "Alice",
            "ts": "1673517600.000100",
            "text": "Alice raised concerns about AWS costs.",
        },
        {
            # Duplicate content hash even with different ID
            "id": "slack-test-dup-content",
            "source": "slack",
            "timestamp": "2023-01-12T10:00:00Z",
            "text": "Alice raised concerns about AWS costs.",
        },
        {
            "source": "github",
            "pr_number": 99,
            "repository": "platform-infra",
            "author": "Chen",
            "timestamp": "2023-04-18T14:15:00Z",
            "title": "GCP PoC",
            "body": "Chen opened a PoC PR for GCP.",
        },
        {
            "issue_key": "ARCH-99",
            "reporter": "Maya",
            "timestamp": "2023-06-02T11:00:00Z",
            "summary": "Evaluation criteria",
            "description": "Recorded scalability and cost metrics.",
            "comments": [{"author": "Priya", "body": "Confirmed SOC2 readiness."}],
        },
        {
            # Malformed record (missing text & bad timestamp)
            "id": "bad-1",
            "source": "slack",
            "timestamp": "not-a-date",
        },
    ]

    pipeline = IngestionPipeline()
    result = pipeline.process_batch(raw_records, dataset_name="unit_test")

    assert result.records_received == 5
    assert result.records_valid == 3
    assert result.records_duplicates == 1
    assert result.records_failed == 1
    assert result.errors[0].record_id == "bad-1"

    gh = next(r for r in result.normalized_records if r.source == "github")
    assert gh.id == "github-pr-99"
    assert gh.author == "Chen"

    jira = next(r for r in result.normalized_records if r.source == "jira")
    assert jira.id == "ARCH-99"
    assert "Priya commented: Confirmed SOC2 readiness." in jira.text


def test_native_slack_github_jira_api_export_formats():
    raw_records = [
        {
            "type": "message",
            "channel": "#incident-response",
            "ts": "1699416900.000100",
            "user_profile": {"real_name": "Marcus"},
            "text": "Marcus flagged connection pool saturation on Payments API.",
        },
        {
            "sha": "abc1234567890",
            "repository": "payments-api",
            "commit": {
                "message": "fix: tune PgBouncer pool size",
                "author": {"name": "Elena", "date": "2023-11-08T06:40:00Z"},
            },
        },
        {
            "number": 55,
            "repository": "platform-infra",
            "state": "closed",
            "created_at": "2023-09-12T10:00:00Z",
            "user": {"login": "Chen"},
            "title": "Enable GKE Autopilot autoscaling",
            "body": "Configured GKE node pools for Payments API.",
        },
        {
            "key": "OPS-401",
            "fields": {
                "summary": "Verify Cloud SQL failover",
                "description": "Completed failover drill on GCP.",
                "created": "2023-10-20T12:00:00Z",
                "reporter": {"displayName": "Marcus"},
                "issuetype": {"name": "Task"},
                "status": {"name": "Done"},
            },
        },
    ]
    batch = IngestionPipeline().process_batch(raw_records, dataset_name="native_exports")
    assert batch.records_failed == 0
    assert batch.records_valid == 4
    by_src = {r.source: r for r in batch.normalized_records}
    assert by_src["slack"].author == "Marcus"
    assert by_src["slack"].source_name == "Slack (#incident-response)"
    assert by_src["jira"].id == "OPS-401"
    assert by_src["jira"].author == "Marcus"
    gh_recs = [r for r in batch.normalized_records if r.source == "github"]
    assert len(gh_recs) == 2
    assert any(r.id == "github-commit-abc1234" for r in gh_recs)
    assert any(r.id == "github-issue-55" for r in gh_recs)


def test_sample_datasets_load_cleanly():
    core = load_sample_records()
    all_records = load_all_sample_records()
    assert len(core) >= 6
    assert len(all_records) > len(core)

    batch = IngestionPipeline().process_batch(all_records)
    assert batch.records_failed == 0
    assert batch.records_valid >= 20


def test_airflow_dag_structure_and_provenance(tmp_path):
    from app.graph.neo4j_store import GraphStore

    dag_path = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "chronograph_ingestion_dag.py"
    assert dag_path.exists()
    spec = importlib.util.spec_from_file_location("chronograph_dag", dag_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.dag.dag_id == "chronograph_temporal_graph_ingestion"
    assert "sample-dataset" in module.dag.tags
    assert callable(module.task_load_sources)
    assert callable(module.task_validate_and_normalize)
    assert callable(module.task_extract_and_load_graph)

    # Execute DAG tasks against isolated Demo GraphStore to verify metadata, provenance & incremental dedup
    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    batch_payload = module.task_validate_and_normalize(graph_store=store)
    res1 = module.task_extract_and_load_graph(
        graph_store=store,
        extraction_mode="heuristic",
        **{"ti": type("_TI", (), {"xcom_pull": lambda _self, task_ids: batch_payload})()},
    )
    assert res1["processed"] >= 20
    assert res1["duplicates_skipped"] == 0

    src_001 = store.local_store.sources["slack-001"]
    assert src_001["author"] == "Alice"
    assert src_001["team"] == "Platform Team"
    assert src_001["source_name"] == "Slack (#platform-architecture)"
    assert src_001["synthetic"] is True
    assert src_001["metadata"]["channel"] == "#platform-architecture"
    assert len(store.local_store.ingestion_runs) == 1

    # Re-running validation against the same store skips all already-ingested records
    batch_payload_2 = module.task_validate_and_normalize(graph_store=store)
    assert batch_payload_2["records_valid"] == 0
    assert batch_payload_2["records_duplicates"] == res1["processed"]

    # Task t4 (configured SaaS sync) is wired downstream of t3 and skips unconfigured connectors gracefully
    assert callable(module.task_sync_configured_connectors)
    assert module.t4.task_id == "sync_configured_saas_connectors"
    assert "sync_configured_saas_connectors" in module.t3.downstream_task_ids
    sync_summary = module.task_sync_configured_connectors(graph_store=store)
    assert set(sync_summary.keys()) == {"slack", "github", "jira"}


def test_ingestion_failures_remain_retryable_idempotent_and_preserve_updates(tmp_path, monkeypatch):
    import pytest
    from app.graph.neo4j_store import GraphStore
    from app.services import ingestion_service

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    real_extract = ingestion_service.extract_structured_record

    raw_record = {
        "id": "slack-fail-retry-1",
        "source": "slack",
        "channel": "#architecture",
        "user": "Alice",
        "ts": "1678000000.000100",
        "text": "Alice proposed migrating Payments API from AWS to GCP.",
    }

    # 1. Extraction failure does not mark ingestion complete or pollute :Source / dedup cache
    def _failing_extract(record_dict, **kwargs):
        raise RuntimeError("simulated ollama extraction crash")

    monkeypatch.setattr(ingestion_service, "extract_structured_record", _failing_extract)
    res_ext_fail = ingestion_service.ingest_records_batch(
        [raw_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
    )
    assert res_ext_fail["records_failed"] == 1
    assert res_ext_fail["records_valid"] == 0
    assert res_ext_fail["records_loaded"] == 0
    assert "slack-fail-retry-1" not in store.get_seen_id_hashes()
    assert "slack-fail-retry-1" not in store.local_store.sources
    st_after_ext_fail = store.get_ingestion_state("slack-fail-retry-1")
    assert st_after_ext_fail is not None
    assert st_after_ext_fail["status"] == "failed"
    assert st_after_ext_fail["attempt_count"] == 1
    assert st_after_ext_fail["payload"]["id"] == "slack-fail-retry-1"

    # 2. Same record is retried after extraction failure; graph write failure also stays retryable
    monkeypatch.setattr(ingestion_service, "extract_structured_record", real_extract)
    orig_write = store.write_extraction

    def _failing_write(*args, **kwargs):
        raise RuntimeError("simulated neo4j write failure")

    monkeypatch.setattr(store, "write_extraction", _failing_write)
    res_write_fail = ingestion_service.ingest_records_batch(
        [raw_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
    )
    assert res_write_fail["records_failed"] == 1
    assert res_write_fail["records_valid"] == 0
    assert "slack-fail-retry-1" not in store.get_seen_id_hashes()
    assert "slack-fail-retry-1" not in store.local_store.sources
    st_after_write_fail = store.get_ingestion_state("slack-fail-retry-1")
    assert st_after_write_fail is not None
    assert st_after_write_fail["status"] == "failed"
    assert st_after_write_fail["attempt_count"] == 2
    assert "graph_persistence_error" in (st_after_write_fail["last_error"] or "")

    # 3. Successful retry persists source + entities/edges atomically and marks state completed
    monkeypatch.setattr(store, "write_extraction", orig_write)
    res_ok = ingestion_service.ingest_records_batch(
        [raw_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
    )
    assert res_ok["records_failed"] == 0
    assert res_ok["records_valid"] == 1
    assert res_ok["records_loaded"] == 1
    assert "slack-fail-retry-1" in store.get_seen_id_hashes()
    src_entry = store.local_store.sources["slack-fail-retry-1"]
    assert src_entry["ingestion_status"] == "completed"
    original_hash = src_entry["content_hash"]
    st_completed = store.get_ingestion_state("slack-fail-retry-1")
    assert st_completed is not None
    assert st_completed["status"] == "completed"
    assert st_completed["payload"] is None
    entity_count_after_ok = len(store.local_store.entities)
    rel_count_after_ok = len(store.local_store.relationships)
    assert rel_count_after_ok >= 1

    # 4. Repeated successful ingestion does not duplicate graph entities or relationships
    res_dup = ingestion_service.ingest_records_batch(
        [raw_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
    )
    assert res_dup["records_duplicates"] == 1
    assert res_dup["records_valid"] == 0
    assert len(store.local_store.entities) == entity_count_after_ok
    assert len(store.local_store.relationships) == rel_count_after_ok

    # 5. Changed source content fails cleanly without corrupting previous hash/edges, then updates cleanly
    updated_record = {
        **raw_record,
        "text": "Alice decided to deploy Terraform and Prometheus for Analytics Pipeline.",
    }
    monkeypatch.setattr(ingestion_service, "extract_structured_record", _failing_extract)
    res_upd_fail = ingestion_service.ingest_records_batch(
        [updated_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
        allow_content_updates=True,
    )
    assert res_upd_fail["records_failed"] == 1
    assert store.local_store.sources["slack-fail-retry-1"]["content_hash"] == original_hash
    assert len(store.local_store.relationships) == rel_count_after_ok

    monkeypatch.setattr(ingestion_service, "extract_structured_record", real_extract)
    res_upd_ok = ingestion_service.ingest_records_batch(
        [updated_record],
        graph_store=store,
        dataset_name="failure_test",
        extraction_mode="heuristic",
        allow_content_updates=True,
    )
    assert res_upd_ok["records_updated"] == 1
    assert res_upd_ok["records_valid"] == 1
    assert res_upd_ok["records_failed"] == 0
    assert store.local_store.sources["slack-fail-retry-1"]["content_hash"] != original_hash
    source_rels = [r for r in store.local_store.relationships.values() if r["source_id"] == "slack-fail-retry-1"]
    assert any(r["target_name"] in {"Terraform", "Prometheus", "Analytics Pipeline"} for r in source_rels)
    assert all("GCP" not in r["target_name"] for r in source_rels)

    # 6. Airflow DAG extraction task propagates persistence failure instead of swallowing it
    dag_path = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "chronograph_ingestion_dag.py"
    spec = importlib.util.spec_from_file_location("chronograph_dag_fail_check", dag_path)
    assert spec and spec.loader
    dag_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dag_mod)
    monkeypatch.setattr(ingestion_service, "extract_structured_record", _failing_extract)
    payload_fail = {
        "run_id": "airflow-fail-run",
        "dataset_name": "airflow_synthetic_sample_sync",
        "records_received": 1,
        "records_valid": 1,
        "records_duplicates": 0,
        "records_failed": 0,
        "records": [
            {
                "id": "airflow-rec-fail",
                "source": "slack",
                "source_name": "Slack",
                "original_ref": "slack-fail",
                "synthetic": True,
                "timestamp": "2023-06-01T12:00:00Z",
                "text": "Alice proposed Kubernetes rollout.",
                "content_hash": "hash-airflow-fail",
                "metadata": {},
            }
        ],
    }
    with pytest.raises(RuntimeError, match="ChronoGraph persistence failed"):
        dag_mod.task_extract_and_load_graph(
            graph_store=store,
            extraction_mode="heuristic",
            **{"ti": type("_TI", (), {"xcom_pull": lambda _self, task_ids: payload_fail})()},
        )


def test_interrupted_processing_recovery_and_bounded_attempts(tmp_path):
    from app.graph.neo4j_store import GraphStore
    from app.services import ingestion_service

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))

    rec_crashed = {
        "id": "rec-crashed-proc",
        "source": "slack",
        "source_name": "Slack",
        "original_ref": "rec-crashed-proc",
        "synthetic": True,
        "timestamp": "2023-04-01T10:00:00Z",
        "text": "Bob advocated for Kubernetes on GCP.",
        "author": "Bob",
        "team": "Platform",
        "content_hash": "hash-crashed-1",
        "metadata": {},
    }
    rec_pending = {
        "id": "rec-pending-stage",
        "source": "github",
        "source_name": "GitHub",
        "original_ref": "pr-99",
        "synthetic": True,
        "timestamp": "2023-04-02T10:00:00Z",
        "text": "Maya implemented Terraform modules for GCP.",
        "author": "Maya",
        "team": "Infra",
        "content_hash": "hash-pending-2",
        "metadata": {},
    }
    rec_active_other = {
        "id": "rec-active-in-flight",
        "source": "jira",
        "source_name": "Jira",
        "original_ref": "OPS-12",
        "synthetic": True,
        "timestamp": "2023-04-03T10:00:00Z",
        "text": "Carlos evaluated Envoy ingress.",
        "author": "Carlos",
        "team": "SRE",
        "content_hash": "hash-active-3",
        "metadata": {},
    }
    rec_exhausted = {
        "id": "rec-exhausted-poison",
        "source": "slack",
        "source_name": "Slack",
        "original_ref": "rec-exhausted",
        "synthetic": True,
        "timestamp": "2023-04-04T10:00:00Z",
        "text": "Unreachable poison record.",
        "author": "Dan",
        "content_hash": "hash-poison-4",
        "metadata": {},
    }

    # Interrupted processing left behind by an earlier dead runtime_id
    store.stage_pending_records([rec_crashed, rec_pending], run_id="run-old", dataset_name="recovery", runtime_id="rt-crashed-dead")
    store.begin_record_ingestion(rec_crashed, run_id="run-old", dataset_name="recovery", runtime_id="rt-crashed-dead")
    # Active in-flight processing owned by current process runtime_id
    store.begin_record_ingestion(rec_active_other, run_id="run-now", dataset_name="live", runtime_id=ingestion_service.RUNTIME_INSTANCE_ID)
    # Poison record already exhausted max_attempts=3
    for idx in range(3):
        store.begin_record_ingestion(rec_exhausted, run_id=f"run-p-{idx}", dataset_name="poison", runtime_id="rt-crashed-dead")
        store.mark_record_failed(
            "rec-exhausted-poison",
            content_hash="hash-poison-4",
            run_id=f"run-p-{idx}",
            dataset_name="poison",
            error="poison error",
            payload=rec_exhausted,
            runtime_id="rt-crashed-dead",
        )

    assert "rec-crashed-proc" not in store.get_seen_id_hashes()
    assert "rec-pending-stage" not in store.get_seen_id_hashes()

    # Simulate application restart by reloading GraphStore from disk
    restarted_store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    recovery = ingestion_service.recover_incomplete_ingestions(
        graph_store=restarted_store,
        include_failed=True,
        max_attempts=3,
        extraction_mode="heuristic",
    )
    assert recovery["recovered_attempted"] == 2
    assert recovery["recovered_succeeded"] == 2
    assert recovery["recovered_failed"] == 0

    seen_after = restarted_store.get_seen_id_hashes()
    assert "rec-crashed-proc" in seen_after
    assert "rec-pending-stage" in seen_after
    assert "rec-active-in-flight" not in seen_after
    assert "rec-exhausted-poison" not in seen_after
    assert restarted_store.get_ingestion_state("rec-crashed-proc")["status"] == "completed"
    assert restarted_store.get_ingestion_state("rec-pending-stage")["status"] == "completed"

    # Subsequent recovery pass is an idempotent no-op
    second_pass = ingestion_service.recover_incomplete_ingestions(
        graph_store=restarted_store,
        include_failed=True,
        max_attempts=3,
        extraction_mode="heuristic",
    )
    assert second_pass["recovered_attempted"] == 0


def test_concurrent_same_source_ingestion_produces_zero_duplicates(tmp_path, monkeypatch):
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor

    from app.graph.neo4j_store import GraphStore
    from app.services import ingestion_service

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    real_extract = ingestion_service.extract_structured_record
    extract_calls = {"count": 0}
    counter_lock = threading.Lock()

    def _slow_extract(record_dict, **kwargs):
        with counter_lock:
            extract_calls["count"] += 1
        time.sleep(0.05)
        return real_extract(record_dict, **kwargs)

    monkeypatch.setattr(ingestion_service, "extract_structured_record", _slow_extract)

    raw_record = {
        "id": "slack-concurrent-1",
        "source": "slack",
        "channel": "#platform",
        "user": "Alice",
        "ts": "1679000000.000100",
        "text": "Alice proposed Kubernetes on GCP to reduce AWS costs.",
    }

    barrier = threading.Barrier(2)

    def _worker():
        barrier.wait(timeout=5)
        return ingestion_service.ingest_records_batch(
            [raw_record],
            graph_store=store,
            dataset_name="concurrent_batch",
            extraction_mode="heuristic",
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_worker)
        f2 = pool.submit(_worker)
        res1 = f1.result(timeout=10)
        res2 = f2.result(timeout=10)

    # Exactly one thread extracted & loaded; the second observed completed state cleanly
    assert extract_calls["count"] == 1
    assert res1["records_valid"] + res2["records_valid"] == 1
    assert res1["records_duplicates"] + res2["records_duplicates"] == 1
    assert res1["records_failed"] + res2["records_failed"] == 0
    assert len(store.local_store.sources) == 1
    source_rels = [r for r in store.local_store.relationships.values() if r["source_id"] == "slack-concurrent-1"]
    assert len(source_rels) >= 1
