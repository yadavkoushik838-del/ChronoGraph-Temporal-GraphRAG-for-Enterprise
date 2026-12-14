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
