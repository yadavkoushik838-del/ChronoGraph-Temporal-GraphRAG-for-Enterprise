from __future__ import annotations

import os

import pytest

from app.extraction.extractor import extract_structured_record
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_sample_records
from app.ingestion.pipeline import IngestionPipeline
from app.models import QueryRequest
from app.retrieval.temporal import retrieve_temporal_context
from app.temporal_rag.answer import synthesize_answer


def _neo4j_reachable() -> bool:
    if os.getenv("CHRONOGRAPH_DISABLE_LIVE_NEO4J") == "1":
        return False
    store = GraphStore()
    ok = store.available
    store.close()
    return ok


NEO4J_LIVE = _neo4j_reachable()


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_live_neo4j_persistence_restart_and_temporal_queries(tmp_path):
    # 1. Connect to live Neo4j, ingest core sample records, then close driver (simulate restart)
    store1 = GraphStore(storage_dir=str(tmp_path / "run1"))
    assert store1.available is True
    try:
        seen_ids, seen_hashes = store1.get_seen_keys()
        batch = IngestionPipeline(
            existing_ids=seen_ids,
            existing_hashes=seen_hashes,
        ).process_batch(load_sample_records(), dataset_name="live_neo4j_verify")

        for record in batch.normalized_records:
            rec_dict = record.model_dump()
            store1.write_source_metadata(rec_dict)
            extraction = extract_structured_record(rec_dict, mode="heuristic")
            assert store1.write_extraction(extraction) is True
    finally:
        store1.close()

    # 2. Fresh GraphStore pointing at an empty local storage_dir ensures reads/queries come from Neo4j
    store2 = GraphStore(storage_dir=str(tmp_path / "run2"))
    try:
        assert store2.available is True
        seen_ids_after, _ = store2.get_seen_keys()
        assert "slack-001" in seen_ids_after

        analytics = store2.get_analytics()
        assert analytics["totals"]["source_records"] >= 6
        assert analytics["totals"]["graph_relationships"] >= 6

        req = QueryRequest(question="Why did the company migrate from AWS to GCP?")
        retrieval = retrieve_temporal_context(req, store2)
        synthesis = synthesize_answer(
            question=req.question,
            evidence=retrieval["evidence"],
            subgraph=retrieval["subgraph"],
            query_plan=retrieval["query_plan"],
            mode="heuristic",
        )
        assert len(synthesis["citations"]) >= 2
        assert any(c.source_id == "slack-001" for c in synthesis["citations"])

        oos_req = QueryRequest(question="Who approved the 2025 quantum computing budget?")
        oos_retrieval = retrieve_temporal_context(oos_req, store2)
        assert oos_retrieval["evidence"] == []
        oos_synthesis = synthesize_answer(
            question=oos_req.question,
            evidence=oos_retrieval["evidence"],
            subgraph=oos_retrieval["subgraph"],
            query_plan=oos_retrieval["query_plan"],
            mode="heuristic",
        )
        assert oos_synthesis["synthesis_mode"] == "no_evidence"
        assert oos_synthesis["citations"] == []

        acq_req = QueryRequest(question="Who authorized the acquisition of an unrelated company?")
        acq_retrieval = retrieve_temporal_context(acq_req, store2)
        assert acq_retrieval["evidence"] == []
    finally:
        store2.close()


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_live_neo4j_failure_safe_lifecycle_and_recovery(tmp_path, monkeypatch):
    import uuid
    from app.services import ingestion_service

    store = GraphStore(storage_dir=str(tmp_path / "live_lifecycle"))
    assert store.available is True
    uid = uuid.uuid4().hex[:8]
    sid = f"live-safe-{uid}"
    sid_recover = f"live-recover-{uid}"
    real_extract = ingestion_service.extract_structured_record

    try:
        rec = {
            "id": sid,
            "source": "slack",
            "channel": "#platform",
            "user": "Alice",
            "ts": "2023-09-01T12:00:00Z",
            "text": f"Alice proposed testing live Neo4j failure safety {uid}.",
        }

        monkeypatch.setattr(
            ingestion_service,
            "extract_structured_record",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("simulated live extract error")),
        )
        res_fail = ingestion_service.ingest_records_batch(
            [rec],
            graph_store=store,
            dataset_name="live_failure_safe",
            extraction_mode="heuristic",
        )
        assert res_fail["records_failed"] == 1
        assert sid not in store.get_seen_id_hashes()
        st_fail = store.get_ingestion_state(sid)
        assert st_fail is not None and st_fail["status"] == "failed"

        monkeypatch.setattr(ingestion_service, "extract_structured_record", real_extract)
        res_retry = ingestion_service.ingest_records_batch(
            [rec],
            graph_store=store,
            dataset_name="live_failure_safe",
            extraction_mode="heuristic",
        )
        assert res_retry["records_valid"] == 1
        assert res_retry["records_failed"] == 0
        assert sid in store.get_seen_id_hashes()
        st_done = store.get_ingestion_state(sid)
        assert st_done is not None and st_done["status"] == "completed"

        rec_recover = {
            "id": sid_recover,
            "source": "jira",
            "source_name": "Jira",
            "original_ref": sid_recover,
            "synthetic": True,
            "timestamp": "2023-09-02T12:00:00Z",
            "text": f"Bob approved live recovery for {uid}.",
            "author": "Bob",
            "content_hash": f"hash-{uid}",
            "metadata": {},
        }
        store.begin_record_ingestion(
            rec_recover,
            run_id=f"run-{uid}",
            dataset_name="live_recover",
            runtime_id="rt-crashed-live",
        )
        assert sid_recover not in store.get_seen_id_hashes()
        recovery = ingestion_service.recover_incomplete_ingestions(
            graph_store=store,
            include_failed=False,
            extraction_mode="heuristic",
        )
        assert recovery["recovered_succeeded"] >= 1
        assert sid_recover in store.get_seen_id_hashes()
    finally:
        # Clean up only temporary synthetic test nodes created by this test
        with store.driver.session() as session:
            session.run(
                "MATCH (s:Source) WHERE s.id IN $ids DETACH DELETE s",
                ids=[sid, sid_recover],
            )
            session.run(
                "MATCH (st:IngestionState) WHERE st.source_id IN $ids DETACH DELETE st",
                ids=[sid, sid_recover],
            )
        store.close()
