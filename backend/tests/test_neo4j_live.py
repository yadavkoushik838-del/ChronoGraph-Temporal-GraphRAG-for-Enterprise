from __future__ import annotations

import os
import uuid

import pytest

from app.extraction.extractor import extract_structured_record
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_sample_records
from app.ingestion.normalizer import next_transaction_timestamp
from app.ingestion.pipeline import IngestionPipeline
from app.models import QueryRequest
from app.retrieval.embeddings import SemanticVectorEmbedder
from app.retrieval.temporal import retrieve_temporal_context
from app.services.ingestion_service import execute_bitemporal_correction, ingest_records_batch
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


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_live_neo4j_temporal_parity_point_in_time_and_multihop(tmp_path):
    import uuid
    from app.extraction.models import ExtractedEntity, ExtractedRelationship, ExtractionResult
    from app.retrieval.temporal import retrieve_temporal_context

    uid = uuid.uuid4().hex[:8]
    s_h1 = f"live-temp-h1-{uid}"
    s_h2 = f"live-temp-h2-{uid}"
    s_f1 = f"live-temp-f1-{uid}"
    tag = f"ParityScope{uid}"
    fut_tech = f"FutureTech{uid}"

    live_store = GraphStore(storage_dir=str(tmp_path / "live_parity"))
    local_store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path / "local_parity"))
    assert live_store.available is True
    assert local_store.available is False

    try:
        items = [
            (
                ExtractionResult(
                    source_id=s_h1,
                    source_type="slack",
                    timestamp="2023-03-01T10:00:00Z",
                    text=f"Alice proposed Kubernetes for {tag}.",
                    summary=f"Alice proposed Kubernetes for {tag}.",
                    entities=[
                        ExtractedEntity(name="Alice", canonical_name="Alice", type="Person"),
                        ExtractedEntity(name="Kubernetes", canonical_name="Kubernetes", type="Technology"),
                        ExtractedEntity(name=tag, canonical_name=tag, type="Project"),
                    ],
                    relationships=[
                        ExtractedRelationship(
                            source="Alice",
                            source_type="Person",
                            relation="PROPOSED",
                            target="Kubernetes",
                            target_type="Technology",
                            source_id=s_h1,
                            timestamp="2023-03-01T10:00:00Z",
                            evidence=f"Alice proposed Kubernetes for {tag}.",
                        )
                    ],
                ),
                {"id": s_h1, "source": "slack", "timestamp": "2023-03-01T10:00:00Z", "text": f"Alice proposed Kubernetes for {tag}.", "content_hash": f"lh1-{uid}"},
            ),
            (
                ExtractionResult(
                    source_id=s_h2,
                    source_type="github",
                    timestamp="2023-04-01T10:00:00Z",
                    text=f"Kubernetes depends on Prometheus for {tag}.",
                    summary="Kubernetes depends on Prometheus.",
                    entities=[
                        ExtractedEntity(name="Kubernetes", canonical_name="Kubernetes", type="Technology"),
                        ExtractedEntity(name="Prometheus", canonical_name="Prometheus", type="Technology"),
                    ],
                    relationships=[
                        ExtractedRelationship(
                            source="Kubernetes",
                            source_type="Technology",
                            relation="DEPENDS_ON",
                            target="Prometheus",
                            target_type="Technology",
                            source_id=s_h2,
                            timestamp="2023-04-01T10:00:00Z",
                            evidence="Kubernetes depends on Prometheus.",
                        )
                    ],
                ),
                {"id": s_h2, "source": "github", "timestamp": "2023-04-01T10:00:00Z", "text": f"Kubernetes depends on Prometheus for {tag}.", "content_hash": f"lh2-{uid}"},
            ),
            (
                ExtractionResult(
                    source_id=s_f1,
                    source_type="jira",
                    timestamp="2024-03-01T10:00:00Z",
                    text=f"Prometheus replaced by {fut_tech} in {tag}.",
                    summary=f"Future migration to {fut_tech}.",
                    entities=[
                        ExtractedEntity(name="Prometheus", canonical_name="Prometheus", type="Technology"),
                        ExtractedEntity(name=fut_tech, canonical_name=fut_tech, type="Technology"),
                    ],
                    relationships=[
                        ExtractedRelationship(
                            source="Prometheus",
                            source_type="Technology",
                            relation="REPLACED",
                            target=fut_tech,
                            target_type="Technology",
                            source_id=s_f1,
                            timestamp="2024-03-01T10:00:00Z",
                            evidence=f"Prometheus replaced by {fut_tech}.",
                        )
                    ],
                ),
                {"id": s_f1, "source": "jira", "timestamp": "2024-03-01T10:00:00Z", "text": f"Prometheus replaced by {fut_tech} in {tag}.", "content_hash": f"lf1-{uid}"},
            ),
        ]

        for ext, rec in items:
            assert live_store.write_extraction(ext, source_record=rec) is True
            assert local_store.write_extraction(ext, source_record=rec) is False

        req = QueryRequest(question=f"What happened with {tag}?", as_of="2023-07-01")
        live_res = retrieve_temporal_context(req, live_store)
        local_res = retrieve_temporal_context(req, local_store)

        assert [r["source_id"] for r in live_res["evidence"]] == [r["source_id"] for r in local_res["evidence"]]
        assert s_f1 not in {r["source_id"] for r in live_res["evidence"]}
        fut_key = f"Technology:{fut_tech.lower()}"
        assert fut_key not in {n["id"] for n in live_res["subgraph"]["nodes"]}
        assert fut_key not in {n["id"] for n in local_res["subgraph"]["nodes"]}

        gv_live = live_store.get_graph_view(end_date="2023-07-01", limit=200)
        gv_local = local_store.get_graph_view(end_date="2023-07-01", limit=200)
        assert fut_key not in {n["id"] for n in gv_live["nodes"]}
        assert fut_key not in {n["id"] for n in gv_local["nodes"]}
    finally:
        with live_store.driver.session() as session:
            session.run("MATCH (s:Source) WHERE s.id IN $ids DETACH DELETE s", ids=[s_h1, s_h2, s_f1])
            session.run(
                "MATCH (e:Entity) WHERE e.name IN [$tag, $fut_tech] DETACH DELETE e",
                tag=tag,
                fut_tech=fut_tech,
            )
            session.run(
                "MATCH ()-[r]->() WHERE r.source_id IN $ids DELETE r",
                ids=[s_h1, s_h2, s_f1],
            )
        live_store.close()
        local_store.close()


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_live_neo4j_multi_tenant_isolation_and_backfill(tmp_path):
    import uuid
    from app.auth import ROLE_WS_ADMIN, RBACService

    uid = uuid.uuid4().hex[:8]
    store = GraphStore(storage_dir=str(tmp_path / "live_mt"))
    assert store.available is True
    org_a, ws_a = f"org-live-a-{uid}", f"ws-live-a-{uid}"
    org_b, ws_b = f"org-live-b-{uid}", f"ws-live-b-{uid}"
    ctx_a = RBACService.build_tenant_context(
        org_id=org_a,
        workspace_id=ws_a,
        principal_id="u-live-a",
        principal_type="user",
        ws_role=ROLE_WS_ADMIN,
    )
    ctx_b = RBACService.build_tenant_context(
        org_id=org_b,
        workspace_id=ws_b,
        principal_id="u-live-b",
        principal_type="user",
        ws_role=ROLE_WS_ADMIN,
    )
    shared_sid = f"live-mt-shared-{uid}"
    legacy_sid = f"live-legacy-{uid}"
    tech_a = f"LiveTechAlpha{uid}"
    tech_b = f"LiveTechBeta{uid}"

    try:
        store.ensure_schema()

        rec_a = {
            "id": shared_sid,
            "source": "slack",
            "source_name": "Slack",
            "original_ref": shared_sid,
            "synthetic": True,
            "timestamp": "2023-06-01T10:00:00Z",
            "text": f"Alice proposed adopting {tech_a} in alpha live workspace.",
            "author": "Alice",
            "content_hash": f"ha-{uid}",
            "metadata": {},
        }
        rec_b = {
            "id": shared_sid,
            "source": "jira",
            "source_name": "Jira",
            "original_ref": shared_sid,
            "synthetic": True,
            "timestamp": "2024-02-01T10:00:00Z",
            "text": f"Alice decided to adopt {tech_b} in beta live workspace.",
            "author": "Alice",
            "content_hash": f"hb-{uid}",
            "metadata": {},
        }
        ext_a = extract_structured_record(rec_a, mode="heuristic")
        ext_b = extract_structured_record(rec_b, mode="heuristic")
        assert store.write_extraction(ext_a, source_record=rec_a, tenant_context=ctx_a) is True
        assert store.write_extraction(ext_b, source_record=rec_b, tenant_context=ctx_b) is True

        qt_a = store.query_temporal(entities=["Alice"], tenant_context=ctx_a)
        qt_b = store.query_temporal(entities=["Alice"], tenant_context=ctx_b)
        assert len(qt_a["evidence"]) == 1 and "alpha live workspace" in qt_a["evidence"][0]["text"]
        assert "beta live workspace" not in str(qt_a)
        assert len(qt_b["evidence"]) == 1 and "beta live workspace" in qt_b["evidence"][0]["text"]
        assert "alpha live workspace" not in str(qt_b)

        # Simulate pre-Phase 3.3 unpartitioned legacy nodes and run idempotent backfill
        with store.driver.session() as session:
            session.run(
                """
                CREATE (s:Source {id: $sid, type: 'slack', timestamp: datetime('2023-01-15T10:00:00Z'), timestamp_str: '2023-01-15T10:00:00Z', text: $txt, synthetic: true})
                CREATE (e:Entity:Technology {canonical_key: $ckey, name: $tname, entity_type: 'Technology', confidence: 0.9})
                CREATE (s)-[:MENTIONS {timestamp: datetime('2023-01-15T10:00:00Z')}]->(e)
                """,
                sid=legacy_sid,
                txt=f"Legacy record mentioning {uid}.",
                ckey=f"technology:legacy-{uid}",
                tname=f"LegacyTech{uid}",
            )

        bf1 = store.migrate_default_workspace_graph()
        assert bf1["sources_migrated"] >= 1
        assert bf1["entities_migrated"] >= 1
        assert store.get_source_by_id(legacy_sid) is not None
        assert store.get_source_by_id(legacy_sid, tenant_context=ctx_a) is None

        bf2 = store.migrate_default_workspace_graph()
        assert all(v == 0 for v in bf2.values())
    finally:
        with store.driver.session() as session:
            session.run(
                "MATCH (s:Source) WHERE s.id IN $ids DETACH DELETE s",
                ids=[shared_sid, legacy_sid],
            )
            session.run(
                "MATCH (e:Entity) WHERE e.org_id IN $orgs OR e.canonical_key = $lkey DETACH DELETE e",
                orgs=[org_a, org_b],
                lkey=f"technology:legacy-{uid}",
            )
            session.run(
                "MATCH (ts:Timestamp) WHERE ts.org_id IN $orgs DETACH DELETE ts",
                orgs=[org_a, org_b],
            )
            session.run(
                "MATCH ()-[r]->() WHERE r.org_id IN $orgs DELETE r",
                orgs=[org_a, org_b],
            )
        store.close()


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_neo4j_live_bitemporal_versions_and_hybrid_vector_search(tmp_path):
    uid = uuid.uuid4().hex[:8]
    dyn_entity = f"NovaMesh{uid}"
    v1_id = f"bt-live-{uid}-v1"
    v2_id = f"bt-live-{uid}-v2"

    # 1. Ingest initial record and verify dynamic entity + vector embedding persistence
    store1 = GraphStore(storage_dir=str(tmp_path / "bt1"))
    try:
        assert store1.available is True
        ingest_records_batch(
            [
                {
                    "id": v1_id,
                    "source_type": "slack",
                    "timestamp": "2023-03-10T10:00:00Z",
                    "valid_from": "2023-03-10T10:00:00Z",
                    "author": "Alice",
                    "text": f"Alice noted {dyn_entity} egress billing was $95000 on AWS.",
                }
            ],
            graph_store=store1,
            extraction_mode="heuristic",
        )
    finally:
        store1.close()

    tx_before_fix = next_transaction_timestamp()

    # 2. Apply non-destructive bitemporal amendment in fresh store connection
    store2 = GraphStore(storage_dir=str(tmp_path / "bt2"))
    try:
        assert store2.available is True
        corr = execute_bitemporal_correction(
            target_source_id=v1_id,
            correction_source_id=v2_id,
            correction_type="amendment",
            timestamp="2023-03-10T10:00:00Z",
            valid_from="2023-03-10T10:00:00Z",
            reason="Billing ledger correction",
            author="Alice",
            text=f"Correction: {dyn_entity} egress billing was $42000 after GCP cutover.",
            extraction_mode="heuristic",
            graph_store=store2,
        )
        assert corr["target_version"] == 2
        assert corr["correction_source_id"] == v2_id
    finally:
        store2.close()

    # 3. Verify SourceVersion history, tx_as_of time travel, dynamic entity linking, and vector recall after restart
    store3 = GraphStore(storage_dir=str(tmp_path / "bt3"))
    try:
        hist = store3.get_source_history(v1_id)
        assert hist is not None
        assert hist["superseded_by"] == v2_id
        assert hist["is_current"] is False
        assert len(hist["versions"]) >= 1

        before_res = retrieve_temporal_context(
            QueryRequest(
                question=f"What happened with {dyn_entity} billing?",
                tx_as_of=tx_before_fix,
                retrieval_mode="hybrid",
            ),
            store3,
        )
        assert [r["source_id"] for r in before_res["evidence"]] == [v1_id]

        current_res = retrieve_temporal_context(
            QueryRequest(
                question=f"What happened with {dyn_entity} billing?",
                retrieval_mode="hybrid",
            ),
            store3,
        )
        assert [r["source_id"] for r in current_res["evidence"]] == [v2_id]

        full_hist_res = retrieve_temporal_context(
            QueryRequest(
                question=f"What happened with {dyn_entity} billing?",
                include_history=True,
                retrieval_mode="hybrid",
            ),
            store3,
        )
        assert {r["source_id"] for r in full_hist_res["evidence"]} == {v1_id, v2_id}
        assert len(full_hist_res["conflicts"]) >= 1

        q_vec = SemanticVectorEmbedder().embed_local(f"{dyn_entity} billing cutover")
        v_hits = store3.vector_search_sources(q_vec, limit=5, include_history=True)
        assert any(h["source_id"] in {v1_id, v2_id} for h in v_hits)
    finally:
        with store3.driver.session() as session:
            session.run(
                "MATCH (v:SourceVersion) WHERE v.source_id IN $ids DETACH DELETE v",
                ids=[v1_id, v2_id],
            )
            session.run(
                "MATCH (s:Source) WHERE s.id IN $ids DETACH DELETE s",
                ids=[v1_id, v2_id],
            )
            session.run(
                "MATCH (e:Entity) WHERE toLower(e.name) = toLower($nm) DETACH DELETE e",
                nm=dyn_entity,
            )
        store3.close()


@pytest.mark.skipif(
    not NEO4J_LIVE,
    reason="Live Neo4j 5 Bolt endpoint is not reachable in this environment.",
)
def test_live_neo4j_driver_pool_and_query_timeout(tmp_path):
    store = GraphStore(
        storage_dir=str(tmp_path / "live_pool"),
        max_connection_pool_size=20,
        connection_timeout=3.0,
        connection_acquisition_timeout=5.0,
        query_timeout_seconds=10.0,
    )
    try:
        assert store.available is True
        health = store.check_health(attempt_reconnect=False)
        assert health["available"] is True
        totals = store.get_health_totals()
        assert "source_records" in totals
        with store._open_session() as sess:
            row = sess.run("RETURN 1 AS ok").single()
            assert row is not None and row["ok"] == 1
    finally:
        store.close()
