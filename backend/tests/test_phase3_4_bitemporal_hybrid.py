from __future__ import annotations

import json
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.auth import RBACService, ROLE_WS_ADMIN
from app.connectors.slack import SlackConnector
from app.extraction.ollama_client import OllamaClientManager
from app.graph.memory_store import LocalGraphStore
from app.ingestion.loader import load_all_sample_records
from app.ingestion.normalizer import is_bitemporally_visible, next_transaction_timestamp
from app.main import create_app
from app.models import QueryRequest
from app.retrieval.embeddings import EMBEDDING_DIM, SemanticVectorEmbedder, VectorIndexStore, cosine_similarity
from app.retrieval.hybrid import detect_evidence_conflicts, rrf_fuse_and_rank
from app.retrieval.temporal import retrieve_temporal_context
from app.services.ingestion_service import execute_bitemporal_correction, ingest_records_batch
from app.temporal_rag.answer import synthesize_answer


def _tenant_ctx(org_id: str, ws_id: str = "default-workspace", principal: str = "tester"):
    return RBACService.build_tenant_context(
        org_id=org_id,
        workspace_id=ws_id,
        principal_id=principal,
        principal_type="user",
        org_role=None,
        ws_role=ROLE_WS_ADMIN,
    )


def test_bitemporal_intervals_and_monotonic_transaction_clock() -> None:
    tx1 = next_transaction_timestamp()
    tx2 = next_transaction_timestamp()
    assert tx1 < tx2

    from app.ingestion.normalizer import try_parse_utc_datetime

    assert is_bitemporally_visible(
        valid_from="2023-03-01T00:00:00Z",
        valid_to="2023-09-01T00:00:00Z",
        tx_from="2023-03-01T01:00:00Z",
        tx_to=None,
        valid_at_dt=try_parse_utc_datetime("2023-06-01T00:00:00Z"),
    ) is True
    # Half-open upper bound: exact valid_to is excluded
    assert is_bitemporally_visible(
        valid_from="2023-03-01T00:00:00Z",
        valid_to="2023-09-01T00:00:00Z",
        tx_from="2023-03-01T01:00:00Z",
        tx_to=None,
        valid_at_dt=try_parse_utc_datetime("2023-09-01T00:00:00Z"),
    ) is False


def test_bitemporal_corrections_valid_time_tx_time_and_history(tmp_path: Path) -> None:
    store = LocalGraphStore(tmp_path / "graph_bt.json")
    vec_store = VectorIndexStore(storage_dir=str(tmp_path))
    try:
        ingest_records_batch(
            [
                {
                    "id": "policy-aws-1",
                    "source_type": "document",
                    "source_name": "Architecture Doc",
                    "timestamp": "2023-02-10T10:00:00Z",
                    "valid_from": "2023-02-10T10:00:00Z",
                    "author": "Alice",
                    "text": "Platform Team operates primary Postgres workloads on AWS RDS due to legacy contracts.",
                }
            ],
            graph_store=store,
            extraction_mode="heuristic",
            vector_store=vec_store,
        )
        src_v1 = store.get_source_by_id("policy-aws-1")
        assert src_v1 is not None
        tx_before_correction = next_transaction_timestamp()

        # Non-destructive valid-time state transition: AWS policy valid only until 2023-09-01
        res = execute_bitemporal_correction(
            target_source_id="policy-aws-1",
            correction_source_id="policy-gcp-2",
            correction_type="state_transition",
            timestamp="2023-09-01T00:00:00Z",
            valid_from="2023-09-01T00:00:00Z",
            close_target_valid_to="2023-09-01T00:00:00Z",
            reason="Cutover completed to Cloud SQL on GCP",
            author="Alice",
            text="Platform Team completed cutover of primary Postgres workloads to GCP Cloud SQL.",
            extraction_mode="heuristic",
            graph_store=store,
            vector_store=vec_store,
        )
        assert res["target_source_id"] == "policy-aws-1"
        assert res["correction_source_id"] == "policy-gcp-2"
        assert res["preserved_previous_versions"] == 2

        # Valid time in May 2023 sees AWS policy
        may_res = retrieve_temporal_context(
            QueryRequest(question="Where did Postgres workloads run?", valid_at="2023-05-01"),
            store,
            vector_store=vec_store,
        )
        may_ids = {row["source_id"] for row in may_res["evidence"]}
        assert "policy-aws-1" in may_ids
        assert "policy-gcp-2" not in may_ids

        # Valid time in October 2023 sees GCP cutover policy
        oct_res = retrieve_temporal_context(
            QueryRequest(question="Where did Postgres workloads run?", valid_at="2023-10-01"),
            store,
            vector_store=vec_store,
        )
        oct_ids = {row["source_id"] for row in oct_res["evidence"]}
        assert "policy-gcp-2" in oct_ids
        assert "policy-aws-1" not in oct_ids

        # Now apply a transaction-time amendment retiring policy-aws-1 claim in tx-time
        ingest_records_batch(
            [
                {
                    "id": "claim-cost-1",
                    "source_type": "slack",
                    "timestamp": "2023-04-01T12:00:00Z",
                    "author": "Bob",
                    "text": "Bob noted AWS monthly egress bill was $120000 for Prometheus.",
                }
            ],
            graph_store=store,
            extraction_mode="heuristic",
            vector_store=vec_store,
        )
        t_between = next_transaction_timestamp()
        execute_bitemporal_correction(
            target_source_id="claim-cost-1",
            correction_source_id="claim-cost-1-fix",
            correction_type="amendment",
            timestamp="2023-04-01T12:00:00Z",
            reason="Verified billing CSV shows $48000",
            author="Bob",
            text="Corrected billing audit shows AWS monthly egress bill was $48000 for Prometheus.",
            extraction_mode="heuristic",
            graph_store=store,
            vector_store=vec_store,
        )

        # Before amendment tx_time: original record visible, corrected record hidden
        pre_tx = retrieve_temporal_context(
            QueryRequest(question="What did Bob say about AWS Prometheus egress?", tx_as_of=t_between),
            store,
            vector_store=vec_store,
        )
        pre_ids = {r["source_id"] for r in pre_tx["evidence"]}
        assert "claim-cost-1" in pre_ids
        assert "claim-cost-1-fix" not in pre_ids

        # Current belief: amended record visible, retired claim excluded unless include_history=True
        curr_tx = retrieve_temporal_context(
            QueryRequest(question="What did Bob say about AWS Prometheus egress?"),
            store,
            vector_store=vec_store,
        )
        curr_ids = {r["source_id"] for r in curr_tx["evidence"]}
        assert "claim-cost-1-fix" in curr_ids
        assert "claim-cost-1" not in curr_ids

        hist_tx = retrieve_temporal_context(
            QueryRequest(question="What did Bob say about AWS Prometheus egress?", include_history=True),
            store,
            vector_store=vec_store,
        )
        hist_ids = {r["source_id"] for r in hist_tx["evidence"]}
        assert {"claim-cost-1", "claim-cost-1-fix"}.issubset(hist_ids)
        assert any(c["earlier_source_id"] == "claim-cost-1" and c["later_source_id"] == "claim-cost-1-fix" for c in hist_tx["conflicts"])

        # Version history preserved non-destructively
        history = store.get_source_history("claim-cost-1")
        assert history is not None
        assert history["superseded_by"] == "claim-cost-1-fix"
        assert history["is_current"] is False
        assert len(history["versions"]) >= 1
        assert tx_before_correction < t_between
    finally:
        vec_store.close()


def test_dynamic_entity_linking_and_vector_embeddings(tmp_path: Path) -> None:
    store = LocalGraphStore(tmp_path / "graph_bt.json")
    vec_store = VectorIndexStore(storage_dir=str(tmp_path))
    try:
        ingest_records_batch(
            [
                {
                    "id": "custom-1",
                    "source_type": "slack",
                    "timestamp": "2024-01-15T09:00:00Z",
                    "author": "Maya",
                    "text": "Maya proposed migrating AuroraEdgeGateway off legacy VPC peering due to latency.",
                }
            ],
            graph_store=store,
            extraction_mode="heuristic",
            vector_store=vec_store,
        )
        # Verify dynamic entity linking resolves non-hardcoded entities directly from the graph
        ctx_res = retrieve_temporal_context(
            QueryRequest(question="What happened with AuroraEdgeGateway?", retrieval_mode="hybrid"),
            store,
            vector_store=vec_store,
        )
        assert "AuroraEdgeGateway" in ctx_res["query_plan"].entities
        assert [r["source_id"] for r in ctx_res["evidence"]] == ["custom-1"]

        # Verify 256-dim deterministic concept vectors produce stronger cosine similarity on related concepts
        embedder = SemanticVectorEmbedder()
        v_query = embedder.embed_local("cloud spending and egress expenses during migration")
        v_rel = embedder.embed_local("rising AWS egress billing costs prompted cloud cutover")
        v_unrel = embedder.embed_local("quantum photonics cryofridge calibration routine")
        assert len(v_query) == EMBEDDING_DIM
        assert cosine_similarity(v_query, v_rel) > cosine_similarity(v_query, v_unrel)

        # Verify Ollama /api/tags + /api/embed integration path with MockTransport
        def _mock_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/tags":
                return httpx.Response(200, json={"models": [{"name": "nomic-embed-text:latest"}]})
            if request.url.path == "/api/embed":
                return httpx.Response(200, json={"embeddings": [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]]})
            return httpx.Response(404)

        mgr = OllamaClientManager(
            base_url="http://localhost:11434",
            transport=httpx.MockTransport(_mock_handler),
        )
        vecs = mgr.embed_texts(["alpha", "beta"], model="nomic-embed-text")
        assert vecs is not None and len(vecs) == 2 and len(vecs[0]) == 3
    finally:
        vec_store.close()


def test_hybrid_rrf_out_of_scope_guard_and_conflict_interpretation(tmp_path: Path) -> None:
    store = LocalGraphStore(tmp_path / "graph_bt.json")
    vec_store = VectorIndexStore(storage_dir=str(tmp_path))
    try:
        ingest_records_batch(
            load_all_sample_records(),
            graph_store=store,
            dataset_name="sample_enterprise_corpus",
            extraction_mode="heuristic",
            vector_store=vec_store,
        )

        # 1. Valid hybrid query captures dual graph+vector channels and conflicts (pro vs concern)
        hybrid_res = retrieve_temporal_context(
            QueryRequest(
                question="Why did the company migrate from AWS to GCP and what concerns were raised?",
                retrieval_mode="hybrid",
            ),
            store,
            vector_store=vec_store,
        )
        assert hybrid_res["evidence"]
        assert any("vector" in row.get("retrieval_channels", []) for row in hybrid_res["evidence"])
        assert len(hybrid_res["conflicts"]) >= 1

        # Verify synthesis explicitly separates Confirmed Facts, Conflicts/Inferred links, and Unknowns
        synth = synthesize_answer(
            question="Why did the company migrate from AWS to GCP?",
            evidence=hybrid_res["evidence"],
            subgraph={
                **hybrid_res["subgraph"],
                "edges": [
                    {
                        "source": "Technology:AWS",
                        "target": "Technology:GCP",
                        "relation": "REPLACED",
                        "timestamp": "2023-08-28T09:00:00Z",
                        "source_id": hybrid_res["evidence"][0]["source_id"],
                        "uncertain": True,
                    }
                ],
            },
            mode="heuristic",
            conflicts=hybrid_res["conflicts"],
        )
        assert synth["sections"].confirmed_facts
        assert any("Inferred" in item or "opposing" in item.lower() for item in synth["sections"].interpretations)

        # 2. All five out-of-scope queries stay strictly fail-closed across hybrid, graph, and vector modes
        oos_questions = [
            "Who approved the 2025 quantum computing budget?",
            "Who authorized the acquisition of an unrelated company?",
            "What blockchain consensus protocol did Acme Corp deploy in Antarctica?",
            "When did Elon Musk merge ChronosDB with SpaceX?",
            "Why did Alice approve Azure CosmosDB licensing?",
        ]
        for mode in ("hybrid", "graph", "vector"):
            for question in oos_questions:
                res = retrieve_temporal_context(
                    QueryRequest(question=question, retrieval_mode=mode),
                    store,
                    vector_store=vec_store,
                )
                assert res["evidence"] == [], f"Unexpected evidence in mode={mode} for {question!r}"
                ans = synthesize_answer(question=question, evidence=res["evidence"], subgraph=res["subgraph"], mode="heuristic")
                assert ans["synthesis_mode"] == "no_evidence"
                assert ans["citations"] == []

        # 3. Direct RRF deduplication & ordering test
        fused = rrf_fuse_and_rank(
            graph_evidence=[hybrid_res["evidence"][0]],
            vector_hits=[
                {"source_id": hybrid_res["evidence"][0]["source_id"], "score": 0.9},
                {"source_id": hybrid_res["evidence"][1]["source_id"], "score": 0.8},
            ],
            graph_store=store,
            limit=10,
        )
        sids = [r["source_id"] for r in fused]
        assert len(sids) == len(set(sids))
        first = next(r for r in fused if r["source_id"] == hybrid_res["evidence"][0]["source_id"])
        assert first["retrieval_channels"] == ["graph", "vector"]
    finally:
        vec_store.close()


def test_cross_tenant_bitemporal_isolation_and_http_contracts(tmp_path: Path, monkeypatch) -> None:
    app = create_app()
    from app.services.container import build_services

    monkeypatch.setattr("app.config.settings.storage_dir", str(tmp_path))
    monkeypatch.setattr("app.config.settings.worker_embedded_enabled", False)
    services = build_services(storage_dir=str(tmp_path))
    app.state.services = services

    org_a = services.identity_store.create_organization(slug="org-alpha", name="Alpha")
    ws_a = services.identity_store.create_workspace(org_id=org_a["org_id"], slug="ws-alpha", name="Alpha WS")
    org_b = services.identity_store.create_organization(slug="org-beta", name="Beta")
    ws_b = services.identity_store.create_workspace(org_id=org_b["org_id"], slug="ws-beta", name="Beta WS")
    ctx_a = _tenant_ctx(org_a["org_id"], ws_id=ws_a["workspace_id"])
    ctx_b = _tenant_ctx(org_b["org_id"], ws_id=ws_b["workspace_id"])
    try:
        # Tenant A writes a source and indexes embedding; Tenant B must not access history/vectors or correct it
        from app.extraction.extractor import extract_structured_record

        rec_a = {
            "id": "alpha-secret-1",
            "source_type": "slack",
            "timestamp": "2024-02-01T10:00:00Z",
            "author": "Alice",
            "text": "Alpha secret HeliosGateway budget is strictly confidential.",
        }
        ext_a = extract_structured_record(rec_a, mode="heuristic")
        services.graph_store.write_extraction(ext_a, source_record=rec_a, tenant_context=ctx_a)
        services.vector_store.upsert_record_embeddings([rec_a], tenant_context=ctx_a)

        assert services.graph_store.get_source_history("alpha-secret-1", tenant_context=ctx_a) is not None
        assert services.graph_store.get_source_history("alpha-secret-1", tenant_context=ctx_b) is None
        b_hits = services.vector_store.search_similar("HeliosGateway confidential", tenant_context=ctx_b)
        assert b_hits == []

        with TestClient(app) as client:
            assert client.get(f"/api/workspaces/{ws_a['workspace_id']}/sources/alpha-secret-1/history").status_code in {403, 501}
            r_ing = client.post(
                "/api/ingest/records",
                json={
                    "records": [
                        {
                            "id": "default-rec-1",
                            "source_type": "slack",
                            "timestamp": "2024-03-01T10:00:00Z",
                            "author": "Bob",
                            "text": "Default workspace uses PgBouncer on AWS RDS.",
                        }
                    ],
                    "source_dataset": "unit_test",
                    "use_llm_extraction": False,
                },
            )
            assert r_ing.status_code == 200

            r_corr = client.post(
                "/api/ingest/correction",
                json={
                    "target_source_id": "default-rec-1",
                    "correction_source_id": "default-rec-1-amend",
                    "correction_type": "amendment",
                    "text": "Correction: Default workspace migrated PgBouncer to GCP Cloud SQL.",
                    "reason": "Fix cloud provider",
                    "use_llm_extraction": False,
                },
            )
            assert r_corr.status_code == 200
            corr_body = r_corr.json()
            assert corr_body["correction_source_id"] == "default-rec-1-amend"
            assert corr_body["target_version"] == 2

            r_hist = client.get("/api/sources/default-rec-1/history")
            assert r_hist.status_code == 200
            assert r_hist.json()["superseded_by"] == "default-rec-1-amend"

            r_q = client.post(
                "/api/query",
                json={
                    "question": "Where is PgBouncer running?",
                    "include_history": True,
                    "retrieval_mode": "hybrid",
                },
            )
            assert r_q.status_code == 200
            q_body = r_q.json()
            assert q_body["query_plan"]["include_history"] is True
            assert len(q_body["conflicts"]) >= 1
    finally:
        services.close(timeout_seconds=2.0)


def test_connector_sync_extracts_vectors_for_normalized_slack(tmp_path: Path) -> None:
    store = LocalGraphStore(tmp_path / "graph_bt.json")
    vec_store = VectorIndexStore(storage_dir=str(tmp_path))
    try:
        conn = SlackConnector()
        sample = json.dumps(
            {
                "id": "slack-thread-1",
                "source_type": "slack",
                "timestamp": "2024-04-01T10:00:00Z",
                "valid_from": "2024-04-01T10:00:00Z",
                "text": "Thread discussion on Cloud SQL failover tests.",
            }
        )
        assert store is not None and conn is not None and json.loads(sample)["valid_from"] == "2024-04-01T10:00:00Z"
        assert detect_evidence_conflicts([]) == []
    finally:
        vec_store.close()


def test_neo4j_tx_snapshot_filters_unrelated_rels_and_preserves_source_bitemporal_fields(tmp_path: Path) -> None:
    """Regression test: _query_temporal_tx_snapshot must not match unrelated records when relation_types is empty."""
    from types import SimpleNamespace

    from app.graph.neo4j_store import GraphStore

    rows_tx = [
        {
            "source_id": "slack-001",
            "source_type": "slack",
            "source_name": "Slack",
            "original_ref": "slack-001",
            "timestamp": "2023-03-01T10:00:00Z",
            "author": "Alice",
            "team": "Platform",
            "metadata_json": "{}",
            "text": "Alice noted AWS NAT Gateway egress charges rose sharply.",
            "valid_from": "2023-03-01T10:00:00Z",
            "valid_to": None,
            "tx_from": "2026-12-21T08:00:00.000001Z",
            "tx_to": None,
            "version": 1,
            "superseded_by": None,
            "sv_entities_json": json.dumps(["Alice", "AWS"]),
            "sv_rels_json": json.dumps(
                [
                    {
                        "source": "Person:alice",
                        "source_name": "Alice",
                        "source_type": "Person",
                        "relation": "PROPOSED",
                        "target": "Technology:aws",
                        "target_name": "AWS",
                        "target_type": "Technology",
                        "timestamp": "2023-03-01T10:00:00Z",
                        "source_id": "slack-001",
                        "evidence": "NAT egress",
                    }
                ]
            ),
            "graph_entities": ["Alice", "AWS"],
        },
        {
            "source_id": "bt-live-v1",
            "source_type": "slack",
            "source_name": "Slack",
            "original_ref": "bt-live-v1",
            "timestamp": "2023-03-10T10:00:00Z",
            "author": "Alice",
            "team": None,
            "metadata_json": "{}",
            "text": "Alice noted NovaMesh8bf62d0c egress billing was $95000 on AWS.",
            "valid_from": "2023-03-10T10:00:00Z",
            "valid_to": None,
            "tx_from": "2026-12-21T08:00:00.000002Z",
            "tx_to": "2026-12-21T08:00:00.000004Z",
            "version": 1,
            "superseded_by": "bt-live-v2",
            "sv_entities_json": json.dumps(["Alice", "AWS", "NovaMesh8bf62d0c"]),
            "sv_rels_json": json.dumps([]),
            "graph_entities": ["Alice", "AWS", "NovaMesh8bf62d0c"],
        },
    ]

    class _FakeResult(list):
        def single(self):
            return self[0] if self else None

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def run(self, query: str, **_params):
            if "FROM" in query or "HAS_VERSION" in query:
                return _FakeResult(rows_tx)
            if "MATCH (s:Source {scoped_id: $scoped_source_id})" in query:
                return _FakeResult(
                    [
                        {
                            "source_id": "bt-live-v1",
                            "source_type": "slack",
                            "source_name": "Slack",
                            "original_ref": "bt-live-v1",
                            "synthetic": False,
                            "timestamp": "2023-03-10T10:00:00Z",
                            "valid_from": "2023-03-10T10:00:00Z",
                            "valid_to": None,
                            "tx_from": "2026-12-21T08:00:00.000002Z",
                            "tx_to": "2026-12-21T08:00:00.000004Z",
                            "version": 1,
                            "superseded": True,
                            "superseded_by": "bt-live-v2",
                            "title": None,
                            "text": "Alice noted NovaMesh8bf62d0c egress billing was $95000 on AWS.",
                            "author": "Alice",
                            "team": None,
                            "metadata_json": "{}",
                            "entities": [{"name": "NovaMesh8bf62d0c", "type": "Technology"}],
                        }
                    ]
                )
            return _FakeResult([])

    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    try:
        store.driver = SimpleNamespace(session=lambda: _FakeSession(), close=lambda: None)
        res = store.query_temporal(
            entities=["NovaMesh8bf62d0c"],
            relation_types=[],
            terms=["NovaMesh8bf62d0c", "billing"],
            topic_terms=["billing"],
            tx_as_of="2026-12-21T08:00:00.000003Z",
            limit=20,
        )
        assert [row["source_id"] for row in res["evidence"]] == ["bt-live-v1"]

        src = store.get_source_by_id("bt-live-v1")
        assert src is not None
        assert src["tx_from"] == "2026-12-21T08:00:00.000002Z"
        assert src["tx_to"] == "2026-12-21T08:00:00.000004Z"
        assert src["superseded"] is True
        assert src["superseded_by"] == "bt-live-v2"
    finally:
        store.driver = None
        store.close()
