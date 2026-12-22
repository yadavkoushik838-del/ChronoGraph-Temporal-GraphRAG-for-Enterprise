from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

from app.auth import (
    ROLE_ORG_OWNER,
    ROLE_WS_ADMIN,
    IdentityStore,
    RBACService,
)
from app.config import settings
from app.db.migrations import migrate_default_tenant_all_stores
from app.extraction.extractor import extract_structured_record
from app.graph.memory_store import LocalGraphStore
from app.graph.neo4j_store import GraphStore
from app.graph.schema import LEGACY_GLOBAL_CONSTRAINT_DROPS, SCHEMA_STATEMENTS
from app.ingestion.normalizer import compute_content_hash
from app.services.ingestion_service import recover_incomplete_ingestions
from tests.test_identity_and_rbac import (
    _generate_rsa_keypair,
    _make_isolated_oidc_client,
    _mint_jwt,
)


def _setup_two_workspace_clients(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(settings, "multi_tenant_data_plane_enabled", True)
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/protocol/openid-connect/certs",
    )

    def hdr(sub: str) -> dict[str, str]:
        token = _mint_jwt(priv, kid="k1", iss=issuer, sub=sub)
        return {"Authorization": f"Bearer {token}"}

    return client, services, issuer, hdr


def test_http_full_data_plane_cross_tenant_isolation(tmp_path, monkeypatch) -> None:
    client, services, issuer, hdr = _setup_two_workspace_clients(tmp_path, monkeypatch)
    monkeypatch.setattr(settings, "extraction_mode", "heuristic")
    monkeypatch.setattr(settings, "synthesis_mode", "heuristic")
    monkeypatch.setattr(settings, "github_token", "dummy-default-gh-token-value")
    monkeypatch.setattr(settings, "github_repos", "default/repo")

    with client:
        istore: IdentityStore = services.identity_store
        org_a = istore.create_organization(slug="org-alpha", name="Org Alpha")
        org_b = istore.create_organization(slug="org-beta", name="Org Beta")
        ws_a = istore.create_workspace(org_id=org_a["org_id"], slug="ws-alpha", name="WS Alpha")
        ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-beta", name="WS Beta")

        u_a = istore.create_user(oidc_issuer=issuer, oidc_sub="alpha-admin")
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_a["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_workspace_membership(
            org_id=org_a["org_id"],
            workspace_id=ws_a["workspace_id"],
            user_id=u_a["user_id"],
            ws_role=ROLE_WS_ADMIN,
        )

        u_b = istore.create_user(oidc_issuer=issuer, oidc_sub="beta-admin")
        istore.upsert_org_membership(org_id=org_b["org_id"], user_id=u_b["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_workspace_membership(
            org_id=org_b["org_id"],
            workspace_id=ws_b["workspace_id"],
            user_id=u_b["user_id"],
            ws_role=ROLE_WS_ADMIN,
        )

        ws_a_id = ws_a["workspace_id"]
        ws_b_id = ws_b["workspace_id"]

        # Same source_id and overlapping entity names ("Alice", "GCP") with mutually exclusive forensic facts
        ing_a = client.post(
            f"/api/workspaces/{ws_a_id}/ingest/records",
            headers=hdr("alpha-admin"),
            json={
                "source_dataset": "alpha_forensics",
                "use_llm_extraction": False,
                "records": [
                    {
                        "id": "shared-msg-001",
                        "source": "slack",
                        "timestamp": "2023-05-10T10:00:00Z",
                        "user": "Alice",
                        "channel": "#alpha-arch",
                        "text": "Alice proposed adopting GCP for alpha_secret_migrate_vertex.",
                    }
                ],
            },
        )
        assert ing_a.status_code == 200
        assert ing_a.json()["records_valid"] == 1

        ing_b = client.post(
            f"/api/workspaces/{ws_b_id}/ingest/records",
            headers=hdr("beta-admin"),
            json={
                "source_dataset": "beta_forensics",
                "use_llm_extraction": False,
                "records": [
                    {
                        "id": "shared-msg-001",
                        "source": "jira",
                        "timestamp": "2024-02-14T14:00:00Z",
                        "author": "Alice",
                        "text": "Alice decided to adopt Kubernetes for beta_secret_adopt_k8s.",
                    }
                ],
            },
        )
        assert ing_b.status_code == 200
        assert ing_b.json()["records_valid"] == 1

        # 1. Sources & colliding ID detail stay strictly isolated
        src_a = client.get(f"/api/workspaces/{ws_a_id}/sources", headers=hdr("alpha-admin"))
        src_b = client.get(f"/api/workspaces/{ws_b_id}/sources", headers=hdr("beta-admin"))
        assert src_a.status_code == 200 and src_b.status_code == 200
        assert len(src_a.json()["sources"]) == 1
        assert len(src_b.json()["sources"]) == 1
        assert "alpha_secret_migrate_vertex" in src_a.text
        assert "beta_secret_adopt_k8s" not in src_a.text
        assert "beta_secret_adopt_k8s" in src_b.text
        assert "alpha_secret_migrate_vertex" not in src_b.text

        det_a = client.get(f"/api/workspaces/{ws_a_id}/sources/shared-msg-001", headers=hdr("alpha-admin"))
        det_b = client.get(f"/api/workspaces/{ws_b_id}/sources/shared-msg-001", headers=hdr("beta-admin"))
        assert det_a.status_code == 200 and det_b.status_code == 200
        assert "alpha_secret_migrate_vertex" in det_a.json()["text"]
        assert "beta_secret_adopt_k8s" in det_b.json()["text"]

        # 2. Graph, node neighborhood, timeline, analytics, and ingestion history stay partitioned
        g_a = client.get(f"/api/workspaces/{ws_a_id}/graph", headers=hdr("alpha-admin"))
        g_b = client.get(f"/api/workspaces/{ws_b_id}/graph", headers=hdr("beta-admin"))
        assert g_a.status_code == 200 and g_b.status_code == 200
        assert "beta_secret_adopt_k8s" not in g_a.text
        assert "alpha_secret_migrate_vertex" not in g_b.text
        assert "GCP" in {n["label"] for n in g_a.json()["nodes"]}
        assert "Kubernetes" not in {n["label"] for n in g_a.json()["nodes"]}
        assert "Kubernetes" in {n["label"] for n in g_b.json()["nodes"]}

        nh_a = client.get(f"/api/workspaces/{ws_a_id}/graph/node/Person:alice", headers=hdr("alpha-admin"))
        nh_b = client.get(f"/api/workspaces/{ws_b_id}/graph/node/Person:alice", headers=hdr("beta-admin"))
        assert nh_a.status_code == 200 and nh_b.status_code == 200
        assert "alpha_secret_migrate_vertex" in nh_a.text and "beta_secret_adopt_k8s" not in nh_a.text
        assert "beta_secret_adopt_k8s" in nh_b.text and "alpha_secret_migrate_vertex" not in nh_b.text

        tl_a = client.get(f"/api/workspaces/{ws_a_id}/timeline", headers=hdr("alpha-admin"))
        tl_b = client.get(f"/api/workspaces/{ws_b_id}/timeline", headers=hdr("beta-admin"))
        assert len(tl_a.json()["events"]) == 1 and "alpha_secret_migrate_vertex" in tl_a.text
        assert len(tl_b.json()["events"]) == 1 and "beta_secret_adopt_k8s" in tl_b.text

        an_a = client.get(f"/api/workspaces/{ws_a_id}/analytics", headers=hdr("alpha-admin"))
        assert an_a.status_code == 200
        assert an_a.json()["totals"]["source_records"] == 1

        hist_a = client.get(f"/api/workspaces/{ws_a_id}/ingest/history", headers=hdr("alpha-admin"))
        hist_b = client.get(f"/api/workspaces/{ws_b_id}/ingest/history", headers=hdr("beta-admin"))
        assert [r["dataset_name"] for r in hist_a.json()["runs"]] == ["alpha_forensics"]
        assert [r["dataset_name"] for r in hist_b.json()["runs"]] == ["beta_forensics"]

        # 3. Query & Streaming SSE return only tenant-owned evidence
        q_a = client.post(
            f"/api/workspaces/{ws_a_id}/query",
            headers=hdr("alpha-admin"),
            json={"question": "Why did Alice propose GCP?"},
        )
        assert q_a.status_code == 200
        assert "alpha_secret_migrate_vertex" in q_a.text
        assert "beta_secret_adopt_k8s" not in q_a.text

        q_a_cross = client.post(
            f"/api/workspaces/{ws_a_id}/query",
            headers=hdr("alpha-admin"),
            json={"question": "Did Alice adopt Kubernetes for beta_secret_adopt_k8s?"},
        )
        assert q_a_cross.status_code == 200
        q_a_cross_body = q_a_cross.json()
        assert q_a_cross_body["citations"] == []
        assert q_a_cross_body["synthesis_mode"] == "no_evidence"
        assert "beta_secret_adopt_k8s" not in q_a_cross_body["answer"]

        sse_b = client.post(
            f"/api/workspaces/{ws_b_id}/query/stream",
            headers=hdr("beta-admin"),
            json={"question": "What did Alice decide about Kubernetes?"},
        )
        assert sse_b.status_code == 200
        assert "beta_secret_adopt_k8s" in sse_b.text
        assert "alpha_secret_migrate_vertex" not in sse_b.text

        # 4. Summarization, Conversations, Settings & Connectors stay partitioned
        sum_a = client.post(
            f"/api/workspaces/{ws_a_id}/summarize",
            headers=hdr("alpha-admin"),
            json={"target_type": "person", "target_name": "Alice"},
        )
        assert sum_a.status_code == 200
        assert "alpha_secret_migrate_vertex" in sum_a.text
        assert "beta_secret_adopt_k8s" not in sum_a.text

        convs_a = client.get(f"/api/workspaces/{ws_a_id}/conversations", headers=hdr("alpha-admin"))
        convs_b = client.get(f"/api/workspaces/{ws_b_id}/conversations", headers=hdr("beta-admin"))
        assert len(convs_a.json()["conversations"]) == 2
        assert len(convs_b.json()["conversations"]) == 1

        patch_a = client.patch(
            f"/api/workspaces/{ws_a_id}/settings",
            headers=hdr("alpha-admin"),
            json={"extraction_mode": "ollama"},
        )
        assert patch_a.status_code == 200
        assert patch_a.json()["config"]["extraction_mode"] == "ollama"
        set_b = client.get(f"/api/workspaces/{ws_b_id}/settings", headers=hdr("beta-admin"))
        assert set_b.status_code == 200
        assert set_b.json()["config"]["extraction_mode"] == "heuristic"
        assert set_b.json()["config"]["workspace_id"] == ws_b_id

        conn_b = client.get(f"/api/workspaces/{ws_b_id}/connectors", headers=hdr("beta-admin"))
        assert conn_b.status_code == 200
        gh_b = next(c for c in conn_b.json()["connectors"] if c["provider"] == "github")
        assert gh_b["configured"] is False
        assert gh_b["credential_scope"] == "workspace_unconfigured"

        # 5. Cross-tenant HTTP access is rejected with HTTP 403
        for method, path in [
            ("GET", f"/api/workspaces/{ws_b_id}/graph"),
            ("GET", f"/api/workspaces/{ws_b_id}/sources/shared-msg-001"),
            ("POST", f"/api/workspaces/{ws_b_id}/query"),
        ]:
            resp = client.request(
                method,
                path,
                headers=hdr("alpha-admin"),
                json={"question": "steal"} if method == "POST" else None,
            )
            assert resp.status_code == 403

        # 6. Disk persistence stores schema_version 2 partitions independently
        state_payload = json.loads((tmp_path / "graph_state.json").read_text(encoding="utf-8"))
        assert state_payload["schema_version"] == 2
        assert f"{org_a['org_id']}::{ws_a_id}" in state_payload["partitions"]
        assert f"{org_b['org_id']}::{ws_b_id}" in state_payload["partitions"]


def test_recovery_incomplete_ingestions_preserves_tenant_isolation(tmp_path) -> None:
    store = LocalGraphStore(tmp_path / "graph_state.json")
    ctx_a = RBACService.build_tenant_context(
        org_id="org-a",
        workspace_id="ws-a",
        principal_id="u-a",
        principal_type="user",
        ws_role=ROLE_WS_ADMIN,
    )
    ctx_b = RBACService.build_tenant_context(
        org_id="org-b",
        workspace_id="ws-b",
        principal_id="u-b",
        principal_type="user",
        ws_role=ROLE_WS_ADMIN,
    )
    rec_a = {
        "id": "rec-shared",
        "source": "slack",
        "timestamp": "2023-06-01T10:00:00Z",
        "text": "Alice proposed Kubernetes in tenant A.",
        "author": "Alice",
        "content_hash": compute_content_hash("slack", "2023-06-01T10:00:00Z", "Alice proposed Kubernetes in tenant A."),
        "metadata": {},
    }
    rec_b = {
        "id": "rec-shared",
        "source": "slack",
        "timestamp": "2024-06-01T10:00:00Z",
        "text": "Bob decided Nomad in tenant B.",
        "author": "Bob",
        "content_hash": compute_content_hash("slack", "2024-06-01T10:00:00Z", "Bob decided Nomad in tenant B."),
        "metadata": {},
    }
    store.stage_pending_records([rec_a], run_id="r-a", dataset_name="ds-a", runtime_id="dead-rt-1", tenant_context=ctx_a)
    store.mark_record_failed(
        "rec-shared",
        content_hash=rec_a["content_hash"],
        run_id="r-a",
        dataset_name="ds-a",
        error="boom-a",
        payload=rec_a,
        runtime_id="dead-rt-1",
        tenant_context=ctx_a,
    )
    store.stage_pending_records([rec_b], run_id="r-b", dataset_name="ds-b", runtime_id="dead-rt-2", tenant_context=ctx_b)
    store.mark_record_failed(
        "rec-shared",
        content_hash=rec_b["content_hash"],
        run_id="r-b",
        dataset_name="ds-b",
        error="boom-b",
        payload=rec_b,
        runtime_id="dead-rt-2",
        tenant_context=ctx_b,
    )

    summary = recover_incomplete_ingestions(graph_store=store, extraction_mode="heuristic")
    assert summary["recovered_attempted"] == 2
    assert summary["recovered_succeeded"] == 2
    assert summary["recovered_failed"] == 0

    src_a = store.get_source_by_id("rec-shared", tenant_context=ctx_a)
    src_b = store.get_source_by_id("rec-shared", tenant_context=ctx_b)
    assert src_a is not None and "tenant A" in src_a["text"] and "tenant B" not in src_a["text"]
    assert src_b is not None and "tenant B" in src_b["text"] and "tenant A" not in src_b["text"]


def test_neo4j_store_cypher_tenant_scoping_and_idempotent_backfill(tmp_path) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []
    backfill_state = {"sources": 3, "entities": 4, "timestamps": 2, "states": 1, "runs": 1, "investigations": 1, "rels": 5}

    class _FakeResult:
        def __init__(self, rows: list[dict[str, Any]] | None = None):
            self._rows = rows or []

        def __iter__(self):
            return iter(self._rows)

        def single(self):
            return self._rows[0] if self._rows else None

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute_write(self, fn, *args, **kwargs):
            return fn(self, *args, **kwargs)

        def run(self, query: str, **params):
            calls.append((query, params))
            if "WHERE s.org_id IS NULL OR s.workspace_id IS NULL" in query:
                val = backfill_state["sources"]
                backfill_state["sources"] = 0
                return _FakeResult([{"c": val}])
            if "WHERE e.org_id IS NULL OR e.workspace_id IS NULL" in query:
                val = backfill_state["entities"]
                backfill_state["entities"] = 0
                return _FakeResult([{"c": val}])
            if "WHERE t.org_id IS NULL OR t.workspace_id IS NULL" in query:
                val = backfill_state["timestamps"]
                backfill_state["timestamps"] = 0
                return _FakeResult([{"c": val}])
            if "WHERE st.org_id IS NULL OR st.workspace_id IS NULL" in query:
                val = backfill_state["states"]
                backfill_state["states"] = 0
                return _FakeResult([{"c": val}])
            if "WHERE r.org_id IS NULL OR r.workspace_id IS NULL OR r.scoped_run_id IS NULL" in query:
                val = backfill_state["runs"]
                backfill_state["runs"] = 0
                return _FakeResult([{"c": val}])
            if "WHERE i.org_id IS NULL OR i.workspace_id IS NULL" in query:
                val = backfill_state["investigations"]
                backfill_state["investigations"] = 0
                return _FakeResult([{"c": val}])
            if "MATCH (a)-[r]->(b)" in query and "WHERE r.org_id IS NULL OR r.workspace_id IS NULL" in query:
                val = backfill_state["rels"]
                backfill_state["rels"] = 0
                return _FakeResult([{"c": val}])
            if "RETURN count(DISTINCT s) AS src_cnt" in query:
                return _FakeResult([{"src_cnt": 1, "rel_cnt": 1, "synthetic_cnt": 0, "min_ts": "2023-05-01", "max_ts": "2023-05-01"}])
            if "AS c" in query and "RETURN count(" in query:
                return _FakeResult([{"c": 1}])
            return _FakeResult([])

    class _FakeDriver:
        def session(self):
            return _FakeSession()

        def verify_connectivity(self):
            return None

        def close(self):
            return None

    store = GraphStore(storage_dir=str(tmp_path), driver=_FakeDriver())
    ctx_alpha = RBACService.build_tenant_context(
        org_id="org-alpha",
        workspace_id="ws-alpha",
        principal_id="u-alpha",
        principal_type="user",
        ws_role=ROLE_WS_ADMIN,
    )

    store.ensure_schema()
    executed_queries = [q for q, _ in calls]
    for drop_stmt in LEGACY_GLOBAL_CONSTRAINT_DROPS:
        assert drop_stmt in executed_queries
    for stmt in SCHEMA_STATEMENTS:
        assert stmt in executed_queries

    calls.clear()
    rec = {
        "id": "src-alpha-1",
        "source": "slack",
        "source_name": "Slack",
        "original_ref": "src-alpha-1",
        "timestamp": "2023-05-01T10:00:00Z",
        "text": "Alice proposed adopting GCP.",
        "author": "Alice",
        "content_hash": compute_content_hash("slack", "2023-05-01T10:00:00Z", "Alice proposed adopting GCP."),
        "metadata": {},
    }
    ext = extract_structured_record(rec, mode="heuristic")
    assert store.write_extraction(ext, source_record=rec, tenant_context=ctx_alpha) is True
    source_merge = next((q, p) for q, p in calls if "MERGE (s:Source {scoped_id: $scoped_source_id})" in q)
    assert source_merge[1]["org_id"] == "org-alpha"
    assert source_merge[1]["workspace_id"] == "ws-alpha"
    assert source_merge[1]["scoped_source_id"] == "org-alpha::ws-alpha::src-alpha-1"

    calls.clear()
    store.query_temporal(entities=["Alice"], tenant_context=ctx_alpha)
    store.get_node_neighborhood("Person:alice", tenant_context=ctx_alpha)
    store.get_timeline(tenant_context=ctx_alpha)
    store.get_sources(tenant_context=ctx_alpha)
    store.get_analytics(tenant_context=ctx_alpha)
    for _q, p in calls:
        assert p.get("org_id") == "org-alpha"
        assert p.get("workspace_id") == "ws-alpha"

    backfill_state.update({"sources": 3, "entities": 4, "timestamps": 2, "states": 1, "runs": 1, "investigations": 1, "rels": 5})
    first_backfill = store.migrate_default_workspace_graph()
    assert first_backfill["sources_migrated"] == 3
    assert first_backfill["relationships_migrated"] == 5
    second_backfill = store.migrate_default_workspace_graph()
    assert all(v == 0 for v in second_backfill.values())
    store.close()


def test_migrate_default_tenant_all_stores_end_to_end_idempotency() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        db_url = f"sqlite:///{(tmp / 'control.db').resolve().as_posix()}"

        # Seed legacy JSON files prior to Phase 3.3 partitioning
        (tmp / "conversations.json").write_text(
            json.dumps(
                {
                    "legacy-session-1": {
                        "session_id": "legacy-session-1",
                        "title": "AWS Migration Audit",
                        "created_at": "2024-01-01T00:00:00Z",
                        "updated_at": "2024-01-01T00:05:00Z",
                        "messages": [
                            {"id": "m1", "role": "user", "content": "Why GCP?", "timestamp": "2024-01-01T00:00:00Z"}
                        ],
                    }
                }
            ),
            encoding="utf-8",
        )
        (tmp / "connector_state.json").write_text(
            json.dumps(
                {
                    "slack": {
                        "cursor": "1700000000.000100",
                        "target_cursors": {"C123": "1700000000.000100"},
                    }
                }
            ),
            encoding="utf-8",
        )
        (tmp / "graph_state.json").write_text(
            json.dumps(
                {
                    "sources": {
                        "legacy-src-1": {
                            "id": "legacy-src-1",
                            "type": "slack",
                            "timestamp": "2023-03-01T10:00:00Z",
                            "text": "Alice proposed Kubernetes.",
                            "content_hash": "hash-legacy-src-1",
                        }
                    },
                    "entities": {
                        "Person:alice": {"id": "Person:alice", "name": "Alice", "type": "Person"}
                    },
                    "relationships": {},
                    "ingestion_runs": [],
                    "recent_investigations": [],
                    "ingestion_states": {},
                }
            ),
            encoding="utf-8",
        )

        # First execution migrates all legacy records into default-org / default-workspace
        rep1 = migrate_default_tenant_all_stores(
            database_url=db_url,
            storage_dir=tmp,
            app_env="test",
        )
        assert rep1["database_current_revision"] == "0005_phase35_gateway_evals_investigations"
        assert rep1["conversations_imported"] == 1
        assert rep1["connector_watermarks_imported"] == 1
        assert rep1["local_graph_migrated"]["migrated"] is True
        assert rep1["local_graph_migrated"]["sources"] == 1

        # Second execution is strictly a no-op (idempotent)
        rep2 = migrate_default_tenant_all_stores(
            database_url=db_url,
            storage_dir=tmp,
            app_env="test",
        )
        assert rep2["database_previous_revision"] == "0005_phase35_gateway_evals_investigations"
        assert rep2["database_current_revision"] == "0005_phase35_gateway_evals_investigations"
        assert rep2["conversations_imported"] == 0
        assert rep2["connector_watermarks_imported"] == 0
        assert rep2["local_graph_migrated"]["migrated"] is False

        # Verify graph_state.json upgraded to schema_version 2 under default-org::default-workspace
        reloaded = LocalGraphStore(tmp / "graph_state.json")
        def_src = reloaded.get_source_by_id("legacy-src-1")
        assert def_src is not None
        raw_part_src = reloaded._partitions[("default-org", "default-workspace")]["sources"]["legacy-src-1"]
        assert raw_part_src["org_id"] == "default-org"
        assert raw_part_src["workspace_id"] == "default-workspace"

        other_ctx = RBACService.build_tenant_context(
            org_id="other-org",
            workspace_id="other-ws",
            principal_id="u-other",
            principal_type="user",
            ws_role=ROLE_WS_ADMIN,
        )
        assert reloaded.get_source_by_id("legacy-src-1", tenant_context=other_ctx) is None
