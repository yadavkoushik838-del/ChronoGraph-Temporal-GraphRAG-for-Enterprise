from __future__ import annotations

from tests.test_identity_and_rbac import _generate_rsa_keypair, _make_isolated_oidc_client, _mint_jwt

from app.auth import ROLE_ANALYST, ROLE_ORG_MEMBER, ROLE_ORG_OWNER, ROLE_VIEWER, ROLE_WS_ADMIN
from app.evaluation import EvaluationRunner


def test_reproducible_evaluation_runner_core_and_sample_benchmarks(tmp_path) -> None:
    from app.evaluation import EvaluationStore

    store = EvaluationStore(tmp_path, app_env="test")
    try:
        runner = EvaluationRunner(eval_store=store)
        core = runner.run_evaluation(
            dataset_name="chronograph_core_forensics_v1",
            retrieval_mode="hybrid",
            synthesis_mode="heuristic",
            persist=True,
        )
        assert core["case_count"] == 12
        assert core["passed_count"] == 12
        assert core["metrics"]["pass_rate"] == 1.0
        assert core["metrics"]["temporal_accuracy"] == 1.0
        assert core["metrics"]["citation_precision"] == 1.0
        assert core["metrics"]["mean_faithfulness"] == 1.0
        assert core["metrics"]["hallucination_resistance"] == 1.0
        assert core["metrics"]["p95_latency_ms"] >= 0.0

        sample = runner.run_evaluation(
            dataset_name="sample_records_forensics_v1",
            retrieval_mode="hybrid",
            synthesis_mode="heuristic",
            persist=True,
        )
        assert sample["case_count"] == 6
        assert sample["passed_count"] == 6
        assert sample["metrics"]["pass_rate"] == 1.0

        listed = store.list_runs()
        assert len(listed) == 2
        fetched = store.get_run(core["eval_run_id"])
        assert fetched is not None and len(fetched["results"]) == 12
    finally:
        store.close()


def test_evaluations_http_sync_async_rbac_and_tenant_isolation(tmp_path, monkeypatch) -> None:
    from app.config import settings

    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/main"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )

    def _hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore = services.identity_store
        assert istore is not None
        org_id = istore.default_org_id
        ws_default = istore.default_workspace_id
        ws_other = istore.create_workspace(org_id=org_id, slug="eval-other", name="Eval Other")["workspace_id"]

        u_analyst = istore.create_user(oidc_issuer=issuer, oidc_sub="eval-analyst")
        u_viewer = istore.create_user(oidc_issuer=issuer, oidc_sub="eval-viewer")
        u_other = istore.create_user(oidc_issuer=issuer, oidc_sub="eval-other-user")

        istore.upsert_org_membership(org_id=org_id, user_id=u_analyst["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_id, user_id=u_viewer["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_id, user_id=u_other["user_id"], org_role=ROLE_ORG_MEMBER)

        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_analyst["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_other, user_id=u_other["user_id"], ws_role=ROLE_ANALYST)

        # Catalog accessible to Viewer & Analyst
        r_ds = client.get("/api/evaluations/datasets", headers=_hdr("eval-viewer"))
        assert r_ds.status_code == 200
        names = {d["dataset_name"] for d in r_ds.json()["datasets"]}
        assert {"chronograph_core_forensics_v1", "sample_records_forensics_v1"}.issubset(names)

        # Viewer denied triggering POST /evaluations/run (403)
        r_v_post = client.post(
            "/api/evaluations/run",
            json={"dataset_name": "chronograph_core_forensics_v1"},
            headers=_hdr("eval-viewer"),
        )
        assert r_v_post.status_code == 403

        # Analyst triggers sync evaluation & lists filtered runs
        r_run = client.post(
            "/api/evaluations/run",
            json={"dataset_name": "chronograph_core_forensics_v1", "synthesis_mode": "heuristic"},
            headers=_hdr("eval-analyst"),
        )
        assert r_run.status_code == 200
        run_id = r_run.json()["eval_run_id"]
        assert r_run.json()["passed_count"] == 12
        r_list = client.get("/api/evaluations?dataset_name=chronograph_core_forensics_v1", headers=_hdr("eval-viewer"))
        assert r_list.status_code == 200
        assert any(r["eval_run_id"] == run_id for r in r_list.json()["runs"])

        # Other workspace cannot see default workspace's eval run (404), and fails closed (501) when unpartitioned flag is set
        assert (
            client.get(f"/api/workspaces/{ws_other}/evaluations/{run_id}", headers=_hdr("eval-other-user")).status_code
            == 404
        )
        with monkeypatch.context() as mp:
            mp.setattr(settings, "multi_tenant_data_plane_enabled", False)
            assert (
                client.post(
                    f"/api/workspaces/{ws_other}/evaluations/run",
                    json={"dataset_name": "chronograph_core_forensics_v1", "use_active_graph": True},
                    headers=_hdr("eval-other-user"),
                ).status_code
                == 501
            )

        # Async evaluation execution via background worker
        r_async = client.post(
            "/api/evaluations/run",
            json={"dataset_name": "sample_records_forensics_v1", "async_mode": True, "idempotency_key": "eval-async-1"},
            headers=_hdr("eval-analyst"),
        )
        assert r_async.status_code == 202
        job_id = r_async.json()["job_id"]
        assert services.worker_runner is not None
        import time

        deadline = time.monotonic() + 15.0
        job_body = {}
        while time.monotonic() < deadline:
            services.worker_runner.run_until_idle(max_jobs=2)
            r_job = client.get(f"/api/jobs/{job_id}", headers=_hdr("eval-analyst"))
            assert r_job.status_code == 200
            job_body = r_job.json()
            if job_body.get("status") in {"completed", "failed", "dead_letter"}:
                break
            time.sleep(0.05)
        assert job_body.get("status") == "completed"
        assert job_body["result"]["passed_count"] == 6


def test_enterprise_investigations_workspace_lifecycle_rbac_and_isolation(tmp_path, monkeypatch) -> None:
    from app.config import settings

    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/main"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )

    def _hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore = services.identity_store
        assert istore is not None
        org_id = istore.default_org_id
        ws_default = istore.default_workspace_id
        ws_isolated = istore.create_workspace(org_id=org_id, slug="inv-iso", name="Isolated WS")["workspace_id"]
        ws_archived = istore.create_workspace(org_id=org_id, slug="inv-arch", name="Archived WS")["workspace_id"]

        u_admin = istore.create_user(oidc_issuer=issuer, oidc_sub="inv-admin")
        u_owner = istore.create_user(oidc_issuer=issuer, oidc_sub="inv-analyst-1")
        u_peer = istore.create_user(oidc_issuer=issuer, oidc_sub="inv-analyst-2")
        u_viewer = istore.create_user(oidc_issuer=issuer, oidc_sub="inv-viewer")
        u_other = istore.create_user(oidc_issuer=issuer, oidc_sub="inv-other")

        for u, o_role in (
            (u_admin, ROLE_ORG_OWNER),
            (u_owner, ROLE_ORG_MEMBER),
            (u_peer, ROLE_ORG_MEMBER),
            (u_viewer, ROLE_ORG_MEMBER),
            (u_other, ROLE_ORG_MEMBER),
        ):
            istore.upsert_org_membership(org_id=org_id, user_id=u["user_id"], org_role=o_role)

        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_admin["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_owner["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_peer["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_default, user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_isolated, user_id=u_other["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_archived, user_id=u_admin["user_id"], ws_role=ROLE_WS_ADMIN)

        # Seed sample graph data in default workspace
        assert client.post("/api/ingest/sample?include_all=false&extraction_mode=heuristic", headers=_hdr("inv-admin")).status_code == 200

        # Analyst 1 creates an investigation auto-populated from query
        r_create = client.post(
            "/api/investigations",
            json={
                "title": "AWS-to-GCP Migration Case",
                "description": "Tracking cost drivers and security approvals.",
                "question": "Why did the company migrate from AWS to GCP?",
                "severity": "high",
                "tags": ["aws", "gcp"],
                "auto_populate_from_query": True,
            },
            headers=_hdr("inv-analyst-1"),
        )
        assert r_create.status_code == 201
        inv = r_create.json()
        inv_id = inv["investigation_id"]
        assert inv["version"] == 1
        assert len(inv["citations"]) >= 1
        assert len(inv["timeline_events"]) >= 1

        # Viewer & Peer Analyst can read shared workspace investigation
        assert client.get(f"/api/investigations/{inv_id}", headers=_hdr("inv-viewer")).status_code == 200
        # Viewer cannot create, add note, or mutate (403)
        assert client.post("/api/investigations", json={"title": "Denied"}, headers=_hdr("inv-viewer")).status_code == 403
        assert (
            client.post(f"/api/investigations/{inv_id}/notes", json={"body": "Nope"}, headers=_hdr("inv-viewer")).status_code
            == 403
        )

        # Peer Analyst can collaborate via notes, but cannot PATCH/DELETE someone else's investigation (403)
        r_note = client.post(
            f"/api/investigations/{inv_id}/notes",
            json={"note_type": "hypothesis", "body": "Egress spike preceded board sign-off.", "cited_source_ids": ["slack-001"]},
            headers=_hdr("inv-analyst-2"),
        )
        assert r_note.status_code == 201
        assert (
            client.patch(f"/api/investigations/{inv_id}", json={"status": "resolved"}, headers=_hdr("inv-analyst-2")).status_code
            == 403
        )
        assert client.delete(f"/api/investigations/{inv_id}", headers=_hdr("inv-analyst-2")).status_code == 403

        # Owner updates with optimistic locking (v1 -> v2); stale v1 yields 409
        r_patch = client.patch(
            f"/api/investigations/{inv_id}",
            json={"status": "in_review", "expected_version": 1},
            headers=_hdr("inv-analyst-1"),
        )
        assert r_patch.status_code == 200
        assert r_patch.json()["version"] == 2
        assert (
            client.patch(
                f"/api/investigations/{inv_id}",
                json={"status": "resolved", "expected_version": 1},
                headers=_hdr("inv-analyst-1"),
            ).status_code
            == 409
        )

        # Owner re-runs bitemporal query on investigation (v2 -> v3)
        r_rerun = client.post(
            f"/api/investigations/{inv_id}/run-query",
            json={"as_of": "2023-05-01", "save_snapshot": True},
            headers=_hdr("inv-analyst-1"),
        )
        assert r_rerun.status_code == 200
        assert r_rerun.json()["investigation"]["as_of"] == "2023-05-01"
        assert r_rerun.json()["investigation"]["version"] == 3

        # Workspace Admin can manage any investigation in workspace (200)
        assert (
            client.patch(
                f"/api/investigations/{inv_id}",
                json={"status": "resolved", "expected_version": 3},
                headers=_hdr("inv-admin"),
            ).status_code
            == 200
        )

        # Cross-workspace tenant isolation -> 404 (zero oracle)
        assert (
            client.get(f"/api/workspaces/{ws_isolated}/investigations/{inv_id}", headers=_hdr("inv-other")).status_code
            == 404
        )
        # Non-default workspace auto-query hits fail-closed 501 when multi_tenant_data_plane_enabled=False,
        # while SQL-partitioned metadata create succeeds cleanly
        with monkeypatch.context() as mp:
            mp.setattr(settings, "multi_tenant_data_plane_enabled", False)
            assert (
                client.post(
                    f"/api/workspaces/{ws_isolated}/investigations",
                    json={"title": "Blocked Graph Auto-Pop", "question": "Why?", "auto_populate_from_query": True},
                    headers=_hdr("inv-other"),
                ).status_code
                == 501
            )
        r_iso_meta = client.post(
            f"/api/workspaces/{ws_isolated}/investigations",
            json={"title": "Isolated SQL Investigation"},
            headers=_hdr("inv-other"),
        )
        assert r_iso_meta.status_code == 201

        # Archived workspace blocks investigation creation (403) while allowing reads (200)
        r_arch_create = client.post(
            f"/api/workspaces/{ws_archived}/investigations",
            json={"title": "Seed Before Archive"},
            headers=_hdr("inv-admin"),
        )
        assert r_arch_create.status_code == 201
        istore.update_workspace_status(ws_archived, status="archived")
        assert (
            client.post(
                f"/api/workspaces/{ws_archived}/investigations",
                json={"title": "Denied After Archive"},
                headers=_hdr("inv-admin"),
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/api/workspaces/{ws_archived}/investigations/{r_arch_create.json()['investigation_id']}",
                headers=_hdr("inv-admin"),
            ).status_code
            == 200
        )

        # Owner deletes default workspace investigation
        assert client.delete(f"/api/investigations/{inv_id}", headers=_hdr("inv-analyst-1")).status_code == 200
        assert client.get(f"/api/investigations/{inv_id}", headers=_hdr("inv-admin")).status_code == 404
