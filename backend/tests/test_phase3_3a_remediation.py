from __future__ import annotations

import concurrent.futures
import logging
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

from app.auth import (
    ROLE_ANALYST,
    ROLE_ORG_ADMIN,
    ROLE_ORG_MEMBER,
    ROLE_ORG_OWNER,
    ROLE_PLATFORM_ADMIN,
    ROLE_VIEWER,
    ROLE_WS_ADMIN,
    IdentityStore,
    OIDCProviderConfig,
    RBACService,
    TokenRevocationStore,
    log_authz_event,
)
from app.auth.rbac import set_audit_event_sink
from app.config import settings
from app.connectors.base import ConnectorStateStore
from app.conversations.store import ConversationStore
from app.db.database import ensure_default_workspace_rows, resolve_control_plane_database_url, sqlite_lock_scope
from app.db.tenant_stores import AuditLogStore
from app.graph.neo4j_store import GraphStore
from tests.test_identity_and_rbac import (
    _generate_rsa_keypair,
    _make_isolated_oidc_client,
    _mint_jwt,
)


def test_high01_org_routes_enforce_issuer_and_entra_tid_pinning(tmp_path, monkeypatch) -> None:
    priv, jwk = _generate_rsa_keypair()
    issuer_a = "https://idp-a.chronograph.local/realms/main"
    issuer_b = "https://idp-b.chronograph.local/realms/other"
    monkeypatch.setattr(settings, "multi_tenant_data_plane_enabled", True)

    def _oidc_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/certs"):
            return httpx.Response(200, json={"keys": [{**jwk, "kid": "k1"}]})
        return httpx.Response(404)

    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer_a,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer_a}/certs",
    )
    # Register second valid issuer in authenticator, sharing same mock JWKS transport
    services.oidc_authenticator.register_provider(  # type: ignore[union-attr]
        OIDCProviderConfig(
            issuer=issuer_b,
            audience="chronograph-api",
            jwks_uri=f"{issuer_b}/certs",
        )
    )
    services.oidc_authenticator.jwks_cache._transport = httpx.MockTransport(_oidc_handler)  # type: ignore[union-attr]

    def _hdr(iss: str, sub: str, tid: str | None = None) -> dict[str, str]:
        extra = {"tid": tid} if tid is not None else None
        tok = _mint_jwt(priv, kid="k1", iss=iss, sub=sub, extra=extra)
        return {"Authorization": f"Bearer {tok}"}

    with client:
        istore: IdentityStore = services.identity_store  # type: ignore[assignment]
        org_pinned = istore.create_organization(
            slug="pinned-org",
            name="Pinned Org",
            allowed_oidc_issuer=issuer_a,
            allowed_entra_tid="entra-tid-expected",
        )
        other_org = istore.create_organization(slug="other-org", name="Other Org")

        u_wrong_iss = istore.create_user(oidc_issuer=issuer_b, oidc_sub="owner-wrong-iss")
        istore.upsert_org_membership(org_id=org_pinned["org_id"], user_id=u_wrong_iss["user_id"], org_role=ROLE_ORG_OWNER)

        u_right_iss = istore.create_user(oidc_issuer=issuer_a, oidc_sub="owner-right-iss")
        istore.upsert_org_membership(org_id=org_pinned["org_id"], user_id=u_right_iss["user_id"], org_role=ROLE_ORG_OWNER)

        # Wrong issuer denied 403 on org routes
        r_bad_iss = client.get(
            f"/api/v1/orgs/{org_pinned['org_id']}/workspaces",
            headers=_hdr(issuer_b, "owner-wrong-iss", tid="entra-tid-expected"),
        )
        assert r_bad_iss.status_code == 403
        assert "issuer" in r_bad_iss.json()["detail"].lower()

        # Right issuer + wrong Entra tid denied 403 on org routes
        r_bad_tid = client.post(
            f"/api/v1/orgs/{org_pinned['org_id']}/workspaces",
            headers=_hdr(issuer_a, "owner-right-iss", tid="entra-tid-wrong"),
            json={"slug": "blocked-ws", "name": "Blocked"},
        )
        assert r_bad_tid.status_code == 403
        assert "tenant" in r_bad_tid.json()["detail"].lower()

        # Right issuer + missing Entra tid denied 403 when org pins allowed_entra_tid
        r_no_tid = client.get(
            f"/api/v1/orgs/{org_pinned['org_id']}/audit-events",
            headers=_hdr(issuer_a, "owner-right-iss", tid=None),
        )
        assert r_no_tid.status_code == 403

        # Right issuer + matching Entra tid succeeds on org routes
        r_ok_ws = client.post(
            f"/api/v1/orgs/{org_pinned['org_id']}/workspaces",
            headers=_hdr(issuer_a, "owner-right-iss", tid="entra-tid-expected"),
            json={"slug": "allowed-ws", "name": "Allowed"},
        )
        assert r_ok_ws.status_code == 200
        assert r_ok_ws.json()["org_id"] == org_pinned["org_id"]

        # Cross-org boundary enforced
        r_cross_org = client.get(
            f"/api/v1/orgs/{other_org['org_id']}/workspaces",
            headers=_hdr(issuer_a, "owner-right-iss", tid="entra-tid-expected"),
        )
        assert r_cross_org.status_code == 403


def test_high02_conversation_oracle_eliminated_and_sse_prevalidated(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(settings, "multi_tenant_data_plane_enabled", True)
    monkeypatch.setattr(settings, "extraction_mode", "heuristic")
    monkeypatch.setattr(settings, "synthesis_mode", "heuristic")
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/conv"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )

    def _hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    retrieval_spy = {"calls": 0}
    import app.services.investigation_service as inv_mod

    orig_retrieve = inv_mod.retrieve_temporal_context

    def _counting_retrieve(*args, **kwargs):
        retrieval_spy["calls"] += 1
        return orig_retrieve(*args, **kwargs)

    monkeypatch.setattr(inv_mod, "retrieve_temporal_context", _counting_retrieve)

    with client:
        istore: IdentityStore = services.identity_store  # type: ignore[assignment]
        org_a = istore.create_organization(slug="conv-org-a", name="Org A")
        org_b = istore.create_organization(slug="conv-org-b", name="Org B")
        ws_a = istore.create_workspace(org_id=org_a["org_id"], slug="ws-a", name="WS A")
        ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-b", name="WS B")

        u_a1 = istore.create_user(oidc_issuer=issuer, oidc_sub="a1")
        u_a2 = istore.create_user(oidc_issuer=issuer, oidc_sub="a2")
        u_b1 = istore.create_user(oidc_issuer=issuer, oidc_sub="b1")
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_a1["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_a2["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_b["org_id"], user_id=u_b1["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a["workspace_id"], user_id=u_a1["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a["workspace_id"], user_id=u_a2["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_b["org_id"], workspace_id=ws_b["workspace_id"], user_id=u_b1["user_id"], ws_role=ROLE_ANALYST)

        ctx_a1 = RBACService.build_tenant_context(
            org_id=org_a["org_id"],
            workspace_id=ws_a["workspace_id"],
            principal_id=u_a1["user_id"],
            principal_type="user",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_ANALYST,
        )
        priv_sess = services.conversations.create_session(
            "Alice Private Forensic",
            visibility="private",
            created_by_user_id=u_a1["user_id"],
            tenant_context=ctx_a1,
        )
        shared_a = services.conversations.create_session(
            "Org A Shared",
            visibility="workspace",
            created_by_user_id=u_a1["user_id"],
            tenant_context=ctx_a1,
        )

        # Unauthorized member in same workspace targeting private session gets 403 BEFORE retrieval or SSE streaming
        before_calls = retrieval_spy["calls"]
        r_sync_denied = client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/query",
            headers=_hdr("a2"),
            json={"question": "Steal private context?", "session_id": priv_sess["session_id"]},
        )
        assert r_sync_denied.status_code == 403
        assert retrieval_spy["calls"] == before_calls

        r_sse_denied = client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/query/stream",
            headers=_hdr("a2"),
            json={"question": "Steal private context?", "session_id": priv_sess["session_id"]},
        )
        assert r_sse_denied.status_code == 403
        assert retrieval_spy["calls"] == before_calls

        # Cross-tenant user supplying Workspace A's session_id receives ZERO oracle (200 isolated new session in B)
        r_probe_known = client.post(
            f"/api/workspaces/{ws_b['workspace_id']}/query",
            headers=_hdr("b1"),
            json={"question": "Why?", "session_id": shared_a["session_id"]},
        )
        r_probe_unknown = client.post(
            f"/api/workspaces/{ws_b['workspace_id']}/query",
            headers=_hdr("b1"),
            json={"question": "Why?", "session_id": "chat-completely-fake-999"},
        )
        assert r_probe_known.status_code == 200 and r_probe_unknown.status_code == 200
        assert r_probe_known.json()["session_id"] != shared_a["session_id"]

        r_sse_cross = client.post(
            f"/api/workspaces/{ws_b['workspace_id']}/query/stream",
            headers=_hdr("b1"),
            json={"question": "Why?", "session_id": shared_a["session_id"]},
        )
        assert r_sse_cross.status_code == 200
        assert "Org A Shared" not in r_sse_cross.text
        assert services.conversations.get_session(shared_a["session_id"], tenant_context=ctx_a1)["messages"] == []


def test_high03_concurrent_append_turn_sequence_and_sql_counting(tmp_path) -> None:
    db_url = f"sqlite:///{(tmp_path / 'conv_conc.db').resolve().as_posix()}"
    istore = IdentityStore(tmp_path, database_url=db_url, app_env="test")
    conv = ConversationStore(tmp_path, engine=istore.engine)
    try:
        sess = conv.create_session("Concurrent Turns")
        sid = sess["session_id"]

        def _worker(idx: int) -> None:
            conv.append_turn(sid, f"Question {idx}", {"answer": f"Answer {idx}"})

        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(_worker, range(8)))

        loaded = conv.get_session(sid)
        assert loaded is not None
        assert len(loaded["messages"]) == 16
        listed = conv.list_sessions()
        assert listed[0]["message_count"] == 16
    finally:
        istore.close()


def test_high04_sql_revocation_across_instances_and_ignores_caller_exp(tmp_path, monkeypatch) -> None:
    db_url = f"sqlite:///{(tmp_path / 'shared_rev.db').resolve().as_posix()}"
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/rev"
    monkeypatch.setattr(settings, "app_env", "test")

    istore = IdentityStore(tmp_path, database_url=db_url, app_env="test")
    rev1 = TokenRevocationStore(storage_dir=tmp_path, engine=istore.engine)
    rev2 = TokenRevocationStore(storage_dir=tmp_path, engine=istore.engine)

    try:
        # Cross-instance persistence: revoking on rev1 invalidates on rev2 immediately
        future_exp = time.time() + 600.0
        rev1.revoke_token("jti-cross-node-1", exp=future_exp)
        assert rev2.is_revoked("jti-cross-node-1") is True

        # Past/zero exp rejected directly to prevent premature eviction bypass
        with pytest.raises(ValueError, match="future"):
            rev1.revoke_token("jti-past", exp=0.0)

        # Standalone production TokenRevocationStore without DB fails closed
        with pytest.raises(RuntimeError, match="IDENTITY_DATABASE_URL"):
            TokenRevocationStore(storage_dir=tmp_path, app_env="production")

        # HTTP /api/v1/auth/tokens/revoke ignores caller-supplied past exp=0 and uses JWT claims.exp
        client, services, _ = _make_isolated_oidc_client(
            tmp_path,
            issuer=issuer,
            jwks_by_kid={"k1": jwk},
            jwks_uri=f"{issuer}/certs",
        )
        services.revocation_store = TokenRevocationStore(storage_dir=tmp_path, engine=services.identity_store.engine)  # type: ignore[union-attr]
        services.oidc_authenticator.revocation_store = services.revocation_store  # type: ignore[union-attr]

        with client:
            services.identity_store.create_user(oidc_issuer=issuer, oidc_sub="rev-user")  # type: ignore[union-attr]
            tok = _mint_jwt(priv, kid="k1", iss=issuer, sub="rev-user", jti="self-jti-attack", exp_offset=600.0)
            hdr = {"Authorization": f"Bearer {tok}"}

            # Attacker tries to evade revocation by passing exp=0
            r_rev = client.post(
                "/api/v1/auth/tokens/revoke",
                headers=hdr,
                json={"jti": "self-jti-attack", "exp": 0.0},
            )
            assert r_rev.status_code == 200
            assert r_rev.json()["expires_at"] > time.time() + 100.0
            # Replay must immediately fail with 401
            assert client.get("/api/v1/auth/me", headers=hdr).status_code == 401
    finally:
        istore.close()


def test_high05_workspace_settings_propagated_to_ingest_query_stream_summarize(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(settings, "multi_tenant_data_plane_enabled", True)
    monkeypatch.setattr(settings, "extraction_mode", "auto")
    monkeypatch.setattr(settings, "synthesis_mode", "auto")
    monkeypatch.setattr(settings, "ollama_model", "llama3.2:3b")

    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/settings"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )

    observed_models: list[tuple[str, str | None]] = []

    def _fake_resolve(use_cache=True, probe_timeout=2.5, model_name=None):
        observed_models.append(("resolve", model_name))
        return False, None, [], "offline-in-unit-test"

    monkeypatch.setattr(services.ollama_manager, "resolve_active_model", _fake_resolve)

    # Also spy on ingest_records_batch & synthesize_answer to assert model_name and mode are forwarded
    import app.api.routes_ingestion as ing_routes_mod
    import app.services.investigation_service as inv_mod
    import app.summarization.summarizer as sum_mod

    orig_ingest_batch = ing_routes_mod.ingest_records_batch
    orig_synth = inv_mod.synthesize_answer
    orig_stream = inv_mod.stream_synthesize_answer
    orig_sum_synth = sum_mod.synthesize_answer

    captured: list[dict[str, object]] = []

    def _spy_ingest(*args, **kwargs):
        captured.append({"fn": "ingest", "mode": kwargs.get("extraction_mode"), "model": kwargs.get("model_name")})
        return orig_ingest_batch(*args, **kwargs)

    def _spy_synth(*args, **kwargs):
        captured.append({"fn": "synth", "mode": kwargs.get("mode"), "model": kwargs.get("model_name")})
        return orig_synth(*args, **kwargs)

    def _spy_stream(*args, **kwargs):
        captured.append({"fn": "stream", "mode": kwargs.get("mode"), "model": kwargs.get("model_name")})
        return orig_stream(*args, **kwargs)

    def _spy_sum_synth(*args, **kwargs):
        captured.append({"fn": "summarize", "mode": kwargs.get("mode"), "model": kwargs.get("model_name")})
        return orig_sum_synth(*args, **kwargs)

    monkeypatch.setattr(ing_routes_mod, "ingest_records_batch", _spy_ingest)
    monkeypatch.setattr(inv_mod, "synthesize_answer", _spy_synth)
    monkeypatch.setattr(inv_mod, "stream_synthesize_answer", _spy_stream)
    monkeypatch.setattr(sum_mod, "synthesize_answer", _spy_sum_synth)

    def _hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore: IdentityStore = services.identity_store  # type: ignore[assignment]
        org_a = istore.create_organization(slug="set-org", name="Set Org")
        ws_a = istore.create_workspace(org_id=org_a["org_id"], slug="ws-a", name="WS A")
        ws_b = istore.create_workspace(org_id=org_a["org_id"], slug="ws-b", name="WS B")
        u_a = istore.create_user(oidc_issuer=issuer, oidc_sub="admin-a")
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_a["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a["workspace_id"], user_id=u_a["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_b["workspace_id"], user_id=u_a["user_id"], ws_role=ROLE_WS_ADMIN)

        assert client.patch(
            f"/api/workspaces/{ws_a['workspace_id']}/settings",
            headers=_hdr("admin-a"),
            json={"ollama_model": "mistral:7b-ws-a", "extraction_mode": "ollama", "synthesis_mode": "ollama"},
        ).status_code == 200
        assert client.patch(
            f"/api/workspaces/{ws_b['workspace_id']}/settings",
            headers=_hdr("admin-a"),
            json={"ollama_model": "qwen2:7b-ws-b", "extraction_mode": "heuristic", "synthesis_mode": "heuristic"},
        ).status_code == 200

        # Global runtime settings and ollama_manager.preferred_model remain unmutated!
        assert settings.ollama_model == "llama3.2:3b"
        assert services.ollama_manager.preferred_model == "llama3.2:3b"

        rec = [{"id": "s-1", "source": "slack", "timestamp": "2023-05-01T00:00:00Z", "user": "Alice", "text": "Alice proposed GCP migration."}]
        assert client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/ingest/records",
            headers=_hdr("admin-a"),
            json={"records": rec, "use_llm_extraction": True},
        ).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/ingest/upload",
            headers=_hdr("admin-a"),
            files={"file": ("upload.json", b'[{"id": "s-2", "source": "slack", "timestamp": "2023-05-02T00:00:00Z", "user": "Alice", "text": "Alice evaluated GCP."}]', "application/json")},
        ).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/query",
            headers=_hdr("admin-a"),
            json={"question": "Why GCP?"},
        ).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/query/stream",
            headers=_hdr("admin-a"),
            json={"question": "Why GCP?"},
        ).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a['workspace_id']}/summarize",
            headers=_hdr("admin-a"),
            json={"target_type": "person", "target_name": "Alice"},
        ).status_code == 200

        assert all(c["model"] == "mistral:7b-ws-a" and c["mode"] == "ollama" for c in captured)
        assert ("resolve", "mistral:7b-ws-a") in observed_models

        captured.clear()
        assert client.post(
            f"/api/workspaces/{ws_b['workspace_id']}/ingest/records",
            headers=_hdr("admin-a"),
            json={"records": rec, "use_llm_extraction": True},
        ).status_code == 200
        assert captured[-1] == {"fn": "ingest", "mode": "heuristic", "model": "qwen2:7b-ws-b"}


def test_med01_02_03_04_05_validation_locks_airflow_audit_and_neo4j(tmp_path, monkeypatch, caplog) -> None:
    # MED-01: Long cursor in connector_watermarks & clipped audit fields & DTO max_length
    db_url = f"sqlite:///{(tmp_path / 'med_checks.db').resolve().as_posix()}"
    istore = IdentityStore(tmp_path, database_url=db_url, app_env="test")
    cstore = ConnectorStateStore(tmp_path, engine=istore.engine)
    audit = AuditLogStore(tmp_path, engine=istore.engine)
    try:
        long_cursor = "cursor-" + ("x" * 300)
        cstore.update("slack", {"cursor": long_cursor})
        assert cstore.get("slack")["cursor"] == long_cursor

        ev = audit.record_event(
            action="a" * 200,
            outcome="allow",
            actor_principal_id="u" * 200,
            resource_id="r" * 250,
            correlation_id="c" * 100,
        )
        assert len(ev["action"]) == 128
        assert len(ev["actor_principal_id"]) == 128
        assert len(ev["resource_id"]) == 128
        assert len(ev["correlation_id"]) == 64

        # MED-02: ensure_default_workspace_rows idempotent under concurrent threads
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _i: ensure_default_workspace_rows(istore.engine, default_org_id="default-org", default_workspace_id="default-workspace"), range(4)))

        # sqlite_lock_scope skips non-sqlite engine lock
        fake_pg_engine = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))
        dummy_lock = MagicMock()
        with sqlite_lock_scope(dummy_lock, fake_pg_engine):  # type: ignore[arg-type]
            pass
        dummy_lock.__enter__.assert_not_called()
    finally:
        istore.close()

    # MED-03: Credential-safe POSTGRES_* URL assembly encodes reserved URI characters
    monkeypatch.setenv("POSTGRES_HOST", "pg.internal")
    monkeypatch.setenv("POSTGRES_USER", "chrono_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss:w/ord#1%special?")
    monkeypatch.setenv("POSTGRES_DB", "chronodb")
    built_url = resolve_control_plane_database_url(database_url=None, storage_dir=tmp_path, app_env="production")
    assert built_url.startswith("postgresql+psycopg://chrono_user:")
    assert "@pg.internal:5432/chronodb" in built_url
    assert "p%40ss%3Aw%2Ford%231%25special%3F" in built_url
    monkeypatch.delenv("POSTGRES_HOST", raising=False)

    # MED-04: Audit persistence errors log at ERROR level
    def _failing_sink(_payload):
        raise RuntimeError("pg down")

    set_audit_event_sink(_failing_sink)
    try:
        with caplog.at_level(logging.ERROR, logger="chronograph.audit"):
            log_authz_event(action="test_fail", decision="allow", principal_id="u1", principal_type="user")
        assert any(r.levelno == logging.ERROR and "Audit sink persistence failed" in r.message for r in caplog.records)
    finally:
        set_audit_event_sink(None)

    # MED-04: HTTP Audit Endpoints RBAC & length bounds (MED-01)
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/audit"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path / "http",
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )
    with client:
        ist = services.identity_store
        assert ist is not None
        org = ist.create_organization(slug="aud-org", name="Audit Org")
        ws = ist.create_workspace(org_id=org["org_id"], slug="aud-ws", name="Audit WS")
        ist.create_user(oidc_issuer=issuer, oidc_sub="plat-adm", platform_role=ROLE_PLATFORM_ADMIN)
        u_org = ist.create_user(oidc_issuer=issuer, oidc_sub="org-adm")
        u_viewer = ist.create_user(oidc_issuer=issuer, oidc_sub="ws-view")
        ist.upsert_org_membership(org_id=org["org_id"], user_id=u_org["user_id"], org_role=ROLE_ORG_ADMIN)
        ist.upsert_org_membership(org_id=org["org_id"], user_id=u_viewer["user_id"], org_role=ROLE_ORG_MEMBER)
        ist.upsert_workspace_membership(org_id=org["org_id"], workspace_id=ws["workspace_id"], user_id=u_org["user_id"], ws_role=ROLE_WS_ADMIN)
        ist.upsert_workspace_membership(org_id=org["org_id"], workspace_id=ws["workspace_id"], user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)

        h_plat = {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub='plat-adm')}"}
        h_org = {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub='org-adm')}"}
        h_view = {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub='ws-view')}"}

        # MED-01 DTO length validation rejects >64 org_id / workspace_id / >128 ollama_model with 422
        assert client.post("/api/v1/platform/orgs", headers=h_plat, json={"slug": "s1", "name": "n", "org_id": "x" * 65}).status_code == 422
        assert client.post(f"/api/v1/orgs/{org['org_id']}/workspaces", headers=h_org, json={"slug": "w1", "name": "n", "workspace_id": "w" * 65}).status_code == 422
        assert client.patch(f"/api/workspaces/{ws['workspace_id']}/settings", headers=h_org, json={"ollama_model": "m" * 129}).status_code == 422

        # MED-04 Audit HTTP routes authorized properly
        assert client.get("/api/v1/platform/audit-events", headers=h_plat).status_code == 200
        assert client.get("/api/v1/platform/audit-events", headers=h_view).status_code == 403
        assert client.get(f"/api/v1/orgs/{org['org_id']}/audit-events", headers=h_org).status_code == 200
        assert client.get(f"/api/v1/orgs/{org['org_id']}/audit-events", headers=h_view).status_code == 403
        assert client.get(f"/api/v1/workspaces/{ws['workspace_id']}/audit-events", headers=h_org).status_code == 200
        assert client.get(f"/api/v1/workspaces/{ws['workspace_id']}/audit-events", headers=h_view).status_code == 403

    # MED-05: Deterministic collision-safe Neo4j backfill Cypher uses elementId fallback for blank/null keys
    executed_queries: list[str] = []

    class _FakeTx:
        def run(self, query, **_kwargs):
            executed_queries.append(query)
            return SimpleNamespace(single=lambda: {"c": 1})

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute_write(self, fn):
            return fn(_FakeTx())

    class _FakeDriver:
        def session(self):
            return _FakeSession()

        def close(self):
            pass

    gs = GraphStore(uri="", storage_dir=str(tmp_path / "gs"))
    gs.driver = _FakeDriver()
    assert gs.available is True
    gs.migrate_default_workspace_graph()
    combined = "\n".join(executed_queries)
    assert "elementId(s)" in combined
    assert "elementId(e)" in combined
    assert "elementId(t)" in combined
    assert "elementId(st)" in combined
    assert "elementId(r)" in combined


def test_med03_airflow_dag_propagates_dag_run_workspace_context(tmp_path) -> None:
    import importlib

    dag_mod = importlib.import_module("dags.chronograph_ingestion_dag") if Path("airflow").exists() else None
    if dag_mod is None:
        import sys
        dag_root = str(Path(__file__).resolve().parents[2] / "airflow")
        if dag_root not in sys.path:
            sys.path.insert(0, dag_root)
        dag_mod = importlib.import_module("dags.chronograph_ingestion_dag")

    gs = GraphStore(uri="", storage_dir=str(tmp_path))
    dag_run = SimpleNamespace(conf={"org_id": "default-org", "workspace_id": "default-workspace"})
    ctx = dag_mod._resolve_dag_tenant_context({"dag_run": dag_run}, correlation_id="af-test")
    assert ctx.org_id == "default-org"
    assert ctx.workspace_id == "default-workspace"
    assert ctx.principal_id == "airflow:scheduler"
    val = dag_mod.task_validate_and_normalize(graph_store=gs, dag_run=dag_run)
    assert val["org_id"] == "default-org"
    assert val["workspace_id"] == "default-workspace"
    gs.close()
