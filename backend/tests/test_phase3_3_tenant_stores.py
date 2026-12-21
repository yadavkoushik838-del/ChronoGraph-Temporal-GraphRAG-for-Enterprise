from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest

from app.auth import (
    ROLE_ANALYST,
    ROLE_ORG_MEMBER,
    ROLE_WS_ADMIN,
    IdentityStore,
    RBACService,
    log_authz_event,
)
from app.auth.rbac import set_audit_event_sink
from app.config import settings
from app.connectors.base import ConnectorAuthError, ConnectorStateStore
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.db.tenant_stores import AuditLogStore, WorkspaceSettingsStore


def _setup_two_tenants(tmpdir: str):
    db_url = f"sqlite:///{(Path(tmpdir) / 'tenant_stores.db').resolve().as_posix()}"
    istore = IdentityStore(storage_dir=tmpdir, database_url=db_url, app_env="test")
    org_a = istore.create_organization(slug="tenant-a", name="Tenant A")
    org_b = istore.create_organization(slug="tenant-b", name="Tenant B")
    ws_a = istore.create_workspace(org_id=org_a["org_id"], slug="ws-a", name="Workspace A")
    ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-b", name="Workspace B")

    ctx_a_user1 = RBACService.build_tenant_context(
        org_id=org_a["org_id"],
        workspace_id=ws_a["workspace_id"],
        principal_id="user-a-1",
        principal_type="user",
        org_role=ROLE_ORG_MEMBER,
        ws_role=ROLE_ANALYST,
    )
    ctx_a_user2 = RBACService.build_tenant_context(
        org_id=org_a["org_id"],
        workspace_id=ws_a["workspace_id"],
        principal_id="user-a-2",
        principal_type="user",
        org_role=ROLE_ORG_MEMBER,
        ws_role=ROLE_ANALYST,
    )
    ctx_b_admin = RBACService.build_tenant_context(
        org_id=org_b["org_id"],
        workspace_id=ws_b["workspace_id"],
        principal_id="admin-b",
        principal_type="user",
        org_role=ROLE_ORG_MEMBER,
        ws_role=ROLE_WS_ADMIN,
    )
    return istore, ctx_a_user1, ctx_a_user2, ctx_b_admin


def test_conversation_store_tenant_partitioning_visibility_and_legacy_backfill() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        legacy_json = Path(tmpdir) / "conversations.json"
        legacy_json.write_text(
            json.dumps(
                {
                    "chat-legacy-1": {
                        "session_id": "chat-legacy-1",
                        "title": "Pre-migration Investigation",
                        "created_at": "2024-01-01T00:00:00Z",
                        "updated_at": "2024-01-02T00:00:00Z",
                        "messages": [
                            {
                                "id": "m-1",
                                "role": "user",
                                "content": "Why migrate?",
                                "timestamp": "2024-01-02T00:00:00Z",
                            }
                        ],
                    }
                }
            ),
            encoding="utf-8",
        )

        istore, ctx_a1, ctx_a2, ctx_b = _setup_two_tenants(tmpdir)
        conv = ConversationStore(tmpdir, engine=istore.engine)
        try:
            # Legacy conversations.json auto-migrated strictly into default-workspace (idempotently)
            assert len(conv.list_sessions()) == 1
            assert conv.migrate_legacy_json() == 0
            assert conv.list_sessions(tenant_context=ctx_a1) == []
            assert conv.list_sessions(tenant_context=ctx_b) == []

            # Workspace visibility vs private ownership isolation
            shared_a = conv.create_session("Shared A", visibility="workspace", tenant_context=ctx_a1)
            priv_a = conv.create_session("Private A", visibility="private", tenant_context=ctx_a1)
            conv_b = conv.append_turn(None, "Secret Org B question", {"answer": "Secret B"}, tenant_context=ctx_b)

            assert len(conv.list_sessions(tenant_context=ctx_a1)) == 2
            listed_a2 = [s["session_id"] for s in conv.list_sessions(tenant_context=ctx_a2)]
            assert shared_a["session_id"] in listed_a2
            assert priv_a["session_id"] not in listed_a2
            assert conv.get_session(priv_a["session_id"], tenant_context=ctx_a2) is None

            # Cross-tenant read, append, and delete never expose or modify Tenant A sessions (zero existence oracle)
            assert conv.get_session(shared_a["session_id"], tenant_context=ctx_b) is None
            assert conv.delete_session(shared_a["session_id"], tenant_context=ctx_b) is False
            non_oracle_b = conv.append_turn(shared_a["session_id"], "Probe", {"answer": "b"}, tenant_context=ctx_b)
            assert non_oracle_b["session_id"] != shared_a["session_id"]
            assert non_oracle_b["workspace_id"] == ctx_b.workspace_id
            assert conv.get_session(shared_a["session_id"], tenant_context=ctx_a1)["messages"] == []

            # Identical custom session_ids across tenants never collide
            s_a = conv.create_session("Tenant A Custom", session_id="custom-shared-sid", tenant_context=ctx_a1)
            s_b = conv.create_session("Tenant B Custom", session_id="custom-shared-sid", tenant_context=ctx_b)
            assert s_a["session_id"] == s_b["session_id"] == "custom-shared-sid"
            assert conv.get_session("custom-shared-sid", tenant_context=ctx_a1)["title"] == "Tenant A Custom"
            assert conv.get_session("custom-shared-sid", tenant_context=ctx_b)["title"] == "Tenant B Custom"

            # Same-workspace private session remains protected against other users in the same workspace
            with pytest.raises(PermissionError, match="private conversation"):
                conv.append_turn(priv_a["session_id"], "Sneak", {"answer": "x"}, tenant_context=ctx_a2)

            # Re-open same DB simulates restart durability
            conv2 = ConversationStore(tmpdir, engine=istore.engine)
            assert conv2.get_session(conv_b["session_id"], tenant_context=ctx_b) is not None
            assert conv2.get_session(conv_b["session_id"], tenant_context=ctx_a1) is None
        finally:
            istore.close()


def test_connector_state_store_workspace_watermarks_and_global_cred_isolation(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        legacy_conn = Path(tmpdir) / "connector_state.json"
        legacy_conn.write_text(
            json.dumps(
                {
                    "github": {
                        "cursor": "2024-02-01T00:00:00Z",
                        "target_cursors": {"org/repo#commits": "2024-02-01T00:00:00Z"},
                    }
                }
            ),
            encoding="utf-8",
        )
        istore, ctx_a1, _ctx_a2, ctx_b = _setup_two_tenants(tmpdir)
        cstore = ConnectorStateStore(tmpdir, engine=istore.engine)
        try:
            # Legacy watermarks migrate strictly to default-workspace
            def_state = cstore.get("github")
            assert def_state["cursor"] == "2024-02-01T00:00:00Z"
            assert cstore.migrate_legacy_json() == 0
            assert cstore.get("github", tenant_context=ctx_a1) == {}

            # Independent cursor progression per tenant
            cstore.update(
                "github",
                {"cursor": "2025-01-01T00:00:00Z", "target_cursors": {"acme/app": "2025-01-01T00:00:00Z"}},
                tenant_context=ctx_a1,
            )
            cstore.update(
                "github",
                {"cursor": "2025-03-01T00:00:00Z", "target_cursors": {"beta/core": "2025-03-01T00:00:00Z"}},
                tenant_context=ctx_b,
            )
            assert cstore.get("github", tenant_context=ctx_a1)["cursor"] == "2025-01-01T00:00:00Z"
            assert "beta/core" not in cstore.get("github", tenant_context=ctx_a1)["target_cursors"]
            assert cstore.get("github", tenant_context=ctx_b)["cursor"] == "2025-03-01T00:00:00Z"

            # Default global .env credentials must never be leaked or used for non-default workspaces
            monkeypatch.setattr(settings, "github_token", "dummy-default-gh-token-value")
            monkeypatch.setattr(settings, "github_repos", "default/repo")
            mgr = ConnectorManager(tmpdir, state_store=cstore)
            def_statuses = {s["provider"]: s for s in mgr.list_statuses()}
            ws_b_statuses = {s["provider"]: s for s in mgr.list_statuses(tenant_context=ctx_b)}
            assert def_statuses["github"]["configured"] is True
            assert ws_b_statuses["github"]["configured"] is False
            assert ws_b_statuses["github"]["credential_scope"] == "workspace_unconfigured"
            with pytest.raises(ConnectorAuthError, match="not configured for workspace"):
                mgr.test_connector("github", tenant_context=ctx_b)
        finally:
            istore.close()


def test_workspace_settings_and_audit_log_stores_are_tenant_isolated() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        istore, ctx_a1, _ctx_a2, ctx_b = _setup_two_tenants(tmpdir)
        ws_settings = WorkspaceSettingsStore(tmpdir, engine=istore.engine)
        audit_store = AuditLogStore(tmpdir, engine=istore.engine)
        set_audit_event_sink(lambda payload: audit_store.record_event(**payload))
        try:
            ws_settings.update(
                ollama_model="mistral:7b",
                extraction_mode="heuristic",
                synthesis_mode="heuristic",
                tenant_context=ctx_a1,
            )
            cfg_a = ws_settings.get(tenant_context=ctx_a1)
            cfg_b = ws_settings.get(tenant_context=ctx_b)
            assert cfg_a["ollama_model"] == "mistral:7b"
            assert cfg_a["extraction_mode"] == "heuristic"
            assert cfg_b["ollama_model"] == settings.ollama_model
            assert cfg_b["updated_by_user_id"] is None

            log_authz_event(
                action="settings.update",
                decision="allow",
                principal_id=ctx_a1.principal_id,
                principal_type="user",
                org_id=ctx_a1.org_id,
                workspace_id=ctx_a1.workspace_id,
            )
            log_authz_event(
                action="connector.sync",
                decision="deny",
                principal_id=ctx_b.principal_id,
                principal_type="user",
                org_id=ctx_b.org_id,
                workspace_id=ctx_b.workspace_id,
            )
            ev_a = audit_store.list_events(org_id=ctx_a1.org_id, workspace_id=ctx_a1.workspace_id)
            ev_b = audit_store.list_events(org_id=ctx_b.org_id, workspace_id=ctx_b.workspace_id)
            assert [e["action"] for e in ev_a] == ["settings.update"]
            assert [e["action"] for e in ev_b] == ["connector.sync"]
        finally:
            set_audit_event_sink(None)
            istore.close()
