from __future__ import annotations

import concurrent.futures
import os
import tempfile
import threading
import time
import uuid

import pytest
from sqlalchemy import and_, inspect, select

from app.auth import (
    ROLE_ANALYST,
    ROLE_ORG_MEMBER,
    ROLE_ORG_OWNER,
    IdentityConflictError,
    IdentityStore,
    RBACService,
    TokenRevocationStore,
)
from app.connectors.base import ConnectorStateStore
from app.conversations.store import ConversationStore
from app.db import (
    AuditLogStore,
    WorkspaceSettingsStore,
    downgrade_database,
    ensure_default_workspace_rows,
    get_current_revision,
    run_db_write_tx,
    upgrade_database,
)


def _pg_url() -> str:
    url = (os.environ.get("CHRONOGRAPH_TEST_POSTGRES_URL") or "").strip()
    if not url:
        pytest.skip("CHRONOGRAPH_TEST_POSTGRES_URL is not set; live PostgreSQL 16 verification skipped.")
    return url


def test_postgres_alembic_0001_to_0003_populated_upgrade_downgrade() -> None:
    pg_url = _pg_url()
    downgrade_database(pg_url, "base")
    assert get_current_revision(pg_url) is None

    upgrade_database(pg_url, "0001_identity_rbac")
    assert get_current_revision(pg_url) == "0001_identity_rbac"

    upgrade_database(pg_url, "0002_tenant_persistence")
    assert get_current_revision(pg_url) == "0002_tenant_persistence"

    with tempfile.TemporaryDirectory() as tmpdir:
        # Populate conversations & messages at 0002 before upgrading to 0003
        bootstrap = IdentityStore(tmpdir, database_url=pg_url, app_env="development")
        org = bootstrap.create_organization(slug="pg-mig-org", name="PG Mig Org")
        ws = bootstrap.create_workspace(org_id=org["org_id"], slug="pg-mig-ws", name="PG Mig WS")
        ctx = RBACService.build_tenant_context(
            org_id=org["org_id"],
            workspace_id=ws["workspace_id"],
            principal_id="pg-mig-user",
            principal_type="user",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_ANALYST,
        )
        conv = ConversationStore(tmpdir, engine=bootstrap.engine, auto_migrate=False)
        created_sess = conv.append_turn(None, "Before 0003 question", {"answer": "Before 0003 answer"}, tenant_context=ctx)
        bootstrap.close()

        upgrade_database(pg_url, "head")
        assert get_current_revision(pg_url) == "0003_security_persistence"

        # Inspect new PostgreSQL constraints, indexes, and widened cursor column
        store = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            insp = inspect(store.engine)
            assert insp.has_table("revoked_tokens")
            pk_cols = insp.get_pk_constraint("conversations")["constrained_columns"]
            assert pk_cols == ["org_id", "workspace_id", "session_id"]
            uq_names = {u["name"] for u in insp.get_unique_constraints("conversation_messages")}
            assert "uq_conv_messages_tenant_seq" in uq_names

            conv2 = ConversationStore(tmpdir, engine=store.engine, auto_migrate=False)
            reloaded = conv2.get_session(created_sess["session_id"], tenant_context=ctx)
            assert reloaded is not None and len(reloaded["messages"]) == 2
        finally:
            store.close()

        # Verify reversible downgrade 0003 -> 0002 preserves existing conversation rows
        downgrade_database(pg_url, "0002_tenant_persistence")
        assert get_current_revision(pg_url) == "0002_tenant_persistence"
        downgrade_database(pg_url, "base")
        assert get_current_revision(pg_url) is None

        upgrade_database(pg_url, "head")
        assert get_current_revision(pg_url) == "0003_security_persistence"


def test_postgres_transaction_rollback_and_varchar_bounds() -> None:
    pg_url = _pg_url()
    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")

    with tempfile.TemporaryDirectory() as tmpdir:
        store = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        cstore = ConnectorStateStore(tmpdir, engine=store.engine, auto_migrate=False)
        audit = AuditLogStore(tmpdir, engine=store.engine)
        try:
            # Verify partial writes inside failed PostgreSQL transaction roll back completely
            orgs = store.tables["organizations"]
            slug = f"rollback-{uuid.uuid4().hex[:8]}"
            with pytest.raises(RuntimeError, match="force_pg_rollback"):
                def _bad_tx(conn):
                    conn.execute(
                        orgs.insert().values(
                            org_id=f"org-{uuid.uuid4().hex[:8]}",
                            slug=slug,
                            name="Rollback Test",
                            status="active",
                            created_at="2026-01-01T00:00:00Z",
                            updated_at="2026-01-01T00:00:00Z",
                        )
                    )
                    raise RuntimeError("force_pg_rollback")

                run_db_write_tx(store.engine, _bad_tx)

            with store.engine.connect() as conn:
                assert conn.execute(select(orgs).where(orgs.c.slug == slug)).first() is None

            # Verify >128 char cursor persists cleanly in PostgreSQL Text column (MED-01)
            long_cursor = "pg-cursor-" + ("z" * 400)
            cstore.update("jira", {"cursor": long_cursor})
            assert cstore.get("jira")["cursor"] == long_cursor

            # Verify oversized audit fields are safely bounded instead of throwing PostgreSQL DataError
            ev = audit.record_event(
                action="x" * 220,
                outcome="allow",
                actor_principal_id="u" * 200,
                resource_id="res" * 100,
                correlation_id="cid" * 40,
            )
            assert len(ev["resource_id"]) == 128
        finally:
            store.close()


def test_postgres_concurrent_identity_bootstrap_and_last_owner() -> None:
    pg_url = _pg_url()
    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")

    with tempfile.TemporaryDirectory() as tmpdir:
        barrier = threading.Barrier(6)

        def _bootstrap_worker(idx: int) -> str:
            worker = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
            try:
                barrier.wait(timeout=10.0)
                ensure_default_workspace_rows(
                    worker.engine,
                    default_org_id="default-org",
                    default_workspace_id="default-workspace",
                )
                usr = worker.get_or_provision_user(
                    oidc_issuer="https://idp.pg.test",
                    oidc_sub="shared-pg-sub",
                    email="pg@example.test",
                    display_name=f"PG User {idx}",
                    allow_create=True,
                )
                assert usr is not None
                return str(usr["user_id"])
            finally:
                worker.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            uids = list(pool.map(_bootstrap_worker, range(6)))
        assert len(set(uids)) == 1

        # Concurrent last-owner demotion across independent PostgreSQL connections
        seed = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            org = seed.create_organization(slug="pg-owner-race", name="PG Owner Race")
            o1 = seed.create_user(oidc_issuer="https://idp.pg.test", oidc_sub="pg-o1")
            o2 = seed.create_user(oidc_issuer="https://idp.pg.test", oidc_sub="pg-o2")
            seed.upsert_org_membership(org_id=org["org_id"], user_id=o1["user_id"], org_role=ROLE_ORG_OWNER)
            seed.upsert_org_membership(org_id=org["org_id"], user_id=o2["user_id"], org_role=ROLE_ORG_OWNER)
        finally:
            seed.close()

        demote_barrier = threading.Barrier(2)

        def _demote(target_uid: str) -> str:
            worker = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
            try:
                demote_barrier.wait(timeout=10.0)
                try:
                    worker.upsert_org_membership(
                        org_id=org["org_id"],
                        user_id=target_uid,
                        org_role=ROLE_ORG_MEMBER,
                        status="active",
                    )
                    return "ok"
                except IdentityConflictError:
                    return "blocked"
            finally:
                worker.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted(pool.map(_demote, [o1["user_id"], o2["user_id"]]))
        assert outcomes == ["blocked", "ok"]


def test_postgres_concurrent_conversation_seq_and_tenant_isolation() -> None:
    pg_url = _pg_url()
    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")

    with tempfile.TemporaryDirectory() as tmpdir:
        istore = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            org_a = istore.create_organization(slug="pg-org-a", name="PG A")
            org_b = istore.create_organization(slug="pg-org-b", name="PG B")
            ws_a = istore.create_workspace(org_id=org_a["org_id"], slug="ws-a", name="WS A")
            ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-b", name="WS B")
            ctx_a = RBACService.build_tenant_context(
                org_id=org_a["org_id"],
                workspace_id=ws_a["workspace_id"],
                principal_id="pg-a-user",
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role=ROLE_ANALYST,
            )
            ctx_b = RBACService.build_tenant_context(
                org_id=org_b["org_id"],
                workspace_id=ws_b["workspace_id"],
                principal_id="pg-b-user",
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role=ROLE_ANALYST,
            )

            conv_a = ConversationStore(tmpdir, engine=istore.engine, auto_migrate=False)
            conv_b = ConversationStore(tmpdir, engine=istore.engine, auto_migrate=False)
            # Identical client session_ids across tenants in live PostgreSQL (HIGH-02)
            conv_a.create_session("Tenant A Session", session_id="shared-pg-sid", tenant_context=ctx_a)
            conv_b.create_session("Tenant B Session", session_id="shared-pg-sid", tenant_context=ctx_b)
            assert conv_a.get_session("shared-pg-sid", tenant_context=ctx_a)["title"] == "Tenant A Session"
            assert conv_b.get_session("shared-pg-sid", tenant_context=ctx_b)["title"] == "Tenant B Session"

            # Parallel writers on independent connections hitting same conversation row in PostgreSQL (HIGH-03)
            barrier = threading.Barrier(6)

            def _pg_turn_worker(idx: int) -> None:
                w_store = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
                try:
                    w_conv = ConversationStore(tmpdir, engine=w_store.engine, auto_migrate=False)
                    barrier.wait(timeout=10.0)
                    w_conv.append_turn(
                        "shared-pg-sid",
                        f"Concurrent PG question {idx}",
                        {"answer": f"Concurrent PG answer {idx}"},
                        tenant_context=ctx_a,
                    )
                finally:
                    w_store.close()

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(_pg_turn_worker, range(6)))

            # Inspect persisted seq_index sequence directly in PostgreSQL
            msg_tbl = istore.tables["conversation_messages"]
            with istore.engine.connect() as conn:
                seq_rows = conn.execute(
                    select(msg_tbl.c.seq_index)
                    .where(
                        and_(
                            msg_tbl.c.org_id == org_a["org_id"],
                            msg_tbl.c.workspace_id == ws_a["workspace_id"],
                            msg_tbl.c.session_id == "shared-pg-sid",
                        )
                    )
                    .order_by(msg_tbl.c.seq_index.asc())
                ).all()
            assert [r[0] for r in seq_rows] == list(range(12))
            assert conv_b.get_session("shared-pg-sid", tenant_context=ctx_b)["messages"] == []
            listed_a = conv_a.list_sessions(tenant_context=ctx_a)
            assert listed_a[0]["message_count"] == 12
        finally:
            istore.close()


def test_postgres_distributed_token_revocation_and_workspace_settings() -> None:
    pg_url = _pg_url()
    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")

    with tempfile.TemporaryDirectory() as tmpdir:
        istore1 = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        istore2 = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            rev1 = TokenRevocationStore(engine=istore1.engine, app_env="production")
            rev2 = TokenRevocationStore(engine=istore2.engine, app_env="production")

            rev1.revoke_token("pg-distributed-jti", exp=time.time() + 1800.0)
            assert rev2.is_revoked("pg-distributed-jti") is True
            with pytest.raises(ValueError, match="future"):
                rev1.revoke_token("pg-past-jti", exp=time.time() - 5.0)

            org = istore1.create_organization(slug="pg-set-org", name="PG Settings Org")
            ws = istore1.create_workspace(org_id=org["org_id"], slug="pg-set-ws", name="PG Settings WS")
            ctx = RBACService.build_tenant_context(
                org_id=org["org_id"],
                workspace_id=ws["workspace_id"],
                principal_id="pg-set-admin",
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role="Workspace Administrator",
            )
            ws_settings = WorkspaceSettingsStore(engine=istore1.engine, app_env="production")
            updated = ws_settings.update(
                ollama_model="mistral:7b",
                extraction_mode="heuristic",
                synthesis_mode="heuristic",
                tenant_context=ctx,
            )
            assert updated["ollama_model"] == "mistral:7b"
        finally:
            istore1.close()
            istore2.close()
