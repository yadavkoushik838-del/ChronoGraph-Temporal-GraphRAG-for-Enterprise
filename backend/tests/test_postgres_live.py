from __future__ import annotations

import concurrent.futures
import os
import tempfile
import threading
import time
import uuid

import pytest
from sqlalchemy import MetaData, and_, create_engine, inspect, select, text

from app.auth import (
    ROLE_ANALYST,
    ROLE_ORG_MEMBER,
    ROLE_ORG_OWNER,
    ROLE_WS_ADMIN,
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
from app.ingestion.normalizer import next_transaction_timestamp, try_parse_utc_datetime
from app.retrieval.embeddings import VectorIndexStore
from app.workers.store import BackgroundJobStore


def _pg_url() -> str:
    url = (os.environ.get("CHRONOGRAPH_TEST_POSTGRES_URL") or "").strip()
    if not url:
        pytest.skip("CHRONOGRAPH_TEST_POSTGRES_URL is not set; live PostgreSQL 16 verification skipped.")
    return url


def _reset_db(pg_url: str) -> None:
    """Drop all tables cleanly so prior 0003-only fixtures do not block 0003->0002 downgrades."""
    eng = create_engine(pg_url)
    try:
        md = MetaData()
        md.reflect(bind=eng)
        if md.tables:
            md.drop_all(bind=eng)
    finally:
        eng.dispose()


def test_postgres_alembic_0001_to_0003_populated_upgrade_downgrade() -> None:
    pg_url = _pg_url()
    _reset_db(pg_url)
    assert get_current_revision(pg_url) is None

    upgrade_database(pg_url, "0001_identity_rbac")
    assert get_current_revision(pg_url) == "0001_identity_rbac"

    upgrade_database(pg_url, "0002_tenant_persistence")
    assert get_current_revision(pg_url) == "0002_tenant_persistence"

    with tempfile.TemporaryDirectory() as tmpdir:
        # Populate schema directly at 0002 via SQL (never metadata.create_all at 0003) before upgrading to 0003
        org_id = "org-pg-mig"
        ws_id = "ws-pg-mig"
        sess_id = "sess-pg-mig"
        now_iso = "2026-12-21T00:00:00Z"
        seed_engine = create_engine(pg_url)
        try:
            with seed_engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO organizations (org_id, slug, name, status, created_at, updated_at) "
                        "VALUES (:org_id, :slug, :name, :status, :created_at, :updated_at)"
                    ),
                    {
                        "org_id": org_id,
                        "slug": "pg-mig-org",
                        "name": "PG Mig Org",
                        "status": "active",
                        "created_at": now_iso,
                        "updated_at": now_iso,
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO workspaces "
                        "(workspace_id, org_id, slug, name, classification, status, created_at, updated_at) "
                        "VALUES (:ws_id, :org_id, :slug, :name, :cls, :status, :created_at, :updated_at)"
                    ),
                    {
                        "ws_id": ws_id,
                        "org_id": org_id,
                        "slug": "pg-mig-ws",
                        "name": "PG Mig WS",
                        "cls": "standard",
                        "status": "active",
                        "created_at": now_iso,
                        "updated_at": now_iso,
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO conversations "
                        "(session_id, org_id, workspace_id, created_by_user_id, visibility, title, created_at, updated_at) "
                        "VALUES (:sid, :org_id, :ws_id, :uid, :vis, :title, :created_at, :updated_at)"
                    ),
                    {
                        "sid": sess_id,
                        "org_id": org_id,
                        "ws_id": ws_id,
                        "uid": "pg-mig-user",
                        "vis": "workspace",
                        "title": "Before 0003 question",
                        "created_at": now_iso,
                        "updated_at": now_iso,
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO conversation_messages "
                        "(message_id, session_id, org_id, workspace_id, seq_index, role, content, timestamp, metadata_json) "
                        "VALUES (:mid, :sid, :org_id, :ws_id, :seq, :role, :content, :ts, :meta)"
                    ),
                    [
                        {
                            "mid": "msg-pg-0",
                            "sid": sess_id,
                            "org_id": org_id,
                            "ws_id": ws_id,
                            "seq": 0,
                            "role": "user",
                            "content": "Before 0003 question",
                            "ts": now_iso,
                            "meta": "{}",
                        },
                        {
                            "mid": "msg-pg-1",
                            "sid": sess_id,
                            "org_id": org_id,
                            "ws_id": ws_id,
                            "seq": 1,
                            "role": "assistant",
                            "content": "Before 0003 answer",
                            "ts": now_iso,
                            "meta": "{}",
                        },
                    ],
                )
        finally:
            seed_engine.dispose()

        ctx = RBACService.build_tenant_context(
            org_id=org_id,
            workspace_id=ws_id,
            principal_id="pg-mig-user",
            principal_type="user",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_ANALYST,
        )

        upgrade_database(pg_url, "0003_security_persistence")
        assert get_current_revision(pg_url) == "0003_security_persistence"

        upgrade_database(pg_url, "head")
        assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"

        # Inspect new PostgreSQL constraints, indexes, and Phase 3.4/3.5 tables
        store = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            insp = inspect(store.engine)
            assert insp.has_table("revoked_tokens")
            assert insp.has_table("background_jobs")
            assert insp.has_table("background_job_attempts")
            assert insp.has_table("source_embeddings")
            assert insp.has_table("ai_usage_events")
            assert insp.has_table("workspace_ai_quotas")
            assert insp.has_table("investigations")
            assert insp.has_table("investigation_notes")
            assert insp.has_table("evaluation_runs")
            pk_cols = insp.get_pk_constraint("conversations")["constrained_columns"]
            assert pk_cols == ["org_id", "workspace_id", "session_id"]
            uq_names = {u["name"] for u in insp.get_unique_constraints("conversation_messages")}
            assert "uq_conv_messages_tenant_seq" in uq_names

            conv2 = ConversationStore(tmpdir, engine=store.engine, auto_migrate=False)
            reloaded = conv2.get_session(sess_id, tenant_context=ctx)
            assert reloaded is not None and len(reloaded["messages"]) == 2
        finally:
            store.close()

        # Verify reversible downgrade 0004 -> 0003 -> 0002 preserves existing conversation rows
        downgrade_database(pg_url, "0003_security_persistence")
        assert get_current_revision(pg_url) == "0003_security_persistence"
        downgrade_database(pg_url, "0002_tenant_persistence")
        assert get_current_revision(pg_url) == "0002_tenant_persistence"
        verify_engine = create_engine(pg_url)
        try:
            with verify_engine.connect() as conn:
                c_cnt = conn.execute(
                    text("SELECT count(*) FROM conversations WHERE session_id = :sid"),
                    {"sid": sess_id},
                ).scalar_one()
                m_cnt = conn.execute(
                    text("SELECT count(*) FROM conversation_messages WHERE session_id = :sid"),
                    {"sid": sess_id},
                ).scalar_one()
                assert int(c_cnt) == 1
                assert int(m_cnt) == 2
        finally:
            verify_engine.dispose()
        downgrade_database(pg_url, "base")
        assert get_current_revision(pg_url) is None

        upgrade_database(pg_url, "head")
        assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"


def test_postgres_transaction_rollback_and_varchar_bounds() -> None:
    pg_url = _pg_url()
    _reset_db(pg_url)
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
    _reset_db(pg_url)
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
    _reset_db(pg_url)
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
    _reset_db(pg_url)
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


def test_postgres_phase34_worker_skip_locked_dlq_and_embeddings() -> None:
    pg_url = _pg_url()
    _reset_db(pg_url)
    upgrade_database(pg_url, "head")

    with tempfile.TemporaryDirectory() as tmpdir:
        istore = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            org = istore.create_organization(slug="pg-w-org", name="PG Worker Org")
            ws = istore.create_workspace(org_id=org["org_id"], slug="pg-w-ws", name="PG Worker WS")
            ctx_custom = RBACService.build_tenant_context(
                org_id=org["org_id"],
                workspace_id=ws["workspace_id"],
                principal_id="pg-worker-user",
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role=ROLE_WS_ADMIN,
            )

            job_store = BackgroundJobStore(engine=istore.engine, app_env="production")
            vec_store = VectorIndexStore(engine=istore.engine, app_env="production")

            # 1. PostgreSQL UNIQUE idempotency check
            j1, d1 = job_store.enqueue_job(
                job_type="reindex_embeddings",
                payload={"idx": 0},
                idempotency_key="pg-idem-key",
                max_attempts=2,
            )
            j1_dup, d2 = job_store.enqueue_job(
                job_type="reindex_embeddings",
                payload={"idx": 0},
                idempotency_key="pg-idem-key",
                max_attempts=2,
            )
            assert d1 is False and d2 is True
            assert j1_dup["job_id"] == j1["job_id"]

            expected_ids = {j1["job_id"]}
            for idx in range(1, 6):
                j, _ = job_store.enqueue_job(
                    job_type="reindex_embeddings",
                    payload={"idx": idx},
                    max_attempts=2,
                )
                expected_ids.add(j["job_id"])

            # 2. Concurrent SKIP LOCKED claims across 4 workers must claim every job exactly once
            claimed_ids: list[str] = []
            claim_lock = threading.Lock()
            barrier = threading.Barrier(4)

            def _claim_loop(wid: str) -> None:
                barrier.wait(timeout=10.0)
                while True:
                    c = job_store.claim_next_job(worker_id=wid, lease_seconds=60)
                    if c is None:
                        return
                    with claim_lock:
                        claimed_ids.append(c["job_id"])
                    if c["job_id"] == j1["job_id"]:
                        job_store.fail_job(
                            c["job_id"],
                            worker_id=wid,
                            attempt_number=c["attempt_number"],
                            stage="test",
                            error="first failure",
                            backoff_base_seconds=60.0,
                            permanent=False,
                        )
                    else:
                        job_store.complete_job(
                            c["job_id"],
                            worker_id=wid,
                            attempt_number=c["attempt_number"],
                            result={"ok": True},
                        )

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(_claim_loop, [f"pg-w-{i}" for i in range(4)]))

            assert len(claimed_ids) == 6
            assert set(claimed_ids) == expected_ids

            # Backoff window holds j1 until next_run_at elapses; once expired, attempt 2 -> dead_letter -> retry -> complete
            assert job_store.claim_next_job(worker_id="pg-w-early", lease_seconds=60) is None
            job_tbl = job_store.tables["background_jobs"]
            run_db_write_tx(
                istore.engine,
                lambda conn: conn.execute(
                    job_tbl.update().where(job_tbl.c.job_id == j1["job_id"]).values(next_run_at=time.time() - 1.0)
                ),
            )
            c2 = job_store.claim_next_job(worker_id="pg-w-retry", lease_seconds=60)
            assert c2 is not None and c2["job_id"] == j1["job_id"] and c2["attempt_number"] == 2
            dlq = job_store.fail_job(
                j1["job_id"],
                worker_id="pg-w-retry",
                attempt_number=2,
                stage="test",
                error="second failure",
                backoff_base_seconds=0.0,
                permanent=False,
            )
            assert dlq["status"] == "dead_letter"
            requeued = job_store.retry_job(j1["job_id"])
            assert requeued["status"] == "queued" and requeued["attempts"] == 0
            c3 = job_store.claim_next_job(worker_id="pg-w-replay", lease_seconds=60)
            assert c3 is not None and c3["job_id"] == j1["job_id"]
            done = job_store.complete_job(
                j1["job_id"],
                worker_id="pg-w-replay",
                attempt_number=c3["attempt_number"],
                result={"replayed": True},
            )
            assert done["status"] == "completed"

            # 3. Live PostgreSQL bitemporal source_embeddings partitioning & tx_as_of filtering
            t_mid = next_transaction_timestamp()
            vec_store.upsert_record_embeddings(
                [
                    {
                        "id": "pg-emb-1",
                        "title": "AWS Cost Spike",
                        "text": "AWS NAT Gateway egress charges rose sharply.",
                        "valid_from": "2023-03-01T10:00:00Z",
                        "transaction_time": "2023-03-01T10:00:00Z",
                    },
                    {
                        "id": "pg-emb-2",
                        "title": "GCP Migration",
                        "text": "Engineering approved Cloud SQL and GCP migration.",
                        "valid_from": "2023-08-28T10:00:00Z",
                        "transaction_time": t_mid,
                    },
                ],
                tenant_context=ctx_custom,
            )
            # Isolated from default workspace
            assert vec_store.search_similar("AWS NAT Gateway egress") == []
            hits_custom = vec_store.search_similar("AWS NAT Gateway egress", tenant_context=ctx_custom)
            assert any(h["source_id"] == "pg-emb-1" for h in hits_custom)

            vec_store.mark_bitemporal_state("pg-emb-1", tx_to=t_mid, is_current=False, tenant_context=ctx_custom)
            curr_hits = vec_store.search_similar("AWS NAT Gateway egress", tenant_context=ctx_custom, include_history=False)
            assert all(h["source_id"] != "pg-emb-1" for h in curr_hits)
            hist_hits = vec_store.search_similar(
                "AWS NAT Gateway egress",
                tenant_context=ctx_custom,
                tx_as_of_dt=try_parse_utc_datetime("2023-04-01T00:00:00Z"),
                include_history=False,
            )
            assert any(h["source_id"] == "pg-emb-1" for h in hist_hits)
        finally:
            istore.close()

    # 4. Verify Alembic 0004 populated downgrade -> 0003 preserves organizations/workspaces -> re-upgrade head
    downgrade_database(pg_url, "0003_security_persistence")
    assert get_current_revision(pg_url) == "0003_security_persistence"
    pg_eng = create_engine(pg_url)
    try:
        tbls = set(inspect(pg_eng).get_table_names())
        assert "background_jobs" not in tbls
        assert "source_embeddings" not in tbls
        with pg_eng.connect() as conn:
            cnt = conn.execute(text("SELECT count(*) FROM organizations WHERE slug = 'pg-w-org'")).scalar()
            assert cnt == 1
    finally:
        pg_eng.dispose()

    upgrade_database(pg_url, "head")
    assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"


def test_postgres_phase35_ai_eval_investigations_and_0005_downgrade() -> None:
    from app.ai_gateway import AIUsageMeterStore, QuotaExceededError
    from app.evaluation import EvaluationStore
    from app.investigations import InvestigationConflictError, InvestigationWorkspaceStore

    pg_url = _pg_url()
    _reset_db(pg_url)
    upgrade_database(pg_url, "0004_phase34_hybrid_workers")
    assert get_current_revision(pg_url) == "0004_phase34_hybrid_workers"

    with tempfile.TemporaryDirectory() as tmpdir:
        istore = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            org = istore.create_organization(slug="pg-p35-org", name="PG P35 Org")
            ws_a = istore.create_workspace(org_id=org["org_id"], slug="pg-p35-a", name="PG P35 A")
            ws_b = istore.create_workspace(org_id=org["org_id"], slug="pg-p35-b", name="PG P35 B")
            istore.close()
        finally:
            istore.close()

        upgrade_database(pg_url, "0005_phase35_gateway_eval")
        assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"

        istore2 = IdentityStore(tmpdir, database_url=pg_url, app_env="production")
        try:
            ctx_a = RBACService.build_tenant_context(
                org_id=org["org_id"],
                workspace_id=ws_a["workspace_id"],
                principal_id="pg-analyst-a",
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role=ROLE_ANALYST,
            )
            ctx_b = RBACService.build_tenant_context(
                org_id=org["org_id"],
                workspace_id=ws_b["workspace_id"],
                principal_id="pg-analyst-b",
                principal_type="user",
                org_role=ROLE_ORG_MEMBER,
                ws_role=ROLE_ANALYST,
            )
            usage = AIUsageMeterStore(engine=istore2.engine, app_env="production")
            eval_store = EvaluationStore(engine=istore2.engine, app_env="production")
            inv_store = InvestigationWorkspaceStore(engine=istore2.engine, app_env="production")

            # Quota & usage partitioning
            usage.update_quota(daily_token_limit=500, enforce_hard_limit=True, tenant_context=ctx_a)
            usage.record_usage(
                operation="query",
                provider="ollama",
                model="llama3.2:3b",
                status="success",
                prompt_tokens=200,
                completion_tokens=150,
                latency_ms=42.0,
                tenant_context=ctx_a,
            )
            with pytest.raises(QuotaExceededError):
                usage.check_quota(operation="query", provider="ollama", estimated_tokens=250, tenant_context=ctx_a)
            assert usage.get_usage_summary(tenant_context=ctx_b)["today"]["requests"] == 0

            # Investigations CRUD + optimistic lock + cross-tenant isolation
            inv = inv_store.create_investigation(
                title="PG Migration Review",
                question="Why migrate AWS to GCP?",
                answer_snapshot="Lower egress costs [slack-001]",
                tenant_context=ctx_a,
            )
            assert inv["version"] == 1
            assert inv_store.get_investigation(inv["investigation_id"], tenant_context=ctx_b) is None
            note = inv_store.add_note(
                inv["investigation_id"],
                note_type="finding",
                body="Confirmed NAT Gateway egress spike.",
                cited_source_ids=["slack-001"],
                tenant_context=ctx_a,
            )
            assert note is not None and note["cited_source_ids"] == ["slack-001"]
            upd = inv_store.update_investigation(
                inv["investigation_id"],
                status="in_review",
                expected_version=1,
                tenant_context=ctx_a,
            )
            assert upd is not None and upd["version"] == 2
            with pytest.raises(InvestigationConflictError):
                inv_store.update_investigation(
                    inv["investigation_id"],
                    status="resolved",
                    expected_version=1,
                    tenant_context=ctx_a,
                )

            # Evaluation persistence partitioning
            saved_eval = eval_store.save_run(
                {
                    "eval_run_id": "eval-pg-test-1",
                    "dataset_name": "chronograph_core_forensics_v1",
                    "dataset_version": "1.0.0",
                    "retrieval_mode": "hybrid",
                    "synthesis_mode": "heuristic",
                    "case_count": 12,
                    "passed_count": 12,
                    "metrics": {"pass_rate": 1.0},
                    "results": [{"case_id": "c1", "passed": True}],
                },
                tenant_context=ctx_a,
            )
            assert saved_eval["eval_run_id"] == "eval-pg-test-1"
            assert eval_store.get_run("eval-pg-test-1", tenant_context=ctx_b) is None
        finally:
            istore2.close()

    downgrade_database(pg_url, "0004_phase34_hybrid_workers")
    assert get_current_revision(pg_url) == "0004_phase34_hybrid_workers"
    eng_after = create_engine(pg_url)
    try:
        tbls_after = set(inspect(eng_after).get_table_names())
        assert "investigations" not in tbls_after
        assert "ai_usage_events" not in tbls_after
        with eng_after.connect() as conn:
            cnt = conn.execute(text("SELECT count(*) FROM organizations WHERE slug = 'pg-p35-org'")).scalar()
            assert cnt == 1
    finally:
        eng_after.dispose()

    upgrade_database(pg_url, "head")
    assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"


def test_postgres_live_readiness_probe_and_pool_config() -> None:
    from fastapi.testclient import TestClient
    from sqlalchemy import text
    from app.api.deps import get_services
    from app.config import settings
    from app.db.database import create_control_plane_engine
    from app.main import create_app
    from app.services.container import build_services

    pg_url = _pg_url()
    _reset_db(pg_url)
    upgrade_database(pg_url, "head")

    tuned_engine = create_control_plane_engine(
        pg_url,
        pool_size=3,
        max_overflow=4,
        pool_timeout=8.0,
        pool_recycle=600,
        connect_timeout=4,
        statement_timeout_ms=10000,
    )
    try:
        assert tuned_engine.pool.size() == 3
        with tuned_engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        tuned_engine.dispose()

    with tempfile.TemporaryDirectory() as tmpdir:
        orig_db = settings.identity_database_url
        orig_ext = settings.extraction_mode
        orig_syn = settings.synthesis_mode
        try:
            settings.identity_database_url = pg_url
            settings.extraction_mode = "heuristic"
            settings.synthesis_mode = "heuristic"
            services = build_services(storage_dir=tmpdir)
            app = create_app()
            app.state.services = services
            app.dependency_overrides[get_services] = lambda: services
            try:
                with TestClient(app) as client:
                    ready_res = client.get("/api/ready?allow_demo=true")
                    assert ready_res.status_code == 200
                    body = ready_res.json()
                    assert body["database_available"] is True
                    assert body["database"]["backend"] == "postgresql"
                    assert body["database"]["timed_out"] is False
            finally:
                services.close(timeout_seconds=2.0)
        finally:
            settings.identity_database_url = orig_db
            settings.extraction_mode = orig_ext
            settings.synthesis_mode = orig_syn
