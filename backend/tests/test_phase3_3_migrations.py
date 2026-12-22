from __future__ import annotations

import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, inspect

from app.auth.store import IdentityStore
from app.db import (
    downgrade_database,
    get_current_revision,
    normalize_database_url,
    resolve_control_plane_database_url,
    upgrade_database,
)


def test_normalize_database_url_maps_postgresql_schemes() -> None:
    assert (
        normalize_database_url("postgres://user:pass@db.internal:5432/chrono")
        == "postgresql+psycopg://user:pass@db.internal:5432/chrono"
    )
    assert (
        normalize_database_url("postgresql://user:pass@db.internal:5432/chrono")
        == "postgresql+psycopg://user:pass@db.internal:5432/chrono"
    )
    assert (
        normalize_database_url("postgresql+psycopg://user:pass@db.internal:5432/chrono")
        == "postgresql+psycopg://user:pass@db.internal:5432/chrono"
    )


def test_production_prohibits_implicit_and_explicit_sqlite() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        with pytest.raises(RuntimeError, match="implicit SQLite fallback is prohibited"):
            resolve_control_plane_database_url(database_url="", storage_dir=tmpdir, app_env="production")

        with pytest.raises(RuntimeError, match="SQLite IDENTITY_DATABASE_URL is prohibited"):
            resolve_control_plane_database_url(
                database_url=f"sqlite:///{Path(tmpdir, 'prod.db').as_posix()}",
                storage_dir=tmpdir,
                app_env="production",
            )

        with pytest.raises(RuntimeError, match="implicit SQLite fallback is prohibited"):
            resolve_control_plane_database_url(database_url="", storage_dir=tmpdir, app_env="staging")

        with pytest.raises(RuntimeError, match="implicit SQLite fallback is prohibited"):
            IdentityStore(storage_dir=tmpdir, database_url="", app_env="production")

        with pytest.raises(RuntimeError, match="SQLite IDENTITY_DATABASE_URL is prohibited"):
            IdentityStore(
                storage_dir=tmpdir,
                database_url=f"sqlite:///{Path(tmpdir, 'explicit.db').as_posix()}",
                app_env="production",
            )

        # Explicit dev and test environments preserve SQLite support
        dev_url = resolve_control_plane_database_url(database_url="", storage_dir=tmpdir, app_env="development")
        assert dev_url.startswith("sqlite:///")
        test_store = IdentityStore(
            storage_dir=tmpdir,
            database_url=f"sqlite:///{Path(tmpdir, 'test_explicit.db').as_posix()}",
            app_env="test",
        )
        try:
            assert test_store.get_organization("default-org") is not None
        finally:
            test_store.close()


def test_alembic_upgrade_downgrade_upgrade_cycle_is_deterministic() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = (Path(tmpdir) / "alembic_cycle.db").resolve()
        db_url = f"sqlite:///{db_path.as_posix()}"

        upgrade_database(db_url, "0001_identity_rbac")
        assert get_current_revision(db_url) == "0001_identity_rbac"

        upgrade_database(db_url, "0002_tenant_persistence")
        assert get_current_revision(db_url) == "0002_tenant_persistence"

        upgrade_database(db_url, "0003_security_persistence")
        assert get_current_revision(db_url) == "0003_security_persistence"

        upgrade_database(db_url, "head")
        assert get_current_revision(db_url) == "0005_phase35_gateway_eval"

        engine = create_engine(db_url)
        try:
            inspector = inspect(engine)
            tables = set(inspector.get_table_names())
            assert {
                "organizations",
                "users",
                "workspaces",
                "organization_memberships",
                "workspace_memberships",
                "conversations",
                "conversation_messages",
                "connector_watermarks",
                "workspace_settings",
                "audit_events",
                "revoked_tokens",
                "background_jobs",
                "background_job_attempts",
                "source_embeddings",
                "ai_usage_events",
                "workspace_ai_quotas",
                "investigations",
                "investigation_notes",
                "evaluation_runs",
                "alembic_version",
            }.issubset(tables)
            ws_indexes = {idx["name"] for idx in inspector.get_indexes("workspaces")}
            assert "ix_workspaces_org_status" in ws_indexes
            org_mem_indexes = {idx["name"] for idx in inspector.get_indexes("organization_memberships")}
            assert "ix_org_mem_user_status" in org_mem_indexes
            ws_mem_indexes = {idx["name"] for idx in inspector.get_indexes("workspace_memberships")}
            assert "ix_ws_mem_user_status" in ws_mem_indexes
            conv_indexes = {idx["name"] for idx in inspector.get_indexes("conversations")}
            assert "ix_conversations_org_ws_updated" in conv_indexes
            audit_indexes = {idx["name"] for idx in inspector.get_indexes("audit_events")}
            assert "ix_audit_events_tenant_created" in audit_indexes
        finally:
            engine.dispose()

        downgrade_database(db_url, "base")
        assert get_current_revision(db_url) is None

        engine_after_down = create_engine(db_url)
        try:
            remaining = set(inspect(engine_after_down).get_table_names())
            assert not (
                remaining
                & {
                    "organizations",
                    "users",
                    "workspaces",
                    "organization_memberships",
                    "workspace_memberships",
                    "conversations",
                    "conversation_messages",
                    "connector_watermarks",
                    "workspace_settings",
                    "audit_events",
                    "revoked_tokens",
                    "background_jobs",
                    "background_job_attempts",
                    "source_embeddings",
                    "ai_usage_events",
                    "workspace_ai_quotas",
                    "investigations",
                    "investigation_notes",
                    "evaluation_runs",
                }
            )
        finally:
            engine_after_down.dispose()

        upgrade_database(db_url, "head")
        assert get_current_revision(db_url) == "0005_phase35_gateway_eval"

        store = IdentityStore(database_url=db_url, app_env="test")
        try:
            org = store.create_organization(slug="migrated-org", name="Migrated Org")
            ws = store.create_workspace(org_id=org["org_id"], slug="main", name="Main")
            assert ws["org_id"] == org["org_id"]
        finally:
            store.close()


def test_production_unmigrated_postgres_schema_fails_closed(monkeypatch) -> None:
    fake_engine = SimpleNamespace(dispose=lambda: None)
    monkeypatch.setattr("app.auth.store.create_control_plane_engine", lambda _url: fake_engine)
    monkeypatch.setattr(
        "app.auth.store.inspect",
        lambda _eng: SimpleNamespace(has_table=lambda _tbl: False),
    )

    with pytest.raises(RuntimeError, match="alembic upgrade head"):
        IdentityStore(
            database_url="postgresql+psycopg://chronograph:testpass@localhost:5432/chronograph",
            app_env="production",
        )


def test_live_postgres_migrations_and_store_when_configured() -> None:
    pg_url = (os.environ.get("CHRONOGRAPH_TEST_POSTGRES_URL") or "").strip()
    if not pg_url:
        pytest.skip("CHRONOGRAPH_TEST_POSTGRES_URL is not set for live PostgreSQL integration run.")

    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")
    assert get_current_revision(pg_url) == "0005_phase35_gateway_eval"

    store = IdentityStore(database_url=pg_url, app_env="production")
    try:
        org = store.create_organization(slug="pg-live-org", name="PG Live Org")
        assert org["slug"] == "pg-live-org"
    finally:
        store.close()
    downgrade_database(pg_url, "base")
    upgrade_database(pg_url, "head")


def test_all_alembic_revisions_fit_postgres_version_column() -> None:
    """PostgreSQL defaults alembic_version.version_num to VARCHAR(32)."""
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    backend_root = Path(__file__).resolve().parents[1]
    cfg = Config(str(backend_root / "alembic.ini"))
    cfg.set_main_option("script_location", str(backend_root / "alembic"))
    script_dir = ScriptDirectory.from_config(cfg)

    revisions = list(script_dir.walk_revisions())
    assert revisions, "Expected Alembic migrations to exist"
    for rev in revisions:
        assert len(rev.revision) <= 32, (
            f"Alembic revision {rev.revision!r} exceeds PostgreSQL VARCHAR(32) limit "
            f"(length={len(rev.revision)})"
        )
    assert script_dir.get_heads() == ["0005_phase35_gateway_eval"]
    head_script = script_dir.get_revision("0005_phase35_gateway_eval")
    assert head_script is not None
    assert head_script.down_revision == "0004_phase34_hybrid_workers"
