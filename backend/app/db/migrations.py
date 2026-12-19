from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from sqlalchemy import create_engine

from app.config import settings
from app.db.database import (
    ensure_default_workspace_rows,
    normalize_database_url,
    resolve_control_plane_database_url,
)

BACKEND_ROOT = Path(__file__).resolve().parents[2]
ALEMBIC_INI_PATH = BACKEND_ROOT / "alembic.ini"
ALEMBIC_SCRIPT_LOCATION = BACKEND_ROOT / "alembic"


def get_alembic_config(database_url: str) -> Config:
    """Build an explicit Alembic Config bound to the normalized database URL."""
    normalized = normalize_database_url(database_url)
    if not normalized:
        raise ValueError("A non-empty database_url is required to configure Alembic.")
    cfg = Config(str(ALEMBIC_INI_PATH))
    cfg.set_main_option("script_location", str(ALEMBIC_SCRIPT_LOCATION))
    # ConfigParser treats '%' as interpolation syntax; escape if present in URL credentials.
    cfg.set_main_option("sqlalchemy.url", normalized.replace("%", "%%"))
    return cfg


def upgrade_database(database_url: str, revision: str = "head") -> None:
    """Deterministically migrate the control-plane database to the target Alembic revision."""
    cfg = get_alembic_config(database_url)
    command.upgrade(cfg, revision)


def downgrade_database(database_url: str, revision: str = "base") -> None:
    """Roll back control-plane migrations to the requested revision."""
    cfg = get_alembic_config(database_url)
    command.downgrade(cfg, revision)


def get_current_revision(database_url: str) -> str | None:
    """Inspect the active Alembic revision stored in `alembic_version`."""
    normalized = normalize_database_url(database_url)
    engine = create_engine(normalized)
    try:
        with engine.connect() as conn:
            ctx = MigrationContext.configure(conn)
            return ctx.get_current_revision()
    finally:
        engine.dispose()


def migrate_default_tenant_all_stores(
    *,
    database_url: str | None = None,
    storage_dir: str | Path | None = None,
    default_org_id: str | None = None,
    default_workspace_id: str | None = None,
    graph_store: Any | None = None,
    app_env: str | None = None,
) -> dict[str, Any]:
    """Run idempotent end-to-end Phase 3.3 backfill into the default org and workspace.

    Covers:
    1. Alembic schema upgrade to `head` + default org/workspace provisioning.
    2. Legacy `conversations.json` -> `conversations` / `conversation_messages` backfill.
    3. Legacy `connector_state.json` -> `connector_watermarks` backfill.
    4. Legacy v1 `graph_state.json` -> v2 tenant-partitioned file format.
    5. Live Neo4j unpartitioned node/relationship backfill & schema index/constraint upgrade (when available).
    """
    from app.connectors.base import ConnectorStateStore
    from app.conversations.store import ConversationStore
    from app.db.database import create_control_plane_engine
    from app.graph.memory_store import LocalGraphStore

    eff_storage = Path(storage_dir or settings.storage_dir)
    eff_storage.mkdir(parents=True, exist_ok=True)
    eff_org = (default_org_id or settings.default_org_id or "default-org").strip()
    eff_ws = (default_workspace_id or settings.default_workspace_id or "default-workspace").strip()
    eff_url = resolve_control_plane_database_url(
        database_url=database_url,
        storage_dir=eff_storage,
        app_env=app_env,
    )

    prev_rev = get_current_revision(eff_url)
    upgrade_database(eff_url, "head")
    curr_rev = get_current_revision(eff_url)

    engine = create_control_plane_engine(eff_url)
    try:
        ensure_default_workspace_rows(
            engine,
            default_org_id=eff_org,
            default_workspace_id=eff_ws,
        )
        conv_store = ConversationStore(
            eff_storage,
            engine=engine,
            default_org_id=eff_org,
            default_workspace_id=eff_ws,
            app_env=app_env,
            auto_migrate=False,
        )
        conversations_imported = conv_store.migrate_legacy_json()

        conn_store = ConnectorStateStore(
            eff_storage,
            engine=engine,
            default_org_id=eff_org,
            default_workspace_id=eff_ws,
            app_env=app_env,
            auto_migrate=False,
        )
        connector_watermarks_imported = conn_store.migrate_legacy_json()
    finally:
        engine.dispose()

    local_graph_result: dict[str, Any]
    if graph_store is not None and hasattr(graph_store, "local_store"):
        local_graph_result = graph_store.local_store.migrate_legacy_state()
    else:
        local_store = LocalGraphStore(
            eff_storage / "graph_state.json",
            default_org_id=eff_org,
            default_workspace_id=eff_ws,
        )
        local_graph_result = local_store.migrate_legacy_state()

    neo4j_result: dict[str, Any] = {"available": False}
    if graph_store is not None and getattr(graph_store, "available", False):
        graph_store.ensure_schema()
        counts = graph_store.migrate_default_workspace_graph()
        neo4j_result = {"available": True, **counts}

    return {
        "database_previous_revision": prev_rev,
        "database_current_revision": curr_rev,
        "default_org_id": eff_org,
        "default_workspace_id": eff_ws,
        "conversations_imported": conversations_imported,
        "connector_watermarks_imported": connector_watermarks_imported,
        "local_graph_migrated": local_graph_result,
        "neo4j_migrated": neo4j_result,
    }


def _main() -> None:
    parser = argparse.ArgumentParser(description="ChronoGraph Phase 3.3 control-plane & default-tenant backfill")
    parser.add_argument("--database-url", default=None, help="Control-plane SQLAlchemy URL override")
    parser.add_argument("--storage-dir", default=None, help="ChronoGraph local state storage directory")
    args = parser.parse_args()
    summary = migrate_default_tenant_all_stores(
        database_url=args.database_url,
        storage_dir=args.storage_dir,
    )
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    _main()
