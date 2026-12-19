from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar

from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.pool import StaticPool

from app.config import settings

SQLITE_ALLOWED_ENVS: frozenset[str] = frozenset({"development", "dev", "local", "test", "testing"})


def normalize_database_url(database_url: str | None) -> str:
    """Normalize PostgreSQL URL schemes to SQLAlchemy's psycopg v3 dialect."""
    raw = (database_url or "").strip()
    if not raw:
        return ""
    lowered = raw.lower()
    if lowered.startswith("postgres://"):
        return "postgresql+psycopg://" + raw[len("postgres://") :]
    if lowered.startswith("postgresql://"):
        return "postgresql+psycopg://" + raw[len("postgresql://") :]
    return raw


def is_sqlite_url(database_url: str | None) -> bool:
    return (database_url or "").strip().lower().startswith("sqlite:")


def is_postgresql_url(database_url: str | None) -> bool:
    lowered = (database_url or "").strip().lower()
    return lowered.startswith("postgresql://") or lowered.startswith("postgresql+") or lowered.startswith("postgres://")


def resolve_control_plane_database_url(
    *,
    database_url: str | None = None,
    storage_dir: str | Path | None = None,
    app_env: str | None = None,
) -> str:
    """Resolve and validate the control-plane SQLAlchemy database URL.

    - PostgreSQL is required in production and any non-development/test environment.
    - Implicit SQLite fallback (`<storage_dir>/identity.db`) and explicit `sqlite:` URLs
      are permitted only in explicit development and test environments.
    """
    env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
    sqlite_allowed = env in SQLITE_ALLOWED_ENVS

    raw = database_url if database_url is not None else settings.identity_database_url
    normalized = normalize_database_url(raw)

    if not normalized:
        if not sqlite_allowed:
            raise RuntimeError(
                "IDENTITY_DATABASE_URL must be configured with a PostgreSQL URL when APP_ENV is not development/test; "
                "implicit SQLite fallback is prohibited in production."
            )
        base_dir = Path(storage_dir) if storage_dir else Path(settings.storage_dir or ".")
        base_dir.mkdir(parents=True, exist_ok=True)
        db_path = (base_dir / "identity.db").resolve()
        return f"sqlite:///{db_path.as_posix()}"

    if is_sqlite_url(normalized):
        if not sqlite_allowed:
            raise RuntimeError(
                "SQLite IDENTITY_DATABASE_URL is prohibited in production; configure a PostgreSQL URL or set "
                "APP_ENV=development/test for local SQLite usage."
            )
        return normalized

    if is_postgresql_url(normalized):
        return normalized

    raise RuntimeError(
        "Unsupported IDENTITY_DATABASE_URL scheme; expected PostgreSQL (or SQLite in development/test)."
    )


def create_control_plane_engine(database_url: str) -> Engine:
    """Create a SQLAlchemy Engine tuned for SQLite (dev/test) or PostgreSQL (prod)."""
    normalized = normalize_database_url(database_url)
    if is_sqlite_url(normalized):
        kwargs: dict[str, Any] = {
            "connect_args": {"check_same_thread": False, "timeout": 15.0},
        }
        if ":memory:" in normalized:
            kwargs["poolclass"] = StaticPool
        engine = create_engine(normalized, **kwargs)

        @event.listens_for(engine, "connect")
        def _enable_sqlite_fks(dbapi_conn: Any, _record: Any) -> None:
            # Explicit BEGIN IMMEDIATE requires pysqlite implicit transactions to be disabled.
            dbapi_conn.isolation_level = None
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA foreign_keys=ON")
            cur.execute("PRAGMA busy_timeout=10000")
            cur.close()

        @event.listens_for(engine, "begin")
        def _begin_sqlite_immediate(conn: Any) -> None:
            conn.exec_driver_sql("BEGIN IMMEDIATE")

        return engine

    return create_engine(
        normalized,
        pool_pre_ping=True,
        pool_size=10,
        max_overflow=20,
    )


_T = TypeVar("_T")


def run_db_write_tx(engine: Engine, fn: Callable[[Connection], _T], *, max_attempts: int = 8) -> _T:
    """Execute a SQLAlchemy Core write callback in one transaction with lock-contention retries."""
    for attempt in range(max_attempts):
        try:
            with engine.begin() as conn:
                return fn(conn)
        except OperationalError as exc:
            msg = str(exc).lower()
            is_transient = (
                "locked" in msg
                or "busy" in msg
                or "deadlock" in msg
                or "could not serialize" in msg
            )
            if is_transient and attempt < max_attempts - 1:
                import time

                time.sleep(0.01 * (attempt + 1))
                continue
            raise
    raise RuntimeError("Exceeded retry budget executing transactional DB write.")


def ensure_default_workspace_rows(
    engine: Engine,
    *,
    default_org_id: str,
    default_workspace_id: str,
) -> None:
    """Idempotently ensure default organization and workspace rows exist for standalone store init."""
    from app.db.schema import build_control_plane_metadata

    _, tables = build_control_plane_metadata()
    orgs = tables["organizations"]
    workspaces = tables["workspaces"]
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _tx(conn: Connection) -> None:
        if conn.execute(select(orgs.c.org_id).where(orgs.c.org_id == default_org_id)).first() is None:
            conn.execute(
                orgs.insert().values(
                    org_id=default_org_id,
                    slug=default_org_id,
                    name="Default Organization",
                    status="active",
                    created_at=now,
                    updated_at=now,
                )
            )
        if (
            conn.execute(select(workspaces.c.workspace_id).where(workspaces.c.workspace_id == default_workspace_id)).first()
            is None
        ):
            conn.execute(
                workspaces.insert().values(
                    workspace_id=default_workspace_id,
                    org_id=default_org_id,
                    slug=default_workspace_id,
                    name="Default Workspace",
                    classification="standard",
                    status="active",
                    created_at=now,
                    updated_at=now,
                )
            )

    try:
        run_db_write_tx(engine, _tx)
    except IntegrityError:
        with engine.connect() as conn:
            has_ws = conn.execute(
                select(workspaces.c.workspace_id).where(workspaces.c.workspace_id == default_workspace_id)
            ).first()
            if has_ws is None:
                raise

