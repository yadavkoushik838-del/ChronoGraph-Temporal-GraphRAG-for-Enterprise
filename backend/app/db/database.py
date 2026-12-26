from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, TypeVar

from sqlalchemy import create_engine, event
from sqlalchemy.dialects import postgresql as pg_dialect
from sqlalchemy.dialects import sqlite as sqlite_dialect
from sqlalchemy.engine import URL, Connection, Engine
from sqlalchemy.exc import OperationalError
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


def build_postgres_url_from_env() -> str:
    """Construct a properly escaped postgresql+psycopg URL from discrete POSTGRES_* variables."""
    pg_host = (os.getenv("CHRONOGRAPH_POSTGRES_HOST") or os.getenv("POSTGRES_HOST") or "").strip()
    if not pg_host:
        return ""
    pg_user = (os.getenv("POSTGRES_USER") or "chronograph").strip() or "chronograph"
    pg_password = os.getenv("POSTGRES_PASSWORD") or ""
    pg_db = (os.getenv("POSTGRES_DB") or "chronograph").strip() or "chronograph"
    raw_port = (os.getenv("POSTGRES_PORT") or "5432").strip()
    try:
        pg_port = int(raw_port)
    except ValueError:
        pg_port = 5432
    url = URL.create(
        drivername="postgresql+psycopg",
        username=pg_user,
        password=pg_password or None,
        host=pg_host,
        port=pg_port,
        database=pg_db,
    )
    return url.render_as_string(hide_password=False)


def resolve_control_plane_database_url(
    *,
    database_url: str | None = None,
    storage_dir: str | Path | None = None,
    app_env: str | None = None,
) -> str:
    """Resolve and validate the control-plane SQLAlchemy database URL.

    - PostgreSQL is required in production and any non-development/test environment.
    - Supports safe component assembly via POSTGRES_HOST / POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB
      so passwords containing reserved URI characters never corrupt DSN parsing.
    - Implicit SQLite fallback (`<storage_dir>/identity.db`) and explicit `sqlite:` URLs
      are permitted only in explicit development and test environments.
    """
    env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
    sqlite_allowed = env in SQLITE_ALLOWED_ENVS

    raw = database_url if database_url is not None else settings.identity_database_url
    normalized = normalize_database_url(raw)
    if not normalized and database_url is None:
        normalized = build_postgres_url_from_env()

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


def create_control_plane_engine(
    database_url: str,
    *,
    pool_size: int | None = None,
    max_overflow: int | None = None,
    pool_timeout: float | None = None,
    pool_recycle: int | None = None,
    connect_timeout: int | None = None,
    statement_timeout_ms: int | None = None,
) -> Engine:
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

    eff_pool_size = max(1, int(pool_size if pool_size is not None else settings.db_pool_size))
    eff_max_overflow = max(0, int(max_overflow if max_overflow is not None else settings.db_max_overflow))
    eff_pool_timeout = max(1.0, float(pool_timeout if pool_timeout is not None else settings.db_pool_timeout_seconds))
    eff_pool_recycle = max(60, int(pool_recycle if pool_recycle is not None else settings.db_pool_recycle_seconds))
    eff_connect_timeout = max(
        1, int(connect_timeout if connect_timeout is not None else settings.db_connect_timeout_seconds)
    )
    eff_stmt_timeout = max(
        0, int(statement_timeout_ms if statement_timeout_ms is not None else settings.db_statement_timeout_ms)
    )

    connect_args: dict[str, Any] = {"connect_timeout": eff_connect_timeout}
    if eff_stmt_timeout > 0:
        connect_args["options"] = f"-c statement_timeout={eff_stmt_timeout}"

    return create_engine(
        normalized,
        pool_pre_ping=True,
        pool_size=eff_pool_size,
        max_overflow=eff_max_overflow,
        pool_timeout=eff_pool_timeout,
        pool_recycle=eff_pool_recycle,
        connect_args=connect_args,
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


@contextmanager
def sqlite_lock_scope(lock: threading.RLock | threading.Lock, engine: Engine) -> Iterator[None]:
    """Serialize SQLite transactions in-process without bottlenecking pooled PostgreSQL connections."""
    if getattr(engine.dialect, "name", "") == "sqlite":
        with lock:
            yield
    else:
        yield


def _dialect_insert(conn: Connection, table: Any) -> Any:
    if getattr(conn.dialect, "name", "") == "postgresql":
        return pg_dialect.insert(table)
    return sqlite_dialect.insert(table)


def ensure_default_workspace_rows(
    engine: Engine,
    *,
    default_org_id: str,
    default_workspace_id: str,
) -> None:
    """Idempotently and atomically ensure default organization and workspace rows exist."""
    from app.db.schema import build_control_plane_metadata

    _, tables = build_control_plane_metadata()
    orgs = tables["organizations"]
    workspaces = tables["workspaces"]
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _tx(conn: Connection) -> None:
        conn.execute(
            _dialect_insert(conn, orgs)
            .values(
                org_id=default_org_id,
                slug=default_org_id,
                name="Default Organization",
                status="active",
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing()
        )
        conn.execute(
            _dialect_insert(conn, workspaces)
            .values(
                workspace_id=default_workspace_id,
                org_id=default_org_id,
                slug=default_workspace_id,
                name="Default Workspace",
                classification="standard",
                status="active",
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing()
        )

    run_db_write_tx(engine, _tx)

