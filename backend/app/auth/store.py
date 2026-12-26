from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar

from sqlalchemy import (
    MetaData,
    Table,
    and_,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError, OperationalError

from app.auth.rbac import ORG_ROLES, PLATFORM_ROLES, ROLE_ORG_OWNER, WORKSPACE_ROLES
from app.config import settings
from app.db.database import (
    SQLITE_ALLOWED_ENVS,
    create_control_plane_engine,
    ensure_default_workspace_rows,
    resolve_control_plane_database_url,
    sqlite_lock_scope,
)
from app.db.migrations import upgrade_database
from app.db.schema import build_control_plane_metadata
from app.observability import redact_secrets


_T = TypeVar("_T")


def _for_update(stmt: Any, conn: Connection) -> Any:
    """Apply SELECT ... FOR UPDATE on dialects that support row-level locking (PostgreSQL)."""
    if getattr(conn.dialect, "name", "") == "postgresql":
        return stmt.with_for_update()
    return stmt


class IdentityConflictError(ValueError):
    """Raised on uniqueness violations, invalid state transitions, or last-owner invariants."""


class MembershipRuleError(PermissionError):
    """Raised when workspace/organization membership invariants or authorization checks fail."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_metadata() -> tuple[MetaData, dict[str, Table]]:
    return build_control_plane_metadata()


def _row_dict(row: Any) -> dict[str, Any] | None:
    return dict(row._mapping) if row is not None else None


def build_identity_metadata() -> MetaData:
    """Return SQLAlchemy MetaData describing the identity & RBAC control-plane tables."""
    metadata, _ = _build_metadata()
    return metadata


class IdentityStore:
    """Thread-safe SQLAlchemy repository for global users, organizations, workspaces, and memberships."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        database_url: str | None = None,
        default_org_id: str = "default-org",
        default_workspace_id: str = "default-workspace",
        app_env: str | None = None,
        auto_migrate: bool = False,
    ) -> None:
        self._lock = threading.RLock()
        self.default_org_id = default_org_id
        self.default_workspace_id = default_workspace_id

        clean_url = resolve_control_plane_database_url(
            database_url=database_url,
            storage_dir=storage_dir,
            app_env=app_env,
        )
        self.database_url = clean_url
        self.engine: Engine = create_control_plane_engine(clean_url)

        self.metadata, self.tables = _build_metadata()
        env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
        if auto_migrate:
            upgrade_database(clean_url)
        elif env in SQLITE_ALLOWED_ENVS:
            self.metadata.create_all(self.engine)
        else:
            inspector = inspect(self.engine)
            required_tables = (
                "organizations",
                "workspaces",
                "users",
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
                "alembic_version",
            )
            missing = [tbl for tbl in required_tables if not inspector.has_table(tbl)]
            if missing:
                self.engine.dispose()
                raise RuntimeError(
                    f"Production control-plane database is missing tables ({', '.join(missing)}). "
                    "Run 'python -m alembic upgrade head' before starting ChronoGraph."
                )
        self.ensure_default_tenant()
        dialect_name = getattr(getattr(self.engine, "dialect", None), "name", None) or "unknown"
        self._last_health: dict[str, Any] = {
            "available": True,
            "configured": True,
            "backend": dialect_name,
            "mode": dialect_name,
            "error": None,
        }

    def check_health(
        self,
        *,
        probe: bool = True,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Execute or return a lightweight database readiness check without exposing credentials."""
        dialect_name = getattr(getattr(self.engine, "dialect", None), "name", None) or "unknown"
        if not probe:
            return dict(self._last_health)
        try:
            with sqlite_lock_scope(self._lock, self.engine):
                with self.engine.connect() as conn:
                    conn_dialect = getattr(getattr(conn, "dialect", None), "name", None)
                    if conn_dialect == "postgresql" and timeout_seconds is not None:
                        timeout_ms = max(100, int(float(timeout_seconds) * 1000))
                        with conn.begin():
                            conn.exec_driver_sql(f"SET LOCAL statement_timeout = {timeout_ms}")
                            conn.execute(text("SELECT 1")).scalar()
                    else:
                        conn.execute(text("SELECT 1")).scalar()
            status = {
                "available": True,
                "configured": True,
                "backend": dialect_name,
                "mode": dialect_name,
                "error": None,
            }
            self._last_health = dict(status)
            return status
        except Exception as exc:
            safe_err = redact_secrets(str(exc), (self.database_url,)) or type(exc).__name__
            status = {
                "available": False,
                "configured": True,
                "backend": dialect_name,
                "mode": dialect_name,
                "error": safe_err,
            }
            self._last_health = dict(status)
            return status

    def close(self) -> None:
        with sqlite_lock_scope(self._lock, self.engine):
            self.engine.dispose()

    def _run_write_tx(self, fn: Callable[[Connection], _T]) -> _T:
        """Execute a mutating unit of work inside a single ACID transaction with lock-contention retry."""
        max_attempts = 8
        for attempt in range(max_attempts):
            try:
                with self.engine.begin() as conn:
                    return fn(conn)
            except OperationalError as exc:
                msg = str(exc).lower()
                is_transient_lock = (
                    "locked" in msg
                    or "busy" in msg
                    or "deadlock" in msg
                    or "could not serialize" in msg
                )
                if is_transient_lock and attempt < max_attempts - 1:
                    time.sleep(0.01 * (attempt + 1))
                    continue
                raise
        raise RuntimeError("Exceeded retry budget executing identity write transaction.")

    def ensure_default_tenant(self) -> None:
        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )

    # ------------------------------------------------------------------
    # Global Users (Keyed strictly by (oidc_issuer, oidc_sub))
    # ------------------------------------------------------------------

    def get_user_by_identity(self, oidc_issuer: str, oidc_sub: str) -> dict[str, Any] | None:
        iss = (oidc_issuer or "").strip().rstrip("/")
        sub = (oidc_sub or "").strip()
        if not iss or not sub:
            return None
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                row = conn.execute(
                    select(users).where(and_(users.c.oidc_issuer == iss, users.c.oidc_sub == sub))
                ).first()
                return _row_dict(row)

    def get_user(self, user_id: str) -> dict[str, Any] | None:
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                row = conn.execute(select(users).where(users.c.user_id == user_id)).first()
                return _row_dict(row)

    def create_user(
        self,
        *,
        oidc_issuer: str,
        oidc_sub: str,
        email: str | None = None,
        display_name: str | None = None,
        platform_role: str | None = None,
        status: str = "active",
        user_id: str | None = None,
    ) -> dict[str, Any]:
        iss = (oidc_issuer or "").strip().rstrip("/")
        sub = (oidc_sub or "").strip()
        if not iss or not sub:
            raise ValueError("Global user identity requires non-empty oidc_issuer and oidc_sub.")
        if platform_role is not None and platform_role not in PLATFORM_ROLES:
            raise ValueError(f"Unsupported platform_role: {platform_role!r}")
        if status not in {"active", "disabled", "deleted"}:
            raise ValueError(f"Unsupported user status: {status!r}")

        now = _now_iso()
        uid = (user_id or f"usr-{uuid.uuid4().hex[:12]}").strip()
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any]:
                conn.execute(
                    users.insert().values(
                        user_id=uid,
                        oidc_issuer=iss,
                        oidc_sub=sub,
                        email=(email or "").strip() or None,
                        display_name=(display_name or "").strip() or None,
                        platform_role=platform_role,
                        status=status,
                        tokens_valid_after=0.0,
                        created_at=now,
                        updated_at=now,
                    )
                )
                created = _row_dict(conn.execute(select(users).where(users.c.user_id == uid)).first())
                assert created is not None
                return created

            try:
                return self._run_write_tx(_tx)
            except IntegrityError as exc:
                raise IdentityConflictError(
                    "Duplicate user identity for (oidc_issuer, oidc_sub) or user_id."
                ) from exc

    def get_or_provision_user(
        self,
        *,
        oidc_issuer: str,
        oidc_sub: str,
        email: str | None = None,
        display_name: str | None = None,
        allow_create: bool = False,
    ) -> dict[str, Any] | None:
        iss = (oidc_issuer or "").strip().rstrip("/")
        sub = (oidc_sub or "").strip()
        if not iss or not sub:
            return None
        users = self.tables["users"]
        clean_email = (email or "").strip() or None
        clean_name = (display_name or "").strip() or None
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx_lookup_or_update(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(
                        _for_update(
                            select(users).where(and_(users.c.oidc_issuer == iss, users.c.oidc_sub == sub)),
                            conn,
                        )
                    ).first()
                )
                if existing is not None:
                    if (clean_email and clean_email != existing["email"]) or (
                        clean_name and clean_name != existing["display_name"]
                    ):
                        conn.execute(
                            update(users)
                            .where(users.c.user_id == existing["user_id"])
                            .values(
                                email=clean_email or existing["email"],
                                display_name=clean_name or existing["display_name"],
                                updated_at=_now_iso(),
                            )
                        )
                        existing = _row_dict(
                            conn.execute(select(users).where(users.c.user_id == existing["user_id"])).first()
                        )
                    return existing
                if not allow_create:
                    return None
                uid = f"usr-{uuid.uuid4().hex[:12]}"
                now = _now_iso()
                conn.execute(
                    users.insert().values(
                        user_id=uid,
                        oidc_issuer=iss,
                        oidc_sub=sub,
                        email=clean_email,
                        display_name=clean_name,
                        platform_role=None,
                        status="active",
                        tokens_valid_after=0.0,
                        created_at=now,
                        updated_at=now,
                    )
                )
                return _row_dict(conn.execute(select(users).where(users.c.user_id == uid)).first())

            try:
                return self._run_write_tx(_tx_lookup_or_update)
            except IntegrityError:
                # Another concurrent worker provisioned (oidc_issuer, oidc_sub) simultaneously.
                return self._run_write_tx(_tx_lookup_or_update)

    def set_user_status(self, user_id: str, status: str) -> dict[str, Any] | None:
        if status not in {"active", "disabled", "deleted"}:
            raise ValueError(f"Unsupported user status: {status!r}")
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                if existing is None:
                    return None
                values: dict[str, Any] = {"status": status, "updated_at": _now_iso()}
                if status in {"disabled", "deleted"}:
                    values["tokens_valid_after"] = max(float(existing.get("tokens_valid_after") or 0.0), time.time())
                conn.execute(update(users).where(users.c.user_id == user_id).values(**values))
                return _row_dict(conn.execute(select(users).where(users.c.user_id == user_id)).first())

            return self._run_write_tx(_tx)

    def set_user_platform_role(self, user_id: str, platform_role: str | None) -> dict[str, Any] | None:
        if platform_role is not None and platform_role not in PLATFORM_ROLES:
            raise ValueError(f"Unsupported platform_role: {platform_role!r}")
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                if existing is None or existing.get("status") == "deleted":
                    return None
                conn.execute(
                    update(users)
                    .where(users.c.user_id == user_id)
                    .values(platform_role=platform_role, updated_at=_now_iso())
                )
                return _row_dict(conn.execute(select(users).where(users.c.user_id == user_id)).first())

            return self._run_write_tx(_tx)

    def bump_tokens_valid_after(self, user_id: str, *, cutoff: float | None = None) -> dict[str, Any] | None:
        users = self.tables["users"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                if existing is None:
                    return None
                new_cutoff = max(
                    float(existing.get("tokens_valid_after") or 0.0),
                    float(cutoff if cutoff is not None else time.time()),
                )
                conn.execute(
                    update(users)
                    .where(users.c.user_id == user_id)
                    .values(tokens_valid_after=new_cutoff, updated_at=_now_iso())
                )
                return _row_dict(conn.execute(select(users).where(users.c.user_id == user_id)).first())

            return self._run_write_tx(_tx)

    # ------------------------------------------------------------------
    # Organizations & Workspaces
    # ------------------------------------------------------------------

    def create_organization(
        self,
        *,
        slug: str,
        name: str,
        org_id: str | None = None,
        status: str = "active",
        allowed_oidc_issuer: str | None = None,
        allowed_entra_tid: str | None = None,
    ) -> dict[str, Any]:
        clean_slug = slug.strip().lower()
        if not clean_slug or not name.strip():
            raise ValueError("Organization slug and name are required.")
        if status not in {"provisioning", "active", "suspended", "pending_deletion", "deleted"}:
            raise ValueError(f"Unsupported organization status: {status!r}")
        if org_id is not None and org_id != "" and not org_id.strip():
            raise ValueError("Organization org_id cannot be blank.")
        oid = (org_id or "").strip() or f"org-{uuid.uuid4().hex[:12]}"
        now = _now_iso()
        orgs = self.tables["organizations"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any]:
                conn.execute(
                    orgs.insert().values(
                        org_id=oid,
                        slug=clean_slug,
                        name=name.strip(),
                        status=status,
                        allowed_oidc_issuer=(allowed_oidc_issuer or "").strip().rstrip("/") or None,
                        allowed_entra_tid=(allowed_entra_tid or "").strip() or None,
                        created_at=now,
                        updated_at=now,
                    )
                )
                created = _row_dict(conn.execute(select(orgs).where(orgs.c.org_id == oid)).first())
                assert created is not None
                return created

            try:
                return self._run_write_tx(_tx)
            except IntegrityError as exc:
                raise IdentityConflictError(f"Organization {oid!r} or slug {clean_slug!r} already exists.") from exc

    def get_organization(self, org_id: str) -> dict[str, Any] | None:
        orgs = self.tables["organizations"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                return _row_dict(conn.execute(select(orgs).where(orgs.c.org_id == org_id)).first())

    def update_organization_status(self, org_id: str, status: str) -> dict[str, Any] | None:
        if status not in {"provisioning", "active", "suspended", "pending_deletion", "deleted"}:
            raise ValueError(f"Unsupported organization status: {status!r}")
        orgs = self.tables["organizations"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(_for_update(select(orgs).where(orgs.c.org_id == org_id), conn)).first()
                )
                if existing is None:
                    return None
                conn.execute(
                    update(orgs).where(orgs.c.org_id == org_id).values(status=status, updated_at=_now_iso())
                )
                return _row_dict(conn.execute(select(orgs).where(orgs.c.org_id == org_id)).first())

            return self._run_write_tx(_tx)

    def create_workspace(
        self,
        *,
        org_id: str,
        slug: str,
        name: str,
        workspace_id: str | None = None,
        classification: str = "standard",
        status: str = "active",
    ) -> dict[str, Any]:
        clean_slug = slug.strip().lower()
        if not clean_slug or not name.strip():
            raise ValueError("Workspace slug and name are required.")
        if classification not in {"standard", "restricted", "incident"}:
            raise ValueError(f"Unsupported classification: {classification!r}")
        if status not in {"active", "archived", "pending_deletion", "deleted"}:
            raise ValueError(f"Unsupported workspace status: {status!r}")
        if workspace_id is not None and workspace_id != "" and not workspace_id.strip():
            raise ValueError("Workspace workspace_id cannot be blank.")
        wid = (workspace_id or "").strip() or f"ws-{uuid.uuid4().hex[:12]}"
        now = _now_iso()
        orgs = self.tables["organizations"]
        workspaces = self.tables["workspaces"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any]:
                org = _row_dict(
                    conn.execute(_for_update(select(orgs).where(orgs.c.org_id == org_id), conn)).first()
                )
                if org is None or org["status"] != "active":
                    raise IdentityConflictError(
                        f"Cannot create workspace under inactive or missing organization {org_id!r}."
                    )
                conn.execute(
                    workspaces.insert().values(
                        workspace_id=wid,
                        org_id=org_id,
                        slug=clean_slug,
                        name=name.strip(),
                        classification=classification,
                        status=status,
                        created_at=now,
                        updated_at=now,
                    )
                )
                created = _row_dict(
                    conn.execute(select(workspaces).where(workspaces.c.workspace_id == wid)).first()
                )
                assert created is not None
                return created

            try:
                return self._run_write_tx(_tx)
            except IntegrityError as exc:
                raise IdentityConflictError(
                    f"Workspace {wid!r} or slug {clean_slug!r} already exists in {org_id!r}."
                ) from exc

    def get_workspace(self, workspace_id: str) -> dict[str, Any] | None:
        workspaces = self.tables["workspaces"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                return _row_dict(
                    conn.execute(select(workspaces).where(workspaces.c.workspace_id == workspace_id)).first()
                )

    def list_org_workspaces(self, org_id: str) -> list[dict[str, Any]]:
        workspaces = self.tables["workspaces"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = conn.execute(
                    select(workspaces)
                    .where(and_(workspaces.c.org_id == org_id, workspaces.c.status != "deleted"))
                    .order_by(workspaces.c.created_at.asc())
                ).all()
                return [dict(r._mapping) for r in rows]

    def update_workspace_status(self, workspace_id: str, status: str) -> dict[str, Any] | None:
        if status not in {"active", "archived", "pending_deletion", "deleted"}:
            raise ValueError(f"Unsupported workspace status: {status!r}")
        workspaces = self.tables["workspaces"]
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                existing = _row_dict(
                    conn.execute(
                        _for_update(select(workspaces).where(workspaces.c.workspace_id == workspace_id), conn)
                    ).first()
                )
                if existing is None:
                    return None
                conn.execute(
                    update(workspaces)
                    .where(workspaces.c.workspace_id == workspace_id)
                    .values(status=status, updated_at=_now_iso())
                )
                return _row_dict(
                    conn.execute(select(workspaces).where(workspaces.c.workspace_id == workspace_id)).first()
                )

            return self._run_write_tx(_tx)

    # ------------------------------------------------------------------
    # Organization & Workspace Memberships
    # ------------------------------------------------------------------

    def upsert_org_membership(
        self,
        *,
        org_id: str,
        user_id: str,
        org_role: str,
        status: str = "active",
        invited_by: str | None = None,
    ) -> dict[str, Any]:
        if org_role not in ORG_ROLES:
            raise ValueError(f"Unsupported org_role: {org_role!r}")
        if status not in {"active", "suspended", "removed"}:
            raise ValueError(f"Unsupported org membership status: {status!r}")

        orgs = self.tables["organizations"]
        users = self.tables["users"]
        org_mem = self.tables["organization_memberships"]
        ws_mem = self.tables["workspace_memberships"]
        now = _now_iso()
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any]:
                # Lock parent organization row so owner-count checks serialize across processes.
                org = _row_dict(
                    conn.execute(_for_update(select(orgs).where(orgs.c.org_id == org_id), conn)).first()
                )
                if org is None:
                    raise IdentityConflictError(f"Organization {org_id!r} not found.")
                usr = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                if usr is None or usr["status"] == "deleted":
                    raise IdentityConflictError(f"User {user_id!r} not found or deleted.")

                existing = _row_dict(
                    conn.execute(
                        _for_update(
                            select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id)),
                            conn,
                        )
                    ).first()
                )
                if existing and existing["org_role"] == ROLE_ORG_OWNER and (org_role != ROLE_ORG_OWNER or status != "active"):
                    other_owners = conn.execute(
                        _for_update(
                            select(org_mem.c.user_id).where(
                                and_(
                                    org_mem.c.org_id == org_id,
                                    org_mem.c.org_role == ROLE_ORG_OWNER,
                                    org_mem.c.status == "active",
                                    org_mem.c.user_id != user_id,
                                )
                            ),
                            conn,
                        )
                    ).all()
                    if not other_owners:
                        raise IdentityConflictError("Cannot demote or remove the last active Organization Owner.")

                if existing is None:
                    conn.execute(
                        org_mem.insert().values(
                            org_id=org_id,
                            user_id=user_id,
                            org_role=org_role,
                            status=status,
                            invited_by=invited_by,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                else:
                    conn.execute(
                        update(org_mem)
                        .where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                        .values(org_role=org_role, status=status, updated_at=now)
                    )

                if status != "active":
                    conn.execute(
                        update(ws_mem)
                        .where(and_(ws_mem.c.org_id == org_id, ws_mem.c.user_id == user_id))
                        .values(status="removed", updated_at=now)
                    )
                    conn.execute(
                        update(users)
                        .where(users.c.user_id == user_id)
                        .values(
                            tokens_valid_after=max(float(usr.get("tokens_valid_after") or 0.0), time.time()),
                            updated_at=now,
                        )
                    )

                saved = _row_dict(
                    conn.execute(
                        select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    ).first()
                )
                assert saved is not None
                return saved

            return self._run_write_tx(_tx)

    def deactivate_org_membership(self, org_id: str, user_id: str) -> dict[str, Any] | None:
        orgs = self.tables["organizations"]
        users = self.tables["users"]
        org_mem = self.tables["organization_memberships"]
        ws_mem = self.tables["workspace_memberships"]
        now = _now_iso()
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                _ = conn.execute(_for_update(select(orgs.c.org_id).where(orgs.c.org_id == org_id), conn)).first()
                existing = _row_dict(
                    conn.execute(
                        _for_update(
                            select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id)),
                            conn,
                        )
                    ).first()
                )
                if existing is None:
                    return None
                if existing["org_role"] == ROLE_ORG_OWNER and existing["status"] == "active":
                    other_owners = conn.execute(
                        _for_update(
                            select(org_mem.c.user_id).where(
                                and_(
                                    org_mem.c.org_id == org_id,
                                    org_mem.c.org_role == ROLE_ORG_OWNER,
                                    org_mem.c.status == "active",
                                    org_mem.c.user_id != user_id,
                                )
                            ),
                            conn,
                        )
                    ).all()
                    if not other_owners:
                        raise IdentityConflictError("Cannot demote or remove the last active Organization Owner.")

                usr = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                conn.execute(
                    update(org_mem)
                    .where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    .values(status="removed", updated_at=now)
                )
                conn.execute(
                    update(ws_mem)
                    .where(and_(ws_mem.c.org_id == org_id, ws_mem.c.user_id == user_id))
                    .values(status="removed", updated_at=now)
                )
                if usr is not None:
                    conn.execute(
                        update(users)
                        .where(users.c.user_id == user_id)
                        .values(
                            tokens_valid_after=max(float(usr.get("tokens_valid_after") or 0.0), time.time()),
                            updated_at=now,
                        )
                    )
                return _row_dict(
                    conn.execute(
                        select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    ).first()
                )

            return self._run_write_tx(_tx)

    def get_org_membership(self, org_id: str, user_id: str) -> dict[str, Any] | None:
        org_mem = self.tables["organization_memberships"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                return _row_dict(
                    conn.execute(
                        select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    ).first()
                )

    def list_user_org_memberships(self, user_id: str) -> list[dict[str, Any]]:
        org_mem = self.tables["organization_memberships"]
        orgs = self.tables["organizations"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = conn.execute(
                    select(
                        org_mem.c.org_id,
                        org_mem.c.user_id,
                        org_mem.c.org_role,
                        org_mem.c.status,
                        orgs.c.slug.label("org_slug"),
                        orgs.c.name.label("org_name"),
                        orgs.c.status.label("org_status"),
                    )
                    .select_from(org_mem.join(orgs, org_mem.c.org_id == orgs.c.org_id))
                    .where(and_(org_mem.c.user_id == user_id, org_mem.c.status == "active", orgs.c.status != "deleted"))
                ).all()
                return [dict(r._mapping) for r in rows]

    def upsert_workspace_membership(
        self,
        *,
        org_id: str,
        workspace_id: str,
        user_id: str,
        ws_role: str,
        status: str = "active",
    ) -> dict[str, Any]:
        if ws_role not in WORKSPACE_ROLES:
            raise ValueError(f"Unsupported ws_role: {ws_role!r}")
        if status not in {"active", "removed"}:
            raise ValueError(f"Unsupported workspace membership status: {status!r}")

        workspaces = self.tables["workspaces"]
        users = self.tables["users"]
        org_mem = self.tables["organization_memberships"]
        ws_mem = self.tables["workspace_memberships"]
        now = _now_iso()
        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any]:
                ws = _row_dict(
                    conn.execute(
                        _for_update(select(workspaces).where(workspaces.c.workspace_id == workspace_id), conn)
                    ).first()
                )
                if ws is None or ws["org_id"] != org_id or ws["status"] == "deleted":
                    raise MembershipRuleError(
                        f"Workspace {workspace_id!r} does not exist inside organization {org_id!r}."
                    )
                usr = _row_dict(
                    conn.execute(_for_update(select(users).where(users.c.user_id == user_id), conn)).first()
                )
                if usr is None or usr["status"] == "deleted":
                    raise MembershipRuleError(f"User {user_id!r} does not exist or is deleted.")
                parent_mem = _row_dict(
                    conn.execute(
                        _for_update(
                            select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id)),
                            conn,
                        )
                    ).first()
                )
                if status == "active":
                    if parent_mem is None or parent_mem["status"] != "active":
                        raise MembershipRuleError(
                            "Active workspace membership requires an active organization membership in the parent organization."
                        )
                elif parent_mem is None:
                    raise MembershipRuleError(
                        "Workspace membership cannot be modified for a user without an organization membership."
                    )

                existing = _row_dict(
                    conn.execute(
                        _for_update(
                            select(ws_mem).where(
                                and_(
                                    ws_mem.c.org_id == org_id,
                                    ws_mem.c.workspace_id == workspace_id,
                                    ws_mem.c.user_id == user_id,
                                )
                            ),
                            conn,
                        )
                    ).first()
                )
                if existing is None:
                    conn.execute(
                        ws_mem.insert().values(
                            org_id=org_id,
                            workspace_id=workspace_id,
                            user_id=user_id,
                            ws_role=ws_role,
                            status=status,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                else:
                    conn.execute(
                        update(ws_mem)
                        .where(
                            and_(
                                ws_mem.c.org_id == org_id,
                                ws_mem.c.workspace_id == workspace_id,
                                ws_mem.c.user_id == user_id,
                            )
                        )
                        .values(ws_role=ws_role, status=status, updated_at=now)
                    )

                saved = _row_dict(
                    conn.execute(
                        select(ws_mem).where(
                            and_(
                                ws_mem.c.org_id == org_id,
                                ws_mem.c.workspace_id == workspace_id,
                                ws_mem.c.user_id == user_id,
                            )
                        )
                    ).first()
                )
                assert saved is not None
                return saved

            return self._run_write_tx(_tx)

    def get_workspace_membership(self, workspace_id: str, user_id: str) -> dict[str, Any] | None:
        ws_mem = self.tables["workspace_memberships"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                return _row_dict(
                    conn.execute(
                        select(ws_mem).where(
                            and_(ws_mem.c.workspace_id == workspace_id, ws_mem.c.user_id == user_id)
                        )
                    ).first()
                )

    def list_user_workspace_memberships(self, user_id: str) -> list[dict[str, Any]]:
        ws_mem = self.tables["workspace_memberships"]
        org_mem = self.tables["organization_memberships"]
        workspaces = self.tables["workspaces"]
        orgs = self.tables["organizations"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = conn.execute(
                    select(
                        ws_mem.c.org_id,
                        ws_mem.c.workspace_id,
                        ws_mem.c.user_id,
                        ws_mem.c.ws_role,
                        ws_mem.c.status,
                        workspaces.c.slug.label("workspace_slug"),
                        workspaces.c.name.label("workspace_name"),
                        workspaces.c.status.label("workspace_status"),
                    )
                    .select_from(
                        ws_mem.join(
                            workspaces,
                            and_(
                                ws_mem.c.org_id == workspaces.c.org_id,
                                ws_mem.c.workspace_id == workspaces.c.workspace_id,
                            ),
                        )
                        .join(
                            org_mem,
                            and_(
                                ws_mem.c.org_id == org_mem.c.org_id,
                                ws_mem.c.user_id == org_mem.c.user_id,
                            ),
                        )
                        .join(orgs, ws_mem.c.org_id == orgs.c.org_id)
                    )
                    .where(
                        and_(
                            ws_mem.c.user_id == user_id,
                            ws_mem.c.status == "active",
                            org_mem.c.status == "active",
                            orgs.c.status == "active",
                            workspaces.c.status != "deleted",
                        )
                    )
                ).all()
                return [dict(r._mapping) for r in rows]

    def resolve_user_workspace_bundle(self, user_id: str, workspace_id: str) -> dict[str, Any]:
        """Atomically fetch user, workspace, parent organization, and both membership records in one snapshot."""
        users = self.tables["users"]
        workspaces = self.tables["workspaces"]
        orgs = self.tables["organizations"]
        org_mem = self.tables["organization_memberships"]
        ws_mem = self.tables["workspace_memberships"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                if getattr(conn.dialect, "name", "") == "postgresql":
                    conn = conn.execution_options(isolation_level="REPEATABLE READ")
                with conn.begin():
                    user = _row_dict(conn.execute(select(users).where(users.c.user_id == user_id)).first())
                    workspace = _row_dict(
                        conn.execute(select(workspaces).where(workspaces.c.workspace_id == workspace_id)).first()
                    )
                    if workspace is None:
                        return {
                            "user": user,
                            "organization": None,
                            "workspace": None,
                            "org_membership": None,
                            "ws_membership": None,
                        }
                    org_id = workspace["org_id"]
                    org = _row_dict(conn.execute(select(orgs).where(orgs.c.org_id == org_id)).first())
                    org_membership = _row_dict(
                        conn.execute(
                            select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                        ).first()
                    )
                    ws_membership = _row_dict(
                        conn.execute(
                            select(ws_mem).where(
                                and_(
                                    ws_mem.c.org_id == org_id,
                                    ws_mem.c.workspace_id == workspace_id,
                                    ws_mem.c.user_id == user_id,
                                )
                            )
                        ).first()
                    )
                    return {
                        "user": user,
                        "organization": org,
                        "workspace": workspace,
                        "org_membership": org_membership,
                        "ws_membership": ws_membership,
                    }
