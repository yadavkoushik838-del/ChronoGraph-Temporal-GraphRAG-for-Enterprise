from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import (
    Column,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    and_,
    create_engine,
    event,
    select,
    update,
)
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool

from app.auth.rbac import ORG_ROLES, PLATFORM_ROLES, ROLE_ORG_OWNER, WORKSPACE_ROLES


class IdentityConflictError(ValueError):
    """Raised on uniqueness violations, invalid state transitions, or last-owner invariants."""


class MembershipRuleError(PermissionError):
    """Raised when workspace/organization membership invariants or authorization checks fail."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_metadata() -> tuple[MetaData, dict[str, Table]]:
    md = MetaData()

    organizations = Table(
        "organizations",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("slug", String(64), nullable=False, unique=True),
        Column("name", String(160), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("allowed_oidc_issuer", String(512), nullable=True),
        Column("allowed_entra_tid", String(128), nullable=True),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
    )

    workspaces = Table(
        "workspaces",
        md,
        Column("workspace_id", String(64), primary_key=True),
        Column("org_id", String(64), ForeignKey("organizations.org_id", ondelete="CASCADE"), nullable=False),
        Column("slug", String(64), nullable=False),
        Column("name", String(160), nullable=False),
        Column("classification", String(32), nullable=False, default="standard"),
        Column("status", String(32), nullable=False, default="active"),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        UniqueConstraint("org_id", "slug", name="uq_workspace_org_slug"),
        UniqueConstraint("org_id", "workspace_id", name="uq_workspace_org_ws"),
    )

    users = Table(
        "users",
        md,
        Column("user_id", String(64), primary_key=True),
        Column("oidc_issuer", String(512), nullable=False),
        Column("oidc_sub", String(256), nullable=False),
        Column("email", String(320), nullable=True),
        Column("display_name", String(200), nullable=True),
        Column("platform_role", String(64), nullable=True),
        Column("status", String(32), nullable=False, default="active"),
        Column("tokens_valid_after", Float, nullable=False, default=0.0),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        UniqueConstraint("oidc_issuer", "oidc_sub", name="uq_user_issuer_sub"),
    )

    organization_memberships = Table(
        "organization_memberships",
        md,
        Column("org_id", String(64), ForeignKey("organizations.org_id", ondelete="CASCADE"), primary_key=True),
        Column("user_id", String(64), ForeignKey("users.user_id", ondelete="CASCADE"), primary_key=True),
        Column("org_role", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("invited_by", String(64), nullable=True),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
    )

    workspace_memberships = Table(
        "workspace_memberships",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("workspace_id", String(64), primary_key=True),
        Column("user_id", String(64), primary_key=True),
        Column("ws_role", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "user_id"],
            ["organization_memberships.org_id", "organization_memberships.user_id"],
            ondelete="CASCADE",
            name="fk_ws_mem_org_mem",
        ),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            ondelete="CASCADE",
            name="fk_ws_mem_workspace",
        ),
    )

    return md, {
        "organizations": organizations,
        "workspaces": workspaces,
        "users": users,
        "organization_memberships": organization_memberships,
        "workspace_memberships": workspace_memberships,
    }


def _row_dict(row: Any) -> dict[str, Any] | None:
    return dict(row._mapping) if row is not None else None


class IdentityStore:
    """Thread-safe SQLAlchemy repository for global users, organizations, workspaces, and memberships."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        database_url: str | None = None,
        default_org_id: str = "default-org",
        default_workspace_id: str = "default-workspace",
    ) -> None:
        self._lock = threading.RLock()
        self.default_org_id = default_org_id
        self.default_workspace_id = default_workspace_id

        clean_url = (database_url or "").strip()
        if not clean_url:
            base_dir = Path(storage_dir) if storage_dir else Path(".")
            base_dir.mkdir(parents=True, exist_ok=True)
            db_path = (base_dir / "identity.db").resolve()
            clean_url = f"sqlite:///{db_path.as_posix()}"
        self.database_url = clean_url

        if clean_url.startswith("sqlite"):
            kwargs: dict[str, Any] = {
                "connect_args": {"check_same_thread": False, "timeout": 10.0},
            }
            if ":memory:" in clean_url:
                kwargs["poolclass"] = StaticPool
            self.engine: Engine = create_engine(clean_url, **kwargs)

            @event.listens_for(self.engine, "connect")
            def _enable_sqlite_fks(dbapi_conn, _record):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA foreign_keys=ON")
                cur.close()
        else:
            self.engine = create_engine(clean_url, pool_pre_ping=True)

        self.metadata, self.tables = _build_metadata()
        self.metadata.create_all(self.engine)
        self.ensure_default_tenant()

    def close(self) -> None:
        with self._lock:
            self.engine.dispose()

    def ensure_default_tenant(self) -> None:
        now = _now_iso()
        orgs = self.tables["organizations"]
        workspaces = self.tables["workspaces"]
        with self._lock:
            with self.engine.begin() as conn:
                existing_org = conn.execute(
                    select(orgs).where(orgs.c.org_id == self.default_org_id)
                ).first()
                if existing_org is None:
                    conn.execute(
                        orgs.insert().values(
                            org_id=self.default_org_id,
                            slug=self.default_org_id,
                            name="Default Organization",
                            status="active",
                            created_at=now,
                            updated_at=now,
                        )
                    )
                existing_ws = conn.execute(
                    select(workspaces).where(workspaces.c.workspace_id == self.default_workspace_id)
                ).first()
                if existing_ws is None:
                    conn.execute(
                        workspaces.insert().values(
                            workspace_id=self.default_workspace_id,
                            org_id=self.default_org_id,
                            slug=self.default_workspace_id,
                            name="Default Workspace",
                            classification="standard",
                            status="active",
                            created_at=now,
                            updated_at=now,
                        )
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
        with self._lock:
            with self.engine.connect() as conn:
                row = conn.execute(
                    select(users).where(and_(users.c.oidc_issuer == iss, users.c.oidc_sub == sub))
                ).first()
                return _row_dict(row)

    def get_user(self, user_id: str) -> dict[str, Any] | None:
        users = self.tables["users"]
        with self._lock:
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
        with self._lock:
            try:
                with self.engine.begin() as conn:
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
            except IntegrityError as exc:
                raise IdentityConflictError(
                    "Duplicate user identity for (oidc_issuer, oidc_sub) or user_id."
                ) from exc
        return self.get_user(uid)  # type: ignore[return-value]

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
        with self._lock:
            existing = self.get_user_by_identity(iss, sub)
            if existing is not None:
                clean_email = (email or "").strip() or None
                clean_name = (display_name or "").strip() or None
                if (clean_email and clean_email != existing["email"]) or (
                    clean_name and clean_name != existing["display_name"]
                ):
                    with self.engine.begin() as conn:
                        conn.execute(
                            update(users)
                            .where(users.c.user_id == existing["user_id"])
                            .values(
                                email=clean_email or existing["email"],
                                display_name=clean_name or existing["display_name"],
                                updated_at=_now_iso(),
                            )
                        )
                    existing = self.get_user(existing["user_id"])
                return existing
            if not allow_create:
                return None
            return self.create_user(
                oidc_issuer=iss,
                oidc_sub=sub,
                email=email,
                display_name=display_name,
            )

    def set_user_status(self, user_id: str, status: str) -> dict[str, Any] | None:
        if status not in {"active", "disabled", "deleted"}:
            raise ValueError(f"Unsupported user status: {status!r}")
        users = self.tables["users"]
        with self._lock:
            existing = self.get_user(user_id)
            if existing is None:
                return None
            values: dict[str, Any] = {"status": status, "updated_at": _now_iso()}
            if status in {"disabled", "deleted"}:
                values["tokens_valid_after"] = max(float(existing.get("tokens_valid_after") or 0.0), time.time())
            with self.engine.begin() as conn:
                conn.execute(update(users).where(users.c.user_id == user_id).values(**values))
        return self.get_user(user_id)

    def set_user_platform_role(self, user_id: str, platform_role: str | None) -> dict[str, Any] | None:
        if platform_role is not None and platform_role not in PLATFORM_ROLES:
            raise ValueError(f"Unsupported platform_role: {platform_role!r}")
        users = self.tables["users"]
        with self._lock:
            existing = self.get_user(user_id)
            if existing is None or existing.get("status") == "deleted":
                return None
            with self.engine.begin() as conn:
                conn.execute(
                    update(users)
                    .where(users.c.user_id == user_id)
                    .values(platform_role=platform_role, updated_at=_now_iso())
                )
        return self.get_user(user_id)

    def bump_tokens_valid_after(self, user_id: str, *, cutoff: float | None = None) -> dict[str, Any] | None:
        users = self.tables["users"]
        with self._lock:
            existing = self.get_user(user_id)
            if existing is None:
                return None
            new_cutoff = max(
                float(existing.get("tokens_valid_after") or 0.0),
                float(cutoff if cutoff is not None else time.time()),
            )
            with self.engine.begin() as conn:
                conn.execute(
                    update(users)
                    .where(users.c.user_id == user_id)
                    .values(tokens_valid_after=new_cutoff, updated_at=_now_iso())
                )
        return self.get_user(user_id)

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
        oid = (org_id or f"org-{uuid.uuid4().hex[:12]}").strip()
        now = _now_iso()
        orgs = self.tables["organizations"]
        with self._lock:
            try:
                with self.engine.begin() as conn:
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
            except IntegrityError as exc:
                raise IdentityConflictError(f"Organization {oid!r} or slug {clean_slug!r} already exists.") from exc
        return self.get_organization(oid)  # type: ignore[return-value]

    def get_organization(self, org_id: str) -> dict[str, Any] | None:
        orgs = self.tables["organizations"]
        with self._lock:
            with self.engine.connect() as conn:
                return _row_dict(conn.execute(select(orgs).where(orgs.c.org_id == org_id)).first())

    def update_organization_status(self, org_id: str, status: str) -> dict[str, Any] | None:
        if status not in {"provisioning", "active", "suspended", "pending_deletion", "deleted"}:
            raise ValueError(f"Unsupported organization status: {status!r}")
        orgs = self.tables["organizations"]
        with self._lock:
            if self.get_organization(org_id) is None:
                return None
            with self.engine.begin() as conn:
                conn.execute(
                    update(orgs).where(orgs.c.org_id == org_id).values(status=status, updated_at=_now_iso())
                )
        return self.get_organization(org_id)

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
        wid = (workspace_id or f"ws-{uuid.uuid4().hex[:12]}").strip()
        now = _now_iso()
        workspaces = self.tables["workspaces"]
        with self._lock:
            org = self.get_organization(org_id)
            if org is None or org["status"] != "active":
                raise IdentityConflictError(f"Cannot create workspace under inactive or missing organization {org_id!r}.")
            try:
                with self.engine.begin() as conn:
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
            except IntegrityError as exc:
                raise IdentityConflictError(
                    f"Workspace {wid!r} or slug {clean_slug!r} already exists in {org_id!r}."
                ) from exc
        return self.get_workspace(wid)  # type: ignore[return-value]

    def get_workspace(self, workspace_id: str) -> dict[str, Any] | None:
        workspaces = self.tables["workspaces"]
        with self._lock:
            with self.engine.connect() as conn:
                return _row_dict(
                    conn.execute(select(workspaces).where(workspaces.c.workspace_id == workspace_id)).first()
                )

    def list_org_workspaces(self, org_id: str) -> list[dict[str, Any]]:
        workspaces = self.tables["workspaces"]
        with self._lock:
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
        with self._lock:
            if self.get_workspace(workspace_id) is None:
                return None
            with self.engine.begin() as conn:
                conn.execute(
                    update(workspaces)
                    .where(workspaces.c.workspace_id == workspace_id)
                    .values(status=status, updated_at=_now_iso())
                )
        return self.get_workspace(workspace_id)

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

        org_mem = self.tables["organization_memberships"]
        ws_mem = self.tables["workspace_memberships"]
        now = _now_iso()
        with self._lock:
            org = self.get_organization(org_id)
            usr = self.get_user(user_id)
            if org is None:
                raise IdentityConflictError(f"Organization {org_id!r} not found.")
            if usr is None or usr["status"] == "deleted":
                raise IdentityConflictError(f"User {user_id!r} not found or deleted.")

            with self.engine.begin() as conn:
                existing = _row_dict(
                    conn.execute(
                        select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    ).first()
                )
                if existing and existing["org_role"] == ROLE_ORG_OWNER and (org_role != ROLE_ORG_OWNER or status != "active"):
                    other_owners = conn.execute(
                        select(org_mem.c.user_id).where(
                            and_(
                                org_mem.c.org_id == org_id,
                                org_mem.c.org_role == ROLE_ORG_OWNER,
                                org_mem.c.status == "active",
                                org_mem.c.user_id != user_id,
                            )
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
                    users = self.tables["users"]
                    conn.execute(
                        update(users)
                        .where(users.c.user_id == user_id)
                        .values(
                            tokens_valid_after=max(float(usr.get("tokens_valid_after") or 0.0), time.time()),
                            updated_at=now,
                        )
                    )
            return self.get_org_membership(org_id, user_id)  # type: ignore[return-value]

    def deactivate_org_membership(self, org_id: str, user_id: str) -> dict[str, Any] | None:
        existing = self.get_org_membership(org_id, user_id)
        if existing is None:
            return None
        return self.upsert_org_membership(
            org_id=org_id,
            user_id=user_id,
            org_role=existing["org_role"],
            status="removed",
        )

    def get_org_membership(self, org_id: str, user_id: str) -> dict[str, Any] | None:
        org_mem = self.tables["organization_memberships"]
        with self._lock:
            with self.engine.connect() as conn:
                return _row_dict(
                    conn.execute(
                        select(org_mem).where(and_(org_mem.c.org_id == org_id, org_mem.c.user_id == user_id))
                    ).first()
                )

    def list_user_org_memberships(self, user_id: str) -> list[dict[str, Any]]:
        org_mem = self.tables["organization_memberships"]
        orgs = self.tables["organizations"]
        with self._lock:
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

        ws_mem = self.tables["workspace_memberships"]
        now = _now_iso()
        with self._lock:
            ws = self.get_workspace(workspace_id)
            if ws is None or ws["org_id"] != org_id or ws["status"] == "deleted":
                raise MembershipRuleError(
                    f"Workspace {workspace_id!r} does not exist inside organization {org_id!r}."
                )
            if status == "active":
                parent_mem = self.get_org_membership(org_id, user_id)
                if parent_mem is None or parent_mem["status"] != "active":
                    raise MembershipRuleError(
                        "Active workspace membership requires an active organization membership in the parent organization."
                    )

            with self.engine.begin() as conn:
                existing = _row_dict(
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
            return self.get_workspace_membership(workspace_id, user_id)  # type: ignore[return-value]

    def get_workspace_membership(self, workspace_id: str, user_id: str) -> dict[str, Any] | None:
        ws_mem = self.tables["workspace_memberships"]
        with self._lock:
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
        with self._lock:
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
        """Atomically fetch user, workspace, parent organization, and both membership records."""
        with self._lock:
            user = self.get_user(user_id)
            workspace = self.get_workspace(workspace_id)
            org = self.get_organization(workspace["org_id"]) if workspace else None
            org_membership = (
                self.get_org_membership(workspace["org_id"], user_id)
                if workspace is not None
                else None
            )
            ws_membership = (
                self.get_workspace_membership(workspace_id, user_id)
                if workspace is not None
                else None
            )
            return {
                "user": user,
                "organization": org,
                "workspace": workspace,
                "org_membership": org_membership,
                "ws_membership": ws_membership,
            }
