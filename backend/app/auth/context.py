from __future__ import annotations

import hashlib
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Iterator, Literal

PrincipalType = Literal["user", "service_account", "api_key", "dev_bypass"]


def compute_acl_scope_hash(
    *,
    org_id: str,
    workspace_id: str,
    principal_id: str,
    ws_role: str,
    permissions: frozenset[str],
) -> str:
    """Compute a deterministic digest binding tenant identity, workspace, and effective permissions."""
    payload = "|".join(
        [
            org_id,
            workspace_id,
            principal_id,
            ws_role,
            ",".join(sorted(permissions)),
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


@dataclass(frozen=True)
class TenantContext:
    """Immutable, server-constructed authorization & tenant boundary carried across requests and jobs."""

    org_id: str
    workspace_id: str
    principal_id: str
    principal_type: PrincipalType
    org_role: str | None
    ws_role: str
    permissions: frozenset[str]
    correlation_id: str
    acl_scope_hash: str

    def __post_init__(self) -> None:
        if not (self.org_id or "").strip():
            raise ValueError("TenantContext requires a non-empty org_id.")
        if not (self.workspace_id or "").strip():
            raise ValueError("TenantContext requires a non-empty workspace_id.")
        if not (self.principal_id or "").strip():
            raise ValueError("TenantContext requires a non-empty principal_id.")
        if not (self.acl_scope_hash or "").strip():
            raise ValueError("TenantContext requires a non-empty acl_scope_hash.")

    def has_permission(self, permission: str) -> bool:
        return permission in self.permissions

    def ensure_permission(self, permission: str) -> None:
        if permission not in self.permissions:
            raise PermissionError(f"Missing required permission: {permission}")


class WorkspaceNotPartitionedError(RuntimeError):
    """Raised fail-closed when a non-default workspace hits unpartitioned data-plane storage."""


_TENANT_CONTEXT_VAR: ContextVar[TenantContext | None] = ContextVar(
    "chronograph_tenant_context",
    default=None,
)


def get_current_tenant_context() -> TenantContext | None:
    """Return the active request/task TenantContext if set."""
    return _TENANT_CONTEXT_VAR.get()


def set_current_tenant_context(ctx: TenantContext | None) -> None:
    """Bind TenantContext onto the active execution context without returning a reset token."""
    _TENANT_CONTEXT_VAR.set(ctx)


def require_current_tenant_context() -> TenantContext:
    """Return the active TenantContext or fail closed if missing."""
    ctx = _TENANT_CONTEXT_VAR.get()
    if ctx is None:
        raise RuntimeError("Missing authoritative TenantContext in current execution scope.")
    return ctx


@contextmanager
def tenant_context_scope(ctx: TenantContext | None) -> Iterator[TenantContext | None]:
    """Bind an explicit TenantContext to the current async/thread execution context cleanly."""
    token = _TENANT_CONTEXT_VAR.set(ctx)
    try:
        yield ctx
    finally:
        _TENANT_CONTEXT_VAR.reset(token)


def resolve_tenant_scope(
    *,
    org_id: str | None = None,
    workspace_id: str | None = None,
    tenant_context: TenantContext | None = None,
    default_org_id: str | None = None,
    default_workspace_id: str | None = None,
) -> tuple[str, str]:
    """Resolve validated (org_id, workspace_id) preferring authoritative TenantContext."""
    from app.config import settings

    ctx = tenant_context or get_current_tenant_context()
    clean_org = (org_id or "").strip() if org_id is not None else None
    clean_ws = (workspace_id or "").strip() if workspace_id is not None else None

    if ctx is not None:
        if clean_org and clean_org != ctx.org_id:
            raise PermissionError(
                f"Explicit org_id {clean_org!r} violates authoritative TenantContext org {ctx.org_id!r}."
            )
        if clean_ws and clean_ws != ctx.workspace_id:
            raise PermissionError(
                f"Explicit workspace_id {clean_ws!r} violates authoritative TenantContext workspace {ctx.workspace_id!r}."
            )
        return ctx.org_id, ctx.workspace_id

    if (clean_org is None) != (clean_ws is None) or (bool(clean_org) != bool(clean_ws)):
        raise ValueError("Both org_id and workspace_id must be provided together when specifying tenant scope.")
    if clean_org and clean_ws:
        return clean_org, clean_ws

    eff_org = (default_org_id or settings.default_org_id or "default-org").strip()
    eff_ws = (default_workspace_id or settings.default_workspace_id or "default-workspace").strip()
    return eff_org, eff_ws


def enforce_default_workspace_data_plane(
    ctx: TenantContext | None,
    *,
    default_workspace_id: str,
) -> None:
    """Fail closed when multi-tenant data plane is disabled or not yet activated for non-default workspaces."""
    from app.config import settings

    if getattr(settings, "multi_tenant_data_plane_enabled", False):
        return
    if ctx is None:
        return
    if ctx.workspace_id != default_workspace_id:
        raise WorkspaceNotPartitionedError(
            "Workspace-isolated data-plane storage is not yet enabled for non-default workspaces."
        )
