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


def enforce_default_workspace_data_plane(
    ctx: TenantContext | None,
    *,
    default_workspace_id: str,
) -> None:
    """Fail closed if a non-default workspace reaches unpartitioned single-tenant data-plane storage."""
    if ctx is None:
        return
    if ctx.workspace_id != default_workspace_id:
        raise WorkspaceNotPartitionedError(
            "Workspace-isolated data-plane storage is not yet enabled for non-default workspaces."
        )
