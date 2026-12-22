from __future__ import annotations

import logging
import threading
from typing import Any, Callable, Iterable

from app.auth.context import TenantContext, compute_acl_scope_hash

audit_logger = logging.getLogger("chronograph.audit")
_audit_sink_lock = threading.Lock()
_audit_sink: Callable[[dict[str, Any]], None] | None = None


def set_audit_event_sink(sink: Callable[[dict[str, Any]], None] | None) -> None:
    """Register or clear the optional persistent audit event sink callback."""
    global _audit_sink
    with _audit_sink_lock:
        _audit_sink = sink

# Canonical roles documented in docs/PHASE3_1_IDENTITY_AND_RBAC.md
ROLE_PLATFORM_ADMIN = "Platform Administrator"
ROLE_PLATFORM_SUPPORT = "Platform Support"

ROLE_ORG_OWNER = "Organization Owner"
ROLE_ORG_ADMIN = "Organization Administrator"
ROLE_SECURITY_AUDITOR = "Security Auditor"
ROLE_ORG_MEMBER = "Member"

ROLE_WS_ADMIN = "Workspace Administrator"
ROLE_ANALYST = "Analyst"
ROLE_VIEWER = "Viewer"

PLATFORM_ROLES: frozenset[str] = frozenset({ROLE_PLATFORM_ADMIN, ROLE_PLATFORM_SUPPORT})
ORG_ROLES: frozenset[str] = frozenset(
    {ROLE_ORG_OWNER, ROLE_ORG_ADMIN, ROLE_SECURITY_AUDITOR, ROLE_ORG_MEMBER}
)
WORKSPACE_ROLES: frozenset[str] = frozenset({ROLE_WS_ADMIN, ROLE_ANALYST, ROLE_VIEWER})

# Granular capability constants
PERM_PLATFORM_ORG_PROVISION = "platform:org:provision"
PERM_PLATFORM_ORG_SUSPEND = "platform:org:suspend"
PERM_PLATFORM_IDP_MANAGE = "platform:idp:manage"
PERM_PLATFORM_HEALTH_READ = "platform:health:read"
PERM_PLATFORM_METRICS_READ = "platform:metrics:read"
PERM_PLATFORM_QUOTA_MANAGE = "platform:quota:manage"
PERM_PLATFORM_AUDIT_SUPPORT = "platform:audit:read_support"
PERM_PLATFORM_ROLE_ASSIGN = "platform:role:assign"

PERM_ORG_SETTINGS_READ = "org:settings:read"
PERM_ORG_SETTINGS_WRITE = "org:settings:write"
PERM_ORG_IDP_MANAGE = "org:idp:manage"
PERM_ORG_DELETE = "org:delete"
PERM_ORG_WORKSPACE_CREATE = "org:workspace:create"
PERM_ORG_WORKSPACE_LIST_ALL = "org:workspace:list_all"
PERM_ORG_WORKSPACE_ARCHIVE = "org:workspace:archive"
PERM_ORG_WORKSPACE_DELETE = "org:workspace:delete"
PERM_ORG_MEMBER_INVITE = "org:member:invite"
PERM_ORG_MEMBER_MANAGE_NON_OWNER = "org:member:manage_non_owner"
PERM_ORG_MEMBER_MANAGE_OWNER = "org:member:manage_owner"
PERM_ORG_AUDIT_READ = "org:audit:read"
PERM_ORG_API_KEY_MANAGE = "org:api_key:manage"
PERM_ORG_BILLING_MANAGE = "org:billing:manage"
PERM_ORG_SELF_READ = "org:self:read"

PERM_WS_SETTINGS_READ = "ws:settings:read"
PERM_WS_SETTINGS_WRITE = "ws:settings:write"
PERM_WS_MEMBER_MANAGE = "ws:member:manage"
PERM_WS_CONNECTOR_READ_MASKED = "ws:connector:read_masked"
PERM_WS_CONNECTOR_WRITE = "ws:connector:write"
PERM_WS_CONNECTOR_SYNC = "ws:connector:sync"
PERM_WS_INGESTION_RUN = "ws:ingestion:run"
PERM_WS_INGESTION_HISTORY = "ws:ingestion:history"
PERM_WS_QUERY_EXECUTE = "ws:query:execute"
PERM_WS_SUMMARIZE_EXECUTE = "ws:summarize:execute"
PERM_WS_INVESTIGATION_CREATE = "ws:investigation:create"
PERM_WS_INVESTIGATION_READ_SHARED = "ws:investigation:read_shared"
PERM_WS_INVESTIGATION_MANAGE_ALL = "ws:investigation:manage_all"
PERM_WS_GRAPH_READ = "ws:graph:read"
PERM_WS_TIMELINE_READ = "ws:timeline:read"
PERM_WS_SOURCES_READ = "ws:sources:read"
PERM_WS_ANALYTICS_READ = "ws:analytics:read"
PERM_WS_AUDIT_READ = "ws:audit:read"
PERM_WS_API_KEY_MANAGE = "ws:api_key:manage"

# Permissions stripped whenever Workspace status == "archived" (read-only forensics mode)
MUTATING_WORKSPACE_PERMISSIONS: frozenset[str] = frozenset(
    {
        PERM_WS_SETTINGS_WRITE,
        PERM_WS_MEMBER_MANAGE,
        PERM_WS_CONNECTOR_WRITE,
        PERM_WS_CONNECTOR_SYNC,
        PERM_WS_INGESTION_RUN,
        PERM_WS_INVESTIGATION_CREATE,
        PERM_WS_INVESTIGATION_MANAGE_ALL,
        PERM_WS_API_KEY_MANAGE,
    }
)

_VIEWER_PERMISSIONS: frozenset[str] = frozenset(
    {
        PERM_WS_GRAPH_READ,
        PERM_WS_TIMELINE_READ,
        PERM_WS_SOURCES_READ,
        PERM_WS_ANALYTICS_READ,
        PERM_WS_INGESTION_HISTORY,
        PERM_WS_INVESTIGATION_READ_SHARED,
        # Approved Phase 3.2 rule: Viewer supports scoped read-only Q&A & summary without persistence/mutation
        PERM_WS_QUERY_EXECUTE,
        PERM_WS_SUMMARIZE_EXECUTE,
    }
)

_ANALYST_PERMISSIONS: frozenset[str] = _VIEWER_PERMISSIONS | frozenset(
    {
        PERM_WS_INVESTIGATION_CREATE,
    }
)

_WS_ADMIN_PERMISSIONS: frozenset[str] = _ANALYST_PERMISSIONS | frozenset(
    {
        PERM_WS_SETTINGS_READ,
        PERM_WS_SETTINGS_WRITE,
        PERM_WS_MEMBER_MANAGE,
        PERM_WS_CONNECTOR_READ_MASKED,
        PERM_WS_CONNECTOR_WRITE,
        PERM_WS_CONNECTOR_SYNC,
        PERM_WS_INGESTION_RUN,
        PERM_WS_INVESTIGATION_MANAGE_ALL,
        PERM_WS_AUDIT_READ,
        PERM_WS_API_KEY_MANAGE,
    }
)

_ORG_MEMBER_PERMISSIONS: frozenset[str] = frozenset({PERM_ORG_SELF_READ})

_SECURITY_AUDITOR_PERMISSIONS: frozenset[str] = _ORG_MEMBER_PERMISSIONS | frozenset(
    {
        PERM_ORG_SETTINGS_READ,
        PERM_ORG_WORKSPACE_LIST_ALL,
        PERM_ORG_AUDIT_READ,
    }
)

_ORG_ADMIN_PERMISSIONS: frozenset[str] = _SECURITY_AUDITOR_PERMISSIONS | frozenset(
    {
        PERM_ORG_SETTINGS_WRITE,
        PERM_ORG_WORKSPACE_CREATE,
        PERM_ORG_WORKSPACE_ARCHIVE,
        PERM_ORG_WORKSPACE_DELETE,
        PERM_ORG_MEMBER_INVITE,
        PERM_ORG_MEMBER_MANAGE_NON_OWNER,
        PERM_ORG_API_KEY_MANAGE,
    }
)

_ORG_OWNER_PERMISSIONS: frozenset[str] = _ORG_ADMIN_PERMISSIONS | frozenset(
    {
        PERM_ORG_IDP_MANAGE,
        PERM_ORG_DELETE,
        PERM_ORG_MEMBER_MANAGE_OWNER,
        PERM_ORG_BILLING_MANAGE,
    }
)

_PLATFORM_SUPPORT_PERMISSIONS: frozenset[str] = frozenset(
    {
        PERM_PLATFORM_HEALTH_READ,
        PERM_PLATFORM_METRICS_READ,
        PERM_PLATFORM_AUDIT_SUPPORT,
    }
)

_PLATFORM_ADMIN_PERMISSIONS: frozenset[str] = _PLATFORM_SUPPORT_PERMISSIONS | frozenset(
    {
        PERM_PLATFORM_ORG_PROVISION,
        PERM_PLATFORM_ORG_SUSPEND,
        PERM_PLATFORM_IDP_MANAGE,
        PERM_PLATFORM_QUOTA_MANAGE,
        PERM_PLATFORM_ROLE_ASSIGN,
    }
)

ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    ROLE_PLATFORM_ADMIN: _PLATFORM_ADMIN_PERMISSIONS,
    ROLE_PLATFORM_SUPPORT: _PLATFORM_SUPPORT_PERMISSIONS,
    ROLE_ORG_OWNER: _ORG_OWNER_PERMISSIONS,
    ROLE_ORG_ADMIN: _ORG_ADMIN_PERMISSIONS,
    ROLE_SECURITY_AUDITOR: _SECURITY_AUDITOR_PERMISSIONS,
    ROLE_ORG_MEMBER: _ORG_MEMBER_PERMISSIONS,
    ROLE_WS_ADMIN: _WS_ADMIN_PERMISSIONS,
    ROLE_ANALYST: _ANALYST_PERMISSIONS,
    ROLE_VIEWER: _VIEWER_PERMISSIONS,
}

# Legacy API key transition bundle (restricted strictly to default-workspace; zero org/platform rights)
LEGACY_API_KEY_PERMISSIONS: frozenset[str] = _WS_ADMIN_PERMISSIONS


def log_authz_event(
    *,
    action: str,
    decision: str,
    principal_id: str,
    principal_type: str,
    org_id: str | None = None,
    workspace_id: str | None = None,
    permission: str | None = None,
    reason: str | None = None,
    correlation_id: str | None = None,
) -> None:
    """Emit structured authorization / security audit logs without leaking secrets or tokens."""
    audit_logger.info(
        "authz action=%s decision=%s principal_type=%s org=%s ws=%s perm=%s",
        action,
        decision,
        principal_type,
        org_id or "-",
        workspace_id or "-",
        permission or "-",
        extra={
            "event": "authz.decision",
            "context": {
                "action": action,
                "decision": decision,
                "principal_id": principal_id,
                "principal_type": principal_type,
                "org_id": org_id,
                "workspace_id": workspace_id,
                "permission": permission,
                "reason": reason,
                "correlation_id": correlation_id,
            },
        },
    )
    with _audit_sink_lock:
        sink = _audit_sink
    if sink is not None:
        try:
            sink(
                {
                    "action": action,
                    "outcome": decision,
                    "actor_principal_id": principal_id,
                    "actor_type": principal_type,
                    "org_id": org_id,
                    "workspace_id": workspace_id,
                    "resource_type": "authz",
                    "resource_id": permission or "",
                    "correlation_id": correlation_id,
                    "metadata": {"permission": permission, "reason": reason},
                }
            )
        except Exception as exc:
            audit_logger.error(
                "Audit sink persistence failed: %s",
                type(exc).__name__,
                exc_info=True,
                extra={
                    "event": "audit.persistence.failed",
                    "context": {
                        "action": action,
                        "org_id": org_id,
                        "workspace_id": workspace_id,
                        "error_type": type(exc).__name__,
                    },
                },
            )


def log_tenant_event(
    *,
    action: str,
    decision: str = "allow",
    tenant_context: TenantContext | None = None,
    org_id: str | None = None,
    workspace_id: str | None = None,
    permission: str | None = None,
    reason: str | None = None,
) -> None:
    """Emit structured authorization/security audit log deriving actor & tenant fields from TenantContext."""
    log_authz_event(
        action=action,
        decision=decision,
        principal_id=tenant_context.principal_id if tenant_context is not None else "system",
        principal_type=tenant_context.principal_type if tenant_context is not None else "service_account",
        org_id=org_id or (tenant_context.org_id if tenant_context is not None else None),
        workspace_id=workspace_id or (tenant_context.workspace_id if tenant_context is not None else None),
        permission=permission,
        reason=reason,
        correlation_id=tenant_context.correlation_id if tenant_context is not None else None,
    )


class RBACService:
    """Centralized role validation and least-privilege permission evaluator."""

    @staticmethod
    def validate_role_name(role: str, *, allowed_set: Iterable[str]) -> str:
        if role not in allowed_set:
            raise ValueError(f"Unsupported role name: {role!r}")
        return role

    @classmethod
    def evaluate_platform_permissions(cls, platform_role: str | None) -> frozenset[str]:
        """Evaluate strictly platform-plane permissions for a user's platform role."""
        if not platform_role:
            return frozenset()
        cls.validate_role_name(platform_role, allowed_set=PLATFORM_ROLES)
        return ROLE_PERMISSIONS[platform_role]

    @classmethod
    def evaluate_org_permissions(
        cls,
        org_role: str | None,
        *,
        org_status: str = "active",
    ) -> frozenset[str]:
        """Evaluate strictly organization-plane permissions (never mixing platform roles)."""
        if org_status != "active" or not org_role:
            return frozenset()
        cls.validate_role_name(org_role, allowed_set=ORG_ROLES)
        return ROLE_PERMISSIONS[org_role]

    @classmethod
    def evaluate_workspace_permissions(
        cls,
        ws_role: str | None,
        *,
        org_status: str = "active",
        workspace_status: str = "active",
    ) -> frozenset[str]:
        """Evaluate strictly workspace-plane permissions (enforcing archived read-only restrictions)."""
        if org_status != "active" or not ws_role or workspace_status not in {"active", "archived"}:
            return frozenset()
        cls.validate_role_name(ws_role, allowed_set=WORKSPACE_ROLES)
        ws_perms = set(ROLE_PERMISSIONS[ws_role])
        if workspace_status == "archived":
            ws_perms -= MUTATING_WORKSPACE_PERMISSIONS
        return frozenset(ws_perms)

    @classmethod
    def evaluate_effective_permissions(
        cls,
        *,
        platform_role: str | None = None,
        org_role: str | None = None,
        ws_role: str | None = None,
        org_status: str = "active",
        workspace_status: str = "active",
        extra_permissions: Iterable[str] = (),
    ) -> frozenset[str]:
        """Evaluate permissions strictly within the target control/data scope without leaking platform rights."""
        granted: set[str] = set()

        if ws_role:
            granted.update(
                cls.evaluate_workspace_permissions(
                    ws_role,
                    org_status=org_status,
                    workspace_status=workspace_status,
                )
            )
        elif org_role:
            granted.update(
                cls.evaluate_org_permissions(
                    org_role,
                    org_status=org_status,
                )
            )
        elif platform_role:
            granted.update(cls.evaluate_platform_permissions(platform_role))

        granted.update(extra_permissions)
        return frozenset(granted)

    @classmethod
    def build_tenant_context(
        cls,
        *,
        org_id: str,
        workspace_id: str,
        principal_id: str,
        principal_type: str,
        platform_role: str | None = None,  # ignored for tenant scope isolation
        org_role: str | None = None,
        ws_role: str | None = None,
        org_status: str = "active",
        workspace_status: str = "active",
        correlation_id: str = "req-unknown",
        explicit_permissions: frozenset[str] | None = None,
    ) -> TenantContext:
        del platform_role  # platform capabilities never belong in workspace TenantContext
        perms = (
            explicit_permissions
            if explicit_permissions is not None
            else cls.evaluate_workspace_permissions(
                ws_role,
                org_status=org_status,
                workspace_status=workspace_status,
            )
        )
        effective_ws_role = ws_role or "none"
        acl_hash = compute_acl_scope_hash(
            org_id=org_id,
            workspace_id=workspace_id,
            principal_id=principal_id,
            ws_role=effective_ws_role,
            permissions=perms,
        )
        return TenantContext(
            org_id=org_id,
            workspace_id=workspace_id,
            principal_id=principal_id,
            principal_type=principal_type,  # type: ignore[arg-type]
            org_role=org_role,
            ws_role=effective_ws_role,
            permissions=perms,
            correlation_id=correlation_id,
            acl_scope_hash=acl_hash,
        )

    @classmethod
    def authorize_platform_org_owner_assignment(
        cls,
        *,
        actor_permissions: frozenset[str],
    ) -> None:
        """Authorize bootstrapping/assigning an Organization Owner strictly from platform scope."""
        if PERM_PLATFORM_ROLE_ASSIGN not in actor_permissions:
            raise PermissionError("Platform role assignment permission is required.")

    @classmethod
    def authorize_org_role_assignment(
        cls,
        *,
        actor_permissions: frozenset[str],
        actor_org_id: str | None,
        target_org_id: str,
        target_role: str,
    ) -> None:
        cls.validate_role_name(target_role, allowed_set=ORG_ROLES)
        if actor_org_id != target_org_id:
            raise PermissionError("Cannot assign organization roles outside your authorized organization.")
        if target_role == ROLE_ORG_OWNER:
            if PERM_ORG_MEMBER_MANAGE_OWNER not in actor_permissions:
                raise PermissionError("Only Organization Owner may grant Organization Owner via organization routes.")
        elif (
            PERM_ORG_MEMBER_MANAGE_NON_OWNER not in actor_permissions
            and PERM_ORG_MEMBER_MANAGE_OWNER not in actor_permissions
        ):
            raise PermissionError("Insufficient organization membership management permissions.")

        target_perms = ROLE_PERMISSIONS[target_role]
        # Prevent non-owner callers from granting permissions outside their own Org permission envelope
        if not target_perms.issubset(actor_permissions):
            raise PermissionError("Privilege escalation denied: target role exceeds caller permissions.")

    @classmethod
    def authorize_workspace_role_assignment(
        cls,
        *,
        actor_permissions: frozenset[str],
        actor_workspace_id: str | None,
        actor_org_id: str | None,
        target_workspace_id: str,
        target_org_id: str,
        target_role: str,
    ) -> None:
        cls.validate_role_name(target_role, allowed_set=WORKSPACE_ROLES)
        if actor_org_id != target_org_id:
            raise PermissionError("Cross-organization workspace role assignment is prohibited.")

        has_org_ws_mgmt = PERM_ORG_MEMBER_MANAGE_NON_OWNER in actor_permissions or PERM_ORG_MEMBER_MANAGE_OWNER in actor_permissions
        has_ws_mgmt = PERM_WS_MEMBER_MANAGE in actor_permissions and actor_workspace_id == target_workspace_id
        if not (has_org_ws_mgmt or has_ws_mgmt):
            raise PermissionError("Insufficient permissions to manage memberships for this workspace.")
