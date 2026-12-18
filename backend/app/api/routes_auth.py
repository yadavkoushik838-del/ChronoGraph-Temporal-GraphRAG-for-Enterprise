from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from app.api.deps import (
    get_graph_store,
    get_identity_store,
    get_revocation_store,
    get_services,
    require_org_permission,
    require_permission,
    require_platform_permission,
    resolve_request_principal,
)
from app.auth import (
    PERM_ORG_MEMBER_MANAGE_NON_OWNER,
    PERM_ORG_MEMBER_MANAGE_OWNER,
    PERM_ORG_WORKSPACE_ARCHIVE,
    PERM_ORG_WORKSPACE_CREATE,
    PERM_ORG_WORKSPACE_LIST_ALL,
    PERM_PLATFORM_HEALTH_READ,
    PERM_PLATFORM_ORG_PROVISION,
    PERM_PLATFORM_ORG_SUSPEND,
    PERM_WS_MEMBER_MANAGE,
    ROLE_ORG_OWNER,
    IdentityStore,
    RBACService,
    TenantContext,
    TokenRevocationStore,
    log_authz_event,
)
from app.config import settings
from app.graph.neo4j_store import GraphStore
from app.observability import get_correlation_id
from app.security import ResolvedPrincipal
from app.services.container import ServiceContainer

router = APIRouter(prefix="/api/v1", tags=["identity-and-rbac"])


class OrgProvisionRequest(BaseModel):
    slug: str = Field(min_length=2, max_length=64)
    name: str = Field(min_length=1, max_length=160)
    org_id: str | None = None
    allowed_oidc_issuer: str | None = None
    allowed_entra_tid: str | None = None


class StatusChangeRequest(BaseModel):
    status: Literal["active", "suspended", "archived", "pending_deletion", "deleted"]


class WorkspaceCreateRequest(BaseModel):
    slug: str = Field(min_length=2, max_length=64)
    name: str = Field(min_length=1, max_length=160)
    workspace_id: str | None = None
    classification: Literal["standard", "restricted", "incident"] = "standard"


class OrgMembershipAssignRequest(BaseModel):
    user_id: str = Field(min_length=1, max_length=64)
    org_role: str = Field(min_length=2, max_length=64)
    status: Literal["active", "suspended", "removed"] = "active"


class WorkspaceMembershipAssignRequest(BaseModel):
    user_id: str = Field(min_length=1, max_length=64)
    ws_role: str = Field(min_length=2, max_length=64)
    status: Literal["active", "removed"] = "active"


class TokenRevokeRequest(BaseModel):
    jti: str = Field(min_length=1, max_length=256)
    exp: float | None = None


@router.get("/auth/me")
def get_current_identity(
    principal: ResolvedPrincipal = Depends(resolve_request_principal),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    """Return strictly server-resolved identity, organizations, and workspaces."""
    if principal.principal_type == "api_key":
        return {
            "authenticated": True,
            "principal_id": principal.principal_id,
            "principal_type": "api_key",
            "user": None,
            "scoped_workspace_id": settings.default_workspace_id,
            "organizations": [],
            "workspaces": [],
            "correlation_id": get_correlation_id(),
        }

    if principal.principal_type == "dev_bypass":
        return {
            "authenticated": True,
            "principal_id": "dev-bypass",
            "principal_type": "dev_bypass",
            "user": None,
            "scoped_workspace_id": settings.default_workspace_id,
            "organizations": [
                {
                    "org_id": settings.default_org_id,
                    "org_role": "Organization Owner",
                }
            ],
            "workspaces": [
                {
                    "org_id": settings.default_org_id,
                    "workspace_id": settings.default_workspace_id,
                    "ws_role": "Workspace Administrator",
                }
            ],
            "correlation_id": get_correlation_id(),
        }

    user = principal.user
    assert user is not None
    orgs = identity_store.list_user_org_memberships(user["user_id"])
    workspaces = identity_store.list_user_workspace_memberships(user["user_id"])
    return {
        "authenticated": True,
        "principal_id": user["user_id"],
        "principal_type": "user",
        "user": {
            "user_id": user["user_id"],
            "oidc_issuer": user["oidc_issuer"],
            "oidc_sub": user["oidc_sub"],
            "email": user.get("email"),
            "display_name": user.get("display_name"),
            "platform_role": user.get("platform_role"),
            "status": user.get("status"),
        },
        "organizations": orgs,
        "workspaces": workspaces,
        "correlation_id": get_correlation_id(),
    }


@router.post("/auth/tokens/revoke")
def revoke_access_token(
    body: TokenRevokeRequest,
    principal: ResolvedPrincipal = Depends(resolve_request_principal),
    revocation_store: TokenRevocationStore = Depends(get_revocation_store),
) -> dict[str, Any]:
    if principal.principal_type == "api_key":
        raise HTTPException(
            status_code=403,
            detail="Legacy static API key cannot invoke user token revocation.",
        )
    if principal.principal_type == "user":
        own_jti = principal.token_claims.jti if principal.token_claims else None
        platform_role = (principal.user or {}).get("platform_role")
        if own_jti != body.jti and platform_role != "Platform Administrator":
            raise HTTPException(
                status_code=403,
                detail="Only Platform Administrator may revoke another session's token.",
            )
    revocation_store.revoke_token(body.jti, exp=body.exp)
    log_authz_event(
        action="revoke_token",
        decision="allow",
        principal_id=principal.principal_id,
        principal_type=principal.principal_type,
        correlation_id=get_correlation_id(),
    )
    return {"revoked": True, "jti": body.jti}


@router.get("/platform/health-summary")
def platform_health_summary(
    principal: ResolvedPrincipal = Depends(require_platform_permission(PERM_PLATFORM_HEALTH_READ)),
    graph_store: GraphStore = Depends(get_graph_store),
    services: ServiceContainer = Depends(get_services),
) -> dict[str, Any]:
    """Restricted, audited control-plane telemetry for Platform Support and Platform Administrator."""
    totals = graph_store.get_health_totals()
    return {
        "probe": "platform_control_plane",
        "actor_id": principal.principal_id,
        "neo4j_available": graph_store.available,
        "storage_mode": "neo4j" if graph_store.available else "demo_in_memory",
        "totals": totals,
        "oidc_configured": bool(services.oidc_authenticator and services.oidc_authenticator.is_configured()),
    }


@router.post("/platform/orgs")
def provision_organization(
    req: OrgProvisionRequest,
    principal: ResolvedPrincipal = Depends(require_platform_permission(PERM_PLATFORM_ORG_PROVISION)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    org = identity_store.create_organization(
        slug=req.slug,
        name=req.name,
        org_id=req.org_id,
        allowed_oidc_issuer=req.allowed_oidc_issuer,
        allowed_entra_tid=req.allowed_entra_tid,
    )
    log_authz_event(
        action="org_provisioned",
        decision="allow",
        principal_id=principal.principal_id,
        principal_type=principal.principal_type,
        org_id=org["org_id"],
        correlation_id=get_correlation_id(),
    )
    return org


@router.patch("/platform/orgs/{org_id}/status")
def update_org_status(
    org_id: str,
    req: StatusChangeRequest,
    principal: ResolvedPrincipal = Depends(require_platform_permission(PERM_PLATFORM_ORG_SUSPEND)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    if req.status not in {"active", "suspended", "pending_deletion", "deleted"}:
        raise HTTPException(status_code=400, detail=f"Invalid organization status: {req.status!r}")
    updated = identity_store.update_organization_status(org_id, req.status)
    if updated is None:
        raise HTTPException(status_code=404, detail="Organization not found.")
    log_authz_event(
        action="org_status_updated",
        decision="allow",
        principal_id=principal.principal_id,
        principal_type=principal.principal_type,
        org_id=org_id,
        reason=f"status={req.status}",
        correlation_id=get_correlation_id(),
    )
    return updated


@router.get("/orgs/{org_id}/workspaces")
def list_org_workspaces(
    org_id: str,
    _org_ctx: dict[str, Any] = Depends(require_org_permission(PERM_ORG_WORKSPACE_LIST_ALL)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    return {"org_id": org_id, "workspaces": identity_store.list_org_workspaces(org_id)}


@router.post("/orgs/{org_id}/workspaces")
def create_org_workspace(
    org_id: str,
    req: WorkspaceCreateRequest,
    _org_ctx: dict[str, Any] = Depends(require_org_permission(PERM_ORG_WORKSPACE_CREATE)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    return identity_store.create_workspace(
        org_id=org_id,
        slug=req.slug,
        name=req.name,
        workspace_id=req.workspace_id,
        classification=req.classification,
    )


@router.patch("/orgs/{org_id}/workspaces/{workspace_id}/status")
def update_workspace_status(
    org_id: str,
    workspace_id: str,
    req: StatusChangeRequest,
    _org_ctx: dict[str, Any] = Depends(require_org_permission(PERM_ORG_WORKSPACE_ARCHIVE)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    if req.status not in {"active", "archived", "pending_deletion", "deleted"}:
        raise HTTPException(status_code=400, detail=f"Invalid workspace status: {req.status!r}")
    ws = identity_store.get_workspace(workspace_id)
    if ws is None or ws.get("org_id") != org_id:
        raise HTTPException(status_code=404, detail="Workspace not found in organization.")
    updated = identity_store.update_workspace_status(workspace_id, req.status)
    return updated  # type: ignore[return-value]


@router.post("/orgs/{org_id}/memberships")
def assign_org_membership(
    org_id: str,
    req: OrgMembershipAssignRequest,
    org_ctx: dict[str, Any] = Depends(require_org_permission(PERM_ORG_MEMBER_MANAGE_NON_OWNER)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    principal: ResolvedPrincipal = org_ctx["principal"]
    actor_perms: frozenset[str] = org_ctx["permissions"]
    RBACService.authorize_org_role_assignment(
        actor_permissions=actor_perms,
        actor_org_id=org_ctx["organization"]["org_id"],
        target_org_id=org_id,
        target_role=req.org_role,
    )
    existing = identity_store.get_org_membership(org_id, req.user_id)
    if existing and existing.get("org_role") == ROLE_ORG_OWNER and PERM_ORG_MEMBER_MANAGE_OWNER not in actor_perms:
        raise HTTPException(
            status_code=403,
            detail="Only Organization Owner may modify an existing Organization Owner membership.",
        )
    res = identity_store.upsert_org_membership(
        org_id=org_id,
        user_id=req.user_id,
        org_role=req.org_role,
        status=req.status,
        invited_by=principal.principal_id,
    )
    log_authz_event(
        action="org_membership_assigned",
        decision="allow",
        principal_id=principal.principal_id,
        principal_type=principal.principal_type,
        org_id=org_id,
        reason=f"target={req.user_id} role={req.org_role} status={req.status}",
        correlation_id=get_correlation_id(),
    )
    return res


@router.delete("/orgs/{org_id}/memberships/{user_id}")
def revoke_org_membership(
    org_id: str,
    user_id: str,
    org_ctx: dict[str, Any] = Depends(require_org_permission(PERM_ORG_MEMBER_MANAGE_NON_OWNER)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    principal: ResolvedPrincipal = org_ctx["principal"]
    actor_perms: frozenset[str] = org_ctx["permissions"]
    existing = identity_store.get_org_membership(org_id, user_id)
    if existing is None:
        raise HTTPException(status_code=404, detail="Organization membership not found.")
    if existing.get("org_role") == ROLE_ORG_OWNER and PERM_ORG_MEMBER_MANAGE_OWNER not in actor_perms:
        raise HTTPException(
            status_code=403,
            detail="Only Organization Owner may remove an Organization Owner membership.",
        )
    res = identity_store.deactivate_org_membership(org_id, user_id)
    log_authz_event(
        action="org_membership_revoked",
        decision="allow",
        principal_id=principal.principal_id,
        principal_type=principal.principal_type,
        org_id=org_id,
        reason=f"target={user_id}",
        correlation_id=get_correlation_id(),
    )
    return {"deactivated": True, "membership": res}


@router.post("/workspaces/{workspace_id}/memberships")
def assign_workspace_membership(
    workspace_id: str,
    req: WorkspaceMembershipAssignRequest,
    ctx: TenantContext = Depends(require_permission(PERM_WS_MEMBER_MANAGE)),
    identity_store: IdentityStore = Depends(get_identity_store),
) -> dict[str, Any]:
    ws = identity_store.get_workspace(workspace_id)
    if ws is None or ws.get("org_id") != ctx.org_id:
        raise HTTPException(status_code=403, detail="Cross-organization workspace modification is prohibited.")
    RBACService.authorize_workspace_role_assignment(
        actor_permissions=ctx.permissions,
        actor_workspace_id=ctx.workspace_id,
        actor_org_id=ctx.org_id,
        target_workspace_id=workspace_id,
        target_org_id=ctx.org_id,
        target_role=req.ws_role,
    )
    res = identity_store.upsert_workspace_membership(
        org_id=ctx.org_id,
        workspace_id=workspace_id,
        user_id=req.user_id,
        ws_role=req.ws_role,
        status=req.status,
    )
    log_authz_event(
        action="ws_membership_assigned",
        decision="allow",
        principal_id=ctx.principal_id,
        principal_type=ctx.principal_type,
        org_id=ctx.org_id,
        workspace_id=workspace_id,
        reason=f"target={req.user_id} role={req.ws_role} status={req.status}",
        correlation_id=ctx.correlation_id,
    )
    return res
