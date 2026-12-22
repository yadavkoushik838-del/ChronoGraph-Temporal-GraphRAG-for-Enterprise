from __future__ import annotations

from typing import Any, Callable, Coroutine

import anyio
from fastapi import Depends, HTTPException, Request

from app.ai_gateway import AIGateway, AIUsageMeterStore
from app.auth import (
    LEGACY_API_KEY_PERMISSIONS,
    PERM_ORG_MEMBER_MANAGE_NON_OWNER,
    PERM_ORG_MEMBER_MANAGE_OWNER,
    PERM_WS_MEMBER_MANAGE,
    ROLE_ORG_OWNER,
    ROLE_WS_ADMIN,
    IdentityStore,
    OIDCAuthenticator,
    RBACService,
    TenantContext,
    TokenRevocationStore,
    enforce_default_workspace_data_plane,
    log_authz_event,
    set_current_tenant_context,
)
from app.config import settings
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.evaluation import EvaluationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.investigations import InvestigationWorkspaceStore
from app.observability import MetricsRegistry, get_correlation_id
from app.retrieval.embeddings import VectorIndexStore
from app.security import ResolvedPrincipal, authenticate_request, is_production_env
from app.services.container import ServiceContainer, build_services, validate_runtime_security
from app.workers.store import BackgroundJobStore


def get_services(request: Request) -> ServiceContainer:
    """Resolve the app-scoped ServiceContainer from FastAPI app.state."""
    validate_runtime_security()
    services = getattr(request.app.state, "services", None)
    if services is None:
        services = build_services()
        request.app.state.services = services
    return services


def get_graph_store(services: ServiceContainer = Depends(get_services)) -> GraphStore:
    return services.graph_store


def get_conversation_store(
    services: ServiceContainer = Depends(get_services),
) -> ConversationStore:
    return services.conversations


def get_ollama_manager(
    services: ServiceContainer = Depends(get_services),
) -> OllamaClientManager:
    return services.ollama_manager


def get_connector_manager(
    services: ServiceContainer = Depends(get_services),
) -> ConnectorManager:
    return services.connector_manager


def get_metrics(
    services: ServiceContainer = Depends(get_services),
) -> MetricsRegistry:
    return services.metrics


def get_identity_store(
    services: ServiceContainer = Depends(get_services),
) -> IdentityStore:
    assert services.identity_store is not None
    return services.identity_store


def get_oidc_authenticator(
    services: ServiceContainer = Depends(get_services),
) -> OIDCAuthenticator:
    assert services.oidc_authenticator is not None
    return services.oidc_authenticator


def get_revocation_store(
    services: ServiceContainer = Depends(get_services),
) -> TokenRevocationStore:
    assert services.revocation_store is not None
    return services.revocation_store


def get_vector_store(
    services: ServiceContainer = Depends(get_services),
) -> VectorIndexStore:
    assert services.vector_store is not None
    return services.vector_store


def get_job_store(
    services: ServiceContainer = Depends(get_services),
) -> BackgroundJobStore:
    assert services.job_store is not None
    return services.job_store


def get_ai_usage_store(
    services: ServiceContainer = Depends(get_services),
) -> AIUsageMeterStore:
    assert services.ai_usage_store is not None
    return services.ai_usage_store


def get_ai_gateway(
    services: ServiceContainer = Depends(get_services),
) -> AIGateway:
    assert services.ai_gateway is not None
    return services.ai_gateway


def get_evaluation_store(
    services: ServiceContainer = Depends(get_services),
) -> EvaluationStore:
    assert services.evaluation_store is not None
    return services.evaluation_store


def get_investigation_store(
    services: ServiceContainer = Depends(get_services),
) -> InvestigationWorkspaceStore:
    assert services.investigation_store is not None
    return services.investigation_store


def _ensure_production_auth_configured(request: Request) -> ServiceContainer:
    """Resolve ServiceContainer for protected routes, failing with HTTP 503 if prod auth is unconfigured."""
    oidc_configured = bool((settings.oidc_issuer_url or "").strip())
    api_key_ready = bool((settings.chronograph_api_key or "").strip() and settings.legacy_api_key_migration)
    auth_mode = (settings.auth_mode or "auto").strip().lower()
    if is_production_env():
        if auth_mode == "dev_bypass":
            raise HTTPException(
                status_code=503,
                detail="AUTH_MODE=dev_bypass is strictly prohibited in production mode.",
            )
        if auth_mode == "oidc" and not oidc_configured:
            raise HTTPException(
                status_code=503,
                detail="OIDC authentication is required when AUTH_MODE=oidc in production mode.",
            )
        if auth_mode == "legacy_api_key" and not api_key_ready:
            raise HTTPException(
                status_code=503,
                detail="Legacy API key authentication is not configured for production mode.",
            )
        if not api_key_ready and not oidc_configured:
            raise HTTPException(
                status_code=503,
                detail="API authentication is not configured for production mode.",
            )
    return get_services(request)


def resolve_request_principal(
    request: Request,
) -> ResolvedPrincipal:
    services = _ensure_production_auth_configured(request)
    return authenticate_request(request, services)


def _enforce_org_identity_pinning(
    *,
    org: dict[str, Any],
    user: dict[str, Any],
    principal: ResolvedPrincipal,
    action: str,
    permission: str | None,
    cid: str,
    workspace_id: str | None = None,
) -> None:
    """Enforce allowed OIDC issuer and Entra ID tenant pinning consistently across org & workspace routes."""
    allowed_issuer = (org.get("allowed_oidc_issuer") or "").strip().rstrip("/")
    if allowed_issuer and user.get("oidc_issuer") != allowed_issuer:
        log_authz_event(
            action=action,
            decision="deny",
            principal_id=user["user_id"],
            principal_type="user",
            org_id=org["org_id"],
            workspace_id=workspace_id,
            permission=permission,
            reason="org_issuer_mismatch",
            correlation_id=cid,
        )
        raise HTTPException(status_code=403, detail="OIDC issuer is not permitted for this organization.")

    allowed_tid = (org.get("allowed_entra_tid") or "").strip()
    if allowed_tid:
        token_tid = (
            (principal.token_claims.tid or "").strip()
            if principal.token_claims is not None
            else ""
        )
        if token_tid != allowed_tid:
            log_authz_event(
                action=action,
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org["org_id"],
                workspace_id=workspace_id,
                permission=permission,
                reason="org_entra_tid_mismatch",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail="External tenant ID does not match organization policy.")


def _resolve_workspace_tenant_context(
    request: Request,
    services: ServiceContainer,
    *,
    required_permission: str | None = None,
    enforce_data_plane: bool = True,
) -> TenantContext:
    principal = authenticate_request(request, services)
    identity_store = services.identity_store
    assert identity_store is not None
    cid = get_correlation_id() or "req-unknown"
    workspace_id = (request.path_params.get("workspace_id") or settings.default_workspace_id).strip()

    if principal.principal_type == "api_key":
        if not settings.legacy_api_key_migration:
            raise HTTPException(
                status_code=403,
                detail="Legacy static API key authentication is disabled.",
            )
        if workspace_id != settings.default_workspace_id:
            log_authz_event(
                action="workspace_access",
                decision="deny",
                principal_id=principal.principal_id,
                principal_type="api_key",
                workspace_id=workspace_id,
                permission=required_permission,
                reason="legacy_key_cross_workspace_denied",
                correlation_id=cid,
            )
            raise HTTPException(
                status_code=403,
                detail="Legacy static API key is restricted to the default transition workspace.",
            )
        ws = identity_store.get_workspace(workspace_id)
        org = identity_store.get_organization(ws["org_id"]) if ws else identity_store.get_organization(settings.default_org_id)
        if ws is None or ws.get("status") not in {"active", "archived"} or org is None or org.get("status") != "active":
            raise HTTPException(status_code=403, detail="Default workspace or organization is inactive.")
        perms = LEGACY_API_KEY_PERMISSIONS
        if ws.get("status") == "archived":
            from app.auth.rbac import MUTATING_WORKSPACE_PERMISSIONS

            perms = perms - MUTATING_WORKSPACE_PERMISSIONS
        ctx = RBACService.build_tenant_context(
            org_id=org["org_id"],
            workspace_id=ws["workspace_id"],
            principal_id="legacy-api-key",
            principal_type="api_key",
            org_role=None,
            ws_role=ROLE_WS_ADMIN,
            org_status=org["status"],
            workspace_status=ws["status"],
            correlation_id=cid,
            explicit_permissions=perms,
        )
    elif principal.principal_type == "dev_bypass":
        if is_production_env():
            raise HTTPException(status_code=503, detail="Development bypass is prohibited in production.")
        if workspace_id != settings.default_workspace_id:
            raise HTTPException(
                status_code=403,
                detail="Development bypass only authorizes the default workspace; authenticate to access other workspaces.",
            )
        ws = identity_store.get_workspace(workspace_id)
        org = identity_store.get_organization(ws["org_id"]) if ws else None
        if ws is None or ws.get("status") not in {"active", "archived"} or org is None or org.get("status") != "active":
            raise HTTPException(status_code=403, detail="Default workspace or organization is inactive.")
        ctx = RBACService.build_tenant_context(
            org_id=org["org_id"],
            workspace_id=ws["workspace_id"],
            principal_id="dev-bypass",
            principal_type="dev_bypass",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_WS_ADMIN,
            org_status=org["status"],
            workspace_status=ws["status"],
            correlation_id=cid,
        )
    else:
        user = principal.user
        assert user is not None
        bundle = identity_store.resolve_user_workspace_bundle(user["user_id"], workspace_id)
        ws = bundle["workspace"]
        org = bundle["organization"]
        org_mem = bundle["org_membership"]
        ws_mem = bundle["ws_membership"]

        if ws is None or ws.get("status") not in {"active", "archived"} or org is None or org.get("status") != "active":
            log_authz_event(
                action="workspace_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org["org_id"] if org else None,
                workspace_id=workspace_id,
                permission=required_permission,
                reason="inactive_or_missing_tenant",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail="Access denied for requested workspace.")

        _enforce_org_identity_pinning(
            org=org,
            user=user,
            principal=principal,
            action="workspace_access",
            permission=required_permission,
            cid=cid,
            workspace_id=workspace_id,
        )

        if org_mem is None or org_mem.get("status") != "active":
            log_authz_event(
                action="workspace_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org["org_id"],
                workspace_id=workspace_id,
                permission=required_permission,
                reason="missing_or_inactive_org_membership",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail="Access denied for requested workspace.")

        if ws_mem is None or ws_mem.get("status") != "active":
            log_authz_event(
                action="workspace_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org["org_id"],
                workspace_id=workspace_id,
                permission=required_permission,
                reason="missing_or_inactive_workspace_membership",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail="Access denied for requested workspace.")

        ctx = RBACService.build_tenant_context(
            org_id=org["org_id"],
            workspace_id=ws["workspace_id"],
            principal_id=user["user_id"],
            principal_type="user",
            org_role=org_mem["org_role"],
            ws_role=ws_mem["ws_role"],
            org_status=org["status"],
            workspace_status=ws["status"],
            correlation_id=cid,
        )

    if required_permission and not ctx.has_permission(required_permission):
        log_authz_event(
            action="permission_check",
            decision="deny",
            principal_id=ctx.principal_id,
            principal_type=ctx.principal_type,
            org_id=ctx.org_id,
            workspace_id=ctx.workspace_id,
            permission=required_permission,
            reason="insufficient_permissions",
            correlation_id=cid,
        )
        raise HTTPException(
            status_code=403,
            detail=f"Permission denied: missing {required_permission}.",
        )

    if enforce_data_plane and ctx.workspace_id != settings.default_workspace_id:
        if not getattr(settings, "multi_tenant_data_plane_enabled", False):
            log_authz_event(
                action="data_plane_guard",
                decision="deny",
                principal_id=ctx.principal_id,
                principal_type=ctx.principal_type,
                org_id=ctx.org_id,
                workspace_id=ctx.workspace_id,
                permission=required_permission,
                reason="non_default_workspace_not_partitioned",
                correlation_id=cid,
            )
        enforce_default_workspace_data_plane(
            ctx,
            default_workspace_id=settings.default_workspace_id,
        )

    return ctx


def _resolve_workspace_membership_manager_context(
    request: Request,
    services: ServiceContainer,
) -> TenantContext:
    """Resolve control-plane authorization for workspace membership management (Org Admin/Owner OR WS Admin)."""
    principal = authenticate_request(request, services)
    if principal.principal_type in {"api_key", "dev_bypass"}:
        return _resolve_workspace_tenant_context(
            request,
            services,
            required_permission=PERM_WS_MEMBER_MANAGE,
            enforce_data_plane=False,
        )

    identity_store = services.identity_store
    assert identity_store is not None
    cid = get_correlation_id() or "req-unknown"
    workspace_id = (request.path_params.get("workspace_id") or settings.default_workspace_id).strip()
    user = principal.user
    assert user is not None

    bundle = identity_store.resolve_user_workspace_bundle(user["user_id"], workspace_id)
    ws = bundle["workspace"]
    org = bundle["organization"]
    org_mem = bundle["org_membership"]
    ws_mem = bundle["ws_membership"]

    if ws is None or ws.get("status") != "active" or org is None or org.get("status") != "active":
        raise HTTPException(status_code=403, detail="Workspace membership management denied.")

    _enforce_org_identity_pinning(
        org=org,
        user=user,
        principal=principal,
        action="ws_membership_manage_auth",
        permission=PERM_WS_MEMBER_MANAGE,
        cid=cid,
        workspace_id=workspace_id,
    )

    if org_mem is None or org_mem.get("status") != "active":
        raise HTTPException(status_code=403, detail="Workspace membership management denied.")

    org_perms = RBACService.evaluate_org_permissions(
        org_mem["org_role"],
        org_status=org["status"],
    )
    active_ws_role = ws_mem["ws_role"] if ws_mem is not None and ws_mem.get("status") == "active" else None
    ws_perms = RBACService.evaluate_workspace_permissions(
        active_ws_role,
        org_status=org["status"],
        workspace_status=ws["status"],
    )
    combined_tenant_perms = org_perms | ws_perms
    can_manage = (
        PERM_WS_MEMBER_MANAGE in ws_perms
        or PERM_ORG_MEMBER_MANAGE_NON_OWNER in org_perms
        or PERM_ORG_MEMBER_MANAGE_OWNER in org_perms
    )
    if not can_manage:
        log_authz_event(
            action="ws_membership_manage_auth",
            decision="deny",
            principal_id=user["user_id"],
            principal_type="user",
            org_id=org["org_id"],
            workspace_id=workspace_id,
            permission=PERM_WS_MEMBER_MANAGE,
            reason="insufficient_org_or_ws_permissions",
            correlation_id=cid,
        )
        raise HTTPException(status_code=403, detail="Permission denied: missing workspace membership management rights.")

    return RBACService.build_tenant_context(
        org_id=org["org_id"],
        workspace_id=ws["workspace_id"],
        principal_id=user["user_id"],
        principal_type="user",
        org_role=org_mem["org_role"],
        ws_role=active_ws_role or "none",
        org_status=org["status"],
        workspace_status=ws["status"],
        correlation_id=cid,
        explicit_permissions=combined_tenant_perms,
    )


def require_workspace_membership_manager() -> Callable[..., Coroutine[Any, Any, TenantContext]]:
    """Dependency authorizing Workspace Admins OR parent Org Owners/Admins on workspace membership routes."""

    async def _dependency(request: Request) -> TenantContext:
        services = await anyio.to_thread.run_sync(lambda: _ensure_production_auth_configured(request))
        ctx = await anyio.to_thread.run_sync(
            lambda: _resolve_workspace_membership_manager_context(request, services)
        )
        request.state.tenant_context = ctx
        set_current_tenant_context(ctx)
        return ctx

    return _dependency


def require_permission(
    permission: str,
    *,
    enforce_data_plane: bool = True,
) -> Callable[..., Coroutine[Any, Any, TenantContext]]:
    """FastAPI dependency enforcing authenticated TenantContext + specific RBAC permission."""

    async def _dependency(request: Request) -> TenantContext:
        services = await anyio.to_thread.run_sync(lambda: _ensure_production_auth_configured(request))
        ctx = await anyio.to_thread.run_sync(
            lambda: _resolve_workspace_tenant_context(
                request,
                services,
                required_permission=permission,
                enforce_data_plane=enforce_data_plane,
            )
        )
        request.state.tenant_context = ctx
        set_current_tenant_context(ctx)
        return ctx

    return _dependency


async def get_tenant_context(request: Request) -> TenantContext:
    """Resolve authenticated TenantContext cleanly from request state or server validation."""
    existing = getattr(request.state, "tenant_context", None)
    if isinstance(existing, TenantContext):
        set_current_tenant_context(existing)
        return existing

    services = await anyio.to_thread.run_sync(lambda: _ensure_production_auth_configured(request))
    ctx = await anyio.to_thread.run_sync(
        lambda: _resolve_workspace_tenant_context(request, services, required_permission=None)
    )
    request.state.tenant_context = ctx
    set_current_tenant_context(ctx)
    return ctx


def require_platform_permission(permission: str) -> Callable[..., ResolvedPrincipal]:
    """FastAPI dependency enforcing Platform Administrator / Platform Support permissions with audit."""

    def _dependency(request: Request) -> ResolvedPrincipal:
        services = _ensure_production_auth_configured(request)
        principal = authenticate_request(request, services)
        cid = get_correlation_id() or "req-unknown"
        if principal.principal_type == "api_key":
            raise HTTPException(
                status_code=403,
                detail="Legacy static API key cannot access platform administration routes.",
            )
        if principal.principal_type == "dev_bypass":
            if is_production_env():
                raise HTTPException(status_code=503, detail="Development bypass prohibited in production.")
            return principal

        user = principal.user
        assert user is not None
        perms = RBACService.evaluate_platform_permissions(user.get("platform_role"))
        if permission not in perms:
            log_authz_event(
                action="platform_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                permission=permission,
                reason="insufficient_platform_role",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail=f"Permission denied: missing {permission}.")

        log_authz_event(
            action="platform_access",
            decision="allow",
            principal_id=user["user_id"],
            principal_type="user",
            permission=permission,
            correlation_id=cid,
        )
        return principal

    return _dependency


def require_org_permission(permission: str) -> Callable[..., dict[str, object]]:
    """FastAPI dependency enforcing organization-scoped RBAC with zero cross-organization leakage."""

    def _dependency(request: Request) -> dict[str, object]:
        services = _ensure_production_auth_configured(request)
        principal = authenticate_request(request, services)
        identity_store = services.identity_store
        assert identity_store is not None
        cid = get_correlation_id() or "req-unknown"
        org_id = (request.path_params.get("org_id") or settings.default_org_id).strip()

        if principal.principal_type == "api_key":
            raise HTTPException(
                status_code=403,
                detail="Legacy static API key cannot access organization administration routes.",
            )
        if principal.principal_type == "dev_bypass":
            if is_production_env():
                raise HTTPException(status_code=503, detail="Development bypass prohibited in production.")
            org = identity_store.get_organization(org_id)
            if org is None or org.get("status") != "active":
                raise HTTPException(status_code=403, detail="Organization access denied.")
            return {
                "principal": principal,
                "organization": org,
                "org_role": ROLE_ORG_OWNER,
                "permissions": RBACService.evaluate_org_permissions(ROLE_ORG_OWNER),
            }

        user = principal.user
        assert user is not None
        org = identity_store.get_organization(org_id)
        org_mem = identity_store.get_org_membership(org_id, user["user_id"])
        if org is None or org.get("status") != "active" or org_mem is None or org_mem.get("status") != "active":
            log_authz_event(
                action="org_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org_id,
                permission=permission,
                reason="missing_or_inactive_org_membership",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail="Access denied for requested organization.")

        _enforce_org_identity_pinning(
            org=org,
            user=user,
            principal=principal,
            action="org_access",
            permission=permission,
            cid=cid,
        )

        perms = RBACService.evaluate_org_permissions(
            org_mem["org_role"],
            org_status=org["status"],
        )
        if permission not in perms:
            log_authz_event(
                action="org_access",
                decision="deny",
                principal_id=user["user_id"],
                principal_type="user",
                org_id=org_id,
                permission=permission,
                reason="insufficient_org_permissions",
                correlation_id=cid,
            )
            raise HTTPException(status_code=403, detail=f"Permission denied: missing {permission}.")

        log_authz_event(
            action="org_access",
            decision="allow",
            principal_id=user["user_id"],
            principal_type="user",
            org_id=org_id,
            permission=permission,
            correlation_id=cid,
        )
        return {
            "principal": principal,
            "organization": org,
            "org_role": org_mem["org_role"],
            "permissions": perms,
        }

    return _dependency
