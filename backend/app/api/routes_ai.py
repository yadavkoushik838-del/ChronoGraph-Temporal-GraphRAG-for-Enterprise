from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from app.ai_gateway import AIGateway, AIUsageMeterStore
from app.api.deps import (
    get_ai_gateway,
    get_ai_usage_store,
    require_permission,
)
from app.auth import (
    PERM_WS_ANALYTICS_READ,
    PERM_WS_SETTINGS_READ,
    PERM_WS_SETTINGS_WRITE,
    TenantContext,
)
from app.auth.rbac import log_tenant_event
from app.models import WorkspaceAIQuotaUpdateRequest
from app.security import rate_limiter

_VALID_AI_PROVIDERS = frozenset({"ollama", "openai_compatible", "local_embed", "heuristic"})


def create_ai_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["ai-gateway"],
    )

    @r.get("/ai/status")
    def get_ai_status(
        probe: bool = Query(default=False, description="Live-probe registered AI providers"),
        ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
        gateway: AIGateway = Depends(get_ai_gateway),
        usage_store: AIUsageMeterStore = Depends(get_ai_usage_store),
    ) -> dict[str, Any]:
        status = gateway.status_summary(probe=probe)
        usage = usage_store.get_usage_summary(limit_recent=10, tenant_context=ctx)
        return {
            **status,
            "org_id": ctx.org_id,
            "workspace_id": ctx.workspace_id,
            "quota": usage["quota"],
            "usage": usage,
        }

    @r.get("/ai/usage")
    def get_ai_usage(
        limit: int = Query(default=50, ge=1, le=100),
        ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
        usage_store: AIUsageMeterStore = Depends(get_ai_usage_store),
    ) -> dict[str, Any]:
        usage = usage_store.get_usage_summary(limit_recent=limit, tenant_context=ctx)
        return {
            "summary": usage,
            "events": usage["recent_events"],
        }

    @r.get("/ai/quota")
    def get_ai_quota(
        ctx: TenantContext = Depends(require_permission(PERM_WS_SETTINGS_READ)),
        usage_store: AIUsageMeterStore = Depends(get_ai_usage_store),
    ) -> dict[str, Any]:
        usage = usage_store.get_usage_summary(limit_recent=10, tenant_context=ctx)
        return {
            "quota": usage["quota"],
            "usage": usage,
        }

    @r.put(
        "/ai/quota",
        dependencies=[Depends(rate_limiter.check)],
    )
    def update_ai_quota(
        request: WorkspaceAIQuotaUpdateRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_SETTINGS_WRITE)),
        usage_store: AIUsageMeterStore = Depends(get_ai_usage_store),
    ) -> dict[str, Any]:
        if request.default_provider is not None:
            clean_default = request.default_provider.strip().lower()
            if clean_default not in {"ollama", "openai_compatible"}:
                raise HTTPException(
                    status_code=400,
                    detail="default_provider must be 'ollama' or 'openai_compatible'.",
                )
        else:
            clean_default = None

        clean_allowed: list[str] | None = None
        if request.allowed_providers is not None:
            clean_allowed = []
            for p in request.allowed_providers:
                norm = str(p).strip().lower()
                if not norm:
                    continue
                if norm not in _VALID_AI_PROVIDERS:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Unsupported AI provider '{norm}'.",
                    )
                if norm not in clean_allowed:
                    clean_allowed.append(norm)
            if not clean_allowed:
                raise HTTPException(
                    status_code=400,
                    detail="allowed_providers must include at least one provider.",
                )

        quota = usage_store.update_quota(
            daily_request_limit=request.daily_request_limit,
            daily_token_limit=request.daily_token_limit,
            monthly_token_limit=request.monthly_token_limit,
            allowed_providers=clean_allowed,
            default_provider=clean_default,
            default_model=request.default_model,
            enforce_hard_limit=request.enforce_hard_limit,
            tenant_context=ctx,
        )
        log_tenant_event(
            action="ai.quota.updated",
            decision="allow",
            tenant_context=ctx,
            permission=PERM_WS_SETTINGS_WRITE,
            reason=f"Updated workspace AI gateway quota settings ({ctx.workspace_id})",
        )
        usage = usage_store.get_usage_summary(limit_recent=10, tenant_context=ctx)
        return {
            "quota": quota,
            "usage": usage,
        }

    return r


router = create_ai_router("/api")
workspace_router = create_ai_router("/api/workspaces/{workspace_id}")
