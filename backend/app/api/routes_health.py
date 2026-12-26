from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse

from app.api.deps import (
    _ensure_production_auth_configured,
    get_connector_manager,
    get_graph_store,
    get_metrics,
    get_ollama_manager,
    get_services,
    require_permission,
)
from app.api.routes_jobs import build_poll_url
from app.auth import (
    PERM_PLATFORM_METRICS_READ,
    PERM_WS_CONNECTOR_READ_MASKED,
    PERM_WS_CONNECTOR_SYNC,
    PERM_WS_CONNECTOR_WRITE,
    PERM_WS_SETTINGS_READ,
    PERM_WS_SETTINGS_WRITE,
    RBACService,
    TenantContext,
    log_authz_event,
)
from app.config import settings, settings_lock, update_runtime_settings
from app.connectors.base import ConnectorAuthError, ConnectorError
from app.connectors.manager import ConnectorManager
from app.db.tenant_stores import WorkspaceSettingsStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import ConnectorSyncRequest, JobEnqueueResponse, SettingsUpdateRequest
from app.observability import MetricsRegistry, get_correlation_id, redact_secrets
from app.security import authenticate_request, is_production_env, rate_limiter
from app.services.container import ServiceContainer
from app.services.investigation_service import build_health_report

router = APIRouter(prefix="/api", tags=["health-and-admin"])


def _require_metrics_access(request: Request) -> None:
    services = _ensure_production_auth_configured(request)
    principal = authenticate_request(request, services)
    if principal.principal_type == "api_key":
        return
    if principal.principal_type == "dev_bypass":
        if is_production_env():
            raise HTTPException(status_code=503, detail="Development bypass prohibited in production.")
        return

    user = principal.user
    assert user is not None
    cid = get_correlation_id() or "req-unknown"
    perms = RBACService.evaluate_platform_permissions(user.get("platform_role"))
    if PERM_PLATFORM_METRICS_READ not in perms:
        log_authz_event(
            action="platform_access",
            decision="deny",
            principal_id=user["user_id"],
            principal_type="user",
            permission=PERM_PLATFORM_METRICS_READ,
            reason="insufficient_platform_role",
            correlation_id=cid,
        )
        raise HTTPException(status_code=403, detail=f"Permission denied: missing {PERM_PLATFORM_METRICS_READ}.")

    log_authz_event(
        action="platform_access",
        decision="allow",
        principal_id=user["user_id"],
        principal_type="user",
        permission=PERM_PLATFORM_METRICS_READ,
        correlation_id=cid,
    )


@router.get("/live")
def liveness(
    services: ServiceContainer = Depends(get_services),
) -> Any:
    """Pure process liveness probe with zero blocking dependency I/O."""
    with settings_lock:
        version = settings.app_version
        env = settings.app_env
    return {
        "status": "shutting_down" if services.is_shutting_down else "ok",
        "probe_type": "liveness",
        "shutting_down": services.is_shutting_down,
        "backend": {
            "available": True,
            "version": version,
            "env": env,
        },
    }


@router.get("/health")
def health(
    services: ServiceContainer = Depends(get_services),
) -> dict[str, Any]:
    oidc_configured = bool(
        (settings.oidc_issuer_url or "").strip()
        or (services.oidc_authenticator and services.oidc_authenticator.is_configured())
    )
    return build_health_report(
        services.graph_store,
        services.ollama_manager,
        services.connector_manager,
        identity_store=services.identity_store,
        probe_dependencies=False,
        include_totals=True,
        shutting_down=services.is_shutting_down,
        metrics=services.metrics,
        oidc_configured=oidc_configured,
    )


@router.get("/ready")
def readiness(
    allow_demo: bool = Query(
        default=False,
        description="Return HTTP 200 when operating in demo mode instead of HTTP 503",
    ),
    services: ServiceContainer = Depends(get_services),
) -> Any:
    oidc_configured = bool(
        (settings.oidc_issuer_url or "").strip()
        or (services.oidc_authenticator and services.oidc_authenticator.is_configured())
    )
    report = build_health_report(
        services.graph_store,
        services.ollama_manager,
        services.connector_manager,
        identity_store=services.identity_store,
        probe_dependencies=True,
        include_totals=False,
        shutting_down=services.is_shutting_down,
        metrics=services.metrics,
        oidc_configured=oidc_configured,
    )
    if report.get("shutting_down") or not report.get("database_available", True):
        return JSONResponse(status_code=503, content=report)
    if report["ready"] or allow_demo:
        return report
    return JSONResponse(status_code=503, content=report)


@router.get("/metrics", dependencies=[Depends(_require_metrics_access)])
def get_metrics_endpoint(
    request: Request,
    format: Literal["json", "prometheus"] | None = Query(
        default=None,
        description="Optional output format: json | prometheus",
    ),
    services: ServiceContainer = Depends(get_services),
) -> Any:
    """Return low-cardinality operational metrics and current dependency gauges."""
    ollama_cached = services.ollama_manager.check_health(use_cache=True, probe_timeout=0.5)
    db_cached = (
        services.identity_store.check_health(probe=False)
        if services.identity_store is not None
        else {"available": True}
    )
    gauges = {
        "database_available": 1 if db_cached.get("available") else 0,
        "graph_available": 1 if services.graph_store.available else 0,
        "ollama_available": 1 if ollama_cached.get("available") else 0,
        "ollama_ready": 1 if ollama_cached.get("ready") else 0,
        "shutting_down": 1 if services.is_shutting_down else 0,
        "inflight_requests": services.inflight_requests,
        "active_background_tasks": services.task_manager.active_count() if services.task_manager else 0,
    }
    accept = (request.headers.get("accept") or "").lower()
    want_prom = format == "prometheus" or (format is None and "text/plain" in accept)
    if want_prom:
        return PlainTextResponse(
            content=services.metrics.to_prometheus_text(gauges=gauges),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )
    return {
        **services.metrics.snapshot(gauges=gauges),
        "storage_mode": "neo4j" if services.graph_store.available else "demo_in_memory",
        "recent_background_failures": services.task_manager.recent_failures if services.task_manager else [],
    }


def _build_settings_response(
    graph_store: GraphStore,
    ollama_manager: OllamaClientManager,
    *,
    workspace_settings: WorkspaceSettingsStore | None = None,
    tenant_context: TenantContext | None = None,
) -> dict[str, Any]:
    neo4j_status = graph_store.check_health(attempt_reconnect=False)
    config_summary = settings.public_summary()
    ws_model: str | None = None
    if workspace_settings is not None:
        ws_cfg = workspace_settings.get(tenant_context=tenant_context)
        ws_model = ws_cfg.get("ollama_model")
        config_summary["ollama_model"] = ws_model
        config_summary["extraction_mode"] = ws_cfg["extraction_mode"]
        config_summary["synthesis_mode"] = ws_cfg["synthesis_mode"]
        config_summary["workspace_id"] = ws_cfg["workspace_id"]
    ollama_status = ollama_manager.check_health(model_name=ws_model)
    return {
        "config": config_summary,
        "status": {
            "neo4j_available": neo4j_status["available"],
            "neo4j_error": redact_secrets(str(neo4j_status["error"])) if neo4j_status["error"] else None,
            "demo_mode": not neo4j_status["available"],
            "ollama_available": ollama_status["available"],
            "ollama_ready": ollama_status["ready"],
            "active_ollama_model": ollama_status["active_model"],
            "available_ollama_models": ollama_status["models"],
            "ollama_error": redact_secrets(str(ollama_status["error"])) if ollama_status["error"] else None,
        },
    }


def create_workspace_admin_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(prefix=prefix, tags=["workspace-admin"])

    @r.get("/settings")
    def get_settings(
        ctx: TenantContext = Depends(require_permission(PERM_WS_SETTINGS_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        services: ServiceContainer = Depends(get_services),
    ) -> dict[str, Any]:
        return _build_settings_response(
            graph_store,
            ollama_manager,
            workspace_settings=services.workspace_settings,
            tenant_context=ctx,
        )

    @r.patch("/settings")
    def update_settings(
        update: SettingsUpdateRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_SETTINGS_WRITE)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        services: ServiceContainer = Depends(get_services),
    ) -> dict[str, Any]:
        if services.workspace_settings is not None:
            services.workspace_settings.update(
                ollama_model=update.ollama_model,
                extraction_mode=update.extraction_mode,
                synthesis_mode=update.synthesis_mode,
                tenant_context=ctx,
            )
        if ctx.workspace_id == (settings.default_workspace_id or "default-workspace").strip():
            update_runtime_settings(
                ollama_model=update.ollama_model,
                extraction_mode=update.extraction_mode,
                synthesis_mode=update.synthesis_mode,
            )
            if update.ollama_model:
                ollama_manager.set_preferred_model(update.ollama_model)
        return _build_settings_response(
            graph_store,
            ollama_manager,
            workspace_settings=services.workspace_settings,
            tenant_context=ctx,
        )

    @r.post("/settings/test-connection")
    def test_connections(
        _ctx: TenantContext = Depends(require_permission(PERM_WS_SETTINGS_WRITE)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    ) -> dict[str, Any]:
        neo4j_ok = graph_store.reconnect()
        ollama_ok, active_model, models, ollama_error = ollama_manager.resolve_active_model()
        raw_neo4j_err = None if neo4j_ok else graph_store.connection_error
        return {
            "neo4j_available": neo4j_ok,
            "neo4j_error": redact_secrets(raw_neo4j_err) if raw_neo4j_err else None,
            "ollama_available": ollama_ok,
            "active_ollama_model": active_model,
            "available_ollama_models": models,
            "ollama_error": redact_secrets(ollama_error) if ollama_error else None,
        }

    @r.get("/connectors")
    def list_connectors(
        ctx: TenantContext = Depends(require_permission(PERM_WS_CONNECTOR_READ_MASKED)),
        connector_manager: ConnectorManager = Depends(get_connector_manager),
    ) -> dict[str, Any]:
        return {"connectors": connector_manager.list_statuses(tenant_context=ctx)}

    @r.post("/connectors/{provider}/test")
    def test_connector(
        provider: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_CONNECTOR_WRITE)),
        connector_manager: ConnectorManager = Depends(get_connector_manager),
    ) -> dict[str, Any]:
        try:
            return connector_manager.test_connector(provider, tenant_context=ctx)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConnectorAuthError as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc
        except ConnectorError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @r.post(
        "/connectors/{provider}/sync",
        dependencies=[Depends(rate_limiter.check)],
    )
    def sync_connector(
        provider: str,
        request: ConnectorSyncRequest | None = None,
        async_mode: bool = Query(default=False),
        idempotency_key: str | None = Query(default=None),
        ctx: TenantContext = Depends(require_permission(PERM_WS_CONNECTOR_SYNC)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        connector_manager: ConnectorManager = Depends(get_connector_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        req = request or ConnectorSyncRequest()
        try:
            connector_manager.get_connector(provider)
            ws_cfg = (
                services.workspace_settings.get(tenant_context=ctx)
                if services.workspace_settings is not None
                else {}
            )
            mode = "heuristic" if not req.use_llm_extraction else ws_cfg.get("extraction_mode")
            if async_mode:
                if services.job_store is None:
                    raise HTTPException(status_code=503, detail="Background job store is unavailable.")
                job, deduplicated = services.job_store.enqueue_job(
                    job_type="connector_sync",
                    payload={
                        "provider": provider,
                        "since": req.since,
                        "targets": req.targets,
                        "limit": req.limit,
                        "extraction_mode": mode,
                        "model_name": ws_cfg.get("ollama_model"),
                    },
                    idempotency_key=idempotency_key,
                    tenant_context=ctx,
                )
                return JSONResponse(
                    status_code=202,
                    content=JobEnqueueResponse(
                        job_id=job["job_id"],
                        org_id=job["org_id"],
                        workspace_id=job["workspace_id"],
                        job_type=job["job_type"],
                        status=job["status"],
                        stage=job["stage"],
                        deduplicated=deduplicated,
                        poll_url=build_poll_url(prefix, job["job_id"], job["workspace_id"]),
                        correlation_id=job.get("correlation_id"),
                    ).model_dump(),
                )
            return connector_manager.sync_connector(
                provider,
                graph_store=graph_store,
                ollama_manager=ollama_manager,
                since=req.since,
                targets=req.targets or None,
                limit=req.limit,
                extraction_mode=mode,
                model_name=ws_cfg.get("ollama_model"),
                ai_gateway=services.ai_gateway,
                metrics=metrics,
                tenant_context=ctx,
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConnectorAuthError as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc
        except ConnectorError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    return r


default_admin_router = create_workspace_admin_router("/api")
workspace_router = create_workspace_admin_router("/api/workspaces/{workspace_id}")
