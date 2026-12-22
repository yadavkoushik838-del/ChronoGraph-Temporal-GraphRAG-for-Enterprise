from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.ai_gateway import GatewayProviderError, QuotaExceededError
from app.api import (
    routes_ai,
    routes_auth,
    routes_evaluations,
    routes_graph,
    routes_health,
    routes_ingestion,
    routes_investigations,
    routes_jobs,
    routes_query,
)
from app.auth import IdentityConflictError, WorkspaceNotPartitionedError, tenant_context_scope
from app.config import settings
from app.connectors.base import ConnectorAuthError, ConnectorError
from app.investigations import InvestigationConflictError
from app.observability import (
    configure_logging,
    correlation_context,
    get_correlation_id,
    redact_secrets,
    sanitize_correlation_id,
)
from app.services.container import build_services, validate_runtime_security
from app.services.ingestion_service import recover_incomplete_ingestions

configure_logging()
logger = logging.getLogger("chronograph.api")

_PROBE_AND_METRICS_PATHS = frozenset({"/api/health", "/api/live", "/api/ready", "/api/metrics"})


@asynccontextmanager
async def lifespan(application: FastAPI):
    validate_runtime_security()
    services = getattr(application.state, "services", None)
    if services is None:
        services = build_services()
        application.state.services = services
    with correlation_context("startup-recovery"):
        try:
            recovery = recover_incomplete_ingestions(
                graph_store=services.graph_store,
                ollama_manager=services.ollama_manager,
                include_failed=False,
                vector_store=services.vector_store,
            )
            if recovery.get("recovered_attempted"):
                logger.info(
                    "Startup ingestion recovery: attempted=%s succeeded=%s failed=%s",
                    recovery.get("recovered_attempted"),
                    recovery.get("recovered_succeeded"),
                    recovery.get("recovered_failed"),
                    extra={
                        "event": "startup.recovery.completed",
                        "context": {
                            "attempted": recovery.get("recovered_attempted"),
                            "succeeded": recovery.get("recovered_succeeded"),
                            "failed": recovery.get("recovered_failed"),
                        },
                    },
                )
        except Exception as exc:
            logger.warning(
                "Startup ingestion recovery skipped due to error: %s",
                type(exc).__name__,
                extra={
                    "event": "startup.recovery.failed",
                    "context": {"error_type": type(exc).__name__},
                },
            )
    services.ollama_manager.warm_up_async(
        task_manager=services.task_manager,
        metrics=services.metrics,
    )
    if settings.worker_embedded_enabled and services.worker_runner is not None:
        services.worker_runner.start()
    logger.info(
        "ChronoGraph backend initialized.",
        extra={
            "event": "startup.completed",
            "context": {
                "env": settings.app_env,
                "storage_mode": "neo4j" if services.graph_store.available else "demo_in_memory",
            },
        },
    )
    try:
        yield
    finally:
        with correlation_context("shutdown"):
            services.close(timeout_seconds=settings.shutdown_timeout_seconds)


def create_app() -> FastAPI:
    configure_logging()
    validate_runtime_security()
    application = FastAPI(
        title="ChronoGraph API",
        version=settings.app_version,
        description="Temporal GraphRAG platform for enterprise forensics across Slack, GitHub, and Jira history.",
        lifespan=lifespan,
    )
    application.state.services = None

    application.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=[
            "Content-Type",
            "Authorization",
            "X-API-Key",
            "X-Correlation-ID",
            "X-Request-ID",
        ],
        expose_headers=["X-Correlation-ID"],
    )

    @application.middleware("http")
    async def add_observability_and_security_headers(request: Request, call_next):
        incoming_cid = sanitize_correlation_id(
            request.headers.get("X-Correlation-ID") or request.headers.get("X-Request-ID")
        )
        started_perf = time.monotonic()
        with correlation_context(incoming_cid) as cid, tenant_context_scope(None):
            services = getattr(application.state, "services", None)
            acquired = False
            path = request.url.path
            if (
                services is not None
                and path not in _PROBE_AND_METRICS_PATHS
                and request.method != "OPTIONS"
            ):
                acquired = services.try_begin_operation()
                if not acquired:
                    response = JSONResponse(
                        status_code=503,
                        content={
                            "detail": "ChronoGraph backend is shutting down and not accepting new requests.",
                            "correlation_id": cid,
                        },
                    )
                    response.headers["X-Correlation-ID"] = cid
                    response.headers.setdefault("X-Content-Type-Options", "nosniff")
                    response.headers.setdefault("X-Frame-Options", "DENY")
                    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
                    if path.startswith("/api/"):
                        response.headers.setdefault("Cache-Control", "no-store")
                    return response

            status_code = 500
            try:
                response = await call_next(request)
                status_code = response.status_code
            finally:
                if acquired and services is not None:
                    services.end_operation()
                duration_sec = time.monotonic() - started_perf
                route_obj = request.scope.get("route")
                route_label = getattr(route_obj, "path", None) or (
                    path if path in _PROBE_AND_METRICS_PATHS else "unmatched"
                )
                if services is not None:
                    services.metrics.record_http_request(
                        method=request.method,
                        route=route_label,
                        status_code=status_code,
                        duration_seconds=duration_sec,
                    )
                if path not in {"/api/live"}:
                    logger.info(
                        "%s %s -> %d (%.1fms)",
                        request.method,
                        route_label,
                        status_code,
                        duration_sec * 1000.0,
                        extra={
                            "event": "http.request.completed",
                            "context": {
                                "method": request.method,
                                "route": route_label,
                                "status_code": status_code,
                                "duration_ms": round(duration_sec * 1000.0, 2),
                            },
                        },
                    )

            response.headers["X-Correlation-ID"] = cid
            response.headers.setdefault("X-Content-Type-Options", "nosniff")
            response.headers.setdefault("X-Frame-Options", "DENY")
            response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
            if path.startswith("/api/"):
                response.headers.setdefault("Cache-Control", "no-store")
            return response

    @application.exception_handler(ValueError)
    async def handle_value_error(_request: Request, exc: ValueError):
        return JSONResponse(
            status_code=400,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(ConnectorAuthError)
    async def handle_connector_auth(_request: Request, exc: ConnectorAuthError):
        return JSONResponse(
            status_code=401,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(ConnectorError)
    async def handle_connector_error(_request: Request, exc: ConnectorError):
        return JSONResponse(
            status_code=502,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(PermissionError)
    async def handle_permission_error(_request: Request, exc: PermissionError):
        return JSONResponse(
            status_code=403,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(IdentityConflictError)
    async def handle_identity_conflict(_request: Request, exc: IdentityConflictError):
        return JSONResponse(
            status_code=409,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(InvestigationConflictError)
    async def handle_investigation_conflict(_request: Request, exc: InvestigationConflictError):
        return JSONResponse(
            status_code=409,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(QuotaExceededError)
    async def handle_ai_quota_exceeded(_request: Request, exc: QuotaExceededError):
        return JSONResponse(
            status_code=429,
            content={
                "detail": redact_secrets(str(exc)),
                "quota_kind": exc.quota_kind,
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(GatewayProviderError)
    async def handle_gateway_provider_error(_request: Request, exc: GatewayProviderError):
        return JSONResponse(
            status_code=exc.status_code or 502,
            content={
                "detail": redact_secrets(str(exc)),
                "provider": exc.provider,
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(WorkspaceNotPartitionedError)
    async def handle_workspace_not_partitioned(_request: Request, exc: WorkspaceNotPartitionedError):
        return JSONResponse(
            status_code=501,
            content={
                "detail": redact_secrets(str(exc)),
                "correlation_id": get_correlation_id(),
            },
        )

    @application.exception_handler(Exception)
    async def handle_unexpected_error(_request: Request, exc: Exception):
        logger.exception(
            "Unhandled backend exception: %s",
            type(exc).__name__,
            extra={"event": "http.request.unhandled_error", "context": {"error_type": type(exc).__name__}},
        )
        return JSONResponse(
            status_code=500,
            content={
                "detail": "Internal server error while processing ChronoGraph request.",
                "correlation_id": get_correlation_id(),
            },
        )

    application.include_router(routes_auth.router)
    application.include_router(routes_health.router)
    application.include_router(routes_health.default_admin_router)
    application.include_router(routes_health.workspace_router)
    application.include_router(routes_ingestion.router)
    application.include_router(routes_ingestion.workspace_router)
    application.include_router(routes_jobs.router)
    application.include_router(routes_jobs.workspace_router)
    application.include_router(routes_query.router)
    application.include_router(routes_query.workspace_router)
    application.include_router(routes_graph.router)
    application.include_router(routes_graph.workspace_router)
    application.include_router(routes_ai.router)
    application.include_router(routes_ai.workspace_router)
    application.include_router(routes_evaluations.router)
    application.include_router(routes_evaluations.workspace_router)
    application.include_router(routes_investigations.router)
    application.include_router(routes_investigations.workspace_router)
    return application


app = create_app()
