from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api import routes_graph, routes_health, routes_ingestion, routes_query
from app.config import settings
from app.connectors.base import ConnectorAuthError, ConnectorError
from app.services.container import build_services, validate_runtime_security
from app.services.ingestion_service import recover_incomplete_ingestions

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("chronograph.api")


@asynccontextmanager
async def lifespan(application: FastAPI):
    validate_runtime_security()
    services = getattr(application.state, "services", None)
    if services is None:
        services = build_services()
        application.state.services = services
    try:
        recovery = recover_incomplete_ingestions(
            graph_store=services.graph_store,
            ollama_manager=services.ollama_manager,
            include_failed=False,
        )
        if recovery.get("recovered_attempted"):
            logger.info(
                "Startup ingestion recovery: attempted=%s succeeded=%s failed=%s",
                recovery.get("recovered_attempted"),
                recovery.get("recovered_succeeded"),
                recovery.get("recovered_failed"),
            )
    except Exception as exc:
        logger.warning("Startup ingestion recovery skipped due to error: %s", type(exc).__name__)
    services.ollama_manager.warm_up_async()
    try:
        yield
    finally:
        services.close()


def create_app() -> FastAPI:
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
        allow_headers=["Content-Type", "Authorization", "X-API-Key"],
    )

    @application.middleware("http")
    async def add_security_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        if request.url.path.startswith("/api/"):
            response.headers.setdefault("Cache-Control", "no-store")
        return response

    @application.exception_handler(ValueError)
    async def handle_value_error(_request: Request, exc: ValueError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    @application.exception_handler(ConnectorAuthError)
    async def handle_connector_auth(_request: Request, exc: ConnectorAuthError):
        return JSONResponse(status_code=401, content={"detail": str(exc)})

    @application.exception_handler(ConnectorError)
    async def handle_connector_error(_request: Request, exc: ConnectorError):
        return JSONResponse(status_code=502, content={"detail": str(exc)})

    @application.exception_handler(Exception)
    async def handle_unexpected_error(_request: Request, exc: Exception):
        logger.exception("Unhandled backend exception: %s", type(exc).__name__)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error while processing ChronoGraph request."},
        )

    application.include_router(routes_health.router)
    application.include_router(routes_ingestion.router)
    application.include_router(routes_query.router)
    application.include_router(routes_graph.router)
    return application


app = create_app()
