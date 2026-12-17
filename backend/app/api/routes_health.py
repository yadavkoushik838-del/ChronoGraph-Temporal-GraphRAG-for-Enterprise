from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse

from app.api.deps import get_connector_manager, get_graph_store, get_ollama_manager
from app.config import settings
from app.connectors.base import ConnectorAuthError, ConnectorError
from app.connectors.manager import ConnectorManager
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import ConnectorSyncRequest, SettingsUpdateRequest
from app.security import rate_limiter, require_api_key
from app.services.investigation_service import build_health_report

router = APIRouter(prefix="/api", tags=["health-and-admin"])


@router.get("/health")
def health(
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    connector_manager: ConnectorManager = Depends(get_connector_manager),
) -> dict[str, Any]:
    return build_health_report(
        graph_store,
        ollama_manager,
        connector_manager,
        force_neo4j_probe=False,
    )


@router.get("/ready")
def readiness(
    allow_demo: bool = Query(
        default=False,
        description="Return HTTP 200 when operating in demo mode instead of HTTP 503",
    ),
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    connector_manager: ConnectorManager = Depends(get_connector_manager),
) -> Any:
    report = build_health_report(
        graph_store,
        ollama_manager,
        connector_manager,
        force_neo4j_probe=True,
    )
    if report["ready"] or allow_demo:
        return report
    return JSONResponse(status_code=503, content=report)


@router.get("/settings", dependencies=[Depends(require_api_key)])
def get_settings(
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
) -> dict[str, Any]:
    neo4j_status = graph_store.check_health(attempt_reconnect=False)
    ollama_status = ollama_manager.check_health()
    return {
        "config": settings.public_summary(),
        "status": {
            "neo4j_available": neo4j_status["available"],
            "neo4j_error": neo4j_status["error"],
            "demo_mode": not neo4j_status["available"],
            "ollama_available": ollama_status["available"],
            "ollama_ready": ollama_status["ready"],
            "active_ollama_model": ollama_status["active_model"],
            "available_ollama_models": ollama_status["models"],
            "ollama_error": ollama_status["error"],
        },
    }


@router.patch("/settings", dependencies=[Depends(require_api_key)])
def update_settings(
    update: SettingsUpdateRequest,
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
) -> dict[str, Any]:
    if update.ollama_model:
        settings.ollama_model = update.ollama_model
        ollama_manager.preferred_model = update.ollama_model
    if update.extraction_mode:
        settings.extraction_mode = update.extraction_mode
    if update.synthesis_mode:
        settings.synthesis_mode = update.synthesis_mode
    return get_settings(graph_store=graph_store, ollama_manager=ollama_manager)


@router.post("/settings/test-connection", dependencies=[Depends(require_api_key)])
def test_connections(
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
) -> dict[str, Any]:
    neo4j_ok = graph_store.reconnect()
    ollama_ok, active_model, models, ollama_error = ollama_manager.resolve_active_model()
    return {
        "neo4j_available": neo4j_ok,
        "neo4j_error": None if neo4j_ok else graph_store.connection_error,
        "ollama_available": ollama_ok,
        "active_ollama_model": active_model,
        "available_ollama_models": models,
        "ollama_error": ollama_error,
    }


@router.get("/connectors", dependencies=[Depends(require_api_key)])
def list_connectors(
    connector_manager: ConnectorManager = Depends(get_connector_manager),
) -> dict[str, Any]:
    return {"connectors": connector_manager.list_statuses()}


@router.post("/connectors/{provider}/test", dependencies=[Depends(require_api_key)])
def test_connector(
    provider: str,
    connector_manager: ConnectorManager = Depends(get_connector_manager),
) -> dict[str, Any]:
    try:
        return connector_manager.test_connector(provider)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post(
    "/connectors/{provider}/sync",
    dependencies=[Depends(require_api_key), Depends(rate_limiter.check)],
)
def sync_connector(
    provider: str,
    request: ConnectorSyncRequest | None = None,
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    connector_manager: ConnectorManager = Depends(get_connector_manager),
) -> dict[str, Any]:
    req = request or ConnectorSyncRequest()
    try:
        mode = None if req.use_llm_extraction else "heuristic"
        return connector_manager.sync_connector(
            provider,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            since=req.since,
            targets=req.targets or None,
            limit=req.limit,
            extraction_mode=mode,
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConnectorAuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ConnectorError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
