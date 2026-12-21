from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from app.api.deps import get_graph_store, get_ollama_manager, require_permission
from app.auth import (
    PERM_WS_ANALYTICS_READ,
    PERM_WS_GRAPH_READ,
    PERM_WS_SOURCES_READ,
    PERM_WS_TIMELINE_READ,
    TenantContext,
)
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import SourceHistoryResponse


def create_graph_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["graph-and-sources"],
    )

    @r.get("/graph")
    def get_graph(
        entity_types: str | None = Query(default=None, description="Comma-separated entity types"),
        relation_types: str | None = Query(default=None, description="Comma-separated relationship types"),
        search: str | None = Query(default=None),
        start_date: str | None = Query(default=None),
        end_date: str | None = Query(default=None),
        as_of: str | None = Query(default=None),
        valid_at: str | None = Query(default=None),
        tx_as_of: str | None = Query(default=None),
        include_history: bool = Query(default=False),
        limit: int = Query(default=120, ge=1, le=500),
        ctx: TenantContext = Depends(require_permission(PERM_WS_GRAPH_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        e_types = [x.strip() for x in entity_types.split(",") if x.strip()] if entity_types else None
        r_types = [x.strip() for x in relation_types.split(",") if x.strip()] if relation_types else None
        try:
            graph_data = graph_store.get_graph_view(
                entity_types=e_types,
                relation_types=r_types,
                search=search,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
                as_of=as_of,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                tenant_context=ctx,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            **graph_data,
            "graph_available": graph_store.available,
            "demo_mode": not graph_store.available,
        }

    @r.get("/graph/node/{node_id}")
    def get_graph_node(
        node_id: str,
        start_date: str | None = Query(default=None),
        end_date: str | None = Query(default=None),
        as_of: str | None = Query(default=None),
        valid_at: str | None = Query(default=None),
        tx_as_of: str | None = Query(default=None),
        include_history: bool = Query(default=False),
        hops: int = Query(default=1, ge=1, le=3),
        limit: int = Query(default=40, ge=1, le=200),
        ctx: TenantContext = Depends(require_permission(PERM_WS_GRAPH_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        try:
            details = graph_store.get_node_neighborhood(
                node_id=node_id,
                limit=limit,
                start_date=start_date,
                end_date=end_date,
                as_of=as_of,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                hops=hops,
                tenant_context=ctx,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not details:
            raise HTTPException(status_code=404, detail=f"Node {node_id!r} not found.")
        return details

    @r.get("/timeline")
    def get_timeline(
        start_date: str | None = Query(default=None),
        end_date: str | None = Query(default=None),
        as_of: str | None = Query(default=None),
        valid_at: str | None = Query(default=None),
        tx_as_of: str | None = Query(default=None),
        include_history: bool = Query(default=False),
        person: str | None = Query(default=None),
        technology: str | None = Query(default=None),
        event_type: str | None = Query(default=None),
        source_type: str | None = Query(default=None),
        search: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        ctx: TenantContext = Depends(require_permission(PERM_WS_TIMELINE_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        try:
            events = graph_store.get_timeline(
                start_date=start_date,
                end_date=end_date,
                as_of=as_of,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                person=person,
                technology=technology,
                event_type=event_type,
                source_type=source_type,
                search=search,
                limit=limit,
                tenant_context=ctx,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "events": events,
            "total": len(events),
            "graph_available": graph_store.available,
        }

    @r.get("/sources")
    def list_sources(
        source_type: str | None = Query(default=None),
        search: str | None = Query(default=None),
        start_date: str | None = Query(default=None),
        end_date: str | None = Query(default=None),
        as_of: str | None = Query(default=None),
        valid_at: str | None = Query(default=None),
        tx_as_of: str | None = Query(default=None),
        include_history: bool = Query(default=False),
        limit: int = Query(default=100, ge=1, le=500),
        ctx: TenantContext = Depends(require_permission(PERM_WS_SOURCES_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        try:
            records = graph_store.get_sources(
                source_type=source_type,
                search=search,
                start_date=start_date,
                end_date=end_date,
                as_of=as_of,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                limit=limit,
                tenant_context=ctx,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"sources": records, "total": len(records)}

    @r.get("/sources/{source_id}")
    def get_source(
        source_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_SOURCES_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        record = graph_store.get_source_by_id(source_id, tenant_context=ctx)
        if not record:
            raise HTTPException(status_code=404, detail=f"Source record {source_id!r} not found.")
        return record

    @r.get("/sources/{source_id}/history", response_model=SourceHistoryResponse)
    def get_source_history(
        source_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_SOURCES_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> SourceHistoryResponse:
        hist = graph_store.get_source_history(source_id, tenant_context=ctx)
        if not hist:
            raise HTTPException(status_code=404, detail=f"Source record {source_id!r} not found.")
        return SourceHistoryResponse(**hist)

    @r.get("/analytics")
    def get_analytics(
        ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    ) -> dict[str, Any]:
        analytics = graph_store.get_analytics(tenant_context=ctx)
        neo4j_status = graph_store.check_health(attempt_reconnect=False)
        ollama_status = ollama_manager.check_health()
        return {
            **analytics,
            "service_status": {
                "neo4j_available": neo4j_status["available"],
                "demo_mode": not neo4j_status["available"],
                "ollama_available": ollama_status["available"],
                "ollama_ready": ollama_status["ready"],
                "ollama_model": ollama_status["active_model"],
            },
        }

    return r


router = create_graph_router("/api")
workspace_router = create_graph_router("/api/workspaces/{workspace_id}")
