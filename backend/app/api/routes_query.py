from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from app.api.deps import (
    get_conversation_store,
    get_graph_store,
    get_metrics,
    get_ollama_manager,
    get_services,
    require_permission,
)
from app.auth import (
    PERM_WS_INVESTIGATION_CREATE,
    PERM_WS_INVESTIGATION_READ_SHARED,
    PERM_WS_QUERY_EXECUTE,
    PERM_WS_SUMMARIZE_EXECUTE,
    TenantContext,
)
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import QueryRequest, QueryResponse, SummarizeRequest, SummarizeResponse
from app.observability import MetricsRegistry
from app.security import rate_limiter
from app.services.container import ServiceContainer
from app.services.investigation_service import run_query, stream_query
from app.summarization.summarizer import summarize_graph_scope


def create_query_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["graphrag-and-conversations"],
    )

    @r.post(
        "/query",
        response_model=QueryResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def query(
        request: QueryRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_QUERY_EXECUTE)),
        graph_store: GraphStore = Depends(get_graph_store),
        conversations: ConversationStore = Depends(get_conversation_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> QueryResponse:
        return run_query(
            request,
            graph_store=graph_store,
            conversations=conversations,
            ollama_manager=ollama_manager,
            ai_gateway=services.ai_gateway,
            metrics=metrics,
            tenant_context=ctx,
            workspace_settings=services.workspace_settings,
            vector_store=services.vector_store,
        )

    @r.post(
        "/query/stream",
        dependencies=[Depends(rate_limiter.check)],
    )
    def query_stream(
        request: QueryRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_QUERY_EXECUTE)),
        graph_store: GraphStore = Depends(get_graph_store),
        conversations: ConversationStore = Depends(get_conversation_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ):
        return stream_query(
            request,
            graph_store=graph_store,
            conversations=conversations,
            ollama_manager=ollama_manager,
            ai_gateway=services.ai_gateway,
            metrics=metrics,
            tenant_context=ctx,
            workspace_settings=services.workspace_settings,
            vector_store=services.vector_store,
        )

    @r.get("/conversations")
    def list_conversations(
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_READ_SHARED)),
        conversations: ConversationStore = Depends(get_conversation_store),
    ) -> dict[str, Any]:
        return {"conversations": conversations.list_sessions(tenant_context=ctx)}

    @r.post("/conversations")
    def create_conversation(
        title: str = "New Investigation",
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        conversations: ConversationStore = Depends(get_conversation_store),
    ) -> dict[str, Any]:
        return conversations.create_session(title=title, tenant_context=ctx)

    @r.get("/conversations/{session_id}")
    def get_conversation(
        session_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_READ_SHARED)),
        conversations: ConversationStore = Depends(get_conversation_store),
    ) -> dict[str, Any]:
        session = conversations.get_session(session_id, tenant_context=ctx)
        if not session:
            raise HTTPException(status_code=404, detail="Conversation not found.")
        return session

    @r.delete("/conversations/{session_id}")
    def delete_conversation(
        session_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        conversations: ConversationStore = Depends(get_conversation_store),
    ) -> dict[str, Any]:
        deleted = conversations.delete_session(session_id, tenant_context=ctx)
        if not deleted:
            raise HTTPException(status_code=404, detail="Conversation not found.")
        return {"deleted": True, "session_id": session_id}

    @r.post(
        "/summarize",
        response_model=SummarizeResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def summarize_scope(
        request: SummarizeRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_SUMMARIZE_EXECUTE)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        services: ServiceContainer = Depends(get_services),
    ) -> SummarizeResponse:
        return summarize_graph_scope(
            request,
            graph_store,
            ollama_manager=ollama_manager,
            ai_gateway=services.ai_gateway,
            tenant_context=ctx,
            workspace_settings=services.workspace_settings,
        )

    return r


router = create_query_router("/api")
workspace_router = create_query_router("/api/workspaces/{workspace_id}")
