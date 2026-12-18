from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from app.api.deps import (
    get_conversation_store,
    get_graph_store,
    get_metrics,
    get_ollama_manager,
)
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import QueryRequest, QueryResponse, SummarizeRequest, SummarizeResponse
from app.observability import MetricsRegistry
from app.security import rate_limiter, require_api_key
from app.services.investigation_service import run_query, stream_query
from app.summarization.summarizer import summarize_graph_scope

router = APIRouter(
    prefix="/api",
    tags=["graphrag-and-conversations"],
    dependencies=[Depends(require_api_key)],
)


@router.post("/query", response_model=QueryResponse, dependencies=[Depends(rate_limiter.check)])
def query(
    request: QueryRequest,
    graph_store: GraphStore = Depends(get_graph_store),
    conversations: ConversationStore = Depends(get_conversation_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    metrics: MetricsRegistry = Depends(get_metrics),
) -> QueryResponse:
    return run_query(
        request,
        graph_store=graph_store,
        conversations=conversations,
        ollama_manager=ollama_manager,
        metrics=metrics,
    )


@router.post("/query/stream", dependencies=[Depends(rate_limiter.check)])
def query_stream(
    request: QueryRequest,
    graph_store: GraphStore = Depends(get_graph_store),
    conversations: ConversationStore = Depends(get_conversation_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
    metrics: MetricsRegistry = Depends(get_metrics),
):
    return stream_query(
        request,
        graph_store=graph_store,
        conversations=conversations,
        ollama_manager=ollama_manager,
        metrics=metrics,
    )


@router.get("/conversations")
def list_conversations(
    conversations: ConversationStore = Depends(get_conversation_store),
) -> dict[str, Any]:
    return {"conversations": conversations.list_sessions()}


@router.post("/conversations")
def create_conversation(
    title: str = "New Investigation",
    conversations: ConversationStore = Depends(get_conversation_store),
) -> dict[str, Any]:
    return conversations.create_session(title=title)


@router.get("/conversations/{session_id}")
def get_conversation(
    session_id: str,
    conversations: ConversationStore = Depends(get_conversation_store),
) -> dict[str, Any]:
    session = conversations.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Conversation not found.")
    return session


@router.delete("/conversations/{session_id}")
def delete_conversation(
    session_id: str,
    conversations: ConversationStore = Depends(get_conversation_store),
) -> dict[str, Any]:
    deleted = conversations.delete_session(session_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Conversation not found.")
    return {"deleted": True, "session_id": session_id}


@router.post("/summarize", response_model=SummarizeResponse, dependencies=[Depends(rate_limiter.check)])
def summarize_scope(
    request: SummarizeRequest,
    graph_store: GraphStore = Depends(get_graph_store),
    ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
) -> SummarizeResponse:
    return summarize_graph_scope(request, graph_store, ollama_manager=ollama_manager)
