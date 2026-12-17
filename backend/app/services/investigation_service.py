from __future__ import annotations

import json
from typing import Any

from fastapi.responses import StreamingResponse

from app.config import settings
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import ChatTurn, Evidence, QueryRequest, QueryResponse
from app.retrieval.temporal import retrieve_temporal_context
from app.temporal_rag.answer import (
    build_citations,
    stream_synthesize_answer,
    suggest_follow_up_questions,
    synthesize_answer,
)


def build_health_report(
    graph_store: GraphStore,
    ollama_manager: OllamaClientManager,
    connector_manager: ConnectorManager,
    *,
    force_neo4j_probe: bool = False,
) -> dict[str, Any]:
    neo4j_status = graph_store.check_health(
        attempt_reconnect=True,
        min_retry_interval=0.0 if force_neo4j_probe else 10.0,
    )
    ollama_status = ollama_manager.check_health()
    connector_statuses = connector_manager.list_statuses()
    analytics = graph_store.get_analytics()

    neo4j_ok = bool(neo4j_status["available"])
    ollama_ok = bool(ollama_status["available"])
    ollama_ready = bool(ollama_status["ready"])
    ready = bool(neo4j_ok and ollama_ready)

    blockers: list[str] = []
    if not neo4j_ok:
        blockers.append("neo4j_unavailable")
    if not ollama_ok:
        blockers.append("ollama_unavailable")
    elif not ollama_ready:
        blockers.append("ollama_model_missing")

    auth_enabled = bool(settings.chronograph_api_key.strip())
    public_neo4j = (
        {"available": neo4j_ok, "mode": neo4j_status["mode"]}
        if auth_enabled
        else neo4j_status
    )
    public_ollama = (
        {
            "available": ollama_ok,
            "ready": ollama_ready,
            "active_model": ollama_status["active_model"],
            "models": ollama_status["models"],
        }
        if auth_enabled
        else ollama_status
    )

    return {
        "status": "ok",
        "readiness_status": "ready" if ready else "degraded",
        "ready": ready,
        "blockers": blockers,
        "backend": {
            "available": True,
            "version": settings.app_version,
            "env": settings.app_env,
            "api_auth_enabled": auth_enabled,
            "rate_limit_requests_per_minute": settings.rate_limit_requests_per_minute,
        },
        "neo4j_available": neo4j_ok,
        "neo4j_error": None if auth_enabled else neo4j_status["error"],
        "neo4j": public_neo4j,
        "demo_mode": not neo4j_ok,
        "storage_mode": neo4j_status["mode"],
        "ollama_available": ollama_ok,
        "ollama_ready": ollama_ready,
        "ollama_model": ollama_status["active_model"],
        "ollama_models": ollama_status["models"],
        "ollama_error": None if auth_enabled else ollama_status["error"],
        "ollama": public_ollama,
        "connectors": [] if auth_enabled else connector_statuses,
        "connectors_configured": {
            c["provider"]: bool(c["configured"]) for c in connector_statuses
        },
        "extraction_mode": settings.extraction_mode,
        "synthesis_mode": settings.synthesis_mode,
        "totals": analytics["totals"],
    }


def _resolve_effective_request(
    request: QueryRequest,
    conversations: ConversationStore,
) -> tuple[QueryRequest, list[ChatTurn]]:
    history = list(request.conversation_history)
    if request.session_id and not history:
        existing_sess = conversations.get_session(request.session_id)
        if existing_sess:
            history = [
                ChatTurn(role=m["role"], content=m["content"])
                for m in existing_sess.get("messages", [])[-6:]
                if m.get("role") in {"user", "assistant"} and m.get("content")
            ]
    return request.model_copy(update={"conversation_history": history}), history


def _record_investigation_turn(
    *,
    graph_store: GraphStore,
    conversations: ConversationStore,
    session_id: str | None,
    question: str,
    payload: dict[str, Any],
    evidence_count: int,
    synthesis_mode: str,
) -> dict[str, Any]:
    session = conversations.append_turn(session_id, question, payload)
    graph_store.record_investigation(
        {
            "session_id": session["session_id"],
            "question": question,
            "evidence_count": evidence_count,
            "synthesis_mode": synthesis_mode,
            "graph_available": graph_store.available,
            "timestamp": session["updated_at"],
        }
    )
    return session


def run_query(
    request: QueryRequest,
    *,
    graph_store: GraphStore,
    conversations: ConversationStore,
    ollama_manager: OllamaClientManager,
) -> QueryResponse:
    effective_request, history = _resolve_effective_request(request, conversations)
    retrieval = retrieve_temporal_context(effective_request, graph_store)
    evidence_rows = retrieval["evidence"]
    subgraph = retrieval["subgraph"]
    query_plan = retrieval["query_plan"]

    synthesis = synthesize_answer(
        question=request.question,
        evidence=evidence_rows,
        subgraph=subgraph,
        conversation_history=history,
        query_plan=query_plan,
        ollama_manager=ollama_manager,
    )

    evidence_models = [
        Evidence(
            source_id=row["source_id"],
            source_type=row["source_type"],
            source_name=row.get("source_name") or row["source_type"].upper(),
            original_ref=row.get("original_ref") or row["source_id"],
            timestamp=row["timestamp"],
            text=row["text"],
            author=row.get("author"),
            team=row.get("team"),
            entities=row.get("entities", []),
            relationships=row.get("relationships", []),
            relevance_reason=row.get("relevance_reason", ""),
            metadata=row.get("metadata", {}),
        )
        for row in evidence_rows
    ]
    citations = build_citations(evidence_rows)
    followups = suggest_follow_up_questions(request.question, evidence_rows)

    mode_label = synthesis["synthesis_mode"]
    graph_label = (
        "Neo4j knowledge graph"
        if graph_store.available
        else "Demo in-memory temporal graph (Neo4j offline)"
    )
    note = (
        f"Grounded in {len(evidence_models)} chronological records via {graph_label}; "
        f"synthesis: {mode_label}."
    )

    response = QueryResponse(
        answer=synthesis["answer"],
        sections=synthesis["sections"],
        evidence=evidence_models,
        citations=citations,
        subgraph=subgraph,
        query_plan=query_plan,
        follow_up_questions=followups,
        session_id=request.session_id,
        graph_available=graph_store.available,
        llm_available=synthesis["llm_available"],
        synthesis_mode=mode_label,
        note=note,
    )

    session = _record_investigation_turn(
        graph_store=graph_store,
        conversations=conversations,
        session_id=request.session_id,
        question=request.question,
        payload=response.model_dump(),
        evidence_count=len(evidence_models),
        synthesis_mode=mode_label,
    )
    response.session_id = session["session_id"]
    return response


def stream_query(
    request: QueryRequest,
    *,
    graph_store: GraphStore,
    conversations: ConversationStore,
    ollama_manager: OllamaClientManager,
) -> StreamingResponse:
    effective_request, history = _resolve_effective_request(request, conversations)
    retrieval = retrieve_temporal_context(effective_request, graph_store)
    evidence_rows = retrieval["evidence"]
    subgraph = retrieval["subgraph"]
    query_plan = retrieval["query_plan"]
    followups = suggest_follow_up_questions(request.question, evidence_rows)

    def event_generator():
        meta_event = {
            "type": "metadata",
            "evidence": evidence_rows,
            "citations": [c.model_dump() for c in build_citations(evidence_rows)],
            "subgraph": subgraph,
            "query_plan": query_plan.model_dump(),
            "follow_up_questions": followups,
            "graph_available": graph_store.available,
        }
        yield f"data: {json.dumps(meta_event)}\n\n"

        final_payload: dict[str, Any] | None = None
        for chunk in stream_synthesize_answer(
            question=request.question,
            evidence=evidence_rows,
            subgraph=subgraph,
            conversation_history=history,
            query_plan=query_plan,
            ollama_manager=ollama_manager,
        ):
            if chunk["type"] == "token":
                yield f"data: {json.dumps(chunk)}\n\n"
            elif chunk["type"] == "final":
                final_payload = chunk

        if final_payload:
            session = _record_investigation_turn(
                graph_store=graph_store,
                conversations=conversations,
                session_id=request.session_id,
                question=request.question,
                payload={
                    **final_payload,
                    "evidence": evidence_rows,
                    "subgraph": subgraph,
                    "follow_up_questions": followups,
                    "query_plan": query_plan.model_dump(),
                },
                evidence_count=len(evidence_rows),
                synthesis_mode=final_payload["synthesis_mode"],
            )
            final_payload["session_id"] = session["session_id"]
            final_payload["graph_available"] = graph_store.available
            final_payload["follow_up_questions"] = followups
            yield f"data: {json.dumps(final_payload)}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
