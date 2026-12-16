from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from app.config import settings
from app.connectors.base import ConnectorAuthError, ConnectorError
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.extractor import extract_structured_record
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_all_sample_records, load_sample_records
from app.ingestion.pipeline import IngestionPipeline
from app.models import (
    ConnectorSyncRequest,
    Evidence,
    IngestRecordsRequest,
    IngestResponse,
    QueryRequest,
    QueryResponse,
    SettingsUpdateRequest,
    SummarizeRequest,
    SummarizeResponse,
)
from app.retrieval.temporal import retrieve_temporal_context
from app.security import rate_limiter, require_api_key
from app.summarization.summarizer import summarize_graph_scope
from app.temporal_rag.answer import (
    build_citations,
    stream_synthesize_answer,
    suggest_follow_up_questions,
    synthesize_answer,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("chronograph.api")

store = GraphStore()
conversations = ConversationStore(settings.storage_dir)
ollama_manager = OllamaClientManager()
connector_manager = ConnectorManager(storage_dir=settings.storage_dir)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    ollama_manager.warm_up_async()
    yield
    store.close()


app = FastAPI(
    title="ChronoGraph API",
    version=settings.app_version,
    description="Temporal GraphRAG platform for enterprise forensics across Slack, GitHub, and Jira history.",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-API-Key"],
)


@app.middleware("http")
async def add_security_headers(request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    if request.url.path.startswith("/api/"):
        response.headers.setdefault("Cache-Control", "no-store")
    return response


def _ingest_raw_batch(
    raw_records: list[dict[str, Any]],
    dataset_name: str,
    extraction_mode: str | None = None,
    allow_overwrite: bool = False,
) -> IngestResponse:
    seen_ids, seen_hashes = store.get_seen_keys()
    pipeline = IngestionPipeline(existing_ids=seen_ids, existing_hashes=seen_hashes)
    batch = pipeline.process_batch(
        raw_records,
        dataset_name=dataset_name,
        allow_overwrite_ids=allow_overwrite,
    )

    stored_neo4j = 0
    entities_count = 0
    relationships_count = 0
    modes_used: set[str] = set()

    for record in batch.normalized_records:
        record_dict = record.model_dump()
        store.write_source_metadata(record_dict)
        extraction = extract_structured_record(
            record_dict,
            mode=extraction_mode,
            ollama_manager=ollama_manager,
        )
        modes_used.add(extraction.extraction_mode)
        entities_count += len(extraction.entities)
        relationships_count += len(extraction.relationships)
        if store.write_extraction(extraction):
            stored_neo4j += 1

    resolved_mode = ", ".join(sorted(modes_used)) if modes_used else (extraction_mode or settings.extraction_mode)
    run_summary = {
        "run_id": batch.run_id,
        "dataset_name": dataset_name,
        "records_received": batch.records_received,
        "records_valid": batch.records_valid,
        "records_duplicates": batch.records_duplicates,
        "records_failed": batch.records_failed,
        "entities_extracted": entities_count,
        "relationships_extracted": relationships_count,
        "extraction_mode": resolved_mode,
        "started_at": batch.started_at,
        "completed_at": batch.completed_at,
        "neo4j_persisted": store.available,
    }
    store.record_ingestion_run(run_summary)

    return IngestResponse(
        run_id=batch.run_id,
        records_received=batch.records_received,
        records_valid=batch.records_valid,
        records_duplicates=batch.records_duplicates,
        records_failed=batch.records_failed,
        records_loaded=batch.records_valid,
        records_stored_in_neo4j=stored_neo4j,
        entities_extracted=entities_count,
        relationships_extracted=relationships_count,
        extraction_mode=resolved_mode,
        demo_mode=not store.available,
        errors=[e.model_dump() for e in batch.errors],
    )


def _build_health_report(*, force_neo4j_probe: bool = False) -> dict[str, Any]:
    neo4j_status = store.check_health(
        attempt_reconnect=True,
        min_retry_interval=0.0 if force_neo4j_probe else 10.0,
    )
    ollama_status = ollama_manager.check_health()
    connector_statuses = connector_manager.list_statuses()
    analytics = store.get_analytics()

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

    return {
        "status": "ok",
        "readiness_status": "ready" if ready else "degraded",
        "ready": ready,
        "blockers": blockers,
        "backend": {
            "available": True,
            "version": settings.app_version,
            "env": settings.app_env,
            "api_auth_enabled": bool(settings.chronograph_api_key.strip()),
            "rate_limit_requests_per_minute": settings.rate_limit_requests_per_minute,
        },
        "neo4j_available": neo4j_ok,
        "neo4j_error": neo4j_status["error"],
        "neo4j": neo4j_status,
        "demo_mode": not neo4j_ok,
        "storage_mode": neo4j_status["mode"],
        "ollama_available": ollama_ok,
        "ollama_ready": ollama_ready,
        "ollama_model": ollama_status["active_model"],
        "ollama_models": ollama_status["models"],
        "ollama_error": ollama_status["error"],
        "ollama": ollama_status,
        "connectors": connector_statuses,
        "connectors_configured": {
            c["provider"]: bool(c["configured"]) for c in connector_statuses
        },
        "extraction_mode": settings.extraction_mode,
        "synthesis_mode": settings.synthesis_mode,
        "totals": analytics["totals"],
    }


@app.get("/api/health")
def health() -> dict[str, Any]:
    return _build_health_report(force_neo4j_probe=False)


@app.get("/api/ready")
def readiness(
    allow_demo: bool = Query(
        default=False,
        description="Return HTTP 200 when operating in demo mode instead of HTTP 503",
    ),
) -> Any:
    report = _build_health_report(force_neo4j_probe=True)
    if report["ready"] or allow_demo:
        return report
    return JSONResponse(status_code=503, content=report)


@app.post(
    "/api/ingest/sample",
    response_model=IngestResponse,
    dependencies=[Depends(require_api_key), Depends(rate_limiter.check)],
)
def ingest_sample(
    include_all: bool = Query(default=True, description="Include extended Slack/GitHub/Jira sample sets"),
    extraction_mode: str | None = Query(default=None, description="Override extraction mode: auto | ollama | heuristic"),
    force_reingest: bool = Query(default=False, description="Re-process records even if already ingested"),
) -> IngestResponse:
    records = load_all_sample_records() if include_all else load_sample_records()
    effective_mode = extraction_mode or settings.extraction_mode
    return _ingest_raw_batch(
        raw_records=records,
        dataset_name="sample_enterprise_corpus" if include_all else "sample_core_records",
        extraction_mode=effective_mode,
        allow_overwrite=force_reingest,
    )


@app.post(
    "/api/ingest/records",
    response_model=IngestResponse,
    dependencies=[Depends(require_api_key), Depends(rate_limiter.check)],
)
def ingest_records(request: IngestRecordsRequest) -> IngestResponse:
    mode = None if request.use_llm_extraction else "heuristic"
    return _ingest_raw_batch(
        raw_records=request.records,
        dataset_name=request.source_dataset,
        extraction_mode=mode,
    )


@app.post(
    "/api/ingest/upload",
    response_model=IngestResponse,
    dependencies=[Depends(require_api_key), Depends(rate_limiter.check)],
)
async def ingest_upload(
    file: UploadFile = File(...),
    extraction_mode: str | None = Query(default=None),
) -> IngestResponse:
    if not file.filename or not file.filename.lower().endswith(".json"):
        raise HTTPException(status_code=400, detail="Only .json files are supported.")
    raw_bytes = await file.read()
    if len(raw_bytes) > 5 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="Uploaded file exceeds 5MB limit.")
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

    if isinstance(parsed, dict):
        records = [parsed]
    elif isinstance(parsed, list):
        records = parsed
    else:
        raise HTTPException(status_code=400, detail="JSON root must be an object or an array of objects.")
    return _ingest_raw_batch(
        raw_records=records,
        dataset_name=file.filename,
        extraction_mode=extraction_mode,
    )


@app.get("/api/ingest/history")
def ingest_history() -> dict[str, Any]:
    analytics = store.get_analytics()
    return {"runs": analytics["recent_ingestions"]}


def _build_query_response(request: QueryRequest) -> QueryResponse:
    history = list(request.conversation_history)
    if request.session_id and not history:
        existing_sess = conversations.get_session(request.session_id)
        if existing_sess:
            from app.models import ChatTurn

            history = [
                ChatTurn(role=m["role"], content=m["content"])
                for m in existing_sess.get("messages", [])[-6:]
                if m.get("role") in {"user", "assistant"} and m.get("content")
            ]

    effective_request = request.model_copy(update={"conversation_history": history})
    retrieval = retrieve_temporal_context(effective_request, store)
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
    graph_label = "Neo4j knowledge graph" if store.available else "Demo in-memory temporal graph (Neo4j offline)"
    note = f"Grounded in {len(evidence_models)} chronological records via {graph_label}; synthesis: {mode_label}."

    response = QueryResponse(
        answer=synthesis["answer"],
        sections=synthesis["sections"],
        evidence=evidence_models,
        citations=citations,
        subgraph=subgraph,
        query_plan=query_plan,
        follow_up_questions=followups,
        session_id=request.session_id,
        graph_available=store.available,
        llm_available=synthesis["llm_available"],
        synthesis_mode=mode_label,
        note=note,
    )

    session = conversations.append_turn(
        request.session_id,
        request.question,
        response.model_dump(),
    )
    response.session_id = session["session_id"]

    store.record_investigation(
        {
            "session_id": session["session_id"],
            "question": request.question,
            "evidence_count": len(evidence_models),
            "synthesis_mode": mode_label,
            "graph_available": store.available,
            "timestamp": session["updated_at"],
        }
    )
    return response


@app.post("/api/query", response_model=QueryResponse, dependencies=[Depends(rate_limiter.check)])
def query(request: QueryRequest) -> QueryResponse:
    return _build_query_response(request)


@app.post("/api/query/stream", dependencies=[Depends(rate_limiter.check)])
def query_stream(request: QueryRequest) -> StreamingResponse:
    history = list(request.conversation_history)
    if request.session_id and not history:
        existing_sess = conversations.get_session(request.session_id)
        if existing_sess:
            from app.models import ChatTurn

            history = [
                ChatTurn(role=m["role"], content=m["content"])
                for m in existing_sess.get("messages", [])[-6:]
                if m.get("role") in {"user", "assistant"} and m.get("content")
            ]

    effective_request = request.model_copy(update={"conversation_history": history})
    retrieval = retrieve_temporal_context(effective_request, store)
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
            "graph_available": store.available,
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
            session = conversations.append_turn(
                request.session_id,
                request.question,
                {
                    **final_payload,
                    "evidence": evidence_rows,
                    "subgraph": subgraph,
                    "follow_up_questions": followups,
                    "query_plan": query_plan.model_dump(),
                },
            )
            store.record_investigation(
                {
                    "session_id": session["session_id"],
                    "question": request.question,
                    "evidence_count": len(evidence_rows),
                    "synthesis_mode": final_payload["synthesis_mode"],
                    "graph_available": store.available,
                    "timestamp": session["updated_at"],
                }
            )
            final_payload["session_id"] = session["session_id"]
            final_payload["graph_available"] = store.available
            final_payload["follow_up_questions"] = followups
            yield f"data: {json.dumps(final_payload)}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/conversations")
def list_conversations() -> dict[str, Any]:
    return {"conversations": conversations.list_sessions()}


@app.post("/api/conversations", dependencies=[Depends(require_api_key)])
def create_conversation(title: str = "New Investigation") -> dict[str, Any]:
    return conversations.create_session(title=title)


@app.get("/api/conversations/{session_id}")
def get_conversation(session_id: str) -> dict[str, Any]:
    session = conversations.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Conversation not found.")
    return session


@app.delete("/api/conversations/{session_id}", dependencies=[Depends(require_api_key)])
def delete_conversation(session_id: str) -> dict[str, Any]:
    deleted = conversations.delete_session(session_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Conversation not found.")
    return {"deleted": True, "session_id": session_id}


@app.get("/api/graph")
def get_graph(
    entity_types: str | None = Query(default=None, description="Comma-separated entity types"),
    relation_types: str | None = Query(default=None, description="Comma-separated relationship types"),
    search: str | None = Query(default=None),
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    limit: int = Query(default=120, ge=1, le=500),
) -> dict[str, Any]:
    e_types = [x.strip() for x in entity_types.split(",") if x.strip()] if entity_types else None
    r_types = [x.strip() for x in relation_types.split(",") if x.strip()] if relation_types else None
    try:
        graph_data = store.get_graph_view(
            entity_types=e_types,
            relation_types=r_types,
            search=search,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        **graph_data,
        "graph_available": store.available,
        "demo_mode": not store.available,
    }


@app.get("/api/graph/node/{node_id}")
def get_graph_node(node_id: str, limit: int = Query(default=40, ge=1, le=200)) -> dict[str, Any]:
    details = store.get_node_neighborhood(node_id=node_id, limit=limit)
    if not details:
        raise HTTPException(status_code=404, detail=f"Node {node_id!r} not found.")
    return details


@app.get("/api/timeline")
def get_timeline(
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    person: str | None = Query(default=None),
    technology: str | None = Query(default=None),
    event_type: str | None = Query(default=None),
    source_type: str | None = Query(default=None),
    search: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    events = store.get_timeline(
        start_date=start_date,
        end_date=end_date,
        person=person,
        technology=technology,
        event_type=event_type,
        source_type=source_type,
        search=search,
        limit=limit,
    )
    return {
        "events": events,
        "total": len(events),
        "graph_available": store.available,
    }


@app.get("/api/sources")
def list_sources(
    source_type: str | None = Query(default=None),
    search: str | None = Query(default=None),
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    records = store.get_sources(
        source_type=source_type,
        search=search,
        start_date=start_date,
        end_date=end_date,
        limit=limit,
    )
    return {"sources": records, "total": len(records)}


@app.get("/api/sources/{source_id}")
def get_source(source_id: str) -> dict[str, Any]:
    record = store.get_source_by_id(source_id)
    if not record:
        raise HTTPException(status_code=404, detail=f"Source record {source_id!r} not found.")
    return record


@app.get("/api/analytics")
def get_analytics() -> dict[str, Any]:
    analytics = store.get_analytics()
    neo4j_status = store.check_health(attempt_reconnect=False)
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


@app.post("/api/summarize", response_model=SummarizeResponse, dependencies=[Depends(rate_limiter.check)])
def summarize_scope(request: SummarizeRequest) -> SummarizeResponse:
    return summarize_graph_scope(request, store, ollama_manager=ollama_manager)


@app.get("/api/settings")
def get_settings() -> dict[str, Any]:
    neo4j_status = store.check_health(attempt_reconnect=False)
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


@app.patch("/api/settings", dependencies=[Depends(require_api_key)])
def update_settings(update: SettingsUpdateRequest) -> dict[str, Any]:
    if update.ollama_model:
        settings.ollama_model = update.ollama_model
        ollama_manager.preferred_model = update.ollama_model
    if update.extraction_mode:
        settings.extraction_mode = update.extraction_mode
    if update.synthesis_mode:
        settings.synthesis_mode = update.synthesis_mode
    return get_settings()


@app.post("/api/settings/test-connection", dependencies=[Depends(require_api_key)])
def test_connections() -> dict[str, Any]:
    neo4j_ok = store.reconnect()
    ollama_ok, active_model, models, ollama_error = ollama_manager.resolve_active_model()
    return {
        "neo4j_available": neo4j_ok,
        "neo4j_error": None if neo4j_ok else store.connection_error,
        "ollama_available": ollama_ok,
        "active_ollama_model": active_model,
        "available_ollama_models": models,
        "ollama_error": ollama_error,
    }


@app.get("/api/connectors")
def list_connectors() -> dict[str, Any]:
    return {"connectors": connector_manager.list_statuses()}


@app.post("/api/connectors/{provider}/test", dependencies=[Depends(require_api_key)])
def test_connector(provider: str) -> dict[str, Any]:
    try:
        return connector_manager.test_connector(provider)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post(
    "/api/connectors/{provider}/sync",
    dependencies=[Depends(require_api_key), Depends(rate_limiter.check)],
)
def sync_connector(provider: str, request: ConnectorSyncRequest | None = None) -> dict[str, Any]:
    req = request or ConnectorSyncRequest()
    try:
        mode = None if req.use_llm_extraction else "heuristic"
        return connector_manager.sync_connector(
            provider,
            graph_store=store,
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
