from __future__ import annotations

import concurrent.futures
import json
import logging
import time
from typing import Any

from fastapi.responses import StreamingResponse

from app.auth import (
    PERM_WS_INVESTIGATION_CREATE,
    TenantContext,
    enforce_default_workspace_data_plane,
    get_current_tenant_context,
    set_current_tenant_context,
    tenant_context_scope,
)
from app.config import settings, settings_lock
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.models import ChatTurn, ConflictDetail, Evidence, QueryRequest, QueryResponse
from app.observability import (
    MetricsRegistry,
    get_correlation_id,
    redact_secrets,
    sanitize_dependency_error,
)
from app.retrieval.temporal import retrieve_temporal_context
from app.temporal_rag.answer import (
    build_citations,
    stream_synthesize_answer,
    suggest_follow_up_questions,
    synthesize_answer,
)

logger = logging.getLogger("chronograph.investigation")


def _categorize_synthesis_mode(mode_label: str) -> str:
    low = (mode_label or "").lower()
    if low.startswith("ollama"):
        return "ollama"
    if "openai_compatible" in low:
        return "openai_compatible"
    if "no_evidence" in low:
        return "no_evidence"
    return "heuristic_fallback"


def _sanitize_public_connectors(
    connector_statuses: list[dict[str, Any]],
    *,
    auth_enabled: bool,
) -> list[dict[str, Any]]:
    if auth_enabled:
        return []
    return [
        {
            "provider": item.get("provider"),
            "configured": bool(item.get("configured")),
            "last_sync_at": item.get("last_sync_at"),
        }
        for item in connector_statuses
    ]


def build_health_report(
    graph_store: GraphStore,
    ollama_manager: OllamaClientManager,
    connector_manager: ConnectorManager,
    *,
    identity_store: Any | None = None,
    probe_dependencies: bool = False,
    include_totals: bool = True,
    probe_timeout: float | None = None,
    shutting_down: bool = False,
    metrics: MetricsRegistry | None = None,
    force_neo4j_probe: bool | None = None,
    oidc_configured: bool | None = None,
) -> dict[str, Any]:
    """Build separated, timeout-bounded, credential-sanitized liveness or readiness telemetry."""
    probe = probe_dependencies if force_neo4j_probe is None else force_neo4j_probe
    timeout_budget = max(0.1, float(probe_timeout or settings.readiness_probe_timeout_seconds))

    with settings_lock:
        auth_mode = (settings.auth_mode or "auto").strip().lower()
        legacy_key_active = bool(
            settings.chronograph_api_key.strip()
            and settings.legacy_api_key_migration
            and auth_mode in {"auto", "legacy_api_key", "hybrid"}
        )
        oidc_active = (
            (oidc_configured if oidc_configured is not None else bool(settings.oidc_issuer_url.strip()))
            and auth_mode in {"auto", "oidc", "hybrid"}
        )
        auth_enabled = bool(legacy_key_active or oidc_active)
        extraction_mode = settings.extraction_mode
        synthesis_mode = settings.synthesis_mode
        rate_limit_rpm = settings.rate_limit_requests_per_minute
        app_version = settings.app_version
        app_env = settings.app_env

    ollama_required = (extraction_mode != "heuristic") or (synthesis_mode != "heuristic")
    connector_statuses = connector_manager.list_statuses()
    connectors_configured = (
        {} if auth_enabled else {c["provider"]: bool(c["configured"]) for c in connector_statuses}
    )
    public_connectors = _sanitize_public_connectors(
        connector_statuses,
        auth_enabled=auth_enabled,
    )
    configured_db_backend = (
        getattr(getattr(getattr(identity_store, "engine", None), "dialect", None), "name", None)
        or ("configured" if identity_store is not None else "not_configured")
    )

    if shutting_down:
        return {
            "status": "shutting_down",
            "probe_type": "readiness" if probe else "liveness",
            "readiness_status": "shutting_down",
            "ready": False,
            "shutting_down": True,
            "blockers": ["service_shutting_down"],
            "warnings": [],
            "backend": {
                "available": True,
                "version": app_version,
                "env": app_env,
                "api_auth_enabled": auth_enabled,
                "rate_limit_requests_per_minute": rate_limit_rpm,
            },
            "database_available": False,
            "database_error": None if auth_enabled else "Service is shutting down.",
            "database": {
                "available": False,
                "configured": identity_store is not None,
                "backend": configured_db_backend,
                "timed_out": False,
            },
            "neo4j_available": False,
            "neo4j_error": None if auth_enabled else "Service is shutting down.",
            "neo4j": {"available": False, "configured": bool((getattr(graph_store, "uri", "") or "").strip()), "mode": "demo_in_memory", "timed_out": False},
            "demo_mode": True,
            "storage_mode": "demo_in_memory",
            "ollama_available": False,
            "ollama_ready": False,
            "ollama_required": ollama_required,
            "ollama_model": None,
            "ollama_models": [],
            "ollama_error": None if auth_enabled else "Service is shutting down.",
            "ollama": {
                "available": False,
                "ready": False,
                "required": ollama_required,
                "active_model": None,
                "models": [],
                "timed_out": False,
            },
            "connectors": public_connectors,
            "connectors_configured": connectors_configured,
            "extraction_mode": extraction_mode,
            "synthesis_mode": synthesis_mode,
            "totals": None,
        }

    neo4j_configured = bool((getattr(graph_store, "uri", "") or "").strip())
    db_timed_out = False
    neo4j_timed_out = False
    ollama_timed_out = False

    def _probe_database() -> dict[str, Any]:
        if identity_store is None:
            return {
                "available": True,
                "configured": False,
                "backend": "not_configured",
                "error": None,
            }
        check_fn = getattr(identity_store, "check_health", None)
        if callable(check_fn):
            return check_fn(probe=probe, timeout_seconds=timeout_budget)
        if not probe:
            return {
                "available": True,
                "configured": True,
                "backend": configured_db_backend,
                "error": None,
            }
        from sqlalchemy import text

        with identity_store.engine.connect() as conn:
            conn.execute(text("SELECT 1")).scalar()
        return {
            "available": True,
            "configured": True,
            "backend": configured_db_backend,
            "error": None,
        }

    def _probe_neo4j() -> dict[str, Any]:
        if probe:
            return graph_store.check_health(attempt_reconnect=True, min_retry_interval=0.0)
        return graph_store.check_health(attempt_reconnect=False, min_retry_interval=10.0)

    def _probe_ollama() -> dict[str, Any]:
        if probe:
            return ollama_manager.check_health(use_cache=False, probe_timeout=timeout_budget)
        return ollama_manager.check_health(use_cache=True, probe_timeout=min(timeout_budget, 1.0))

    # Run dependency checks concurrently and never use blocking context-manager shutdown on timeout.
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=3, thread_name_prefix="cg-health-probe")
    db_fut = executor.submit(_probe_database)
    neo4j_fut = executor.submit(_probe_neo4j)
    ollama_fut = executor.submit(_probe_ollama)
    try:
        done, _ = concurrent.futures.wait(
            [db_fut, neo4j_fut, ollama_fut],
            timeout=timeout_budget,
        )
        if db_fut in done:
            try:
                db_status = db_fut.result()
            except Exception as exc:
                db_status = {
                    "available": False,
                    "configured": identity_store is not None,
                    "backend": configured_db_backend,
                    "error": redact_secrets(str(exc)) or type(exc).__name__,
                }
        else:
            db_timed_out = True
            db_fut.cancel()
            if metrics:
                metrics.record_background_task(task_type="health_probe", outcome="timeout")
            db_status = {
                "available": False,
                "configured": identity_store is not None,
                "backend": configured_db_backend,
                "error": "Connection timed out.",
            }

        if neo4j_fut in done:
            try:
                neo4j_status = neo4j_fut.result()
            except Exception as exc:
                neo4j_status = {
                    "available": False,
                    "configured": neo4j_configured,
                    "mode": "demo_in_memory",
                    "error": redact_secrets(str(exc)) or type(exc).__name__,
                }
        else:
            neo4j_timed_out = True
            neo4j_fut.cancel()
            if metrics:
                metrics.record_background_task(task_type="health_probe", outcome="timeout")
            neo4j_status = {
                "available": False,
                "configured": neo4j_configured,
                "mode": "demo_in_memory",
                "error": "Connection timed out.",
            }

        if ollama_fut in done:
            try:
                ollama_status = ollama_fut.result()
            except Exception as exc:
                ollama_status = {
                    "available": False,
                    "ready": False,
                    "active_model": None,
                    "models": [],
                    "error": redact_secrets(str(exc)) or type(exc).__name__,
                }
        else:
            ollama_timed_out = True
            ollama_fut.cancel()
            if metrics:
                metrics.record_background_task(task_type="health_probe", outcome="timeout")
            ollama_status = {
                "available": False,
                "ready": False,
                "active_model": None,
                "models": [],
                "error": "Connection timed out.",
            }
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

    db_ok = True if identity_store is None else bool(db_status.get("available"))
    neo4j_ok = bool(neo4j_status.get("available"))
    ollama_ok = bool(ollama_status.get("available"))
    ollama_ready = bool(ollama_status.get("ready"))
    ready = bool(db_ok and neo4j_ok and (ollama_ready or not ollama_required))

    blockers: list[str] = []
    warnings: list[str] = []
    if db_timed_out:
        blockers.append("database_probe_timeout")
    elif not db_ok:
        blockers.append("database_unavailable")

    if neo4j_timed_out:
        blockers.append("neo4j_probe_timeout")
    elif not neo4j_ok:
        blockers.append("neo4j_unavailable" if neo4j_configured else "neo4j_not_configured")

    if ollama_timed_out:
        (blockers if ollama_required else warnings).append("ollama_probe_timeout")
    elif not ollama_ok:
        (blockers if ollama_required else warnings).append("ollama_unavailable")
    elif not ollama_ready:
        (blockers if ollama_required else warnings).append("ollama_model_missing")

    # Fetch lightweight scalar counts only when requested (liveness/dashboard telemetry), never expensive analytics.
    totals: dict[str, int] | None = None
    if include_totals:
        totals_fn = getattr(graph_store, "get_health_totals", None)
        if callable(totals_fn):
            try:
                totals = totals_fn()
            except Exception:
                totals = {
                    "source_records": 0,
                    "synthetic_records": 0,
                    "extracted_entities": 0,
                    "graph_relationships": 0,
                    "historical_events": 0,
                    "communities": 0,
                }
        else:
            totals = graph_store.get_analytics().get("totals")

    safe_db_err = None if (auth_enabled or db_ok) else sanitize_dependency_error(db_status.get("error"))
    safe_neo4j_err = None if (auth_enabled or neo4j_ok) else sanitize_dependency_error(neo4j_status.get("error"))
    safe_ollama_err = None if (auth_enabled or ollama_ready) else sanitize_dependency_error(ollama_status.get("error"))

    public_db = {
        "available": db_ok,
        "configured": bool(db_status.get("configured", identity_store is not None)),
        "backend": str(db_status.get("backend") or configured_db_backend),
        "timed_out": db_timed_out,
    }
    public_neo4j = {
        "available": neo4j_ok,
        "configured": neo4j_configured,
        "mode": neo4j_status.get("mode", "demo_in_memory"),
        "timed_out": neo4j_timed_out,
    }
    public_ollama = {
        "available": ollama_ok,
        "ready": ollama_ready,
        "required": ollama_required,
        "active_model": ollama_status.get("active_model"),
        "models": list(ollama_status.get("models") or []),
        "timed_out": ollama_timed_out,
    }

    return {
        "status": "ok",
        "probe_type": "readiness" if probe else "liveness",
        "readiness_status": "ready" if ready else "degraded",
        "ready": ready,
        "shutting_down": False,
        "blockers": blockers,
        "warnings": warnings,
        "backend": {
            "available": True,
            "version": app_version,
            "env": app_env,
            "api_auth_enabled": auth_enabled,
            "rate_limit_requests_per_minute": rate_limit_rpm,
        },
        "database_available": db_ok,
        "database_error": safe_db_err,
        "database": public_db,
        "neo4j_available": neo4j_ok,
        "neo4j_error": safe_neo4j_err,
        "neo4j": public_neo4j,
        "demo_mode": not neo4j_ok,
        "storage_mode": neo4j_status.get("mode", "demo_in_memory"),
        "ollama_available": ollama_ok,
        "ollama_ready": ollama_ready,
        "ollama_required": ollama_required,
        "ollama_model": ollama_status.get("active_model"),
        "ollama_models": list(ollama_status.get("models") or []),
        "ollama_error": safe_ollama_err,
        "ollama": public_ollama,
        "connectors": public_connectors,
        "connectors_configured": connectors_configured,
        "extraction_mode": extraction_mode,
        "synthesis_mode": synthesis_mode,
        "totals": totals,
    }


def _resolve_effective_request(
    request: QueryRequest,
    conversations: ConversationStore,
    *,
    tenant_context: TenantContext | None = None,
) -> tuple[QueryRequest, list[ChatTurn]]:
    history = list(request.conversation_history)
    if request.session_id and not history:
        existing_sess = conversations.get_session(request.session_id, tenant_context=tenant_context)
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
    tenant_context: TenantContext | None = None,
) -> dict[str, Any]:
    session = conversations.append_turn(session_id, question, payload, tenant_context=tenant_context)
    graph_store.record_investigation(
        {
            "session_id": session["session_id"],
            "question": question,
            "evidence_count": evidence_count,
            "synthesis_mode": synthesis_mode,
            "graph_available": graph_store.available,
            "timestamp": session["updated_at"],
        },
        tenant_context=tenant_context,
    )
    return session


def run_query(
    request: QueryRequest,
    *,
    graph_store: GraphStore,
    conversations: ConversationStore,
    ollama_manager: OllamaClientManager,
    ai_gateway: Any | None = None,
    metrics: MetricsRegistry | None = None,
    tenant_context: TenantContext | None = None,
    workspace_settings: Any | None = None,
    vector_store: Any | None = None,
) -> QueryResponse:
    started_perf = time.monotonic()
    failed = False
    mode_label = "unknown"
    evidence_count = 0
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    can_persist = ctx is None or ctx.has_permission(PERM_WS_INVESTIGATION_CREATE)
    if request.session_id is not None and not can_persist:
        raise PermissionError("Current role cannot modify or persist conversation sessions.")
    conversations.validate_session_access(request.session_id, tenant_context=ctx)

    ws_cfg = workspace_settings.get(tenant_context=ctx) if workspace_settings is not None else {}
    ws_synthesis_mode = ws_cfg.get("synthesis_mode")
    ws_ollama_model = ws_cfg.get("ollama_model")

    with tenant_context_scope(ctx):
        try:
            effective_request, history = _resolve_effective_request(
                request,
                conversations,
                tenant_context=ctx,
            )
            retrieval = retrieve_temporal_context(
                effective_request,
                graph_store,
                tenant_context=ctx,
                vector_store=vector_store,
            )
            evidence_rows = retrieval["evidence"]
            subgraph = retrieval["subgraph"]
            query_plan = retrieval["query_plan"]
            conflict_dicts = retrieval.get("conflicts") or []

            synthesis = synthesize_answer(
                question=request.question,
                evidence=evidence_rows,
                subgraph=subgraph,
                conversation_history=history,
                query_plan=query_plan,
                mode=ws_synthesis_mode,
                model_name=ws_ollama_model,
                ollama_manager=ollama_manager,
                ai_gateway=ai_gateway,
                provider=request.provider,
                conflicts=conflict_dicts,
            )

            evidence_models = [
                Evidence(
                    source_id=row["source_id"],
                    source_type=row["source_type"],
                    source_name=row.get("source_name") or row["source_type"].upper(),
                    original_ref=row.get("original_ref") or row["source_id"],
                    timestamp=row["timestamp"],
                    valid_from=row.get("valid_from") or row["timestamp"],
                    valid_to=row.get("valid_to"),
                    tx_from=row.get("tx_from"),
                    tx_to=row.get("tx_to"),
                    version=int(row.get("version") or 1),
                    superseded=bool(row.get("superseded", False)),
                    superseded_by=row.get("superseded_by"),
                    text=row["text"],
                    author=row.get("author"),
                    team=row.get("team"),
                    entities=row.get("entities", []),
                    relationships=row.get("relationships", []),
                    relevance_reason=row.get("relevance_reason", ""),
                    retrieval_channels=row.get("retrieval_channels", []),
                    hybrid_score=row.get("hybrid_score"),
                    metadata=row.get("metadata", {}),
                )
                for row in evidence_rows
            ]
            conflict_models = [ConflictDetail(**c) for c in conflict_dicts]
            evidence_count = len(evidence_models)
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

            cid = ctx.correlation_id if ctx else get_correlation_id()
            response = QueryResponse(
                answer=synthesis["answer"],
                sections=synthesis["sections"],
                evidence=evidence_models,
                citations=citations,
                subgraph=subgraph,
                query_plan=query_plan,
                conflicts=conflict_models,
                follow_up_questions=followups,
                session_id=request.session_id,
                graph_available=graph_store.available,
                llm_available=synthesis["llm_available"],
                synthesis_mode=mode_label,
                note=note,
                correlation_id=cid,
            )

            if can_persist:
                session = _record_investigation_turn(
                    graph_store=graph_store,
                    conversations=conversations,
                    session_id=request.session_id,
                    question=request.question,
                    payload=response.model_dump(),
                    evidence_count=len(evidence_models),
                    synthesis_mode=mode_label,
                    tenant_context=ctx,
                )
                response.session_id = session["session_id"]
            else:
                response.session_id = None
            return response
        except Exception:
            failed = True
            raise
        finally:
            duration_sec = time.monotonic() - started_perf
            if metrics is not None:
                metrics.record_query(
                    mode="sync",
                    synthesis_category=_categorize_synthesis_mode(mode_label),
                    duration_seconds=duration_sec,
                    failed=failed,
                )
            logger.info(
                "Query executed mode=sync synthesis=%s evidence_count=%d duration_ms=%.1f failed=%s",
                mode_label,
                evidence_count,
                duration_sec * 1000.0,
                failed,
                extra={
                    "event": "query.completed",
                    "context": {
                        "mode": "sync",
                        "synthesis_mode": _categorize_synthesis_mode(mode_label),
                        "evidence_count": evidence_count,
                        "duration_ms": round(duration_sec * 1000.0, 2),
                        "failed": failed,
                        "org_id": ctx.org_id if ctx else None,
                        "workspace_id": ctx.workspace_id if ctx else None,
                    },
                },
            )


def stream_query(
    request: QueryRequest,
    *,
    graph_store: GraphStore,
    conversations: ConversationStore,
    ollama_manager: OllamaClientManager,
    ai_gateway: Any | None = None,
    metrics: MetricsRegistry | None = None,
    tenant_context: TenantContext | None = None,
    workspace_settings: Any | None = None,
    vector_store: Any | None = None,
) -> StreamingResponse:
    started_perf = time.monotonic()
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    can_persist = ctx is None or ctx.has_permission(PERM_WS_INVESTIGATION_CREATE)
    if request.session_id is not None and not can_persist:
        raise PermissionError("Current role cannot modify or persist conversation sessions.")
    conversations.validate_session_access(request.session_id, tenant_context=ctx)

    ws_cfg = workspace_settings.get(tenant_context=ctx) if workspace_settings is not None else {}
    ws_synthesis_mode = ws_cfg.get("synthesis_mode")
    ws_ollama_model = ws_cfg.get("ollama_model")

    with tenant_context_scope(ctx):
        effective_request, history = _resolve_effective_request(
            request,
            conversations,
            tenant_context=ctx,
        )
        retrieval = retrieve_temporal_context(
            effective_request,
            graph_store,
            tenant_context=ctx,
            vector_store=vector_store,
        )
        evidence_rows = retrieval["evidence"]
        subgraph = retrieval["subgraph"]
        query_plan = retrieval["query_plan"]
        conflict_dicts = retrieval.get("conflicts") or []
        followups = suggest_follow_up_questions(request.question, evidence_rows)
        cid = ctx.correlation_id if ctx else get_correlation_id()

    usage_store = getattr(ai_gateway, "usage_store", None) if ai_gateway is not None else None
    if (
        evidence_rows
        and usage_store is not None
        and (ws_synthesis_mode or "auto").strip().lower() != "heuristic"
    ):
        est_prompt = max(64, len(request.question) // 4 + sum(len(str(r.get("text") or "")) // 4 for r in evidence_rows[:8]))
        usage_store.check_quota(
            operation="query_stream",
            provider=(request.provider or settings.ai_default_provider or "ollama"),
            estimated_tokens=est_prompt,
            tenant_context=ctx,
        )

    def event_generator():
        mode_label = "unknown"
        failed = False
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        set_current_tenant_context(ctx)
        try:
            meta_event = {
                "type": "metadata",
                "evidence": evidence_rows,
                "citations": [c.model_dump() for c in build_citations(evidence_rows)],
                "subgraph": subgraph,
                "query_plan": query_plan.model_dump(),
                "conflicts": conflict_dicts,
                "follow_up_questions": followups,
                "graph_available": graph_store.available,
                "correlation_id": cid,
            }
            yield f"data: {json.dumps(meta_event)}\n\n"

            final_payload: dict[str, Any] | None = None
            for chunk in stream_synthesize_answer(
                question=request.question,
                evidence=evidence_rows,
                subgraph=subgraph,
                conversation_history=history,
                query_plan=query_plan,
                mode=ws_synthesis_mode,
                model_name=ws_ollama_model,
                ollama_manager=ollama_manager,
                ai_gateway=ai_gateway,
                provider=request.provider,
                conflicts=conflict_dicts,
            ):
                if chunk["type"] == "token":
                    yield f"data: {json.dumps(chunk)}\n\n"
                elif chunk["type"] == "final":
                    final_payload = chunk

            if final_payload:
                mode_label = str(final_payload.get("synthesis_mode") or "unknown")
                if can_persist:
                    session = _record_investigation_turn(
                        graph_store=graph_store,
                        conversations=conversations,
                        session_id=request.session_id,
                        question=request.question,
                        payload={
                            **final_payload,
                            "evidence": evidence_rows,
                            "subgraph": subgraph,
                            "conflicts": conflict_dicts,
                            "follow_up_questions": followups,
                            "query_plan": query_plan.model_dump(),
                        },
                        evidence_count=len(evidence_rows),
                        synthesis_mode=final_payload["synthesis_mode"],
                        tenant_context=ctx,
                    )
                    final_payload["session_id"] = session["session_id"]
                else:
                    final_payload["session_id"] = None
                final_payload["graph_available"] = graph_store.available
                final_payload["conflicts"] = conflict_dicts
                final_payload["follow_up_questions"] = followups
                final_payload["correlation_id"] = cid
                yield f"data: {json.dumps(final_payload)}\n\n"
        except Exception:
            failed = True
            raise
        finally:
            set_current_tenant_context(None)
            duration_sec = time.monotonic() - started_perf
            if metrics is not None:
                metrics.record_query(
                    mode="stream",
                    synthesis_category=_categorize_synthesis_mode(mode_label),
                    duration_seconds=duration_sec,
                    failed=failed,
                )
            logger.info(
                "Query executed mode=stream synthesis=%s evidence_count=%d duration_ms=%.1f failed=%s",
                mode_label,
                len(evidence_rows),
                duration_sec * 1000.0,
                failed,
                extra={
                    "event": "query.completed",
                    "context": {
                        "mode": "stream",
                        "synthesis_mode": _categorize_synthesis_mode(mode_label),
                        "evidence_count": len(evidence_rows),
                        "duration_ms": round(duration_sec * 1000.0, 2),
                        "failed": failed,
                        "org_id": ctx.org_id if ctx else None,
                        "workspace_id": ctx.workspace_id if ctx else None,
                    },
                },
            )

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    if cid:
        headers["X-Correlation-ID"] = cid
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers=headers,
    )


def run_forensic_snapshot(
    request: QueryRequest,
    *,
    graph_store: GraphStore,
    ollama_manager: OllamaClientManager,
    ai_gateway: Any | None = None,
    metrics: MetricsRegistry | None = None,
    tenant_context: TenantContext | None = None,
    workspace_settings: Any | None = None,
    vector_store: Any | None = None,
) -> dict[str, Any]:
    """Execute a stateless temporal GraphRAG query and build a complete investigation snapshot."""
    started_perf = time.monotonic()
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    ws_cfg = workspace_settings if isinstance(workspace_settings, dict) else (
        workspace_settings.get(tenant_context=ctx) if workspace_settings is not None else {}
    )
    ws_synthesis_mode = ws_cfg.get("synthesis_mode")
    ws_ollama_model = ws_cfg.get("ollama_model")

    mode_label = "unknown"
    failed = False
    evidence_count = 0
    try:
        with tenant_context_scope(ctx):
            retrieval = retrieve_temporal_context(
                request,
                graph_store,
                tenant_context=ctx,
                vector_store=vector_store,
            )
            evidence_rows = retrieval["evidence"]
            evidence_count = len(evidence_rows)
            subgraph = retrieval["subgraph"]
            query_plan = retrieval["query_plan"]
            conflict_dicts = retrieval.get("conflicts") or []

            synthesis = synthesize_answer(
                question=request.question,
                evidence=evidence_rows,
                subgraph=subgraph,
                conversation_history=[],
                query_plan=query_plan,
                mode=ws_synthesis_mode,
                model_name=ws_ollama_model,
                ollama_manager=ollama_manager,
                ai_gateway=ai_gateway,
                provider=request.provider,
                conflicts=conflict_dicts,
            )
            mode_label = str(synthesis["synthesis_mode"])
            citations = [c.model_dump() for c in build_citations(evidence_rows)]
            timeline_events = [
                {
                    "source_id": row.get("source_id"),
                    "source_type": row.get("source_type") or "document",
                    "timestamp": row.get("timestamp") or row.get("valid_from") or "",
                    "valid_from": row.get("valid_from") or row.get("timestamp"),
                    "valid_to": row.get("valid_to"),
                    "tx_from": row.get("tx_from"),
                    "tx_to": row.get("tx_to"),
                    "author": row.get("author"),
                    "summary": str(row.get("text") or "")[:240],
                    "entities": list(row.get("entities") or [])[:8],
                }
                for row in evidence_rows
            ]
            return {
                "question": request.question,
                "answer": synthesis["answer"],
                "sections": synthesis.get("sections") or {},
                "synthesis_mode": mode_label,
                "llm_available": bool(synthesis.get("llm_available")),
                "citations": citations,
                "evidence": evidence_rows,
                "subgraph": subgraph,
                "conflicts": conflict_dicts,
                "timeline_events": timeline_events,
                "query_plan": query_plan.model_dump(),
                "correlation_id": ctx.correlation_id if ctx else get_correlation_id(),
            }
    except Exception:
        failed = True
        raise
    finally:
        if metrics is not None:
            metrics.record_query(
                mode="investigation_snapshot",
                synthesis_category=_categorize_synthesis_mode(mode_label),
                duration_seconds=time.monotonic() - started_perf,
                failed=failed,
            )
        logger.debug(
            "Investigation forensic snapshot evidence=%d synthesis=%s",
            evidence_count,
            mode_label,
        )
