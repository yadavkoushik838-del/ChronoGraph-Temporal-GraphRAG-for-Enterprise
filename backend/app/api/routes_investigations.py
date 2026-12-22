from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from app.api.deps import (
    get_ai_gateway,
    get_graph_store,
    get_investigation_store,
    get_metrics,
    get_ollama_manager,
    get_services,
    require_permission,
)
from app.auth import (
    PERM_WS_INVESTIGATION_CREATE,
    PERM_WS_INVESTIGATION_READ_SHARED,
    TenantContext,
    enforce_default_workspace_data_plane,
)
from app.auth.rbac import log_tenant_event
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.investigations import (
    InvestigationConflictError,
    InvestigationWorkspaceStore,
    can_modify_investigation,
)
from app.models import (
    InvestigationCreateRequest,
    InvestigationNoteCreateRequest,
    InvestigationQueryRequest,
    InvestigationUpdateRequest,
    QueryRequest,
)
from app.observability import MetricsRegistry
from app.security import rate_limiter
from app.services.container import ServiceContainer
from app.services.investigation_service import run_forensic_snapshot


def create_investigations_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["investigations"],
    )

    @r.get("/investigations")
    def list_investigations(
        status: str | None = Query(default=None),
        severity: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_READ_SHARED)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
    ) -> dict[str, Any]:
        items = store.list_investigations(
            status=status,
            severity=severity,
            limit=limit,
            tenant_context=ctx,
        )
        return {"investigations": items, "total": len(items)}

    @r.post(
        "/investigations",
        status_code=201,
        dependencies=[Depends(rate_limiter.check)],
    )
    def create_investigation(
        request: InvestigationCreateRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        ai_gateway: Any = Depends(get_ai_gateway),
        services: ServiceContainer = Depends(get_services),
    ) -> dict[str, Any]:
        answer_snapshot = request.answer_snapshot
        synthesis_mode = request.synthesis_mode
        citations = list(request.citations)
        evidence = list(request.evidence)
        subgraph = dict(request.subgraph)
        conflicts = list(request.conflicts)
        timeline_events = list(request.timeline_events)

        if request.auto_populate_from_query and request.question.strip():
            enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
            ws_cfg = (
                services.workspace_settings.get(tenant_context=ctx)
                if services.workspace_settings is not None
                else {}
            )
            snap = run_forensic_snapshot(
                QueryRequest(
                    question=request.question.strip(),
                    as_of=request.as_of,
                    valid_at=request.valid_at,
                    tx_as_of=request.tx_as_of,
                ),
                graph_store=graph_store,
                ollama_manager=ollama_manager,
                ai_gateway=ai_gateway,
                metrics=metrics,
                tenant_context=ctx,
                workspace_settings=ws_cfg,
                vector_store=services.vector_store,
            )
            answer_snapshot = snap["answer"]
            synthesis_mode = snap["synthesis_mode"]
            citations = snap["citations"]
            evidence = snap["evidence"]
            subgraph = snap["subgraph"]
            conflicts = snap["conflicts"]
            timeline_events = snap["timeline_events"]

        created = store.create_investigation(
            title=request.title,
            description=request.description,
            question=request.question,
            status=request.status,
            severity=request.severity,
            assigned_to_user_id=request.assigned_to_user_id,
            session_id=request.session_id,
            as_of=request.as_of,
            valid_at=request.valid_at,
            tx_as_of=request.tx_as_of,
            answer_snapshot=answer_snapshot,
            synthesis_mode=synthesis_mode,
            tags=request.tags,
            citations=citations,
            evidence=evidence,
            subgraph=subgraph,
            conflicts=conflicts,
            timeline_events=timeline_events,
            tenant_context=ctx,
        )
        log_tenant_event(
            action="investigation.created",
            decision="allow",
            tenant_context=ctx,
            permission=PERM_WS_INVESTIGATION_CREATE,
            reason=f"Created investigation {created['investigation_id']}: '{created['title'][:64]}'",
        )
        return created

    @r.get("/investigations/{investigation_id}")
    def get_investigation(
        investigation_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_READ_SHARED)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
    ) -> dict[str, Any]:
        inv = store.get_investigation(investigation_id, include_notes=True, tenant_context=ctx)
        if not inv:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        return inv

    @r.patch(
        "/investigations/{investigation_id}",
        dependencies=[Depends(rate_limiter.check)],
    )
    def update_investigation(
        investigation_id: str,
        request: InvestigationUpdateRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
    ) -> dict[str, Any]:
        existing = store.get_investigation(investigation_id, include_notes=False, tenant_context=ctx)
        if not existing:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        if not can_modify_investigation(existing, ctx):
            raise HTTPException(
                status_code=403,
                detail="Only the investigation owner or a workspace administrator may modify this investigation.",
            )
        try:
            updated = store.update_investigation(
                investigation_id,
                title=request.title,
                description=request.description,
                status=request.status,
                severity=request.severity,
                assigned_to_user_id=request.assigned_to_user_id,
                tags=request.tags,
                expected_version=request.expected_version,
                tenant_context=ctx,
            )
        except InvestigationConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not updated:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        log_tenant_event(
            action="investigation.updated",
            decision="allow",
            tenant_context=ctx,
            permission=PERM_WS_INVESTIGATION_CREATE,
            reason=f"Updated investigation {investigation_id} status={updated['status']} version={updated['version']}",
        )
        return updated

    @r.delete(
        "/investigations/{investigation_id}",
        dependencies=[Depends(rate_limiter.check)],
    )
    def delete_investigation(
        investigation_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
    ) -> dict[str, Any]:
        existing = store.get_investigation(investigation_id, include_notes=False, tenant_context=ctx)
        if not existing:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        if not can_modify_investigation(existing, ctx):
            raise HTTPException(
                status_code=403,
                detail="Only the investigation owner or a workspace administrator may delete this investigation.",
            )
        deleted = store.delete_investigation(investigation_id, tenant_context=ctx)
        if not deleted:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        log_tenant_event(
            action="investigation.deleted",
            decision="allow",
            tenant_context=ctx,
            permission=PERM_WS_INVESTIGATION_CREATE,
            reason=f"Deleted investigation {investigation_id}",
        )
        return {"deleted": True, "investigation_id": investigation_id}

    @r.post(
        "/investigations/{investigation_id}/notes",
        status_code=201,
        dependencies=[Depends(rate_limiter.check)],
    )
    def add_investigation_note(
        investigation_id: str,
        request: InvestigationNoteCreateRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
    ) -> dict[str, Any]:
        note = store.add_note(
            investigation_id,
            note_type=request.note_type,
            body=request.body,
            cited_source_ids=request.cited_source_ids,
            tenant_context=ctx,
        )
        if not note:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        log_tenant_event(
            action="investigation.note.added",
            decision="allow",
            tenant_context=ctx,
            permission=PERM_WS_INVESTIGATION_CREATE,
            reason=f"Added {note['note_type']} note {note['note_id']} to {investigation_id}",
        )
        return note

    @r.post(
        "/investigations/{investigation_id}/run-query",
        dependencies=[Depends(rate_limiter.check)],
    )
    def run_investigation_query(
        investigation_id: str,
        request: InvestigationQueryRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        store: InvestigationWorkspaceStore = Depends(get_investigation_store),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        ai_gateway: Any = Depends(get_ai_gateway),
        services: ServiceContainer = Depends(get_services),
    ) -> dict[str, Any]:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        existing = store.get_investigation(investigation_id, include_notes=False, tenant_context=ctx)
        if not existing:
            raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
        if request.save_snapshot and not can_modify_investigation(existing, ctx):
            raise HTTPException(
                status_code=403,
                detail="Only the investigation owner or a workspace administrator may overwrite this investigation snapshot.",
            )
        eff_question = (request.question or existing.get("question") or "").strip()
        if len(eff_question) < 3:
            raise HTTPException(status_code=400, detail="Investigation has no question; provide a question >= 3 chars.")

        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        q_req = QueryRequest(
            question=eff_question,
            as_of=request.as_of if request.as_of is not None else existing.get("as_of"),
            valid_at=request.valid_at if request.valid_at is not None else existing.get("valid_at"),
            tx_as_of=request.tx_as_of if request.tx_as_of is not None else existing.get("tx_as_of"),
            include_history=request.include_history,
            retrieval_mode=request.retrieval_mode,
            provider=request.provider,
        )
        snap = run_forensic_snapshot(
            q_req,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            ai_gateway=ai_gateway,
            metrics=metrics,
            tenant_context=ctx,
            workspace_settings=ws_cfg,
            vector_store=services.vector_store,
        )
        if request.save_snapshot:
            saved = store.save_query_snapshot(
                investigation_id,
                question=eff_question,
                as_of=q_req.as_of,
                valid_at=q_req.valid_at,
                tx_as_of=q_req.tx_as_of,
                answer_snapshot=snap["answer"],
                synthesis_mode=snap["synthesis_mode"],
                citations=snap["citations"],
                evidence=snap["evidence"],
                subgraph=snap["subgraph"],
                conflicts=snap["conflicts"],
                timeline_events=snap["timeline_events"],
                tenant_context=ctx,
            )
            if not saved:
                raise HTTPException(status_code=404, detail=f"Investigation '{investigation_id}' not found.")
            return {"investigation": saved, "snapshot": snap}
        return {"investigation": existing, "snapshot": snap}

    return r


router = create_investigations_router("/api")
workspace_router = create_investigations_router("/api/workspaces/{workspace_id}")
