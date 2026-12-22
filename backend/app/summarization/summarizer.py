from __future__ import annotations

from typing import Any

from app.auth import TenantContext, enforce_default_workspace_data_plane, get_current_tenant_context, tenant_context_scope
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager
from app.ingestion.normalizer import normalize_bound_timestamp
from app.models import SummarizeRequest, SummarizeResponse
from app.observability import get_correlation_id
from app.retrieval.hybrid import detect_evidence_conflicts
from app.retrieval.query_planner import min_utc_bound, validate_time_range
from app.retrieval.temporal import _build_filtered_subgraph, _query_store_temporal
from app.temporal_rag.answer import build_citations, synthesize_answer


def summarize_graph_scope(
    req: SummarizeRequest,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
    tenant_context: TenantContext | None = None,
    workspace_settings: Any | None = None,
    ai_gateway: Any | None = None,
) -> SummarizeResponse:
    """Summarize a person, technology, project, period, or connected community with citations."""
    ctx = tenant_context or get_current_tenant_context()
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    ws_cfg = workspace_settings.get(tenant_context=ctx) if workspace_settings is not None else {}
    with tenant_context_scope(ctx):
        return _summarize_graph_scope_impl(
            req,
            graph_store,
            ollama_manager=ollama_manager,
            synthesis_mode=ws_cfg.get("synthesis_mode"),
            model_name=ws_cfg.get("ollama_model"),
            ai_gateway=ai_gateway,
        )


def _summarize_graph_scope_impl(
    req: SummarizeRequest,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
    synthesis_mode: str | None = None,
    model_name: str | None = None,
    ai_gateway: Any | None = None,
) -> SummarizeResponse:
    ctx = get_current_tenant_context()
    norm_start = normalize_bound_timestamp(req.start_date, end_of_day=False)
    norm_end = normalize_bound_timestamp(req.end_date, end_of_day=True)
    norm_as_of = normalize_bound_timestamp(getattr(req, "as_of", None), end_of_day=True)
    norm_valid_at = normalize_bound_timestamp(getattr(req, "valid_at", None), end_of_day=True)
    norm_tx_as_of = normalize_bound_timestamp(getattr(req, "tx_as_of", None), end_of_day=True)
    include_history = bool(getattr(req, "include_history", False))
    effective_end = min_utc_bound(norm_end, norm_as_of)
    validate_time_range(norm_start, norm_end)
    validate_time_range(norm_start, effective_end)

    target_label = req.target_name or (
        f"Community #{req.community_id}" if req.community_id is not None else "Selected Period"
    )
    evidence: list[dict[str, Any]] = []
    subgraph: dict[str, Any] = {"nodes": [], "edges": [], "highlighted_node_ids": [], "highlighted_edge_ids": []}

    if req.target_type == "period":
        res = _query_store_temporal(
            graph_store,
            start_date=norm_start,
            end_date=effective_end,
            valid_at=norm_valid_at,
            tx_as_of=norm_tx_as_of,
            include_history=include_history,
            limit=25,
            tenant_context=ctx,
        )
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        target_label = f"{norm_start or req.start_date or 'Start'} → {effective_end or req.end_date or 'Present'}"
        prompt_q = f"Summarize the engineering discussions, decisions, and events during {target_label}."
    elif req.target_type == "community":
        analytics = graph_store.get_analytics(tenant_context=ctx)
        communities = analytics.get("communities", [])
        chosen = None
        if req.community_id is not None:
            for c in communities:
                if c["community_id"] == req.community_id:
                    chosen = c
                    break
        elif communities:
            chosen = communities[0]

        members = chosen["members"] if chosen else []
        target_label = f"Community #{chosen['community_id']} ({', '.join(members[:4])})" if chosen else "Empty Community"
        res = (
            _query_store_temporal(
                graph_store,
                entities=members,
                start_date=norm_start,
                end_date=effective_end,
                valid_at=norm_valid_at,
                tx_as_of=norm_tx_as_of,
                include_history=include_history,
                limit=25,
                tenant_context=ctx,
            )
            if members
            else {"evidence": [], "subgraph": subgraph}
        )
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        prompt_q = f"Summarize the shared history and relationships of graph community: {', '.join(members)}."
    else:
        entity_name = req.target_name or ""
        res = _query_store_temporal(
            graph_store,
            entities=[entity_name] if entity_name else None,
            start_date=norm_start,
            end_date=effective_end,
            valid_at=norm_valid_at,
            tx_as_of=norm_tx_as_of,
            include_history=include_history,
            limit=25,
            tenant_context=ctx,
        )
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        prompt_q = (
            f"Provide a chronological forensic summary for {req.target_type} '{entity_name}', "
            f"covering key actions, decisions, relationships, and outcomes."
        )

    evidence, subgraph = _build_filtered_subgraph(
        subgraph,
        evidence,
        norm_start,
        effective_end,
        valid_at=norm_valid_at,
        tx_as_of=norm_tx_as_of,
        include_history=include_history,
    )
    conflicts = detect_evidence_conflicts(evidence) if evidence else []

    synthesis = synthesize_answer(
        question=prompt_q,
        evidence=evidence,
        subgraph=subgraph,
        mode=synthesis_mode,
        model_name=model_name,
        ollama_manager=ollama_manager,
        conflicts=conflicts,
        ai_gateway=ai_gateway,
        provider=getattr(req, "provider", None),
    )

    milestones = [
        f"{item['timestamp'][:10]} · [{item['source_id']}] {item['text']}"
        for item in evidence[:10]
    ]
    entities_involved = sorted(
        {ent for item in evidence for ent in item.get("entities", [])}
    )

    return SummarizeResponse(
        target_type=req.target_type,
        target_label=target_label,
        summary=synthesis["answer"],
        key_milestones=milestones,
        entities_involved=entities_involved,
        citations=build_citations(evidence),
        subgraph=subgraph,
        synthesis_mode=synthesis["synthesis_mode"],
        correlation_id=get_correlation_id(),
    )
