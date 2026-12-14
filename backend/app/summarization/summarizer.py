from __future__ import annotations

from typing import Any

from app.extraction.ollama_client import OllamaClientManager
from app.models import SummarizeRequest, SummarizeResponse
from app.temporal_rag.answer import build_citations, synthesize_answer


def summarize_graph_scope(
    req: SummarizeRequest,
    graph_store: Any,
    ollama_manager: OllamaClientManager | None = None,
) -> SummarizeResponse:
    """Summarize a person, technology, project, period, or connected community with citations."""
    target_label = req.target_name or (
        f"Community #{req.community_id}" if req.community_id is not None else "Selected Period"
    )
    evidence: list[dict[str, Any]] = []
    subgraph: dict[str, Any] = {"nodes": [], "edges": [], "highlighted_node_ids": [], "highlighted_edge_ids": []}

    if req.target_type == "period":
        res = graph_store.query_temporal(
            start_date=req.start_date,
            end_date=req.end_date,
            limit=25,
        )
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        target_label = f"{req.start_date or 'Start'} → {req.end_date or 'Present'}"
        prompt_q = f"Summarize the engineering discussions, decisions, and events during {target_label}."
    elif req.target_type == "community":
        analytics = graph_store.get_analytics()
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
        res = graph_store.query_temporal(entities=members, limit=25) if members else {"evidence": [], "subgraph": subgraph}
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        prompt_q = f"Summarize the shared history and relationships of graph community: {', '.join(members)}."
    else:
        entity_name = req.target_name or ""
        res = graph_store.query_temporal(
            entities=[entity_name] if entity_name else None,
            start_date=req.start_date,
            end_date=req.end_date,
            limit=25,
        )
        evidence = res.get("evidence", [])
        subgraph = res.get("subgraph", subgraph)
        prompt_q = (
            f"Provide a chronological forensic summary for {req.target_type} '{entity_name}', "
            f"covering key actions, decisions, relationships, and outcomes."
        )

    synthesis = synthesize_answer(
        question=prompt_q,
        evidence=evidence,
        subgraph=subgraph,
        ollama_manager=ollama_manager,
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
    )
