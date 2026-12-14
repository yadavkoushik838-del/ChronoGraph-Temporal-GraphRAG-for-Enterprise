from __future__ import annotations

from typing import Any

from app.models import QueryRequest
from app.retrieval.query_planner import plan_temporal_query


def retrieve_temporal_context(request: QueryRequest, graph_store: Any) -> dict[str, Any]:
    """Execute planned temporal graph retrieval returning plan, chronological evidence, and subgraph."""
    plan, terms = plan_temporal_query(
        question=request.question,
        conversation_history=request.conversation_history,
        explicit_start_date=request.start_date,
        explicit_end_date=request.end_date,
    )

    # Resolve relative temporal anchors such as "before the decision" or "after the migration decision"
    if (
        plan.temporal_focus in {"before", "after"}
        and plan.start_date is None
        and plan.end_date is None
        and hasattr(graph_store, "get_decision_anchors")
    ):
        anchors = graph_store.get_decision_anchors()
        if anchors:
            anchor_ts = anchors[0]["timestamp"]
            if plan.temporal_focus == "before":
                plan.end_date = anchor_ts
            else:
                plan.start_date = anchor_ts

    result = graph_store.query_temporal(
        entities=plan.entities,
        relation_types=plan.relation_intents,
        terms=terms,
        start_date=plan.start_date,
        end_date=plan.end_date,
        source_types=request.source_types,
        limit=request.limit,
    )

    # Broaden relation intents if strict combination yielded nothing, while respecting explicit date filters
    if not result.get("evidence") and (plan.relation_intents or plan.entities):
        result = graph_store.query_temporal(
            entities=plan.entities,
            relation_types=None,
            terms=terms,
            start_date=plan.start_date,
            end_date=plan.end_date,
            source_types=request.source_types,
            limit=request.limit,
        )

    # Only clear inferred date bounds if no explicit start/end date was provided AND temporal_focus was not a range/before/after
    if (
        not result.get("evidence")
        and (plan.start_date or plan.end_date)
        and not (request.start_date or request.end_date)
        and plan.temporal_focus not in {"range", "period", "point", "point_in_time", "before", "after"}
    ):
        result = graph_store.query_temporal(
            entities=plan.entities,
            relation_types=None,
            terms=terms,
            start_date=None,
            end_date=None,
            source_types=request.source_types,
            limit=request.limit,
        )

    return {
        "query_plan": plan,
        "evidence": result.get("evidence", []),
        "subgraph": result.get(
            "subgraph",
            {"nodes": [], "edges": [], "highlighted_node_ids": [], "highlighted_edge_ids": []},
        ),
    }


def retrieve_evidence(question: str, graph_store: Any) -> list[dict[str, Any]]:
    """Backwards-compatible retrieval helper returning chronological evidence rows."""
    req = QueryRequest(question=question)
    return retrieve_temporal_context(req, graph_store)["evidence"]
