from __future__ import annotations

import json
import re
from typing import Any

from app.models import QueryRequest
from app.retrieval.query_planner import extract_subject_constraints, plan_temporal_query

_EMPTY_SUBGRAPH: dict[str, Any] = {
    "nodes": [],
    "edges": [],
    "highlighted_node_ids": [],
    "highlighted_edge_ids": [],
}


def _record_search_blob(row: dict[str, Any]) -> str:
    parts = [
        str(row.get("source_id") or ""),
        str(row.get("source_type") or ""),
        str(row.get("source_name") or ""),
        str(row.get("original_ref") or ""),
        str(row.get("text") or ""),
        str(row.get("author") or ""),
        str(row.get("team") or ""),
        " ".join(str(e) for e in (row.get("entities") or [])),
    ]
    meta = row.get("metadata")
    if isinstance(meta, dict) and meta:
        parts.append(json.dumps(meta))
    return " ".join(parts).lower()


def _term_in_blob(term: str, blob: str) -> bool:
    low = term.lower()
    if re.search(rf"\b{re.escape(low)}\b", blob) or low in blob:
        return True
    if len(low) >= 4 and low.endswith("s") and not low.endswith("ss"):
        singular = low[:-1]
        if singular in blob:
            return True
    if len(low) >= 5 and low.endswith("es"):
        singular_es = low[:-2]
        if singular_es in blob:
            return True
    return False


def _evidence_supports_subject(
    explicit_entities: list[str],
    topic_terms: list[str],
    evidence: list[dict[str, Any]],
) -> bool:
    """Reject pure relation-intent hits when user's entities or subject topics are absent from evidence."""
    if not evidence:
        return False
    if not explicit_entities and not topic_terms:
        return True

    blobs = [_record_search_blob(row) for row in evidence]
    entity_sets = [{str(e).lower() for e in (row.get("entities") or [])} for row in evidence]

    def _entity_present(ent: str) -> bool:
        e_low = ent.lower()
        return any(
            e_low in blob or any(e_low in en or en in e_low for en in eset)
            for blob, eset in zip(blobs, entity_sets, strict=True)
        )

    matched_entities = [ent for ent in explicit_entities if _entity_present(ent)]
    unmatched_entities = [ent for ent in explicit_entities if ent not in matched_entities]
    if explicit_entities and not matched_entities:
        return False
    # If an explicit unknown proper-noun entity (e.g., "Acme" or "Azure") was requested alongside
    # a known actor ("Alice"), do not answer with unrelated records for that actor alone.
    if unmatched_entities and matched_entities:
        # Check if all matched entities were merely actors/teams while the target noun entity is absent
        for ue in unmatched_entities:
            if ue.lower() not in {"team", "board"}:
                return False

    matched_topics = [tok for tok in topic_terms if any(_term_in_blob(tok, blob) for blob in blobs)]
    unmatched_topics = [tok for tok in topic_terms if tok not in matched_topics]
    if topic_terms and not matched_topics:
        if not matched_entities or len(unmatched_topics) >= 2:
            return False

    return True


def _query_store_temporal(graph_store: Any, **kwargs: Any) -> dict[str, Any]:
    """Call graph_store.query_temporal passing topic_terms if the store signature accepts it."""
    try:
        return graph_store.query_temporal(**kwargs)
    except TypeError:
        kwargs.pop("topic_terms", None)
        return graph_store.query_temporal(**kwargs)


def retrieve_temporal_context(request: QueryRequest, graph_store: Any) -> dict[str, Any]:
    """Execute planned temporal graph retrieval returning plan, chronological evidence, and subgraph."""
    plan, terms = plan_temporal_query(
        question=request.question,
        conversation_history=request.conversation_history,
        explicit_start_date=request.start_date,
        explicit_end_date=request.end_date,
        explicit_as_of=getattr(request, "as_of", None),
    )
    explicit_entities, topic_terms = extract_subject_constraints(request.question)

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

    result = _query_store_temporal(
        graph_store,
        entities=plan.entities,
        relation_types=plan.relation_intents,
        terms=terms,
        topic_terms=topic_terms,
        start_date=plan.start_date,
        end_date=plan.end_date,
        source_types=request.source_types,
        limit=request.limit,
    )

    # Broaden relation intents if strict combination yielded nothing, while respecting explicit date filters
    if not result.get("evidence") and (plan.relation_intents or plan.entities):
        result = _query_store_temporal(
            graph_store,
            entities=plan.entities,
            relation_types=None,
            terms=terms,
            topic_terms=topic_terms,
            start_date=plan.start_date,
            end_date=plan.end_date,
            source_types=request.source_types,
            limit=request.limit,
        )

    # Only clear inferred date bounds if no explicit start/end/as_of date was provided AND temporal_focus allows
    has_explicit_bound = bool(request.start_date or request.end_date or getattr(request, "as_of", None))
    if (
        not result.get("evidence")
        and (plan.start_date or plan.end_date)
        and not has_explicit_bound
        and plan.temporal_focus not in {"range", "period", "point", "point_in_time", "before", "after"}
    ):
        result = _query_store_temporal(
            graph_store,
            entities=plan.entities,
            relation_types=None,
            terms=terms,
            topic_terms=topic_terms,
            start_date=None,
            end_date=None,
            source_types=request.source_types,
            limit=request.limit,
        )

    evidence = result.get("evidence", [])
    subgraph = result.get("subgraph", dict(_EMPTY_SUBGRAPH))

    # Strict temporal boundary enforcement so future events can never leak past explicit bounds / as_of
    if evidence and (plan.start_date or plan.end_date):
        filtered_evidence = []
        for row in evidence:
            ts = str(row.get("timestamp") or "")
            if plan.start_date and ts and ts < plan.start_date:
                continue
            if plan.end_date and ts and ts > plan.end_date:
                continue
            filtered_evidence.append(row)
        evidence = filtered_evidence
        kept_sids = {r.get("source_id") for r in evidence}
        if not evidence:
            subgraph = dict(_EMPTY_SUBGRAPH)
        else:
            edges = [
                e
                for e in (subgraph.get("edges") or [])
                if e.get("source_id") in kept_sids
                and (not plan.end_date or not e.get("timestamp") or str(e.get("timestamp")) <= plan.end_date)
                and (not plan.start_date or not e.get("timestamp") or str(e.get("timestamp")) >= plan.start_date)
            ]
            node_ids = {nid for e in edges for nid in (e.get("source"), e.get("target"))}
            nodes = [n for n in (subgraph.get("nodes") or []) if not node_ids or n.get("id") in node_ids]
            subgraph = {
                "nodes": nodes,
                "edges": edges,
                "highlighted_node_ids": [n["id"] for n in nodes],
                "highlighted_edge_ids": [e["id"] for e in edges],
            }

    if evidence and not _evidence_supports_subject(explicit_entities, topic_terms, evidence):
        evidence = []
        subgraph = dict(_EMPTY_SUBGRAPH)

    return {
        "query_plan": plan,
        "evidence": evidence,
        "subgraph": subgraph,
    }


def retrieve_evidence(question: str, graph_store: Any) -> list[dict[str, Any]]:
    """Backwards-compatible retrieval helper returning chronological evidence rows."""
    req = QueryRequest(question=question)
    return retrieve_temporal_context(req, graph_store)["evidence"]
