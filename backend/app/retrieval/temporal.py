from __future__ import annotations

import inspect
import json
import re
from typing import Any

from app.auth.context import TenantContext, get_current_tenant_context
from app.ingestion.normalizer import (
    format_utc_timestamp,
    is_within_time_window,
    try_parse_utc_datetime,
    utc_sort_key,
)
from app.models import QueryRequest
from app.retrieval.query_planner import (
    extract_subject_constraints,
    min_utc_bound,
    plan_temporal_query,
    validate_time_range,
)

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
    """Call graph_store.query_temporal passing supported optional parameters cleanly."""
    fn = graph_store.query_temporal
    try:
        sig = inspect.signature(fn)
        accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        if not accepts_var_kw:
            kwargs = {k: v for k, v in kwargs.items() if k in sig.parameters}
    except (ValueError, TypeError):
        pass
    try:
        return fn(**kwargs)
    except TypeError:
        kwargs.pop("topic_terms", None)
        kwargs.pop("tenant_context", None)
        return fn(**kwargs)


def _get_decision_anchors(
    graph_store: Any,
    *,
    as_of: str | None = None,
    tenant_context: TenantContext | None = None,
) -> list[dict[str, str]]:
    """Retrieve decision anchors strictly observable at or before as_of, sorted chronologically."""
    fn = getattr(graph_store, "get_decision_anchors", None)
    if not callable(fn):
        return []
    call_kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(fn)
        accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        if accepts_var_kw or "as_of" in sig.parameters:
            call_kwargs["as_of"] = as_of
        if tenant_context is not None and (accepts_var_kw or "tenant_context" in sig.parameters):
            call_kwargs["tenant_context"] = tenant_context
        anchors = fn(**call_kwargs)
    except (ValueError, TypeError):
        anchors = fn()

    cutoff_dt = try_parse_utc_datetime(as_of) if as_of else None
    valid: list[dict[str, str]] = []
    for anchor in anchors or []:
        ts = anchor.get("timestamp")
        if cutoff_dt is not None and not is_within_time_window(ts, None, cutoff_dt):
            continue
        valid.append(anchor)
    valid.sort(key=lambda item: utc_sort_key(item.get("timestamp")))
    return valid


def _build_filtered_subgraph(
    subgraph: dict[str, Any],
    evidence: list[dict[str, Any]],
    start_date: str | None,
    end_date: str | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Enforce UTC window filtering across evidence, embedded relationships, subgraph edges, and nodes."""
    start_dt = try_parse_utc_datetime(start_date) if start_date else None
    end_dt = try_parse_utc_datetime(end_date) if end_date else None
    has_bounds = start_dt is not None or end_dt is not None

    filtered_evidence: list[dict[str, Any]] = []
    for row in evidence:
        if has_bounds and not is_within_time_window(row.get("timestamp"), start_dt, end_dt):
            continue
        raw_rels = row.get("relationships") or []
        if has_bounds and raw_rels:
            kept_row_rels = [
                rel
                for rel in raw_rels
                if is_within_time_window(
                    rel.get("valid_from") or rel.get("timestamp"),
                    start_dt,
                    end_dt,
                    valid_to=rel.get("valid_to"),
                )
            ]
            kept_row_rels.sort(key=lambda r: utc_sort_key(r.get("timestamp")))
            row = {**row, "relationships": kept_row_rels}
        filtered_evidence.append(row)

    filtered_evidence.sort(
        key=lambda item: (utc_sort_key(item.get("timestamp")), str(item.get("source_id") or ""))
    )
    if not filtered_evidence:
        return [], dict(_EMPTY_SUBGRAPH)

    kept_sids = {r.get("source_id") for r in filtered_evidence if r.get("source_id")}
    raw_edges = subgraph.get("edges") or []
    kept_edges: list[dict[str, Any]] = []
    dropped_edges: list[dict[str, Any]] = []

    for edge in raw_edges:
        in_kept_source = not kept_sids or edge.get("source_id") in kept_sids
        in_window = (
            is_within_time_window(
                edge.get("valid_from") or edge.get("timestamp"),
                start_dt,
                end_dt,
                valid_to=edge.get("valid_to"),
            )
            if has_bounds
            else True
        )
        if in_kept_source and in_window:
            kept_edges.append(edge)
        else:
            dropped_edges.append(edge)

    kept_edges.sort(key=lambda e: utc_sort_key(e.get("timestamp")))
    connected_node_ids = {
        nid for e in kept_edges for nid in (e.get("source"), e.get("target")) if nid
    }
    dropped_only_node_ids = {
        nid
        for e in dropped_edges
        for nid in (e.get("source"), e.get("target"))
        if nid and nid not in connected_node_ids
    }
    supported_entity_labels = {
        str(ent).strip().lower()
        for row in filtered_evidence
        for ent in (row.get("entities") or [])
        if ent
    }

    kept_nodes: list[dict[str, Any]] = []
    for node in subgraph.get("nodes") or []:
        nid = node.get("id")
        if not nid:
            continue
        props = node.get("properties") or {}
        first_seen_dt = try_parse_utc_datetime(node.get("first_seen") or props.get("first_seen"))
        if end_dt is not None and first_seen_dt is not None and first_seen_dt > end_dt:
            continue

        if nid in connected_node_ids:
            kept_nodes.append(node)
            continue

        # Isolated nodes: never retain nodes stranded solely by filtered-out future edges unless
        # explicitly supported by surviving historical evidence entities in this query result.
        label_low = str(node.get("label") or node.get("name") or "").strip().lower()
        if nid in dropped_only_node_ids and label_low not in supported_entity_labels:
            continue
        if has_bounds:
            if label_low in supported_entity_labels:
                kept_nodes.append(node)
        else:
            if label_low in supported_entity_labels or nid not in dropped_only_node_ids:
                kept_nodes.append(node)

    cleaned_subgraph = {
        "nodes": kept_nodes,
        "edges": kept_edges,
        "highlighted_node_ids": [n["id"] for n in kept_nodes],
        "highlighted_edge_ids": [e["id"] for e in kept_edges],
    }
    return filtered_evidence, cleaned_subgraph


def retrieve_temporal_context(
    request: QueryRequest,
    graph_store: Any,
    *,
    tenant_context: TenantContext | None = None,
) -> dict[str, Any]:
    """Execute planned temporal graph retrieval returning plan, chronological evidence, and subgraph."""
    ctx = tenant_context or get_current_tenant_context()
    plan, terms = plan_temporal_query(
        question=request.question,
        conversation_history=request.conversation_history,
        explicit_start_date=request.start_date,
        explicit_end_date=request.end_date,
        explicit_as_of=getattr(request, "as_of", None),
    )
    explicit_entities, topic_terms = extract_subject_constraints(request.question)

    # Resolve relative temporal anchors ("before/after the decision") respecting any as_of cutoff
    has_unresolved_anchor = (
        plan.temporal_focus in {"before", "after", "before_and_after"}
        and request.start_date is None
        and request.end_date is None
        and (
            plan.start_date is None
            and (plan.end_date is None or (plan.as_of is not None and plan.end_date == plan.as_of))
        )
    )
    if has_unresolved_anchor:
        anchors = _get_decision_anchors(graph_store, as_of=plan.as_of, tenant_context=ctx)
        if anchors:
            anchor_dt = try_parse_utc_datetime(anchors[0].get("timestamp"))
            anchor_ts = format_utc_timestamp(anchor_dt) if anchor_dt else str(anchors[0].get("timestamp") or "")
            plan.anchor_timestamp = anchor_ts or None
            if plan.temporal_focus == "before" and anchor_ts:
                plan.end_date = min_utc_bound(anchor_ts, plan.as_of)
            elif plan.temporal_focus == "after" and anchor_ts:
                plan.start_date = anchor_ts
                validate_time_range(plan.start_date, plan.end_date)
        elif plan.temporal_focus in {"before", "after"}:
            # Missing or strictly future decision anchor: return honest empty evidence instead of
            # silently dropping relative temporal intent or leaking future anchors.
            return {
                "query_plan": plan,
                "evidence": [],
                "subgraph": dict(_EMPTY_SUBGRAPH),
            }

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
        tenant_context=ctx,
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
            tenant_context=ctx,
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
            tenant_context=ctx,
        )

    evidence = result.get("evidence", [])
    subgraph = result.get("subgraph", dict(_EMPTY_SUBGRAPH))

    evidence, subgraph = _build_filtered_subgraph(
        subgraph,
        evidence,
        plan.start_date,
        plan.end_date,
    )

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
