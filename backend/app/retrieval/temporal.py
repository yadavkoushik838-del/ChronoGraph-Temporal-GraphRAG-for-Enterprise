from __future__ import annotations

import inspect
import json
import re
from typing import Any

from app.auth.context import TenantContext, get_current_tenant_context
from app.config import settings
from app.ingestion.normalizer import (
    format_utc_timestamp,
    is_bitemporally_visible,
    normalize_bound_timestamp,
    try_parse_utc_datetime,
    utc_sort_key,
)
from app.models import QueryRequest
from app.retrieval.hybrid import (
    collect_vector_candidates,
    detect_evidence_conflicts,
    rrf_fuse_and_rank,
)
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
    """Call graph_store.query_temporal (or LocalGraphStore.search_temporal) with supported kwargs."""
    fn = getattr(graph_store, "query_temporal", None) or graph_store.search_temporal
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
    tx_as_of: str | None = None,
    include_history: bool = False,
    tenant_context: TenantContext | None = None,
) -> list[dict[str, str]]:
    """Retrieve decision anchors strictly observable at or before as_of/tx_as_of, sorted chronologically."""
    fn = getattr(graph_store, "get_decision_anchors", None)
    if not callable(fn):
        return []
    call_kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(fn)
        accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        if accepts_var_kw or "as_of" in sig.parameters:
            call_kwargs["as_of"] = as_of
        if accepts_var_kw or "tx_as_of" in sig.parameters:
            call_kwargs["tx_as_of"] = tx_as_of
        if accepts_var_kw or "include_history" in sig.parameters:
            call_kwargs["include_history"] = include_history
        if tenant_context is not None and (accepts_var_kw or "tenant_context" in sig.parameters):
            call_kwargs["tenant_context"] = tenant_context
        anchors = fn(**call_kwargs)
    except (ValueError, TypeError):
        anchors = fn()

    cutoff_dt = try_parse_utc_datetime(as_of) if as_of else None
    tx_dt = try_parse_utc_datetime(tx_as_of) if tx_as_of else None
    valid: list[dict[str, str]] = []
    for anchor in anchors or []:
        ts = anchor.get("timestamp")
        if not is_bitemporally_visible(
            valid_from=anchor.get("valid_from") or ts,
            valid_to=anchor.get("valid_to"),
            tx_from=anchor.get("tx_from"),
            tx_to=anchor.get("tx_to"),
            end_dt=cutoff_dt,
            tx_as_of_dt=tx_dt,
            include_history=include_history,
        ):
            continue
        valid.append(anchor)
    valid.sort(key=lambda item: utc_sort_key(item.get("timestamp")))
    return valid


def _build_filtered_subgraph(
    subgraph: dict[str, Any],
    evidence: list[dict[str, Any]],
    start_date: str | None,
    end_date: str | None,
    *,
    valid_at: str | None = None,
    tx_as_of: str | None = None,
    include_history: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Enforce UTC bitemporal filtering across evidence, relationships, subgraph edges, and nodes."""
    start_dt = try_parse_utc_datetime(start_date) if start_date else None
    end_dt = try_parse_utc_datetime(end_date) if end_date else None
    valid_at_dt = try_parse_utc_datetime(valid_at) if valid_at else None
    tx_as_of_dt = try_parse_utc_datetime(tx_as_of) if tx_as_of else None
    has_bounds = (
        start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None
    )

    upper_bounds = [dt for dt in (end_dt, valid_at_dt, tx_as_of_dt) if dt is not None]
    eff_node_cutoff = min(upper_bounds) if upper_bounds else None

    filtered_evidence: list[dict[str, Any]] = []
    for row in evidence:
        if (has_bounds or not include_history) and not is_bitemporally_visible(
            valid_from=row.get("valid_from") or row.get("timestamp"),
            valid_to=row.get("valid_to"),
            tx_from=row.get("tx_from"),
            tx_to=row.get("tx_to"),
            start_dt=start_dt,
            end_dt=end_dt,
            valid_at_dt=valid_at_dt,
            tx_as_of_dt=tx_as_of_dt,
            include_history=include_history,
        ):
            continue
        raw_rels = row.get("relationships") or []
        if (has_bounds or not include_history) and raw_rels:
            kept_row_rels = [
                rel
                for rel in raw_rels
                if is_bitemporally_visible(
                    valid_from=rel.get("valid_from") or rel.get("timestamp"),
                    valid_to=rel.get("valid_to"),
                    tx_from=rel.get("tx_from"),
                    tx_to=rel.get("tx_to"),
                    start_dt=start_dt,
                    end_dt=end_dt,
                    valid_at_dt=valid_at_dt,
                    tx_as_of_dt=tx_as_of_dt,
                    include_history=include_history,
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
    eff_valid_bounds = [dt for dt in (end_dt, valid_at_dt) if dt is not None]
    eff_valid_cutoff = min(eff_valid_bounds) if eff_valid_bounds else None
    snapshot_evidence: list[dict[str, Any]] = []
    for row in filtered_evidence:
        updated = dict(row)
        tx_to_dt = try_parse_utc_datetime(updated.get("tx_to")) if updated.get("tx_to") else None
        if tx_as_of_dt is not None and tx_to_dt is not None and tx_to_dt > tx_as_of_dt:
            updated["tx_to"] = None
            updated["superseded"] = False
            updated["superseded_by"] = None
        valid_to_dt = try_parse_utc_datetime(updated.get("valid_to")) if updated.get("valid_to") else None
        if eff_valid_cutoff is not None and valid_to_dt is not None and valid_to_dt > eff_valid_cutoff:
            updated["valid_to"] = None
        sup_by = updated.get("superseded_by")
        if sup_by and sup_by not in kept_sids and (tx_as_of_dt is not None or eff_valid_cutoff is not None):
            updated["superseded"] = False
            updated["superseded_by"] = None
        snapshot_evidence.append(updated)
    filtered_evidence = snapshot_evidence
    raw_edges = subgraph.get("edges") or []
    kept_edges: list[dict[str, Any]] = []
    dropped_edges: list[dict[str, Any]] = []

    for edge in raw_edges:
        in_kept_source = not kept_sids or edge.get("source_id") in kept_sids
        in_window = (
            is_bitemporally_visible(
                valid_from=edge.get("valid_from") or edge.get("timestamp"),
                valid_to=edge.get("valid_to"),
                tx_from=edge.get("tx_from"),
                tx_to=edge.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            )
            if (has_bounds or not include_history)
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
        if eff_node_cutoff is not None and first_seen_dt is not None and first_seen_dt > eff_node_cutoff:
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


def _resolve_dynamic_entities(
    graph_store: Any,
    question: str,
    *,
    as_of: str | None = None,
    tx_as_of: str | None = None,
    tenant_context: TenantContext | None = None,
) -> list[str]:
    fn = getattr(graph_store, "resolve_entities", None)
    if not callable(fn):
        return []
    try:
        sig = inspect.signature(fn)
        accepts_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        kwargs: dict[str, Any] = {}
        if accepts_kw or "as_of" in sig.parameters:
            kwargs["as_of"] = as_of
        if accepts_kw or "tx_as_of" in sig.parameters:
            kwargs["tx_as_of"] = tx_as_of
        if tenant_context is not None and (accepts_kw or "tenant_context" in sig.parameters):
            kwargs["tenant_context"] = tenant_context
        resolved = fn(question, **kwargs)
        return [str(x) for x in (resolved or []) if str(x).strip()]
    except Exception:
        return []


def _augment_subgraph_from_evidence(subgraph: dict[str, Any], evidence: list[dict[str, Any]]) -> dict[str, Any]:
    """Ensure edges/nodes referenced by vector-hydrated evidence also appear in the returned subgraph."""
    nodes = list(subgraph.get("nodes") or [])
    edges = list(subgraph.get("edges") or [])
    seen_nodes = {str(n.get("id")) for n in nodes if n.get("id")}
    seen_edges = {
        (str(e.get("source")), str(e.get("relation")), str(e.get("target")), str(e.get("source_id") or ""))
        for e in edges
    }
    for item in evidence:
        for rel in item.get("relationships") or []:
            src = str(rel.get("source") or "").strip()
            tgt = str(rel.get("target") or "").strip()
            rname = str(rel.get("relation") or "").strip()
            sid = str(item.get("source_id") or "")
            if not src or not tgt or not rname:
                continue
            src_type = str(rel.get("source_type") or "Entity")
            tgt_type = str(rel.get("target_type") or "Entity")
            if tgt_type == "Date":
                continue
            src_id = src if ":" in src else f"{src_type}:{src}"
            tgt_id = tgt if ":" in tgt else f"{tgt_type}:{tgt}"
            for nid, lbl, ntype in ((src_id, src, src_type), (tgt_id, tgt, tgt_type)):
                if nid not in seen_nodes:
                    seen_nodes.add(nid)
                    nodes.append(
                        {
                            "id": nid,
                            "label": lbl.split(":", 1)[-1],
                            "type": ntype,
                            "community": 0,
                            "confidence": 0.85,
                            "first_seen": item.get("timestamp"),
                            "properties": {},
                        }
                    )
            sig = (src_id, rname, tgt_id, sid)
            if sig not in seen_edges:
                seen_edges.add(sig)
                edges.append(
                    {
                        "id": f"e-{len(edges)}-{abs(hash(sig)) % 100000}",
                        "source": src_id,
                        "target": tgt_id,
                        "relation": rname,
                        "timestamp": rel.get("timestamp") or item.get("timestamp") or "",
                        "valid_from": rel.get("valid_from") or item.get("valid_from") or item.get("timestamp"),
                        "valid_to": rel.get("valid_to"),
                        "tx_from": rel.get("tx_from") or item.get("tx_from"),
                        "tx_to": rel.get("tx_to") or item.get("tx_to"),
                        "source_id": sid,
                        "confidence": float(rel.get("confidence", 0.8)),
                        "uncertain": bool(rel.get("uncertain", False)),
                        "evidence": rel.get("evidence") or item.get("text", "")[:160],
                    }
                )
    return {
        "nodes": nodes,
        "edges": edges,
        "highlighted_node_ids": [n["id"] for n in nodes],
        "highlighted_edge_ids": [e["id"] for e in edges],
    }


def retrieve_temporal_context(
    request: QueryRequest,
    graph_store: Any,
    *,
    tenant_context: TenantContext | None = None,
    vector_store: Any | None = None,
) -> dict[str, Any]:
    """Execute planned bitemporal hybrid GraphRAG retrieval returning plan, chronological evidence, subgraph, and conflicts."""
    ctx = tenant_context or get_current_tenant_context()
    req_as_of = normalize_bound_timestamp(getattr(request, "as_of", None), end_of_day=True)
    req_tx_as_of = normalize_bound_timestamp(getattr(request, "tx_as_of", None), end_of_day=True)
    req_valid_at = normalize_bound_timestamp(getattr(request, "valid_at", None), end_of_day=True)
    req_include_history = bool(getattr(request, "include_history", False))
    req_mode = str(
        getattr(request, "retrieval_mode", None)
        or ("hybrid" if settings.hybrid_retrieval_enabled else "graph")
    ).strip().lower()
    if req_mode not in {"hybrid", "graph", "vector"}:
        req_mode = "hybrid"

    extra_entities = _resolve_dynamic_entities(
        graph_store,
        request.question,
        as_of=req_as_of,
        tx_as_of=req_tx_as_of,
        tenant_context=ctx,
    )
    plan, terms = plan_temporal_query(
        question=request.question,
        conversation_history=request.conversation_history,
        explicit_start_date=request.start_date,
        explicit_end_date=request.end_date,
        explicit_as_of=req_as_of,
        explicit_valid_at=req_valid_at,
        explicit_tx_as_of=req_tx_as_of,
        explicit_include_history=req_include_history,
        explicit_retrieval_mode=req_mode,
        extra_entities=extra_entities,
    )
    explicit_entities, topic_terms = extract_subject_constraints(
        request.question,
        extra_entities=extra_entities,
    )

    # Resolve relative temporal anchors ("before/after the decision") respecting as_of & tx_as_of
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
        anchors = _get_decision_anchors(
            graph_store,
            as_of=plan.as_of,
            tx_as_of=plan.tx_as_of,
            include_history=plan.include_history,
            tenant_context=ctx,
        )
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
            return {
                "query_plan": plan,
                "evidence": [],
                "subgraph": dict(_EMPTY_SUBGRAPH),
                "conflicts": [],
            }

    evidence: list[dict[str, Any]] = []
    subgraph: dict[str, Any] = dict(_EMPTY_SUBGRAPH)

    if plan.retrieval_mode != "vector":
        result = _query_store_temporal(
            graph_store,
            entities=plan.entities,
            relation_types=plan.relation_intents,
            terms=terms,
            topic_terms=topic_terms,
            start_date=plan.start_date,
            end_date=plan.end_date,
            valid_at=plan.valid_at,
            tx_as_of=plan.tx_as_of,
            include_history=plan.include_history,
            source_types=request.source_types,
            limit=request.limit,
            tenant_context=ctx,
        )

        # Broaden relation intents if strict combination yielded nothing, while respecting explicit bounds
        if not result.get("evidence") and (plan.relation_intents or plan.entities):
            result = _query_store_temporal(
                graph_store,
                entities=plan.entities,
                relation_types=None,
                terms=terms,
                topic_terms=topic_terms,
                start_date=plan.start_date,
                end_date=plan.end_date,
                valid_at=plan.valid_at,
                tx_as_of=plan.tx_as_of,
                include_history=plan.include_history,
                source_types=request.source_types,
                limit=request.limit,
                tenant_context=ctx,
            )

        # Only clear inferred date bounds if no explicit bound was provided AND temporal_focus allows
        has_explicit_bound = bool(
            request.start_date
            or request.end_date
            or getattr(request, "as_of", None)
            or getattr(request, "valid_at", None)
            or getattr(request, "tx_as_of", None)
        )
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
                valid_at=plan.valid_at,
                tx_as_of=plan.tx_as_of,
                include_history=plan.include_history,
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
            valid_at=plan.valid_at,
            tx_as_of=plan.tx_as_of,
            include_history=plan.include_history,
        )

    if plan.retrieval_mode in {"hybrid", "vector"} and (
        vector_store is not None or callable(getattr(graph_store, "vector_search_sources", None))
    ):
        vector_hits = collect_vector_candidates(
            question=request.question,
            entities=plan.entities,
            graph_store=graph_store,
            vector_store=vector_store,
            start_date=plan.start_date,
            end_date=plan.end_date,
            valid_at=plan.valid_at,
            tx_as_of=plan.tx_as_of,
            include_history=plan.include_history,
            source_types=request.source_types,
            limit=max(request.limit * 2, 20),
            tenant_context=ctx,
        )
        if request.source_types:
            allowed_st = {s.lower() for s in request.source_types}
            vector_hits = [
                h for h in vector_hits if not h.get("source_type") or str(h["source_type"]).lower() in allowed_st
            ]
        if vector_hits:
            evidence = rrf_fuse_and_rank(
                graph_evidence=evidence,
                vector_hits=vector_hits,
                graph_store=graph_store,
                limit=request.limit,
                start_date=plan.start_date,
                end_date=plan.end_date,
                valid_at=plan.valid_at,
                tx_as_of=plan.tx_as_of,
                include_history=plan.include_history,
                tenant_context=ctx,
                allow_vector_only_additions=True,
            )
            subgraph = _augment_subgraph_from_evidence(subgraph, evidence)
            evidence, subgraph = _build_filtered_subgraph(
                subgraph,
                evidence,
                plan.start_date,
                plan.end_date,
                valid_at=plan.valid_at,
                tx_as_of=plan.tx_as_of,
                include_history=plan.include_history,
            )

    if evidence and not _evidence_supports_subject(explicit_entities, topic_terms, evidence):
        evidence = []
        subgraph = dict(_EMPTY_SUBGRAPH)

    conflicts = detect_evidence_conflicts(evidence) if evidence else []
    return {
        "query_plan": plan,
        "evidence": evidence,
        "subgraph": subgraph,
        "conflicts": conflicts,
    }


def retrieve_evidence(question: str, graph_store: Any) -> list[dict[str, Any]]:
    """Backwards-compatible retrieval helper returning chronological evidence rows."""
    req = QueryRequest(question=question)
    return retrieve_temporal_context(req, graph_store)["evidence"]
