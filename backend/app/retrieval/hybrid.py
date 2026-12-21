from __future__ import annotations

import inspect
from typing import Any

from app.auth.context import TenantContext
from app.ingestion.normalizer import is_bitemporally_visible, try_parse_utc_datetime, utc_sort_key
from app.retrieval.embeddings import SemanticVectorEmbedder


_POS_RELATIONS = frozenset({"ADVOCATED_FOR", "PROPOSED", "DECIDED", "IMPLEMENTED", "RESOLVED"})
_NEG_RELATIONS = frozenset({"ARGUED_AGAINST", "RAISED_CONCERN", "CAUSED"})


def detect_evidence_conflicts(evidence: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Identify historical corrections, valid-time supersessions, and opposing technical viewpoints."""
    by_sid = {str(item.get("source_id")): item for item in evidence if item.get("source_id")}
    conflicts: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str, str]] = set()

    # 1. Explicit bitemporal supersession / historical correction links inside retrieved set
    for item in evidence:
        sid = str(item.get("source_id") or "")
        sup_by = str(item.get("superseded_by") or "")
        if sup_by and sup_by in by_sid:
            later = by_sid[sup_by]
            key = ("correction", sid, sup_by)
            if key not in seen_pairs:
                seen_pairs.add(key)
                kind = (
                    "temporal_supersession"
                    if item.get("valid_to") and not item.get("tx_to")
                    else "correction"
                )
                conflicts.append(
                    {
                        "topic": ", ".join((item.get("entities") or [])[:3]) or sid,
                        "kind": kind,
                        "earlier_source_id": sid,
                        "earlier_claim": str(item.get("text") or "")[:200],
                        "earlier_timestamp": str(item.get("valid_from") or item.get("timestamp") or ""),
                        "later_source_id": sup_by,
                        "later_claim": str(later.get("text") or "")[:200],
                        "later_timestamp": str(later.get("valid_from") or later.get("timestamp") or ""),
                        "resolution": (
                            "valid_window_closed"
                            if kind == "temporal_supersession"
                            else "superseded_by_later_version"
                        ),
                    }
                )

    # 2. Entity-scoped opposing positions (e.g., ADVOCATED_FOR GCP vs ARGUED_AGAINST / RAISED_CONCERN)
    pos_by_target: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {}
    neg_by_target: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {}
    for item in evidence:
        for rel in item.get("relationships") or []:
            rel_name = str(rel.get("relation") or "")
            tgt = str(rel.get("target") or "").strip()
            if not tgt or str(rel.get("target_type") or "") == "Date":
                continue
            tgt_key = tgt.lower()
            if rel_name in _POS_RELATIONS:
                pos_by_target.setdefault(tgt_key, []).append((item, rel))
            elif rel_name in _NEG_RELATIONS:
                neg_by_target.setdefault(tgt_key, []).append((item, rel))

    for tgt_key, pos_entries in pos_by_target.items():
        neg_entries = neg_by_target.get(tgt_key) or []
        if not neg_entries:
            continue
        for pos_item, pos_rel in pos_entries[:2]:
            for neg_item, neg_rel in neg_entries[:2]:
                p_sid = str(pos_item.get("source_id") or "")
                n_sid = str(neg_item.get("source_id") or "")
                if not p_sid or not n_sid or p_sid == n_sid:
                    continue
                ordered = sorted(
                    [(pos_item, pos_rel), (neg_item, neg_rel)],
                    key=lambda pair: (utc_sort_key(pair[0].get("timestamp")), str(pair[0].get("source_id"))),
                )
                e_item, e_rel = ordered[0]
                l_item, l_rel = ordered[1]
                key = ("opposing_positions", str(e_item["source_id"]), str(l_item["source_id"]))
                if key in seen_pairs:
                    continue
                seen_pairs.add(key)
                has_decision = any(
                    str(r.get("relation") or "") == "DECIDED"
                    for it in evidence
                    for r in (it.get("relationships") or [])
                )
                conflicts.append(
                    {
                        "topic": str(pos_rel.get("target") or tgt_key),
                        "kind": "opposing_positions",
                        "earlier_source_id": str(e_item["source_id"]),
                        "earlier_claim": f"{e_rel.get('source')} {e_rel.get('relation')} {e_rel.get('target')}",
                        "earlier_timestamp": str(e_item.get("valid_from") or e_item.get("timestamp") or ""),
                        "later_source_id": str(l_item["source_id"]),
                        "later_claim": f"{l_rel.get('source')} {l_rel.get('relation')} {l_rel.get('target')}",
                        "later_timestamp": str(l_item.get("valid_from") or l_item.get("timestamp") or ""),
                        "resolution": (
                            "resolved_with_documented_decision"
                            if has_decision
                            else "unresolved_viewpoint_divergence"
                        ),
                    }
                )
    return conflicts


def rrf_fuse_and_rank(
    *,
    graph_evidence: list[dict[str, Any]],
    vector_hits: list[dict[str, Any]],
    graph_store: Any,
    limit: int = 20,
    rrf_k: int = 60,
    start_date: str | None = None,
    end_date: str | None = None,
    valid_at: str | None = None,
    tx_as_of: str | None = None,
    include_history: bool = False,
    tenant_context: TenantContext | None = None,
    allow_vector_only_additions: bool = True,
) -> list[dict[str, Any]]:
    """Fuse graph-traversal and vector retrieval ranks via RRF, deduplicate, and sort chronologically."""
    rrf_scores: dict[str, float] = {}
    channels_by_sid: dict[str, list[str]] = {}
    rows_by_sid: dict[str, dict[str, Any]] = {}

    for rank, row in enumerate(graph_evidence, start=1):
        sid = str(row.get("source_id") or "")
        if not sid:
            continue
        rrf_scores[sid] = rrf_scores.get(sid, 0.0) + (1.25 / (rrf_k + rank))
        ch = list(row.get("retrieval_channels") or ["graph"])
        channels_by_sid[sid] = list(dict.fromkeys(channels_by_sid.get(sid, []) + ch))
        rows_by_sid[sid] = dict(row)

    start_dt = try_parse_utc_datetime(start_date) if start_date else None
    end_dt = try_parse_utc_datetime(end_date) if end_date else None
    valid_at_dt = try_parse_utc_datetime(valid_at) if valid_at else None
    tx_dt = try_parse_utc_datetime(tx_as_of) if tx_as_of else None

    for rank, vhit in enumerate(vector_hits, start=1):
        sid = str(vhit.get("source_id") or "")
        if not sid:
            continue
        is_new = sid not in rows_by_sid
        if is_new and not allow_vector_only_additions:
            continue
        if is_new:
            hydrated = _hydrate_source(graph_store, sid, tenant_context=tenant_context)
            if hydrated is None:
                continue
            if not is_bitemporally_visible(
                valid_from=hydrated.get("valid_from") or hydrated.get("timestamp"),
                valid_to=hydrated.get("valid_to"),
                tx_from=hydrated.get("tx_from"),
                tx_to=hydrated.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_dt,
                include_history=include_history,
            ):
                continue
            rows_by_sid[sid] = hydrated
        rrf_scores[sid] = rrf_scores.get(sid, 0.0) + (0.95 / (rrf_k + rank))
        channels_by_sid[sid] = list(dict.fromkeys(channels_by_sid.get(sid, []) + ["vector"]))

    ranked_sids = sorted(
        rows_by_sid.keys(),
        key=lambda sid: (
            -rrf_scores.get(sid, 0.0),
            utc_sort_key(rows_by_sid[sid].get("valid_from") or rows_by_sid[sid].get("timestamp")),
            str(sid),
        ),
    )[:limit]

    fused: list[dict[str, Any]] = []
    for sid in ranked_sids:
        row = dict(rows_by_sid[sid])
        ch = channels_by_sid.get(sid, ["graph"])
        score = round(rrf_scores.get(sid, 0.0), 6)
        row["retrieval_channels"] = ch
        row["hybrid_score"] = score
        if not row.get("relevance_reason"):
            row["relevance_reason"] = f"Hybrid {'+'.join(ch)} RRF ({score:.4f})"
        elif "vector" in ch and "vector" not in str(row["relevance_reason"]).lower():
            row["relevance_reason"] = f"{row['relevance_reason']}; Hybrid vector RRF ({score:.4f})"
        fused.append(row)

    fused.sort(
        key=lambda item: (
            utc_sort_key(item.get("valid_from") or item.get("timestamp")),
            utc_sort_key(item.get("tx_from")),
            int(item.get("version") or 1),
            str(item.get("source_id") or ""),
        )
    )
    return fused


def _hydrate_source(
    graph_store: Any,
    source_id: str,
    *,
    tenant_context: TenantContext | None = None,
) -> dict[str, Any] | None:
    fn = getattr(graph_store, "get_source_by_id", None)
    if not callable(fn):
        return None
    try:
        sig = inspect.signature(fn)
        accepts_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        kwargs = {"tenant_context": tenant_context} if (tenant_context is not None and (accepts_kw or "tenant_context" in sig.parameters)) else {}
        src = fn(source_id, **kwargs)
    except Exception:
        return None
    if not src:
        return None
    return {
        "source_id": src.get("source_id") or source_id,
        "source_type": src.get("source_type") or "document",
        "source_name": src.get("source_name") or str(src.get("source_type") or "document").upper(),
        "original_ref": src.get("original_ref") or source_id,
        "timestamp": src.get("timestamp") or "",
        "valid_from": src.get("valid_from") or src.get("timestamp") or "",
        "valid_to": src.get("valid_to"),
        "tx_from": src.get("tx_from"),
        "tx_to": src.get("tx_to"),
        "version": int(src.get("version") or 1),
        "superseded": bool(src.get("superseded", False)),
        "superseded_by": src.get("superseded_by"),
        "text": src.get("text") or "",
        "author": src.get("author"),
        "team": src.get("team"),
        "entities": src.get("entities") or [],
        "relationships": src.get("relationships") or [],
        "relevance_reason": "Vector semantic retrieval",
        "retrieval_channels": ["vector"],
        "metadata": src.get("metadata") or {},
    }


def collect_vector_candidates(
    *,
    question: str,
    entities: list[str],
    graph_store: Any,
    vector_store: Any | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    valid_at: str | None = None,
    tx_as_of: str | None = None,
    include_history: bool = False,
    source_types: list[str] | None = None,
    limit: int = 20,
    tenant_context: TenantContext | None = None,
) -> list[dict[str, Any]]:
    """Gather bitemporally valid vector candidates from GraphStore and/or VectorIndexStore."""
    start_dt = try_parse_utc_datetime(start_date) if start_date else None
    end_dt = try_parse_utc_datetime(end_date) if end_date else None
    valid_at_dt = try_parse_utc_datetime(valid_at) if valid_at else None
    tx_dt = try_parse_utc_datetime(tx_as_of) if tx_as_of else None

    hits_by_sid: dict[str, dict[str, Any]] = {}
    embedder = getattr(vector_store, "embedder", None) or SemanticVectorEmbedder()
    q_vec = embedder.embed_local(question, entities=entities)

    v_fn = getattr(graph_store, "vector_search_sources", None)
    if callable(v_fn):
        try:
            g_hits = v_fn(
                q_vec,
                limit=limit,
                start_date=start_date,
                end_date=end_date,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                source_types=source_types,
                tenant_context=tenant_context,
            )
            for h in g_hits or []:
                sid = str(h.get("source_id") or "")
                if sid:
                    hits_by_sid[sid] = h
        except Exception:
            pass

    if vector_store is not None:
        try:
            s_hits = vector_store.search_similar(
                question,
                query_entities=entities,
                limit=limit,
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_dt,
                include_history=include_history,
                tenant_context=tenant_context,
            )
            for h in s_hits or []:
                sid = str(h.get("source_id") or "")
                if sid and (sid not in hits_by_sid or float(h.get("score") or 0) > float(hits_by_sid[sid].get("score") or 0)):
                    hits_by_sid[sid] = h
        except Exception:
            pass

    ordered = sorted(
        hits_by_sid.values(),
        key=lambda item: (-float(item.get("score") or 0.0), utc_sort_key(item.get("timestamp"))),
    )
    return ordered[:limit]
