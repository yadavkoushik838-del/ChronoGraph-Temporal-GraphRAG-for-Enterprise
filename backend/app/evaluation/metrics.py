from __future__ import annotations

import math
import re
from typing import Any

from app.ingestion.normalizer import utc_sort_key

_INLINE_CITE_RE = re.compile(r"\[([A-Za-z0-9_.:-]+)\]")


def compute_precision_recall_mrr(
    retrieved_ids: list[str],
    expected_ids: list[str],
) -> tuple[float, float, float]:
    """Compute retrieval precision, recall, and reciprocal rank against expected relevant source IDs."""
    if not expected_ids:
        return (1.0 if not retrieved_ids else 0.0, 1.0, 1.0 if not retrieved_ids else 0.0)
    expected_set = set(expected_ids)
    if not retrieved_ids:
        return 0.0, 0.0, 0.0
    hits = [sid for sid in retrieved_ids if sid in expected_set]
    precision = len(hits) / len(retrieved_ids)
    recall = len(set(hits)) / len(expected_set)
    mrr = 0.0
    for rank, sid in enumerate(retrieved_ids, start=1):
        if sid in expected_set:
            mrr = 1.0 / rank
            break
    return round(precision, 4), round(recall, 4), round(mrr, 4)


def check_chronological_order(evidence: list[dict[str, Any]]) -> bool:
    """Verify retrieved evidence follows monotonic valid_from / timestamp order."""
    if len(evidence) <= 1:
        return True
    keys = [utc_sort_key(item.get("valid_from") or item.get("timestamp")) for item in evidence]
    return all(keys[i] <= keys[i + 1] for i in range(len(keys) - 1))


def check_citation_precision(
    answer: str,
    evidence: list[dict[str, Any]],
    citations: list[Any],
) -> tuple[float, int, int, list[str]]:
    """Measure precision of inline answer citations and citation DTOs against retrieved evidence IDs."""
    ev_ids = {str(item.get("source_id") or "") for item in evidence if item.get("source_id")}
    cited_dto_ids: list[str] = []
    for c in citations or []:
        sid = c.get("source_id") if isinstance(c, dict) else getattr(c, "source_id", None)
        if sid:
            cited_dto_ids.append(str(sid))

    inline_refs = [
        ref
        for ref in _INLINE_CITE_RE.findall(answer or "")
        if ref not in {"inferred_connection"} and not ref.lower().startswith("http")
    ]
    all_refs = list(dict.fromkeys([*cited_dto_ids, *inline_refs]))
    if not all_refs:
        return (1.0 if not ev_ids else 0.0), 0, 0, []
    valid = [ref for ref in all_refs if ref in ev_ids]
    dangling = [ref for ref in all_refs if ref not in ev_ids]
    precision = len(valid) / len(all_refs)
    return round(precision, 4), len(valid), len(all_refs), dangling


def evaluate_case_output(
    case: dict[str, Any],
    *,
    retrieval: dict[str, Any],
    synthesis: dict[str, Any],
    retrieval_ms: float,
    synthesis_ms: float,
    total_ms: float,
) -> dict[str, Any]:
    """Evaluate one GraphRAG query execution deterministically across all quality axes."""
    expected_ids = [str(x) for x in (case.get("expected_source_ids") or [])]
    forbidden_ids = [str(x) for x in (case.get("forbidden_source_ids") or [])]
    expected_no_ev = bool(case.get("expected_no_evidence", False))
    expected_focus = case.get("expected_temporal_focus")
    expect_min_conflicts = int(case.get("expected_min_conflicts") or 0)
    required_terms = [str(t).lower() for t in (case.get("required_answer_terms") or [])]
    forbidden_terms = [str(t).lower() for t in (case.get("forbidden_answer_terms") or [])]

    evidence = list(retrieval.get("evidence") or [])
    retrieved_ids = [str(item.get("source_id") or "") for item in evidence if item.get("source_id")]
    conflicts = list(retrieval.get("conflicts") or [])
    plan = retrieval.get("query_plan")
    actual_focus = (
        plan.get("temporal_focus") if isinstance(plan, dict) else getattr(plan, "temporal_focus", None)
    )

    answer = str(synthesis.get("answer") or "")
    citations = list(synthesis.get("citations") or [])
    syn_mode = str(synthesis.get("synthesis_mode") or "")
    removed_cites = list(synthesis.get("removed_citations") or [])

    precision, recall, mrr = compute_precision_recall_mrr(retrieved_ids, expected_ids)
    chronological_ok = check_chronological_order(evidence)
    forbidden_leaks = [sid for sid in retrieved_ids if sid in set(forbidden_ids)]
    focus_ok = True if not expected_focus else (actual_focus == expected_focus)
    conflicts_ok = len(conflicts) >= expect_min_conflicts
    temporal_ok = chronological_ok and (not forbidden_leaks) and focus_ok and conflicts_ok

    cit_precision, valid_cit_cnt, total_cit_cnt, dangling_cites = check_citation_precision(
        answer, evidence, citations
    )

    answer_low = answer.lower()
    has_required_headings = all(
        hdr in answer
        for hdr in (
            "### Confirmed Facts",
            "### Evidence-Supported Interpretations",
            "### Unknown / Insufficient Information",
        )
    )
    req_terms_ok = all(tok in answer_low for tok in required_terms)
    forb_terms_found = [tok for tok in forbidden_terms if tok in answer_low]

    if expected_no_ev:
        hallucination_resistant = (
            len(retrieved_ids) == 0
            and len(citations) == 0
            and syn_mode == "no_evidence"
            and not forb_terms_found
        )
        faithfulness = 1.0 if hallucination_resistant and has_required_headings else 0.0
        retrieval_ok = len(retrieved_ids) == 0
    else:
        hallucination_resistant = (not dangling_cites) and (not removed_cites) and (not forb_terms_found)
        checks = [
            1.0 if has_required_headings else 0.0,
            cit_precision,
            1.0 if req_terms_ok else 0.0,
            1.0 if (not forb_terms_found and not dangling_cites) else 0.0,
        ]
        faithfulness = round(sum(checks) / len(checks), 4)
        retrieval_ok = recall >= float(case.get("min_recall", 0.5)) and (not forbidden_leaks)

    passed = bool(
        retrieval_ok
        and temporal_ok
        and cit_precision >= float(case.get("min_citation_precision", 0.99))
        and faithfulness >= float(case.get("min_faithfulness", 0.75))
        and hallucination_resistant
    )

    return {
        "case_id": str(case.get("case_id") or "case"),
        "category": str(case.get("category") or "general"),
        "question": str(case.get("question") or ""),
        "passed": passed,
        "expected_no_evidence": expected_no_ev,
        "expected_source_ids": expected_ids,
        "retrieved_source_ids": retrieved_ids,
        "forbidden_leaks": forbidden_leaks,
        "precision": precision,
        "recall": recall,
        "mrr": mrr,
        "temporal_correct": temporal_ok,
        "chronological_ordered": chronological_ok,
        "temporal_focus_actual": actual_focus,
        "citation_precision": cit_precision,
        "valid_citations": valid_cit_cnt,
        "total_citations": total_cit_cnt,
        "dangling_citations": dangling_cites,
        "removed_ungrounded_citations": removed_cites,
        "faithfulness": faithfulness,
        "hallucination_resistant": hallucination_resistant,
        "conflicts_detected": len(conflicts),
        "synthesis_mode": syn_mode,
        "retrieval_ms": round(retrieval_ms, 2),
        "synthesis_ms": round(synthesis_ms, 2),
        "total_ms": round(total_ms, 2),
    }


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    rank = (len(sorted_vals) - 1) * pct
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return round(sorted_vals[low], 2)
    frac = rank - low
    return round(sorted_vals[low] * (1.0 - frac) + sorted_vals[high] * frac, 2)


def aggregate_evaluation_metrics(case_results: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate case-level measured metrics without inventing or rounding away failures."""
    n = len(case_results)
    if n == 0:
        return {
            "case_count": 0,
            "passed_count": 0,
            "pass_rate": 0.0,
            "mean_precision": 0.0,
            "mean_recall": 0.0,
            "mean_mrr": 0.0,
            "temporal_accuracy": 0.0,
            "citation_precision": 0.0,
            "mean_faithfulness": 0.0,
            "hallucination_resistance": 0.0,
            "mean_latency_ms": 0.0,
            "p50_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
        }

    latencies = sorted(float(c["total_ms"]) for c in case_results)
    passed_cnt = sum(1 for c in case_results if c["passed"])
    return {
        "case_count": n,
        "passed_count": passed_cnt,
        "pass_rate": round(passed_cnt / n, 4),
        "mean_precision": round(sum(float(c["precision"]) for c in case_results) / n, 4),
        "mean_recall": round(sum(float(c["recall"]) for c in case_results) / n, 4),
        "mean_mrr": round(sum(float(c["mrr"]) for c in case_results) / n, 4),
        "temporal_accuracy": round(sum(1.0 for c in case_results if c["temporal_correct"]) / n, 4),
        "citation_precision": round(sum(float(c["citation_precision"]) for c in case_results) / n, 4),
        "mean_faithfulness": round(sum(float(c["faithfulness"]) for c in case_results) / n, 4),
        "hallucination_resistance": round(
            sum(1.0 for c in case_results if c["hallucination_resistant"]) / n, 4
        ),
        "mean_latency_ms": round(sum(latencies) / n, 2),
        "p50_latency_ms": _percentile(latencies, 0.50),
        "p95_latency_ms": _percentile(latencies, 0.95),
    }
