from __future__ import annotations

import calendar
import re

from app.ingestion.normalizer import (
    format_utc_timestamp,
    normalize_bound_timestamp,
    parse_utc_datetime,
)
from app.models import ChatTurn, QueryPlanSummary


_STOPWORDS = frozenset(
    {
        "why", "what", "when", "where", "which", "who", "whom", "how", "did", "does",
        "the", "and", "for", "from", "with", "that", "this", "these", "those",
        "about", "into", "over", "after", "before", "during", "between", "were",
        "was", "are", "have", "has", "had", "could", "would", "should", "can",
        "company", "organization", "team", "decision", "happen", "happened",
        "changed", "major", "particular", "month", "specified", "dates",
        "explain", "tell", "show", "give", "support", "supporting", "related",
        "led", "made",
    }
)

_PLATFORM_TERMS = frozenset({"github", "slack", "jira"})

_INTENT_FRAMING_TERMS = frozenset(
    {
        "propose", "proposed", "proposal", "advocate", "advocated",
        "approve", "approved", "approval", "authorize", "authorized", "authorization",
        "decide", "decided", "decisions", "oppose", "opposed", "opposition",
        "object", "objected", "objection", "argue", "argued",
        "concern", "concerns", "raise", "raised", "risk", "risks",
        "issue", "issues", "problem", "problems",
        "discuss", "discussed", "discussion", "discussions", "say", "said",
        "confirm", "confirmed", "change", "changes",
        "move", "moved", "moving", "replace", "replaced",
        "implement", "implemented", "commit", "committed", "commits",
        "work", "worked", "working", "resolve", "resolved",
        "evaluate", "evaluated", "evaluation", "cause", "caused", "lead",
        "reason", "reasons", "participate", "participated",
        "historical", "history", "status", "state", "timeline",
        "project", "projects", "system", "systems", "enterprise", "engineering",
        "record", "records", "evidence", "source", "sources", "fact", "facts",
        "summary", "summarize", "contributions", "following", "afterward",
        "thereafter", "initially", "originally", "eventually", "finally",
        "known", "pull", "request", "requests", "prs", "github", "slack", "jira",
    }
)

_KNOWN_ENTITIES = [
    "AWS", "GCP", "Kubernetes", "GKE", "EKS", "PostgreSQL", "Cloud SQL", "PgBouncer",
    "Neo4j", "Docker", "Terraform", "Prometheus", "FastAPI", "Ollama", "IAM", "KMS",
    "SOC2", "AWS RDS", "AWS NAT Gateway", "VPC", "OpenTelemetry",
    "Payments API", "Analytics Pipeline", "ChronoGraph",
    "Platform Team", "Infrastructure Team", "Security Team", "SRE Team",
    "Engineering Leadership", "Architecture Review Board", "Data Platform Team",
    "Alice", "Bob", "Chen", "Maya", "Priya", "Marcus", "Elena",
]

_MONTHS = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}

_MONTH_PATTERN = r"(?:january|jan|february|feb|march|mar|april|apr|may|june|jun|july|jul|august|aug|september|sept|sep|october|oct|november|nov|december|dec)"


def _month_bounds(year: int, month: int) -> tuple[str, str]:
    last_day = calendar.monthrange(year, month)[1]
    return f"{year:04d}-{month:02d}-01T00:00:00Z", f"{year:04d}-{month:02d}-{last_day:02d}T23:59:59Z"


def _parse_temporal_bounds(question: str) -> tuple[str | None, str | None, str]:
    lowered = question.lower()
    temporal_focus = "chronological"
    if "before and after" in lowered:
        return None, None, "before_and_after"

    q_match = re.search(r"\bq([1-4])\s*(20\d{2})\b", lowered)
    if q_match:
        quarter = int(q_match.group(1))
        year = int(q_match.group(2))
        start_m = (quarter - 1) * 3 + 1
        end_m = start_m + 2
        s_iso, _ = _month_bounds(year, start_m)
        _, e_iso = _month_bounds(year, end_m)
        return s_iso, e_iso, "period"

    iso_dates = re.findall(r"\b(20\d{2}-\d{2}-\d{2})\b", question)
    if len(iso_dates) >= 2:
        return f"{iso_dates[0]}T00:00:00Z", f"{iso_dates[1]}T23:59:59Z", "range"
    if len(iso_dates) == 1:
        if "before" in lowered:
            return None, f"{iso_dates[0]}T23:59:59Z", "before"
        if "after" in lowered:
            return f"{iso_dates[0]}T00:00:00Z", None, "after"
        if any(p in lowered for p in ("as of", "state", "up to", "through", "by ", "at ", "on ", "known")):
            return None, f"{iso_dates[0]}T23:59:59Z", "point_in_time"
        return f"{iso_dates[0]}T00:00:00Z", f"{iso_dates[0]}T23:59:59Z", "point"

    mdy_matches = re.findall(rf"\b({_MONTH_PATTERN})\s+(\d{{1,2}}),?\s+(20\d{{2}})\b", lowered)
    if len(mdy_matches) == 1:
        m_str, day_str, year_str = mdy_matches[0]
        month_num = _MONTHS[m_str]
        day_num = min(max(1, int(day_str)), calendar.monthrange(int(year_str), month_num)[1])
        day_iso = f"{int(year_str):04d}-{month_num:02d}-{day_num:02d}"
        if "before" in lowered:
            return None, f"{day_iso}T23:59:59Z", "before"
        if "after" in lowered:
            return f"{day_iso}T00:00:00Z", None, "after"
        if any(p in lowered for p in ("as of", "state", "up to", "through", "by ", "at ", "on ", "known")):
            return None, f"{day_iso}T23:59:59Z", "point_in_time"
        return f"{day_iso}T00:00:00Z", f"{day_iso}T23:59:59Z", "point"

    # Pattern: "between April and September 2023"
    between_m = re.search(
        rf"\bbetween\s+({_MONTH_PATTERN})(?:\s+(20\d{{2}}))?\s+and\s+({_MONTH_PATTERN})\s+(20\d{{2}})\b",
        lowered,
    )
    if between_m:
        m1 = _MONTHS[between_m.group(1)]
        y2 = int(between_m.group(4))
        y1 = int(between_m.group(2)) if between_m.group(2) else y2
        m2 = _MONTHS[between_m.group(3)]
        s_iso, _ = _month_bounds(y1, m1)
        _, e_iso = _month_bounds(y2, m2)
        return s_iso, e_iso, "range"

    m_matches = re.findall(rf"\b({_MONTH_PATTERN})\s+(20\d{{2}})\b", lowered)
    if len(m_matches) >= 2:
        s_iso, _ = _month_bounds(int(m_matches[0][1]), _MONTHS[m_matches[0][0]])
        _, e_iso = _month_bounds(int(m_matches[1][1]), _MONTHS[m_matches[1][0]])
        return s_iso, e_iso, "range"
    if len(m_matches) == 1:
        m_name, y_str = m_matches[0]
        s_iso, e_iso = _month_bounds(int(y_str), _MONTHS[m_name])
        if "before" in lowered:
            return None, e_iso, "before"
        if "after" in lowered:
            return s_iso, None, "after"
        return s_iso, e_iso, "period"

    y_match = re.search(r"\b(?:in|during|from|before|after)\s+(20\d{2})\b", lowered)
    if y_match:
        year = int(y_match.group(1))
        if "before" in lowered:
            return None, f"{year:04d}-12-31T23:59:59Z", "before"
        if "after" in lowered:
            return f"{year:04d}-01-01T00:00:00Z", None, "after"
        return f"{year:04d}-01-01T00:00:00Z", f"{year:04d}-12-31T23:59:59Z", "period"

    standalone_years = re.findall(r"(?<![A-Za-z0-9-])(20\d{2})(?![A-Za-z0-9-])", question)
    if len(standalone_years) == 1:
        year = int(standalone_years[0])
        if "before" in lowered:
            return None, f"{year:04d}-12-31T23:59:59Z", "before"
        if "after" in lowered:
            return f"{year:04d}-01-01T00:00:00Z", None, "after"
        return f"{year:04d}-01-01T00:00:00Z", f"{year:04d}-12-31T23:59:59Z", "period"

    if "before" in lowered:
        temporal_focus = "before"
    elif "after" in lowered:
        temporal_focus = "after"
    elif "why" in lowered or "reason" in lowered or "led to" in lowered:
        temporal_focus = "causal"

    return None, None, temporal_focus


def _extract_entities_from_text(text: str) -> list[str]:
    found: list[str] = []
    for ent in _KNOWN_ENTITIES:
        if re.search(rf"\b{re.escape(ent)}\b", text, re.I):
            found.append(ent)
    for token in re.findall(r"\b[A-Z][a-zA-Z0-9_-]{2,24}\b", text):
        low = token.lower()
        if low not in _STOPWORDS and low not in _PLATFORM_TERMS and low not in _INTENT_FRAMING_TERMS and token not in found:
            if token not in {"Why", "What", "When", "Who", "How", "Which", "Where", "Did", "Does", "Was", "Were"}:
                found.append(token)
    return list(dict.fromkeys(found))


def _infer_relation_intents(question: str) -> list[str]:
    lowered = question.lower()
    intents: list[str] = []
    if any(w in lowered for w in ("propos", "recommend", "advocat", "suggest")):
        intents.extend(["PROPOSED", "ADVOCATED_FOR"])
    if any(w in lowered for w in ("concern", "risk", "against", "object", "oppos", "push back", "worried", "issue", "incident", "problem")):
        intents.extend(["ARGUED_AGAINST", "RAISED_CONCERN", "CAUSED"])
    if re.search(r"\bprs?\b", lowered) or any(w in lowered for w in ("commit", "pull request", "github", "code", "implement", "merged", "built", "worked")):
        intents.extend(["COMMITTED_CODE", "WORKED_ON", "IMPLEMENTED", "RESOLVED"])
    if any(w in lowered for w in ("participat", "team")):
        intents.extend(["PARTICIPATED_IN", "DECIDED"])
    if any(w in lowered for w in ("replac", "mov", "migrat", "chang")):
        intents.extend(["REPLACED", "IMPLEMENTED", "DECIDED"])
    if any(w in lowered for w in ("decid", "decision", "approv", "authoriz", "why", "led to")):
        intents.extend(["DECIDED", "PROPOSED", "ADVOCATED_FOR", "RAISED_CONCERN", "EVALUATED", "CAUSED", "DISCUSSED"])
    if any(w in lowered for w in ("depend", "require")):
        intents.append("DEPENDS_ON")
    if any(w in lowered for w in ("discuss", "slack", "said")):
        intents.append("DISCUSSED")
    return list(dict.fromkeys(intents))


_KNOWN_ENTITY_WORDS = frozenset(
    word.lower()
    for ent in _KNOWN_ENTITIES
    for word in re.findall(r"[A-Za-z0-9_-]+", ent)
)
_MONTH_TOKENS = frozenset(_MONTHS.keys())
_DATE_TOKEN_RE = re.compile(r"20\d{2}(?:-\d{2}(?:-\d{2})?)?")


def _merge_dynamic_entities(base_entities: list[str], extra_entities: list[str] | None, text: str) -> list[str]:
    merged = list(base_entities)
    existing_lower = {e.lower() for e in merged}
    for ent in extra_entities or []:
        clean = str(ent or "").strip()
        if not clean or clean.lower() in existing_lower:
            continue
        if re.search(rf"\b{re.escape(clean)}\b", text, re.I):
            merged.append(clean)
            existing_lower.add(clean.lower())
    return merged


def extract_subject_constraints(
    question: str,
    extra_entities: list[str] | None = None,
) -> tuple[list[str], list[str]]:
    """Return (explicit_entities, non_entity_topic_terms) from the current user question."""
    explicit_entities = _merge_dynamic_entities(_extract_entities_from_text(question), extra_entities, question)
    known_lower = {k.lower() for k in _KNOWN_ENTITIES} | {str(e).strip().lower() for e in (extra_entities or []) if e}
    matched_known_words = {
        word.lower()
        for ent in explicit_entities
        if ent.lower() in known_lower
        for word in re.findall(r"[A-Za-z0-9_-]+", ent)
    }
    raw_tokens = re.findall(r"[A-Za-z0-9_-]+", question)
    topic_terms: list[str] = []
    for tok in raw_tokens:
        low = tok.lower()
        if len(tok) <= 2:
            continue
        if low in _STOPWORDS or low in _INTENT_FRAMING_TERMS or low in _MONTH_TOKENS:
            continue
        if _DATE_TOKEN_RE.fullmatch(tok):
            continue
        if low in matched_known_words:
            continue
        if low not in topic_terms:
            topic_terms.append(low)
    return explicit_entities, topic_terms


def _normalize_bound(raw_value: str | None, *, end_of_day: bool = True) -> str | None:
    return normalize_bound_timestamp(raw_value, end_of_day=end_of_day)


def min_utc_bound(a: str | None, b: str | None) -> str | None:
    """Return the earlier of two UTC timestamp strings using datetime comparison."""
    if not a:
        return b
    if not b:
        return a
    dt_a = parse_utc_datetime(a)
    dt_b = parse_utc_datetime(b)
    return format_utc_timestamp(dt_a) if dt_a <= dt_b else format_utc_timestamp(dt_b)


def max_utc_bound(a: str | None, b: str | None) -> str | None:
    """Return the later of two UTC timestamp strings using datetime comparison."""
    if not a:
        return b
    if not b:
        return a
    dt_a = parse_utc_datetime(a)
    dt_b = parse_utc_datetime(b)
    return format_utc_timestamp(dt_a) if dt_a >= dt_b else format_utc_timestamp(dt_b)


def validate_time_range(start_date: str | None, end_date: str | None) -> None:
    """Reject contradictory temporal windows where start_date is strictly after end_date."""
    if start_date and end_date and parse_utc_datetime(start_date) > parse_utc_datetime(end_date):
        raise ValueError(
            f"Contradictory temporal parameters: start_date ({start_date}) cannot be after end_date/as_of ({end_date})."
        )


def plan_temporal_query(
    question: str,
    conversation_history: list[ChatTurn] | None = None,
    explicit_start_date: str | None = None,
    explicit_end_date: str | None = None,
    explicit_as_of: str | None = None,
    explicit_valid_at: str | None = None,
    explicit_tx_as_of: str | None = None,
    explicit_include_history: bool = False,
    explicit_retrieval_mode: str = "hybrid",
    extra_entities: list[str] | None = None,
) -> tuple[QueryPlanSummary, list[str]]:
    """Analyze a natural-language question for entities, bitemporal bounds, intents, and follow-up context."""
    rewritten = question.strip()
    entities = _merge_dynamic_entities(_extract_entities_from_text(rewritten), extra_entities, rewritten)

    needs_followup_context = bool(
        conversation_history
        and (
            not entities
            or re.search(r"\b(it|they|them|their|she|he|her|his|that|this|those|afterward|follow-up|what else)\b", rewritten, re.I)
        )
    )
    if needs_followup_context and conversation_history:
        prior_entities: list[str] = []
        known_lookup = list(dict.fromkeys([*_KNOWN_ENTITIES, *(extra_entities or [])]))
        for turn in reversed(conversation_history[-4:]):
            if turn.role == "user":
                prior_entities.extend(_merge_dynamic_entities(_extract_entities_from_text(turn.content), extra_entities, turn.content))
            else:
                prior_entities.extend(
                    ent
                    for ent in known_lookup
                    if re.search(rf"\b{re.escape(ent)}\b", turn.content, re.I)
                )
        for pe in prior_entities:
            if pe not in entities:
                entities.append(pe)
        if prior_entities:
            rewritten = f"{rewritten} (context: {', '.join(list(dict.fromkeys(prior_entities))[:4])})"

    parsed_start, parsed_end, parsed_focus = _parse_temporal_bounds(question)
    norm_start = _normalize_bound(explicit_start_date, end_of_day=False)
    norm_end = _normalize_bound(explicit_end_date, end_of_day=True)
    norm_as_of = _normalize_bound(explicit_as_of, end_of_day=True)
    norm_valid_at = _normalize_bound(explicit_valid_at, end_of_day=True)
    norm_tx_as_of = _normalize_bound(explicit_tx_as_of, end_of_day=True)

    validate_time_range(norm_start, norm_end)
    validate_time_range(norm_start, norm_as_of)

    start_date = norm_start if norm_start is not None else parsed_start
    end_date = norm_end if norm_end is not None else parsed_end

    # Ensure question-parsed ranges (like "in February 2024") are validated cleanly when inverted
    validate_time_range(start_date, end_date)

    temporal_focus = parsed_focus
    if norm_as_of:
        validate_time_range(start_date, norm_as_of)
        end_date = min_utc_bound(end_date, norm_as_of)
        has_unresolved_relative_anchor = (
            parsed_focus in {"before", "after", "before_and_after"}
            and parsed_start is None
            and parsed_end is None
            and norm_start is None
            and norm_end is None
        )
        if not has_unresolved_relative_anchor:
            temporal_focus = "point_in_time"
    elif (norm_valid_at or norm_tx_as_of) and parsed_focus not in {"before", "after", "before_and_after"}:
        temporal_focus = "point_in_time"

    relation_intents = _infer_relation_intents(question)

    raw_tokens = re.findall(r"[A-Za-z0-9_-]+", rewritten)
    search_terms = [
        tok
        for tok in raw_tokens
        if len(tok) > 2 and tok.lower() not in _STOPWORDS and not _DATE_TOKEN_RE.fullmatch(tok)
    ]
    if re.search(r"\bPRs?\b", rewritten, re.I):
        search_terms.append("PR")

    retrieval_mode = (explicit_retrieval_mode or "hybrid").strip().lower()
    if retrieval_mode not in {"hybrid", "graph", "vector"}:
        retrieval_mode = "hybrid"

    plan = QueryPlanSummary(
        rewritten_question=rewritten,
        entities=entities,
        relation_intents=relation_intents,
        start_date=start_date,
        end_date=end_date,
        as_of=norm_as_of,
        valid_at=norm_valid_at,
        tx_as_of=norm_tx_as_of,
        include_history=bool(explicit_include_history),
        retrieval_mode=retrieval_mode,
        temporal_focus=temporal_focus,
    )
    return plan, list(dict.fromkeys(search_terms))
