from __future__ import annotations

import re
from typing import Any

from app.extraction.canonicalizer import canonicalize_entity
from app.extraction.models import (
    ExtractedEntity,
    ExtractedRelationship,
    ExtractionResult,
)
from app.models import EntityTypeLiteral, RelationTypeLiteral


_KNOWN_TECHS = [
    "AWS", "GCP", "Google Cloud", "Kubernetes", "K8s", "GKE", "EKS",
    "PostgreSQL", "Postgres", "Cloud SQL", "PgBouncer", "Neo4j",
    "Docker", "Terraform", "Prometheus", "FastAPI", "Ollama",
    "IAM", "KMS", "SOC2", "AWS RDS", "RDS", "NAT Gateway", "VPC", "GCS",
    "OpenTelemetry",
]

_KNOWN_TEAMS = [
    "Platform Team",
    "Infrastructure Team",
    "Security Team",
    "SRE Team",
    "Engineering Leadership",
    "Data Platform Team",
    "Engineering Team",
]

_KNOWN_ORGS = [
    "Architecture Review Board",
    "Amazon Web Services",
    "Google Cloud",
]

_KNOWN_PROJECTS = [
    "Payments API",
    "Analytics Pipeline",
    "ChronoGraph",
    "platform-infra",
    "payments-api",
    "analytics-pipeline",
    "chronograph-forensics",
]

_KNOWN_PEOPLE = ["Alice", "Bob", "Chen", "Maya", "Priya", "Marcus", "Elena"]

_EVENT_PATTERNS = [
    (re.compile(r"\bplatform review\b", re.I), "Platform Review"),
    (re.compile(r"\bpost-cutover incident\b", re.I), "Post-Cutover Incident"),
    (re.compile(r"\bsoc2(?: type ii)? audit\b", re.I), "SOC2 Type II Audit"),
    (re.compile(r"\breliability review\b", re.I), "Q1 2024 Reliability Review"),
    (re.compile(r"\bevaluation\b", re.I), "Cloud Platform Evaluation"),
    (re.compile(r"\bstaged(?: gcp)? migration\b", re.I), "Staged GCP Migration"),
    (re.compile(r"\bproof-of-concept\b", re.I), "AWS vs GCP Proof-of-Concept"),
]

_PROBLEM_PATTERNS = [
    (re.compile(r"\brising aws infrastructure costs\b|\brising aws costs\b", re.I), "Rising AWS Infrastructure Costs"),
    (re.compile(r"\bnat gateway egress spikes\b", re.I), "NAT Gateway Egress Spikes"),
    (re.compile(r"\bcontrol-plane throttling\b", re.I), "EKS Control-Plane Throttling"),
    (re.compile(r"\bconnection pool exhaustion\b|\bpool saturation\b", re.I), "PostgreSQL Connection Pool Exhaustion"),
    (re.compile(r"\biam audit trails\b", re.I), "IAM & SOC2 Verification Gap"),
    (re.compile(r"\blatency\b", re.I), "Service Latency Risk"),
]

_DECISION_PATTERN = re.compile(r"\b(?:DEC-\d{4}-\d+|MIG-\d+|ARCH-\d+|SEC-\d+|OPS-\d+|INFRA-\d+)\b")
_DATE_MENTION_PATTERN = re.compile(r"\b(?:Q[1-4]\s*20\d{2}|Q[1-4]|20\d{2}-\d{2}-\d{2})\b")
_PERSON_ACTION_RE = re.compile(
    r"\b([A-Z][a-z]{2,20})\s+(?:raised|proposed|argued|opened|committed|confirmed|recommended|implemented|reported|fixed|approved|discussed|noted|resolved|logged|worked)\b"
)


def _infer_primary_relation(text: str) -> RelationTypeLiteral:
    lowered = text.lower()
    if any(k in lowered for k in ("argued against", "opposed", "pushed back")):
        return "ARGUED_AGAINST"
    if any(k in lowered for k in ("concern", "risk", "warning", "exhaustion", "throttling", "spikes")):
        return "RAISED_CONCERN"
    if any(k in lowered for k in ("proposed", "recommend", "advocated")):
        return "ADVOCATED_FOR"
    if any(k in lowered for k in ("decided", "approved", "decision")):
        return "DECIDED"
    if any(k in lowered for k in ("committed", "commit ", "opened a proof-of-concept")):
        return "COMMITTED_CODE"
    if any(k in lowered for k in ("implemented", "merged", "configured", "integrated")):
        return "IMPLEMENTED"
    if any(k in lowered for k in ("fixed", "resolved")):
        return "RESOLVED"
    if any(k in lowered for k in ("replacing", "replaced", "alternative to", "migrate from", "migration from", "deprecated legacy")):
        return "REPLACED"
    if any(k in lowered for k in ("depends on", "depending on", "requires")):
        return "DEPENDS_ON"
    if any(k in lowered for k in ("evaluated", "comparing", "benchmark")):
        return "EVALUATED"
    return "DISCUSSED"


def extract_with_rules(record: dict[str, Any]) -> ExtractionResult:
    source_id = str(record.get("id") or record.get("source_id") or "unknown")
    source_type = str(record.get("source") or record.get("source_type") or "document")
    timestamp = str(record.get("timestamp") or "")
    text = str(record.get("text") or "")
    metadata = record.get("metadata") if isinstance(record.get("metadata"), dict) else {}

    entities_map: dict[tuple[str, EntityTypeLiteral], ExtractedEntity] = {}

    def add_entity(raw_name: str, raw_type: EntityTypeLiteral, confidence: float = 0.85) -> ExtractedEntity:
        canon, resolved_type = canonicalize_entity(raw_name, raw_type)
        key = (canon, resolved_type)
        if key not in entities_map:
            aliases = [raw_name] if raw_name != canon else []
            entities_map[key] = ExtractedEntity(
                name=canon,
                canonical_name=canon,
                type=resolved_type,
                aliases=aliases,
                confidence=confidence,
            )
        elif raw_name != canon and raw_name not in entities_map[key].aliases:
            entities_map[key].aliases.append(raw_name)
        return entities_map[key]

    # 1. Technologies
    for tech in _KNOWN_TECHS:
        if re.search(rf"\b{re.escape(tech)}\b", text, re.I):
            add_entity(tech, "Technology", 0.92)
    for camel in re.findall(r"\b([A-Z][a-z0-9]+[A-Z][A-Za-z0-9_-]{1,30})\b", text):
        if camel.lower() not in {"github", "chronoGraph".lower(), "chronograph"}:
            add_entity(camel, "Technology", 0.84)

    # 2. Teams & Organizations
    for team in _KNOWN_TEAMS:
        if re.search(rf"\b{re.escape(team)}\b", text, re.I):
            add_entity(team, "Team", 0.9)
    if record.get("team"):
        add_entity(str(record["team"]), "Team", 0.95)
    for org in _KNOWN_ORGS:
        if re.search(rf"\b{re.escape(org)}\b", text, re.I):
            add_entity(org, "Organization", 0.9)

    # 3. Projects
    for proj in _KNOWN_PROJECTS:
        if re.search(rf"\b{re.escape(proj)}\b", text, re.I):
            add_entity(proj, "Project", 0.9)
    repo = record.get("repo") or metadata.get("repo")
    if repo:
        add_entity(str(repo), "Project", 0.95)

    # 4. People
    author = record.get("author") or record.get("user") or record.get("reporter")
    if author:
        add_entity(str(author), "Person", 0.96)
    for person in _KNOWN_PEOPLE:
        if re.search(rf"\b{re.escape(person)}\b", text):
            add_entity(person, "Person", 0.92)
    for match in _PERSON_ACTION_RE.findall(text):
        if match not in {"The", "Security", "Engineering", "Platform", "Architecture", "Benchmark", "Post"}:
            add_entity(match, "Person", 0.82)

    # 5. Decisions (formal DEC-/MIG- keys or explicit decided/approved clauses)
    decisions: list[str] = []
    for key_field in (record.get("project_key"), metadata.get("issue_key")):
        if key_field and (
            str(key_field).startswith(("DEC-", "MIG-"))
            or (str(key_field).startswith("ARCH-") and re.search(r"\bdecided\b|\bapproved\b", text, re.I))
        ):
            dec_name = str(key_field)
            add_entity(dec_name, "Decision", 0.92)
            decisions.append(dec_name)
    for dec_match in _DECISION_PATTERN.findall(text):
        if dec_match.startswith(("DEC-", "MIG-")):
            add_entity(dec_match, "Decision", 0.9)
            if dec_match not in decisions:
                decisions.append(dec_match)
    if re.search(r"\bdecided to\b|\bapproved\b", text, re.I):
        if "gcp migration" in text.lower() or "migrate" in text.lower():
            add_entity("Staged GCP Migration Decision", "Decision", 0.85)
            decisions.append("Staged GCP Migration Decision")

    # 6. Events & Problems
    events: list[str] = []
    for pattern, event_label in _EVENT_PATTERNS:
        if pattern.search(text):
            add_entity(event_label, "Event", 0.85)
            events.append(event_label)

    for pattern, problem_label in _PROBLEM_PATTERNS:
        if pattern.search(text):
            add_entity(problem_label, "Problem", 0.88)

    # 7. Dates
    if timestamp:
        add_entity(timestamp[:10], "Date", 0.98)
    for date_match in _DATE_MENTION_PATTERN.findall(text):
        add_entity(date_match, "Date", 0.85)

    entities_list = list(entities_map.values())
    people = [e for e in entities_list if e.type == "Person"]
    teams = [e for e in entities_list if e.type == "Team"]
    orgs = [e for e in entities_list if e.type == "Organization"]
    techs = [e for e in entities_list if e.type == "Technology"]
    projects = [e for e in entities_list if e.type == "Project"]
    decisions_ent = [e for e in entities_list if e.type == "Decision"]
    events_ent = [e for e in entities_list if e.type == "Event"]
    problems_ent = [e for e in entities_list if e.type == "Problem"]

    relationships: list[ExtractedRelationship] = []
    seen_rel_keys: set[tuple[str, str, str]] = set()

    def add_rel(
        src: ExtractedEntity,
        rel: RelationTypeLiteral,
        tgt: ExtractedEntity,
        confidence: float = 0.82,
        uncertain: bool = False,
    ) -> None:
        if src.canonical_name == tgt.canonical_name:
            return
        k = (src.canonical_name, rel, tgt.canonical_name)
        if k in seen_rel_keys:
            return
        seen_rel_keys.add(k)
        relationships.append(
            ExtractedRelationship(
                source=src.canonical_name,
                source_type=src.type,
                relation=rel,
                target=tgt.canonical_name,
                target_type=tgt.type,
                timestamp=timestamp,
                valid_from=str(record.get("valid_from") or timestamp) if (record.get("valid_from") or timestamp) else None,
                valid_to=str(record.get("valid_to")) if record.get("valid_to") else None,
                source_id=source_id,
                evidence=text[:450],
                confidence=confidence,
                uncertain=uncertain,
            )
        )

    primary_rel = _infer_primary_relation(text)
    actors = people or teams or orgs
    lowered = text.lower()

    if people and teams:
        add_rel(people[0], "BELONGS_TO", teams[0], confidence=0.88)

    for actor in actors[:2]:
        for tech in techs:
            rel = primary_rel
            if tech.canonical_name in {"AWS", "EKS", "AWS RDS"} and any(
                w in lowered for w in ("alternative to aws", "rising aws", "from aws", "compared to aws", "deprecated legacy aws", "aws spend dropped")
            ):
                rel = "RAISED_CONCERN" if "concern" in lowered or "spikes" in lowered else "EVALUATED"
            elif tech.canonical_name in {"GCP", "GKE", "Cloud SQL", "PgBouncer"} and primary_rel in {"ADVOCATED_FOR", "PROPOSED", "IMPLEMENTED", "RESOLVED", "COMMITTED_CODE"}:
                rel = primary_rel
            elif source_type == "github" and rel not in {"IMPLEMENTED", "RESOLVED", "COMMITTED_CODE", "WORKED_ON"}:
                rel = "COMMITTED_CODE"
            add_rel(actor, rel, tech, confidence=0.84)
            if "proposed" in lowered and tech.canonical_name in {"GCP", "AWS", "OpenTelemetry"}:
                add_rel(actor, "PROPOSED", tech, confidence=0.84)

        for proj in projects:
            proj_rel: RelationTypeLiteral = (
                "COMMITTED_CODE"
                if source_type == "github" and ("commit" in lowered or "pr" in lowered or "opened" in lowered)
                else "WORKED_ON"
                if source_type == "github"
                else "IMPLEMENTED"
                if "implemented" in lowered or "merged" in lowered
                else "DECIDED"
                if "decided" in lowered or "approved" in lowered
                else "RESOLVED"
                if "fixed" in lowered or "resolved" in lowered
                else primary_rel
            )
            add_rel(actor, proj_rel, proj, confidence=0.85)
            if source_type == "github":
                add_rel(actor, "WORKED_ON", proj, confidence=0.85)

        for dec in decisions_ent:
            dec_rel: RelationTypeLiteral = "DECIDED" if ("decided" in lowered or "approved" in lowered) else "PARTICIPATED_IN"
            add_rel(actor, dec_rel, dec, confidence=0.88)

        for evt in events_ent:
            add_rel(actor, "PARTICIPATED_IN", evt, confidence=0.82)

        for prob in problems_ent:
            prob_rel: RelationTypeLiteral = "RESOLVED" if ("fixed" in lowered or "resolved" in lowered) else "RAISED_CONCERN"
            add_rel(actor, prob_rel, prob, confidence=0.84)

    # Team / Org participation in Decisions
    for grp in (teams + orgs):
        for dec in decisions_ent:
            add_rel(grp, "DECIDED" if "decided" in lowered or "approved" in lowered else "PARTICIPATED_IN", dec, confidence=0.88)

    # Replacement relationships (e.g. GCP REPLACED AWS)
    tech_names = {t.canonical_name: t for t in techs}
    if "GCP" in tech_names and "AWS" in tech_names and any(
        k in lowered for k in ("alternative to aws", "from aws to gcp", "from aws to google cloud", "cutover to gcp", "staged gcp migration")
    ):
        add_rel(tech_names["GCP"], "REPLACED", tech_names["AWS"], confidence=0.82)
    if "Cloud SQL" in tech_names and "AWS RDS" in tech_names and "migration from aws rds" in lowered:
        add_rel(tech_names["Cloud SQL"], "REPLACED", tech_names["AWS RDS"], confidence=0.85)

    # Problem -> Project / Decision causal links
    for prob in problems_ent:
        for proj in projects:
            if any(k in lowered for k in ("impacting", "experienced", "exhaustion", "saturation")):
                add_rel(prob, "CAUSED", proj, confidence=0.8)
        for tech in techs[:2]:
            if any(k in lowered for k in ("impacting", "throttling", "spikes", "costs")):
                add_rel(tech, "CAUSED", prob, confidence=0.8)

    # Project -> Technology dependencies
    if projects and techs and any(k in lowered for k in ("depend", "require", "on gke", "on gcp", "using", "migration", "connection pool", "replication")):
        for proj in projects[:2]:
            for tech in techs[:3]:
                add_rel(proj, "DEPENDS_ON", tech, confidence=0.8)

    for dec in decisions_ent:
        for proj in projects:
            add_rel(dec, "DECIDED", proj, confidence=0.86)
        for tech in techs[:2]:
            add_rel(dec, "EVALUATED" if "evaluation" in lowered else "ADVOCATED_FOR", tech, confidence=0.78)

    dates_ent = [e for e in entities_list if e.type == "Date"]
    if dates_ent:
        for evt in events_ent:
            add_rel(evt, "OCCURRED_AT", dates_ent[0], confidence=0.95)
        for dec in decisions_ent:
            add_rel(dec, "OCCURRED_AT", dates_ent[0], confidence=0.95)

    return ExtractionResult(
        source_id=source_id,
        source_type=source_type,
        timestamp=timestamp,
        text=text,
        entities=entities_list,
        relationships=relationships,
        events=list(dict.fromkeys(events)),
        decisions=list(dict.fromkeys(decisions)),
        summary=text[:240],
        extraction_mode="heuristic_fallback",
        model_used=None,
    )
