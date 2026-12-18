from __future__ import annotations

ALLOWED_ENTITY_LABELS: frozenset[str] = frozenset(
    {
        "Person",
        "Team",
        "Organization",
        "Technology",
        "Project",
        "Decision",
        "Event",
        "Problem",
        "Date",
    }
)

ALLOWED_RELATION_TYPES: frozenset[str] = frozenset(
    {
        "ADVOCATED_FOR",
        "PROPOSED",
        "ARGUED_AGAINST",
        "COMMITTED_CODE",
        "WORKED_ON",
        "DISCUSSED",
        "IMPLEMENTED",
        "DECIDED",
        "DEPENDS_ON",
        "REPLACED",
        "CAUSED",
        "PARTICIPATED_IN",
        "RAISED_CONCERN",
        "AUTHORED",
        "BELONGS_TO",
        "OCCURRED_AT",
        "RESOLVED",
        "EVALUATED",
        "MENTIONS",
    }
)

SCHEMA_STATEMENTS: list[str] = [
    "CREATE CONSTRAINT source_id_unique IF NOT EXISTS FOR (s:Source) REQUIRE s.id IS UNIQUE",
    "CREATE CONSTRAINT ingestion_state_id_unique IF NOT EXISTS FOR (st:IngestionState) REQUIRE st.source_id IS UNIQUE",
    "CREATE CONSTRAINT entity_key_unique IF NOT EXISTS FOR (e:Entity) REQUIRE e.canonical_key IS UNIQUE",
    "CREATE CONSTRAINT timestamp_iso_unique IF NOT EXISTS FOR (t:Timestamp) REQUIRE t.iso_date IS UNIQUE",
    "CREATE INDEX ingestion_state_status_idx IF NOT EXISTS FOR (st:IngestionState) ON (st.status)",
    "CREATE INDEX entity_name_idx IF NOT EXISTS FOR (e:Entity) ON (e.name)",
    "CREATE INDEX entity_type_idx IF NOT EXISTS FOR (e:Entity) ON (e.entity_type)",
    "CREATE INDEX source_timestamp_idx IF NOT EXISTS FOR (s:Source) ON (s.timestamp)",
    "CREATE INDEX source_type_idx IF NOT EXISTS FOR (s:Source) ON (s.type)",
]


def make_canonical_key(entity_type: str, canonical_name: str) -> str:
    return f"{entity_type}:{canonical_name.strip().lower()}"


def validate_entity_label(label: str) -> str:
    if label not in ALLOWED_ENTITY_LABELS:
        raise ValueError(f"Unsupported entity label: {label!r}")
    return label


def validate_relation_type(rel_type: str) -> str:
    if rel_type not in ALLOWED_RELATION_TYPES:
        raise ValueError(f"Unsupported relationship type: {rel_type!r}")
    return rel_type
