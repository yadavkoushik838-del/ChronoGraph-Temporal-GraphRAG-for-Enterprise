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
        "SUPERSEDED_BY",
    }
)

LEGACY_GLOBAL_CONSTRAINT_DROPS: list[str] = [
    "DROP CONSTRAINT source_id_unique IF EXISTS",
    "DROP CONSTRAINT ingestion_state_id_unique IF EXISTS",
    "DROP CONSTRAINT entity_key_unique IF EXISTS",
    "DROP CONSTRAINT timestamp_iso_unique IF EXISTS",
]

SCHEMA_STATEMENTS: list[str] = [
    "CREATE CONSTRAINT source_scoped_id_unique IF NOT EXISTS FOR (s:Source) REQUIRE s.scoped_id IS UNIQUE",
    "CREATE CONSTRAINT ingestion_state_scoped_id_unique IF NOT EXISTS FOR (st:IngestionState) REQUIRE st.scoped_source_id IS UNIQUE",
    "CREATE CONSTRAINT entity_scoped_key_unique IF NOT EXISTS FOR (e:Entity) REQUIRE e.scoped_canonical_key IS UNIQUE",
    "CREATE CONSTRAINT timestamp_scoped_iso_unique IF NOT EXISTS FOR (t:Timestamp) REQUIRE t.scoped_iso_date IS UNIQUE",
    "CREATE CONSTRAINT ingestion_run_scoped_id_unique IF NOT EXISTS FOR (r:IngestionRun) REQUIRE r.scoped_run_id IS UNIQUE",
    "CREATE CONSTRAINT source_version_scoped_id_unique IF NOT EXISTS FOR (sv:SourceVersion) REQUIRE sv.scoped_version_id IS UNIQUE",
    "CREATE INDEX source_tenant_id_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.id)",
    "CREATE INDEX source_tenant_ts_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.timestamp)",
    "CREATE INDEX source_tenant_tx_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.tx_from)",
    "CREATE INDEX source_tenant_type_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.type)",
    "CREATE INDEX source_version_tenant_tx_idx IF NOT EXISTS FOR (sv:SourceVersion) ON (sv.org_id, sv.workspace_id, sv.source_id, sv.version)",
    "CREATE INDEX entity_tenant_key_idx IF NOT EXISTS FOR (e:Entity) ON (e.org_id, e.workspace_id, e.canonical_key)",
    "CREATE INDEX entity_tenant_type_idx IF NOT EXISTS FOR (e:Entity) ON (e.org_id, e.workspace_id, e.entity_type)",
    "CREATE INDEX entity_name_idx IF NOT EXISTS FOR (e:Entity) ON (e.name)",
    "CREATE INDEX ingestion_state_tenant_status_idx IF NOT EXISTS FOR (st:IngestionState) ON (st.org_id, st.workspace_id, st.status)",
    "CREATE INDEX timestamp_tenant_iso_idx IF NOT EXISTS FOR (t:Timestamp) ON (t.org_id, t.workspace_id, t.iso_date)",
    "CREATE INDEX ingestion_run_tenant_idx IF NOT EXISTS FOR (r:IngestionRun) ON (r.org_id, r.workspace_id, r.completed_at)",
    "CREATE INDEX investigation_tenant_idx IF NOT EXISTS FOR (i:Investigation) ON (i.org_id, i.workspace_id, i.timestamp)",
]

OPTIONAL_HYBRID_INDEX_STATEMENTS: list[str] = [
    "CREATE FULLTEXT INDEX source_text_ft IF NOT EXISTS FOR (s:Source) ON EACH [s.text, s.source_name, s.original_ref, s.summary]",
    "CREATE FULLTEXT INDEX entity_name_ft IF NOT EXISTS FOR (e:Entity) ON EACH [e.name, e.canonical_key]",
    "CREATE VECTOR INDEX source_embedding_idx IF NOT EXISTS FOR (s:Source) ON (s.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 256, `vector.similarity_function`: 'cosine'}}",
]


def make_canonical_key(entity_type: str, canonical_name: str) -> str:
    return f"{entity_type}:{canonical_name.strip().lower()}"


def make_scoped_key(org_id: str, workspace_id: str, local_key: str) -> str:
    clean_org = (org_id or "").strip()
    clean_ws = (workspace_id or "").strip()
    if not clean_org or not clean_ws:
        raise ValueError("Both org_id and workspace_id are required to build a tenant-scoped graph key.")
    return f"{clean_org}::{clean_ws}::{local_key}"


def validate_entity_label(label: str) -> str:
    if label not in ALLOWED_ENTITY_LABELS:
        raise ValueError(f"Unsupported entity label: {label!r}")
    return label


def validate_relation_type(rel_type: str) -> str:
    if rel_type not in ALLOWED_RELATION_TYPES:
        raise ValueError(f"Unsupported relationship type: {rel_type!r}")
    return rel_type
