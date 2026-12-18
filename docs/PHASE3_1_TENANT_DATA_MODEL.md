# ChronoGraph Phase 3.1 — Multi-Tenant Data Model & Persistence Isolation Specification

**Status**: Design Specification Only *(No code, dependencies, or schemas modified)*  
**Baseline Commit**: `cf195d152b01de5d579e351033d7ec705c8449f6` (`main`)  
**Companion Master Doc**: [PHASE3_1_MULTI_TENANT_ARCHITECTURE.md](PHASE3_1_MULTI_TENANT_ARCHITECTURE.md)

---

## 1. Organization & Workspace Domain Entities (PostgreSQL Control Plane)

PostgreSQL serves as the authoritative store for tenant control-plane, relational state, credentials references, conversations, watermarks, jobs, and audit records:

1. **`organizations`**: `org_id` (UUIDv7 PK), `slug` (UNIQUE lowercase), `name`, `status` (`provisioning | active | suspended | pending_deletion | deleted`), `oidc_connection_id` (nullable FK), `verified_domains` (`text[]`), `graph_routing_profile` (`shared_default | dedicated_db | dedicated_cluster`), `graph_routing_target` (encrypted/nullable DB or cluster ref), `settings_json` (AI defaults/retention policy), `created_at`, `updated_at`, `deleted_at`.
2. **`workspaces`**: `workspace_id` (UUIDv7 PK), `org_id` (FK -> `organizations.org_id`, NOT NULL), `slug` (`UNIQUE (org_id, slug)`), `name`, `classification` (`standard | restricted | incident`), `status` (`active | archived | pending_deletion | deleted`), `settings_json` (workspace AI overrides / retention), `created_at`, `updated_at`. *(Composite unique constraint `UNIQUE (org_id, workspace_id)` enables composite FK integrity from child tables!)*
3. **`users`**: `user_id` (UUIDv7 PK), `oidc_issuer` (NOT NULL), `oidc_sub` (NOT NULL), `email`, `display_name`, `platform_role` (`Platform Administrator | Platform Support | NULL`), `tokens_valid_after`, `created_at`, with `UNIQUE (oidc_issuer, oidc_sub)`.
4. **`organization_memberships`**: `(org_id, user_id)` PK, `org_role` (`Organization Owner | Organization Administrator | Security Auditor | Member`), `status` (`active | suspended | removed`), `invited_by`, `joined_at`, `updated_at`.
5. **`workspace_memberships`**: `(org_id, workspace_id, user_id)` PK, `ws_role` (`Workspace Administrator | Analyst | Viewer`), `status` (`active | removed`), foreign key `(org_id, user_id) -> organization_memberships` and `(org_id, workspace_id) -> workspaces` (enforcing parent Org membership!).
6. **`connectors`**: `connector_id` (UUIDv7 PK), `org_id`, `workspace_id` (composite FK -> `workspaces`), `provider` (`slack | github | jira`), `name`, `config_json` (non-secret URLs, channel IDs, repos, project keys, JQL timezone), `secret_ciphertext` / `secret_ref` (encrypted envelope credential or external KMS secret reference), `schedule_cron`, `enabled`, `created_at`, `updated_at`.
7. **`connector_watermarks`**: `(connector_id, target_key)` PK alongside `org_id`, `workspace_id` (composite FK -> `workspaces`), `cursor_value`, `last_sync_at`, `last_attempt_at`, `last_error`, `last_records_valid`, `last_records_updated`, `updated_at`. *(Replaces monolithic `connector_state.json`.)*
8. **`conversations` & `conversation_messages`**: Replacing `conversations.json` (`ConversationStore`), keyed by `(org_id, workspace_id, session_id)` with `created_by_user_id`, `visibility` (`private | workspace`), `title`, `created_at`, `updated_at`, and message rows storing serialized citations/metadata cleanly without multi-session file rewrites.
9. **`ingestion_jobs`**: `job_id` (UUIDv7 PK), `org_id`, `workspace_id`, `actor_id`, `dataset_name`, `source_type`, `status` (`queued | running | completed | partial_failure | failed`), `correlation_id`, counts, error summary, timestamps.
10. **`service_api_keys` & `service_accounts`**: Scoped M2M identities carrying `(org_id, workspace_id | NULL, scopes, expires_at, revoked_at, secret_hash)`.
11. **`audit_logs`**: Append-only table `(event_id, org_id, workspace_id, actor_id, actor_type, role_snapshot, action, resource_type, resource_id, decision, correlation_id, client_ip, metadata_json, created_at)` partitioned by month/tenant.

---

## 2. Canonical `TenantContext` Design

Constructed exclusively inside FastAPI auth/authz dependencies (or worker job deserialization from Postgres) and **never** from unverified client headers:

```python
@dataclass(frozen=True)
class TenantContext:
    org_id: str
    workspace_id: str
    principal_id: str
    principal_type: Literal["user", "service_account", "api_key", "dev_bypass"]
    org_role: str | None
    ws_role: str
    permissions: frozenset[str]
    correlation_id: str
    acl_scope_hash: str
```

### Mandatory `TenantContext` Properties
- **Immutable (`frozen=True`)**: Prevents accidental in-flight tenant mutation inside services or streaming generators.
- **`acl_scope_hash`**: Deterministic digest of `(org_id, workspace_id, visibility_scopes)` used to isolate any future per-user or per-workspace cache keys cleanly.
- **Zero Default Values**: Every repository, ingestion, connector, retrieval, summarization, analytics, and audit function requires `ctx: TenantContext` explicitly (`tenant_id=None` defaults are strictly forbidden in production Phase 3 modules).

---

## 3. Neo4j Node & Relationship Partitioning Architecture

ChronoGraph's existing single-tenant schema (`backend/app/graph/schema.py`) enforces global uniqueness on `s.id`, `e.canonical_key`, `t.iso_date`, and `st.source_id`, and supports both Neo4j 5 Community Edition and Enterprise Edition.

To guarantee strict graph isolation on **both** Neo4j Community Edition (which lacks composite `NODE KEY` constraints) and Enterprise Edition:

### 3.1 Partitioned Node Labels, Preserved Provenance & Scoped Constraints

| Node Label | Preserved Forensic Properties *(Unchanged for Citations & API DTOs)* | New Mandatory Partition Properties | Scoped Unique Constraint Key (`IS UNIQUE`) |
| --- | --- | --- | --- |
| `:Source` | `id`, `type`, `source_name`, `original_ref`, `synthetic`, `timestamp`, `timestamp_str`, `text`, `author`, `team`, `title`, `content_hash`, `ingestion_status`, `ingested_at`, `metadata_json` | `org_id`, `workspace_id`, `connector_id` *(optional)* | `s.scoped_id = "{org_id}::{workspace_id}::{id}"` |
| `:Entity` (+ allowlisted semantic label: `:Person`, `:Team`, `:Organization`, `:Technology`, `:Project`, `:Decision`, `:Event`, `:Problem`, `:Date`) | `canonical_key` (`"{type}:{name_lower}"`), `name`, `entity_type`, `first_seen`, `last_seen`, `confidence` | `org_id`, `workspace_id` | `e.scoped_canonical_key = "{org_id}::{workspace_id}::{canonical_key}"` |
| `:Timestamp` | `iso_date` (`YYYY-MM-DD`) | `org_id`, `workspace_id` | `t.scoped_iso_date = "{org_id}::{workspace_id}::{iso_date}"` |
| `:IngestionState` | `source_id`, `content_hash`, `status`, `run_id`, `dataset_name`, `runtime_id`, `attempt_count`, `last_error`, `payload_json`, `updated_at`, `started_at`, `completed_at` | `org_id`, `workspace_id`, `job_id` | `st.scoped_id = "{org_id}::{workspace_id}::{source_id}"` |
| `:IngestionRun` | `run_id`, `dataset_name`, `records_valid`, `records_updated`, `records_duplicates`, `records_failed`, `entities_extracted`, `relationships_extracted`, `extraction_mode`, `completed_at` | `org_id`, `workspace_id`, `actor_id` | `r.scoped_run_id = "{org_id}::{workspace_id}::{run_id}"` |
| `:Investigation` | `session_id`, `question`, `evidence_count`, `synthesis_mode`, `graph_available`, `timestamp` | `org_id`, `workspace_id`, `created_by_user_id`, `turn_id` | `i.scoped_turn_id = "{org_id}::{workspace_id}::{turn_id}"` |

### 3.2 Target Neo4j Constraints & Composite Indexes

```cypher
// Community-compatible single-property unique keys (composite logical keys)
CREATE CONSTRAINT source_scoped_id_unique IF NOT EXISTS FOR (s:Source) REQUIRE s.scoped_id IS UNIQUE;
CREATE CONSTRAINT entity_scoped_key_unique IF NOT EXISTS FOR (e:Entity) REQUIRE e.scoped_canonical_key IS UNIQUE;
CREATE CONSTRAINT timestamp_scoped_iso_unique IF NOT EXISTS FOR (t:Timestamp) REQUIRE t.scoped_iso_date IS UNIQUE;
CREATE CONSTRAINT ingestion_state_scoped_id_unique IF NOT EXISTS FOR (st:IngestionState) REQUIRE st.scoped_id IS UNIQUE;
CREATE CONSTRAINT ingestion_run_scoped_id_unique IF NOT EXISTS FOR (r:IngestionRun) REQUIRE r.scoped_run_id IS UNIQUE;
CREATE CONSTRAINT investigation_scoped_turn_unique IF NOT EXISTS FOR (i:Investigation) REQUIRE i.scoped_turn_id IS UNIQUE;

// Composite B-tree Range Indexes for fast tenant-filtered queries
CREATE INDEX source_tenant_ts_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.timestamp);
CREATE INDEX source_tenant_type_idx IF NOT EXISTS FOR (s:Source) ON (s.org_id, s.workspace_id, s.type);
CREATE INDEX entity_tenant_name_idx IF NOT EXISTS FOR (e:Entity) ON (e.org_id, e.workspace_id, e.name);
CREATE INDEX entity_tenant_type_idx IF NOT EXISTS FOR (e:Entity) ON (e.org_id, e.workspace_id, e.entity_type);
CREATE INDEX ingest_state_tenant_status_idx IF NOT EXISTS FOR (st:IngestionState) ON (st.org_id, st.workspace_id, st.status);
CREATE INDEX investigation_tenant_session_idx IF NOT EXISTS FOR (i:Investigation) ON (i.org_id, i.workspace_id, i.session_id);
```

### 3.3 Why Relationships Cannot Cross Tenant or Workspace Boundaries

Every relationship (`ADVOCATED_FOR`...`MENTIONS`, including `OCCURRED_AT` and `MENTIONS`) is structurally prevented from bridging tenants by **four reinforcing safeguards**:

```mermaid
flowchart TB
    W["Write Transaction (_tx_write_extraction)"] --> S1["1. Endpoint Nodes Matched/Merged by scoped_id / scoped_canonical_key / scoped_iso_date"]
    S1 --> S2["2. Assertion Check: a.org_id = $org_id AND a.workspace_id = $workspace_id AND b.org_id = $org_id AND b.workspace_id = $workspace_id"]
    S2 --> S3["3. Edge Properties Written: rel.org_id = $org_id, rel.workspace_id = $workspace_id, rel.source_scoped_id"]
    S3 --> S4["4. Partitioned Supernodes: :Timestamp keyed by org_id::workspace_id::iso_date (Zero shared global nodes!)"]
    S4 --> R["Read Traversal Queries"]
    R --> R1["All MATCH/OPTIONAL MATCH patterns predicate BOTH endpoints AND rel properties on ($org_id, $workspace_id)"]
```

1. **Disjoint Node Key Space**: Nodes only connect inside `_tx_write_extraction` by looking up `a.scoped_canonical_key` and `b.scoped_canonical_key` prefixed with `"{org_id}::{workspace_id}::"`. Two Workspaces mentioning `"Alice"` create completely distinct nodes `wsA::Person:alice` and `wsB::Person:alice`.
2. **Partitioned `:Timestamp` Buckets**: Because `:Timestamp` uses `scoped_iso_date = "{org_id}::{workspace_id}::{iso_date}"`, Tenant A's `2024-03-01` records and Tenant B's `2024-03-01` records never share a `:Timestamp` node, eliminating supernode cross-tenant walk paths.
3. **Relationship Partition Properties**: Every relationship persists `rel.org_id`, `rel.workspace_id`, and `rel.source_scoped_id` alongside `rel.source_id`, `rel.valid_from`, and `rel.timestamp`.
4. **Defensive Endpoint + Edge Predicates on Every Traversal**: Read queries (including variable-length path expansions `[*1..3]` in `get_node_neighborhood` and subgraph expansion) explicitly verify `org_id` and `workspace_id` on every visited node (`ALL(n IN nodes(p) WHERE n.org_id = $org_id AND n.workspace_id = $workspace_id)`) AND every traversed relationship (`ALL(r IN relationships(p) WHERE r.org_id = $org_id AND r.workspace_id = $workspace_id)`). Even if manual DBA intervention ever inserted an erroneous edge, queries fail closed and refuse cross-boundary hops.

---

## 4. Partitioning Across Ownership, Ingestion, Citations & State Stores

1. **Source & Citation Ownership**:
   - External evidence DTOs (`Evidence`, `CitationDetail` in `backend/app/models.py`) continue surfacing human/external `source_id` (`s.id` e.g. `"slack-C100-1700000500.000100"`) and `original_ref` so citations remain stable and verifiable without leaking internal database keys, while internal lookups (`get_source_by_id`, `_verify_and_sanitize_citations`, `replace_source_edges`) ALWAYS resolve via `(ctx.org_id, ctx.workspace_id, source_id)` / `s.scoped_id`.
2. **Ingestion State Partitioning**:
   - `stage_pending_records`, `begin_record_ingestion`, `mark_record_failed`, `list_incomplete_ingestion_states`, and `get_seen_id_hashes` in `neo4j_store.py` / `ingestion_service.py` require `ctx: TenantContext`.
   - Startup recovery (`recover_incomplete_ingestions`) iterates only non-suspended Workspaces and constructs a scoped `TenantContext` per incomplete `:IngestionState` `(org_id, workspace_id)` before re-running recovery.
3. **Connector Ownership & Cursors**:
   - Each Slack/GitHub/Jira configuration row belongs strictly to one `(org_id, workspace_id)` (`connectors` table). `ConnectorManager.sync_connector` accepts `ctx: TenantContext` + `connector_id`, decrypts credentials for that connector only, reads/writes watermarks scoped cleanly by `(ctx.org_id, ctx.workspace_id, connector_id, target_key)`, and passes `ctx` directly into `ingest_records_batch`.
4. **Conversations & Investigations**:
   - PostgreSQL `conversations` & `conversation_messages` partition by `(org_id, workspace_id, session_id)` and filter `visibility == 'workspace' OR created_by_user_id == ctx.principal_id OR 'ws:investigation:manage_all' IN ctx.permissions`.
   - `Neo4jGraphStore.record_investigation` writes `org_id`, `workspace_id`, `created_by_user_id`, `scoped_turn_id`.
5. **PostgreSQL vs. Redis Responsibilities**:
   - **PostgreSQL 15+ (System of Record)**: Tenants, workspaces, memberships, encrypted connector specs, watermarks, conversations, ingestion jobs, scoped API keys, append-only `audit_logs`, runtime workspace settings, and per-tenant usage rollups — protected by Row-Level Security (`SET LOCAL app.current_org_id`, `app.current_workspace_id`).
   - **Redis (Ephemeral High-Speed Coordination — Required When Scaling Multi-Worker)**: BFF OIDC encrypted sessions, JWT `jti` / user invalidation cache, distributed ingestion locks (`lock:ingest:{org_id}:{workspace_id}:{source_id}`), distributed connector sync locks (`lock:sync:{org_id}:{workspace_id}:{connector_id}:{target}`), tiered sliding-window rate limits (`rl:{org_id}:{workspace_id}:{principal_id}:{tier}`), async ingestion worker broker, and scoped query/analytics caches (`cg:v1:{org_id}:{workspace_id}:{acl_scope_hash}:{query_hash}`).

---

## 5. Example Tenant-Safe Cypher Queries

### 5.1 Tenant-Safe Temporal Retrieval (Evolving `neo4j_store.py:1057` + Fixing `AUD-TMP-01`)

```cypher
MATCH (s:Source)
WHERE s.org_id = $org_id
  AND s.workspace_id = $workspace_id
  AND coalesce(s.ingestion_status, 'completed') = 'completed'
  AND ($start_date IS NULL OR s.timestamp >= datetime($start_date))
  AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
  AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
OPTIONAL MATCH (s)-[m:MENTIONS]->(e:Entity)
WHERE m.org_id = $org_id AND m.workspace_id = $workspace_id
  AND e.org_id = $org_id AND e.workspace_id = $workspace_id
WITH s, collect(DISTINCT e) AS mentioned
OPTIONAL MATCH (src_ent:Entity)-[rel]->(dst_ent:Entity)
WHERE src_ent.org_id = $org_id AND src_ent.workspace_id = $workspace_id
  AND dst_ent.org_id = $org_id AND dst_ent.workspace_id = $workspace_id
  AND rel.org_id = $org_id AND rel.workspace_id = $workspace_id
  AND rel.source_scoped_id = s.scoped_id
  AND size($valid_rels) > 0 AND type(rel) IN $valid_rels
  AND ($start_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) >= datetime($start_date))
  AND ($end_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) <= datetime($end_date))
  AND ($start_date IS NULL OR rel.valid_to IS NULL OR rel.valid_to >= datetime($start_date))
...
RETURN s.id AS source_id, ...
```

### 5.2 Tenant-Safe Multi-Hop Neighborhood Expansion

```cypher
MATCH (seed:Entity {scoped_canonical_key: $scoped_node_key})
WHERE seed.org_id = $org_id AND seed.workspace_id = $workspace_id
MATCH p = (seed)-[rels*1..3]-(nbr:Entity)
WHERE ALL(r IN rels WHERE
        r.org_id = $org_id
        AND r.workspace_id = $workspace_id
        AND NOT type(r) IN ['MENTIONS', 'OCCURRED_AT']
        AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
        AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
        AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
      )
  AND ALL(n IN nodes(p) WHERE n.org_id = $org_id AND n.workspace_id = $workspace_id)
RETURN DISTINCT nbr, rels
LIMIT $limit
```

### 5.3 Tenant-Safe Transactional Source Write (`UNWIND` Batching)

```cypher
UNWIND $entities AS row
MERGE (e:Entity {scoped_canonical_key: row.scoped_canonical_key})
ON CREATE SET
    e.canonical_key = row.canonical_key,
    e.org_id = $org_id,
    e.workspace_id = $workspace_id,
    e.name = row.name,
    e.entity_type = row.entity_type,
    e.first_seen = row.timestamp,
    e.last_seen = row.timestamp
ON MATCH SET
    e.first_seen = CASE WHEN row.timestamp < e.first_seen THEN row.timestamp ELSE e.first_seen END,
    e.last_seen = CASE WHEN row.timestamp > e.last_seen THEN row.timestamp ELSE e.last_seen END
```

---

## 6. Repository-Layer Enforcement Rules

1. **Mandatory `ctx: TenantContext` First Argument**: No method on `Neo4jGraphStore`, `LocalGraphStore`, `ConversationStore`, `ConnectorStateStore`, or `ConnectorManager` executes data access without receiving a validated `TenantContext` instance.
2. **Scoped Session Construction**: Repository helpers set `$org_id = ctx.org_id` and `$workspace_id = ctx.workspace_id` automatically on every Cypher parameter map (`_run_tenant_read(ctx, cypher, params)`) and set PostgreSQL transaction-local RLS variables (`SET LOCAL app.current_org_id = :org_id; SET LOCAL app.current_workspace_id = :ws_id`).
3. **Zero User-Controlled Label/Key Interpolation**: All `scoped_id` / `scoped_canonical_key` / `scoped_iso_date` values are constructed deterministically by backend helper functions from `ctx.org_id`, `ctx.workspace_id`, and validated domain keys (`schema.py` allowlists), never accepted raw from HTTP clients.
4. **Static & CI Cross-Tenant Verification**: Add AST/pattern lint check scanning all Cypher queries in `backend/app/graph/` for `org_id` and `workspace_id` parameters alongside integration tests populating Tenant A and Tenant B with colliding source IDs (e.g., identical Slack `ts` and entity names `"Alice"` / `"AWS"`) and asserting 0 cross-tenant hits across every read endpoint.
