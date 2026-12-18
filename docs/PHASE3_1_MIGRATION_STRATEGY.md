# ChronoGraph Phase 3.1 — Single-Tenant to Multi-Tenant Migration Strategy

**Status**: Design Specification Only *(No code, dependencies, or schemas modified)*  
**Baseline Commit**: `cf195d152b01de5d579e351033d7ec705c8449f6` (`main`)  
**Companion Master Doc**: [PHASE3_1_MULTI_TENANT_ARCHITECTURE.md](PHASE3_1_MULTI_TENANT_ARCHITECTURE.md)

---

## 1. Existing Single-Tenant Baseline (`cf195d1`)

Existing deployments store data across four places (verified in [backend/app/graph/schema.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/graph/schema.py), [backend/app/graph/memory_store.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/graph/memory_store.py), [backend/app/connectors/base.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/connectors/base.py), and [backend/app/conversations/store.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/conversations/store.py)):
1. **Neo4j 5 (`neo4j_data` Docker volume)**: `:Source` (`s.id IS UNIQUE`), `:Entity` (`e.canonical_key IS UNIQUE`), `:Timestamp` (`t.iso_date IS UNIQUE`), `:IngestionState` (`st.source_id IS UNIQUE`), `:IngestionRun`, `:Investigation`, and relationship properties (`{source_id, provenance, source_type, timestamp, valid_from, evidence, ...}`), with **no `org_id` or `workspace_id` properties**.
2. **Backend State Volume (`backend_state` under `CHRONOGRAPH_STORAGE_DIR`)**:
   - `connector_state.json`: provider-keyed `cursor` and `target_cursors` (Slack `C100`, `C100::before`, `C100::pending_max`; GitHub `repo#issues`, `repo#commits`, `repo#commits_until`, `repo#commits_pending_max`; Jira `PROJ`).
   - `conversations.json`: `{session_id: {session_id, title, created_at, updated_at, messages}}`.
   - `graph_state.json`: demo/offline fallback mirror when Neo4j is unconfigured.
3. **Configuration (`.env`)**: Single `CHRONOGRAPH_API_KEY`, single global SaaS connector tokens (`SLACK_BOT_TOKEN`, `GITHUB_TOKEN`, `JIRA_API_TOKEN`), and AI settings (`ollama_model`, `extraction_mode`, `synthesis_mode`).

### Non-Negotiable Migration Invariants
- **Citation Provenance Preserved**: `s.id` (e.g. `slack-C100-1700000500.000100`, `github-acme-svc-pr-42`), `s.original_ref`, `s.content_hash`, and `rel.source_id` MUST remain unchanged after backfill so every existing citation, evidence panel link, and historical `Conversation` reference continues resolving identically.
- **Zero Volume Destruction**: `docker compose down -v` is strictly prohibited across every migration phase.

---

## 2. Backup Requirements (Mandatory Pre-Migration Gate)

Before running any schema backfill or cutover step, execute a full verified snapshot matching [docs/OPERATIONS_RUNBOOK.md](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/docs/OPERATIONS_RUNBOOK.md):
1. **Neo4j Dump + Volume Archive**:
   - Stop writers (`backend`, `airflow-scheduler`, `airflow-webserver`) cleanly (`docker compose stop`).
   - Run `neo4j-admin database dump neo4j --to-path=/backups` AND archive `chronograph_neo4j_data` volume tarball (`neo4j_data_volume.tar.gz`).
2. **Backend State JSON Archive**:
   - Archive `backend_state` volume (`connector_state.json`, `conversations.json`, `graph_state.json`) with SHA-256 manifest.
3. **PostgreSQL Snapshot**:
   - If Airflow or `chronograph_app` DB is active, run `pg_dump --format=custom` prior to applying Alembic migrations.
4. **Restore Dry-Run Gate**: Verify backup readability in staging before executing Stage 4 destructive legacy-constraint cleanup in production.

---

## 3. Default Organization & Workspace Provisioning

1. Seed two deterministic baseline bootstrap entities in PostgreSQL `chronograph_app` via idempotent migration / CLI bootstrap:
   - **`default-org`** (`slug = "default-org"`, `name = "Default Organization"`, deterministic UUIDv5/seed ID e.g. `01900000-0000-7000-8000-000000000001`, `status = "active"`, `graph_routing_profile = "shared_default"`).
   - **`default-workspace`** (`slug = "default-workspace"`, `name = "Default Workspace"`, deterministic seed ID `01900000-0000-7000-8000-000000000002`, `org_id = default_org`, `status = "active"`, `classification = "standard"`).
2. Assign initial bootstrap human admin (first OIDC login matching configured `BOOTSTRAP_ADMIN_EMAIL`, or seeded `DevPrincipal` when `AUTH_MODE=dev_bypass`) as `Organization Owner` + `Workspace Administrator` of `default-workspace`.

---

## 4. Component Migration Plans (Idempotent & Provenance-Safe)

### 4.1 Neo4j Data Migration
Execute batched idempotent Cypher backfill inside explicit transaction chunks (`IN TRANSACTIONS OF 1000 ROWS` or Python cursor pagination):
1. **Create New Tenant-Scoped Indexes & Constraints First** (non-breaking additive step alongside legacy constraints):
   - Add `source_scoped_id_unique`, `entity_scoped_key_unique`, `timestamp_scoped_iso_unique`, `ingestion_state_scoped_id_unique`, `ingestion_run_scoped_id_unique`, and composite `(org_id, workspace_id, ...)` B-tree indexes.
2. **Backfill Nodes Non-Destructively** (idempotent `WHERE n.org_id IS NULL`):
   - `:Source`: set `s.org_id = $default_org`, `s.workspace_id = $default_ws`, `s.scoped_id = $prefix + s.id` *(preserves `s.id` untouched!)*.
   - `:Entity`: set `e.org_id = $default_org`, `e.workspace_id = $default_ws`, `e.scoped_canonical_key = $prefix + e.canonical_key` *(preserves `e.canonical_key` & `e.name`)*.
   - `:Timestamp`: set `t.org_id = $default_org`, `t.workspace_id = $default_ws`, `t.scoped_iso_date = $prefix + t.iso_date`.
   - `:IngestionState`: set `st.org_id = $default_org`, `st.workspace_id = $default_ws`, `st.scoped_id = $prefix + st.source_id`.
   - `:IngestionRun`: set `r.org_id = $default_org`, `r.workspace_id = $default_ws`, `r.scoped_run_id = $prefix + r.run_id`.
   - `:Investigation`: set `i.org_id = $default_org`, `i.workspace_id = $default_ws`, `i.scoped_turn_id = coalesce(i.scoped_turn_id, $prefix + coalesce(i.session_id, 'legacy') + '::' + elementId(i))`.
3. **Backfill All Relationships** (`WHERE rel.org_id IS NULL`):
   - Set `rel.org_id = $default_org`, `rel.workspace_id = $default_ws`, `rel.source_scoped_id = CASE WHEN rel.source_id IS NOT NULL THEN $prefix + rel.source_id ELSE NULL END` *(preserves `rel.source_id` untouched!)*.
4. **Deferred Constraint Drop (Stage 4 Only)**:
   - Keep legacy global unique constraints (`source_id_unique`, `entity_key_unique`, `timestamp_iso_unique`, `ingestion_state_id_unique`) intact through Stage 2–3 verification so zero regressions affect rollback. Drop them **only in Stage 4** once multi-tenant writes begin across >1 workspace (since Organization B may legitimately ingest overlapping entity names like `"Alice"` or identical dates like `"2024-05-01"`).

### 4.2 Connector State & Config Migration (`connector_state.json`)
1. Read `.env` connector settings (`SLACK_*`, `GITHUB_*`, `JIRA_*`) for single-tenant installations into `default-workspace` rows inside PostgreSQL `connectors`, encrypting tokens via envelope/KMS encryption (`secret_ciphertext` / `secret_ref`).
2. Read `connector_state.json` and `INSERT ... ON CONFLICT (connector_id, target_key) DO UPDATE` into `connector_watermarks`:
   - Preserve ALL exact cursor keys verbatim — including transient Slack backfill checkpoints (`C100::before`, `C100::pending_max`), GitHub stream watermarks (`repo#issues`, `repo#commits`, `repo#commits_until`, `repo#commits_pending_max`), and legacy summary cursors — so mid-backfill resumptions never lose place or skip messages!

### 4.3 Conversation Migration (`conversations.json`)
1. Stream sessions from `conversations.json` into PostgreSQL `conversations` (`org_id = default_org`, `workspace_id = default_workspace`, `created_by_user_id = bootstrap_admin`, `visibility = "workspace"` so upgraded single-tenant team sessions stay accessible to `default-workspace` Analysts) and `conversation_messages`.
2. Preserve original `session_id` (`chat-...`), `created_at`, `updated_at`, `title`, and message `metadata` (citations, evidence, subgraph, query_plan, sections) losslessly using idempotent `ON CONFLICT (session_id) DO NOTHING`.

### 4.4 Demo Graph State Migration (`graph_state.json`, Optional Offline/Dev Installs)
- When migrating an offline/demo `LocalGraphStore` installation into Neo4j or multi-tenant Postgres/Neo4j: run idempotent importer passing `graph_state.json` nodes/edges into `default-workspace` (and relocate dev file path to `{storage_dir}/demo/{default_org}/{default_workspace}/graph_state.json`).

### 4.5 API Key Transition (`CHRONOGRAPH_API_KEY`)
1. During Stage 3 (`LEGACY_API_KEY_MIGRATION=true`), constant-time comparisons matching `CHRONOGRAPH_API_KEY` authenticate as `principal_type="api_key"` bound strictly to `(default-org, default-workspace)` with deprecation audit tagging.
2. Admins mint explicit `service_api_keys` (`cg_live_...`) for Airflow DAGs and external clients, verify clients switch over, and disable `LEGACY_API_KEY_MIGRATION` in Stage 4 (`APP_ENV=production` rejects static fallback once `REQUIRE_OIDC_IN_PRODUCTION=true`).

---

## 5. Deployment Sequencing & Dual-Write Consistency

```mermaid
flowchart LR
    S0["Stage 0: Mandatory Full Backups (Neo4j + backend_state + Postgres)"] --> S1["Stage 1: Deploy PG Schema + Provision default-org & default-workspace"]
    S1 --> S2["Stage 2: Add Scoped Neo4j Constraints + Idempotent Backfill CLI + Reconciliation"]
    S2 --> S3["Stage 3: Dual-Mode Code Deploy (Single-Worker Compatibility, Scoped Writes, Legacy Key Shim -> default-ws)"]
    S3 --> S4["Stage 4: Switch UI to OIDC BFF + Migrate Service Keys + Multi-Tenant Gate + Drop Old Global Neo4j Constraints"]
```

### Dual-Write Consistency Window (Stage 3 Transition)
- During Stage 3 (while upgraded deployments still operate `--workers 1` prior to dropping legacy constraints):
  - **Neo4j Writes**: `_tx_write_extraction` writes **both** legacy properties (`id`, `canonical_key`, `iso_date`, `source_id`) AND scoped properties (`org_id`, `workspace_id`, `scoped_id`, `scoped_canonical_key`, `scoped_iso_date`).
  - **Conversations & Watermarks**: PostgreSQL is authoritative once Stage 3 starts (single atomic cutover after JSON import + parity check rather than brittle two-DB dual-write for small JSON blobs!). Maintenance pause during JSON->PG cutover takes `< 5 seconds` and guarantees zero split-brain `conversations.json` vs SQL drift.

---

## 6. Verification, Reconciliation & Rollback Strategy

### 6.1 Post-Backfill Verification Script Checklist
1. **Counts Parity**: Verify Neo4j count matches pre-migration counts for `:Source`, `:Entity`, `:Timestamp`, `:IngestionState`, `:IngestionRun`, `:Investigation`, and every relationship type, with `count(n WHERE n.org_id IS NULL OR n.workspace_id IS NULL) == 0`.
2. **PostgreSQL Parity**: Verify `conversations` count == `len(conversations.json)`, total `conversation_messages` == sum of message lengths, `connector_watermarks` count == total `target_cursors` across providers in `connector_state.json`.
3. **Forensic Citation Spot Check**: Replay core sample queries (e.g., `"Why did Acme migrate from AWS to GCP?"`) against `default-workspace` API verifying identical citations, timestamps, and evidence excerpts.

### 6.2 Deterministic Rollback Strategy
- **Rollbacks Inside Stages 1–3 (Non-Destructive)**:
  - Because legacy `s.id`, `e.canonical_key`, `t.iso_date`, original Neo4j constraints, original JSON files (kept read-only archive until Stage 4 sign-off), and `neo4j-admin` backup exist untouched, rolling back application containers to Phase 2.1F (`cf195d1`) restores full single-tenant behavior immediately cleanly.
  - Any Postgres writes created during failed Stage 3 validation can be rolled back or archived prior to retry without corrupting Neo4j evidence.
- **Rollbacks After Stage 4 (Multi-Tenant Live)**:
  - Once multiple organizations exist (`count(DISTINCT org_id) > 1`), you cannot revert cleanly to single-tenant without separating tenant datasets; rollback inside Phase 3 restores to the pre-change backup (`neo4j-admin database load` + `pg_restore` from Stage 0/pre-deploy checkpoint).
