# ChronoGraph Phase 3.3 — Independent Security & Correctness Findings

**Commit Audited:** `663ebe6fd5403e0bd4091578c6fe1c5a308a8dc4` (`5b8f6a5..663ebe6`)
**Branch:** `main` (synchronized with `origin/main`)
**Audit Mode:** Strict read-only source, configuration, migration, and test verification
**Note on Environment Coverage:** Live PostgreSQL (`5432`), Neo4j (`7474`/`7687`), and Ollama (`11434`) ports were `CLOSED` in the local Windows audit environment; therefore live PostgreSQL execution was not observed locally or in GitHub Actions CI.

---

## Severity Summary

| Severity | Count | Summary |
| --- | --- | --- |
| Critical | 0 | No unguarded cross-tenant read/write bypass in workspace data-plane queries when Phase 3.3 is enabled |
| High | 5 | Org route issuer/TID bypass; cross-tenant `session_id` oracle + mid-stream SSE abort; PostgreSQL conversation `seq_index` race; pod-local `TokenRevocationStore` + `exp` bypass; ignored `WorkspaceSettingsStore` overrides |
| Medium | 5 | Unvalidated `VARCHAR` length limits (PostgreSQL `DataError` risk); single-worker `RLock` pool bottleneck + non-atomic default tenant bootstrap; Airflow/Compose PostgreSQL boot ordering & URL interpolation; silent audit sink error downgrade + missing audit endpoints; Neo4j legacy null-key migration collision |
| Low | 1 | Public `/api/health` and `/api/ready` expose `connectors_configured` presence map |
| Informational | 1 | Live PostgreSQL 16 verification missing from both CI and local test runs |

---

## High-Severity Findings

### AUD33-HIGH-01: OIDC Issuer and Entra Tenant Pinning (`allowed_oidc_issuer`, `allowed_entra_tid`) Bypassed on Organization-Scoped Routes
- **Severity:** High
- **Locations:**
  - `backend/app/api/deps.py:230-249` (`_resolve_workspace_tenant_context`)
  - `backend/app/api/deps.py:358-366` (`_resolve_workspace_membership_manager_context`)
  - `backend/app/api/deps.py:544-565` (`require_org_permission`)
  - `backend/app/api/routes_auth.py` (organization management endpoints guarded by `require_org_permission`)
- **Technical Mechanism:**
  Workspace-plane resolution enforces organization-level identity restrictions (`org.get("allowed_oidc_issuer") and user["oidc_issuer"] != org["allowed_oidc_issuer"]` at `deps.py:230` and `allowed_entra_tid` matching `principal.token_claims.tid` at `deps.py:244-248`), and workspace membership management delegates apply identical checks (`deps.py:358-366`). However, `require_org_permission` (`deps.py:544-565`) loads `org = identity_store.get_organization(org_id)` and `org_mem = identity_store.get_org_membership(org_id, user["user_id"])` and validates only `org["status"] == "active"` and `org_mem["status"] == "active"`, completely omitting `allowed_oidc_issuer` and `allowed_entra_tid` checks.
- **Exploitation / Reproduction Scenario:**
  1. An organization sets `allowed_oidc_issuer` or `allowed_entra_tid`.
  2. A user holding an active membership in that organization authenticates with a different issuer or Entra tenant (`tid`).
  3. Workspace routes reject the token with HTTP `403`, but organization control-plane routes guarded by `require_org_permission` (such as workspace creation or org member administration) accept the token and mutate organization state.
- **Impact:** Controls intended to bind an organization to a corporate IdP issuer or Microsoft Entra tenant fail open on organization-level administration endpoints.
- **Recommended Fix:** Extract a shared helper `_validate_org_identity_pinning(org, user, principal)` used uniformly by `_resolve_workspace_tenant_context`, `_resolve_workspace_membership_manager_context`, and `require_org_permission`.
- **Required Regression Tests:** HTTP integration test proving an org with `allowed_oidc_issuer` or `allowed_entra_tid` rejects disallowed issuers/tenants with HTTP `403` on all `require_org_permission` endpoints.

---

### AUD33-HIGH-02: Cross-Tenant Conversation `session_id` Existence Oracle & Mid-Stream SSE Failure
- **Severity:** High
- **Locations:**
  - `backend/app/conversations/store.py:390-405` (`ConversationStore.append_turn`)
  - `backend/app/services/investigation_service.py:525-577` (`stream_query`, turn recording at line `560`)
  - `backend/app/main.py:223-231` (`PermissionError` exception handler)
  - `backend/app/db/schema.py` / `backend/alembic/versions/20261218_0002_tenant_persistence_tables.py` (`conversations.session_id` PK)
- **Technical Mechanism:**
  1. `ConversationStore.append_turn` (`store.py:392-399`) queries `select(conv_tbl).where(conv_tbl.c.session_id == target_sid)` globally (unfiltered by `org_id`/`workspace_id`) and raises `PermissionError` when `any_dict["org_id"] != eff_org or any_dict["workspace_id"] != eff_ws`. Unused `session_id` values create a new session and succeed (`200`), creating an oracle (`403` vs `200`) for probing whether any `session_id` exists in another tenant.
  2. In `stream_query` (`investigation_service.py:541-576`), `event_generator()` yields `meta_event` and streamed `token` SSE chunks *before* calling `_record_investigation_turn(...)` -> `append_turn` at line `560`. Supplying another workspace's `session_id` triggers HTTP `200` streaming output before aborting with `PermissionError` prior to the `final` event.
  3. Because `conversations.session_id` is a globally unique primary key, legitimate users across two independent workspaces supplying the same client-chosen `session_id` collide across tenant boundaries.
- **Impact:** Cross-tenant metadata inference (`session_id` existence oracle), cross-tenant client ID collision, and degraded/broken SSE error handling mid-stream.
- **Recommended Fix:** Key conversations per `(org_id, workspace_id, session_id)` (or opaque tenant-bound keys / server-generated UUIDs mapped per tenant) so cross-tenant lookups never collide or leak `403`, and pre-validate session ownership/existence *before* initiating SSE response streaming in `stream_query`.
- **Required Regression Tests:** Dual-tenant tests using identical client `session_id` values across two workspaces on `/api/query` and `/api/query/stream`, confirming non-disclosure and clean pre-stream error semantics.

---

### AUD33-HIGH-03: Non-Atomic Conversation `seq_index` Calculation Under Multi-Worker PostgreSQL & Workspace-Wide Memory Scan
- **Severity:** High
- **Locations:**
  - `backend/app/conversations/store.py:422-428` (`append_turn` sequence increment)
  - `backend/app/conversations/store.py:211-215` (`list_sessions` / workspace message count lookup)
  - `backend/app/db/schema.py:139` (`ix_conv_messages_session_seq` non-unique index)
- **Technical Mechanism:**
  Inside `append_turn`, the next message sequence number is computed by reading `max(seq_index)` via `select(msg_tbl.c.seq_index).where(msg_tbl.c.session_id == target_sid).order_by(msg_tbl.c.seq_index.desc()).limit(1)` (`store.py:422-428`) without acquiring a PostgreSQL row lock (`SELECT ... FOR UPDATE`) on the parent `conversations` row, relying solely on the in-process `self._lock = RLock()`. Furthermore, `ix_conv_messages_session_seq` (`schema.py:139`) is non-unique. Additionally, workspace session listing (`store.py:211-215`) queries `select(msg_tbl.c.session_id).where(and_(msg_tbl.c.org_id == eff_org, msg_tbl.c.workspace_id == eff_ws))` and counts rows in Python rather than using SQL `COUNT` + `GROUP BY`.
- **Impact:** Under multi-worker uvicorn or multi-pod PostgreSQL at default `READ COMMITTED`, concurrent turns on the same session can commit identical `seq_index` integers, corrupting message order. Workspace conversation listing degrades linearly in memory and DB bandwidth as workspace history grows.
- **Recommended Fix:** Lock the parent `conversations` row via `_for_update(...)` before reading `max(seq_index)`, add a unique constraint `(session_id, seq_index)` (or `(org_id, workspace_id, session_id, seq_index)`) via Alembic migration `0003`, and aggregate counts in SQL (`func.count()` + `GROUP BY`).
- **Required Regression Tests:** Multi-connection concurrent `append_turn` test against live PostgreSQL verifying strictly monotonic `seq_index` values without duplicates; query-plan/benchmark test confirming aggregated message counts.

---

### AUD33-HIGH-04: Pod-Local `TokenRevocationStore` & Caller-Supplied `exp` Eviction on `/api/v1/auth/tokens/revoke`
- **Severity:** High
- **Locations:**
  - `backend/app/auth/oidc.py:69-128` (`TokenRevocationStore`)
  - `backend/app/services/container.py:307` (`TokenRevocationStore(storage_dir=storage_path)`)
  - `backend/app/api/routes_auth.py:152-179` (`revoke_token` endpoint, lines `163-171`)
- **Technical Mechanism:**
  1. `TokenRevocationStore` persists revoked `jti` entries in memory and a pod-local JSON file (`Path(storage_dir) / "revoked_tokens.json"` at `oidc.py:72-76`). In multi-replica deployments without shared POSIX filesystem mounts, revoking a token on one backend instance does not invalidate it on other replicas.
  2. `POST /api/v1/auth/tokens/revoke` (`routes_auth.py:163-171`) trusts `body.exp` directly from the HTTP request when calling `revocation_store.revoke_token(body.jti, exp=body.exp)`. When `body.exp` is set in the past (e.g., `exp=0`)—including when a caller revokes their own active token—`is_revoked()` (`oidc.py:118-121`) sees an expired entry, evicts the `jti`, and permits continued token reuse while the audit log records `"revoke_token"` with outcome `"allow"`.
- **Impact:** Token revocation fails silently across horizontal replicas and can be subverted locally via past `exp` timestamps.
- **Recommended Fix:** Store revocations in PostgreSQL (`revoked_tokens` table with indexed `jti` + `expires_at` cleanup) or Redis; ignore/bound client-supplied `exp` on self-revocation (derive `exp` from `principal.token_claims.exp` when revoking own JTI, and enforce future `exp` > `now` or default minimum retention TTL on administrative revocations).
- **Required Regression Tests:** Multi-instance revocation propagation test against PostgreSQL and test proving `exp <= now` cannot prematurely purge an active revoked JTI.

---

### AUD33-HIGH-05: Per-Workspace `WorkspaceSettingsStore` Overrides Ignored Across Query, Streaming, Summarization, and `/ingest/records` & `/ingest/upload`
- **Severity:** High
- **Locations:**
  - `backend/app/api/routes_ingestion.py:43-48` (`/ingest/sample` reads `extraction_mode`)
  - `backend/app/api/routes_ingestion.py:73-84, 116-126` (`/ingest/records`, `/ingest/upload` ignore workspace overrides)
  - `backend/app/services/investigation_service.py:390-397, 544-551` (`run_query`, `stream_query` ignore workspace `ollama_model` / `synthesis_mode`)
  - `backend/app/summarization/summarizer.py:105-110` (`summarize_graph_scope` ignores `WorkspaceSettingsStore`)
- **Technical Mechanism:**
  Phase 3.3 introduced `WorkspaceSettingsStore` (`backend/app/db/tenant_stores.py`) so non-default workspaces persist per-workspace settings (`ollama_model`, `extraction_mode`, `synthesis_mode`) without mutating process-wide `settings`. However, only `/ingest/sample` reads `workspace_settings.get(tenant_context=ctx).get("extraction_mode")` (`routes_ingestion.py:43-48`). All query execution paths (`run_query`, `stream_query`), summarization (`summarize_graph_scope`), and `/ingest/records` + `/ingest/upload` bypass `WorkspaceSettingsStore` and fall back to global defaults / singleton `ollama_manager`.
- **Impact:** Tenant settings API updates succeed (`HTTP 200`) and persist to PostgreSQL `workspace_settings`, giving workspace admins a false confirmation while inference and ingestion continue running global model/mode settings.
- **Recommended Fix:** Resolve effective workspace configuration from `WorkspaceSettingsStore` at each tenant execution boundary and thread explicit `ollama_model`, `extraction_mode`, and `synthesis_mode` parameters into extraction, query synthesis, streaming, and summarization calls without mutating shared global state.
- **Required Regression Tests:** Multi-workspace tests verifying distinct workspace `extraction_mode`, `synthesis_mode`, and `ollama_model` overrides govern `/ingest/records`, `/ingest/upload`, `/api/query`, `/api/query/stream`, and `/api/summarize`.

---

## Medium-Severity Findings

### AUD33-MED-01: Unvalidated PostgreSQL `VARCHAR` Length Bounds Causing `DataError` (`HTTP 500`) Divergence from SQLite
- **Severity:** Medium
- **Locations:**
  - `backend/app/db/schema.py:149` (`connector_watermarks.cursor` is `String(128)`) & `backend/app/connectors/base.py:148, 231`
  - `backend/app/api/routes_auth.py:47, 59` (`OrgProvisionRequest.org_id`, `WorkspaceCreateRequest.workspace_id` omit `max_length=64`)
  - `backend/app/models.py:205-208` (`SettingsUpdateRequest.ollama_model: str | None = None` omits `max_length=128`)
  - `backend/app/db/tenant_stores.py:227-250` (`AuditLogStore.record_event` passes untruncated `resource_id` at line `246` into `String(128)`)
- **Technical Mechanism:**
  SQLite ignores `VARCHAR(N)` column limits, so all unit tests pass even when strings exceed `N`. PostgreSQL rejects oversized strings with `sqlalchemy.exc.DataError` (unhandled -> HTTP `500`), particularly risky for opaque external pagination tokens stored in `connector_watermarks.cursor` (`String(128)`), user-supplied identifiers, model tags, and `AuditLogStore.resource_id`.
- **Recommended Fix:** Widen `connector_watermarks.cursor` to `Text` in Alembic migration `0003`, add Pydantic `Field(max_length=...)` limits on `OrgProvisionRequest`, `WorkspaceCreateRequest`, and `SettingsUpdateRequest`, and safely bound/truncate `AuditLogStore` string fields (`resource_id`, `target`, etc.) before insert.
- **Required Regression Tests:** Live PostgreSQL tests storing >128-char cursors and boundary-validating API payloads.

---

### AUD33-MED-02: In-Process `RLock` Pool Serialization & Non-Atomic Default Tenant Bootstrap
- **Severity:** Medium
- **Locations:**
  - `backend/app/auth/store.py:155-198, 204-951`
  - `backend/app/conversations/store.py:205-474`
  - `backend/app/connectors/base.py:206-353`
  - `backend/app/db/database.py:158-195` (`ensure_default_workspace_rows`)
- **Technical Mechanism:**
  All three SQL stores hold a coarse per-instance `self._lock = threading.RLock()` around synchronous PostgreSQL queries and lock-retry sleeps (`time.sleep`), neutralizing concurrency benefits of `pool_size=10, max_overflow=20` within a worker process. Additionally, `ensure_default_tenant` (`auth/store.py:155-198`) and `ensure_default_workspace_rows` (`database.py:158-195`) execute check-then-insert (`_for_update` acquires no lock on non-existent rows in PostgreSQL) without `INSERT ... ON CONFLICT DO NOTHING`, creating a startup `UniqueViolation` race across concurrent container startups (e.g., backend + Airflow).
- **Recommended Fix:** Limit `_lock` to SQLite write serialization (`dialect.name == "sqlite"`) and use idempotent `ON CONFLICT DO NOTHING` upserts for default tenant bootstrap.

---

### AUD33-MED-03: Airflow Compose Boot Dependencies, Unescaped `POSTGRES_PASSWORD` URI Interpolation & Single-Tenant DAG
- **Severity:** Medium
- **Locations:**
  - `docker-compose.yml:58, 178, 196-203, 221, 237-244`
  - `backend/docker-entrypoint.sh:36-43`
  - `airflow/dags/chronograph_ingestion_dag.py:196-234`
- **Technical Mechanism:**
  1. `airflow-webserver` (`196-203`) and `airflow-scheduler` (`237-244`) configure `IDENTITY_DATABASE_URL` pointing to `@postgres:5432` without `depends_on` on `postgres` or `backend`. Only `backend/docker-entrypoint.sh:36-43` executes `alembic upgrade head`; Airflow starts `ConnectorManager()` -> `ConnectorStateStore` (`dag:204`), which inspects PostgreSQL schema on import/execution and can fail on first cold boot before migrations finish.
  2. `docker-compose.yml:58, 178, 221` interpolates `${POSTGRES_PASSWORD}` raw inside `postgresql+psycopg://...` URIs; reserved URI characters (`@`, `/`, `:`, `#`, `?`) corrupt connection parsing before `migrations.py:33` escapes `%`.
  3. `chronograph_ingestion_dag.py:196-234` has no multi-tenant workspace parameters and runs strictly against the default workspace.
- **Recommended Fix:** Add `depends_on` (`postgres: service_healthy`, `backend: service_healthy`) to Airflow services, document URL-safe password requirements or build DSN from component env vars (`PGHOST`/`PGUSER`/`PGPASSWORD`/`PGDATABASE` via `sqlalchemy.engine.URL.create`), and add optional `org_id`/`workspace_id` DAG run `conf` support in Phase 3.4+.

---

### AUD33-MED-04: Silent Audit Sink Failures (`DEBUG`) & Missing Audit Log Read APIs
- **Severity:** Medium
- **Locations:**
  - `backend/app/auth/rbac.py:234-254` (lines `252-253`)
  - `backend/app/db/tenant_stores.py:185-286` (`AuditLogStore`)
  - `backend/app/api/routes_auth.py` (no audit endpoint exposed)
- **Technical Mechanism:**
  Failed audit persistence inside `log_authz_event` (`rbac.py:252-253`) is logged at `DEBUG` level (`audit_logger.debug("Audit sink persistence skipped due to transient DB error.", exc_info=True)`), suppressing PostgreSQL write/constraint failures under default `INFO` production logging. Moreover, `AuditLogStore.list_events(...)` and audit read permissions (`PERM_ORG_AUDIT_READ`, `PERM_WS_AUDIT_READ`, `PERM_PLATFORM_AUDIT_SUPPORT`) have no HTTP routes in `routes_auth.py` or `routes_health.py`.
- **Recommended Fix:** Log audit persistence failures at `ERROR`/`WARNING` (without raw secrets) and expose RBAC-guarded audit query endpoints matching the Phase 3.1/3.2 permission design.

---

### AUD33-MED-05: Neo4j Legacy Backfill Collision on Nodes Missing `id` or `canonical_key`
- **Severity:** Medium
- **Locations:**
  - `backend/app/graph/neo4j_store.py:201-256` (`migrate_default_workspace_graph`, lines `239` & `251`)
- **Technical Mechanism:**
  Legacy backfill builds `scoped_id` and `scoped_canonical_key` via `coalesce(s.id, '')` (`line 239`) and `coalesce(e.canonical_key, '')` (`line 251`). If multiple pre-Phase-3.3 legacy `Source` or `Entity` nodes lack `id` or `canonical_key`, all collapse onto `'default-org::default-workspace::'`, causing subsequent `CREATE CONSTRAINT ... IS UNIQUE` in `ensure_schema()` to abort.
- **Recommended Fix:** Fallback to deterministic unique node-derived identifiers (e.g., `coalesce(nullif(s.id, ''), elementId(s))` on Neo4j 5) when `id`/`canonical_key` is null or empty.

---

## Low & Informational Findings

### AUD33-LOW-01: Public `/api/health` and `/api/ready` Expose `connectors_configured` Presence Map
- **Severity:** Low
- **Locations:** `backend/app/services/investigation_service.py:104-109, 308`
- **Mechanism:** When API/OIDC auth is enabled, `build_health_report` hides the detailed `connectors` list, yet retains `connectors_configured` boolean flags publicly on `/api/health` and `/api/ready`, disclosing which enterprise SaaS integrations (`slack`, `github`, `jira`) are configured to unauthenticated callers.
- **Recommended Fix:** Gate `connectors_configured` behind authenticated status endpoints or strip it from unauthenticated health payloads in production.

### AUD33-INFO-01: Live PostgreSQL 16 Verification Gap Across Both CI and Local Runtime
- **Severity:** Informational (Release Gate)
- **Locations:**
  - `.github/workflows/ci.yml:1-175` (no `postgres` service; `security-and-compose-ci` lines `164-170` omits `--profile with-keycloak`)
  - `backend/tests/test_phase3_3_migrations.py:167-183` (only test touching PostgreSQL, skipped without `CHRONOGRAPH_TEST_POSTGRES_URL`)
  - `backend/tests/test_phase3_3_concurrency.py` (tests SQLite only)
- **Mechanism:** GitHub Actions verifies Neo4j 5 live, but all control-plane/data-plane SQL tests execute only against SQLite. Live PostgreSQL 16 migrations, `psycopg` driver pool lifecycle, `REPEATABLE READ`, `SELECT ... FOR UPDATE`, and `VARCHAR` limits remain unverified.
- **Recommended Fix:** Add a `postgres:16-alpine` CI job running `alembic upgrade/downgrade/upgrade`, concurrency tests, and full Phase 3.3 store/API tests with `APP_ENV=production` and live `postgresql+psycopg://...`.
