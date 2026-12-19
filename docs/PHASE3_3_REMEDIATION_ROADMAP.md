# ChronoGraph Phase 3.3 — Prioritized Remediation Roadmap & Phase 3.4 Exit Criteria

**Baseline Commit:** `663ebe6fd5403e0bd4091578c6fe1c5a308a8dc4`
**Audit Verdict Context:** Required remediations before promoting Phase 3.3 to multi-tenant production or advancing Phase 3.4 (Tenant-Aware Connectors, Frontend Multi-Tenant Workspace UI, Operational Auditing).

---

## Priority 0 (Blocking Before Phase 3.4 Multi-Tenant Feature Work)

### P0-1: Establish Live PostgreSQL 16 Verification in CI (`postgres-integration-ci`)
- **Addresses:** `AUD33-INFO-01`
- **Changes:**
  1. Add a dedicated PostgreSQL 16 (`postgres:16-alpine`) service job to `.github/workflows/ci.yml` setting `CHRONOGRAPH_TEST_POSTGRES_URL`.
  2. Run Alembic `upgrade` -> `downgrade base` -> `upgrade head`, `IdentityStore` concurrency tests (`test_phase3_3_concurrency.py` parametrized for PostgreSQL), and `test_phase3_3_tenant_stores.py` / `test_phase3_3_graph_isolation.py` against live PostgreSQL with `APP_ENV=production`.
  3. Add `--profile with-keycloak` validation to `security-and-compose-ci` (`docker compose --profile with-keycloak config --quiet`).

### P0-2: Enforce Org OIDC Issuer & Entra TID Pinning in `require_org_permission`
- **Addresses:** `AUD33-HIGH-01`
- **Changes:**
  - Extract `_enforce_org_identity_pinning(org, user, principal)` from `backend/app/api/deps.py:230-249` and enforce it consistently in `require_org_permission` (`deps.py:544-565`).

### P0-3: Eliminate Cross-Tenant `session_id` Oracle, Pre-Validate Stream Ownership & Fix `seq_index` Locking
- **Addresses:** `AUD33-HIGH-02`, `AUD33-HIGH-03`
- **Changes:**
  1. Scope conversation identity to `(org_id, workspace_id, session_id)` (composite PK or surrogate internal PK + `(org_id, workspace_id, session_id)` unique constraint via Alembic revision `0003`) so colliding client `session_id`s across tenants neither clash nor leak `403`.
  2. Pre-validate conversation session access in `stream_query` (`backend/app/services/investigation_service.py`) prior to entering `StreamingResponse`.
  3. Acquire `_for_update` row lock on the parent `conversations` row before computing `seq_index` in `ConversationStore.append_turn`, enforce a unique index on `(conversation_id, seq_index)` / `(session_id, seq_index)`, and replace in-Python workspace message counting (`conversations/store.py:211-215`) with SQL `COUNT` + `GROUP BY`.

### P0-4: Persist Token Revocations in PostgreSQL & Prevent Past-`exp` Bypass
- **Addresses:** `AUD33-HIGH-04`
- **Changes:**
  1. Move `TokenRevocationStore` backing state from pod-local `revoked_tokens.json` (`backend/app/auth/oidc.py:69-128`) into a PostgreSQL table (`revoked_tokens` in Alembic migration `0003`, retaining JSON/memory fallback solely for `dev`/`test` without DB).
  2. Derive `exp` from `principal.token_claims.exp` on self-revocation and reject/floor `exp <= now` in `/api/v1/auth/tokens/revoke` (`backend/app/api/routes_auth.py:163-171`).

---

## Priority 1 (Must Complete Before Multi-Tenant Production Deployment / During Early Phase 3.4)

### P1-1: Propagate `WorkspaceSettingsStore` Overrides to Query, Streaming, Summarization & Ingest Endpoints
- **Addresses:** `AUD33-HIGH-05`
- **Changes:**
  - Resolve `WorkspaceSettingsStore.get(tenant_context=ctx)` at entrypoints for `/ingest/records`, `/ingest/upload` (`backend/app/api/routes_ingestion.py`), `run_query`, `stream_query` (`backend/app/services/investigation_service.py`), and `summarize_graph_scope` (`backend/app/summarization/summarizer.py`), passing explicit per-request `model` and mode parameters down to LlamaIndex/Ollama without mutating global `settings`.

### P1-2: Align `VARCHAR` Length Bounds & Truncation Guards Across Schema, DTOs & Stores
- **Addresses:** `AUD33-MED-01`
- **Changes:**
  - Widen `connector_watermarks.cursor` to `Text` in Alembic migration `0003`.
  - Add `Field(max_length=64)` on `OrgProvisionRequest.org_id` and `WorkspaceCreateRequest.workspace_id` (`routes_auth.py:47, 59`) and `Field(max_length=128)` on `SettingsUpdateRequest.ollama_model` (`models.py:206`).
  - Safely truncate/validate audit fields in `AuditLogStore.record_event` (`backend/app/db/tenant_stores.py:246`).

### P1-3: Restrict Coarse `RLock` to SQLite & Make Default Tenant Bootstrap `ON CONFLICT DO NOTHING`
- **Addresses:** `AUD33-MED-02`
- **Changes:**
  - Bypass process-wide `self._lock` for PostgreSQL engines while retaining `BEGIN IMMEDIATE` + `_lock` for SQLite.
  - Use PostgreSQL-safe idempotent upserts (`INSERT ... ON CONFLICT DO NOTHING`) in `IdentityStore.ensure_default_tenant` (`auth/store.py:155-198`) and `ensure_default_workspace_rows` (`db/database.py:158-195`).

### P1-4: Harden Compose/Airflow PostgreSQL Dependencies, DSN Building & Neo4j Null-Key Migration
- **Addresses:** `AUD33-MED-03`, `AUD33-MED-05`
- **Changes:**
  - Add `depends_on: postgres (service_healthy)` and `backend (service_healthy)` to `airflow-webserver` and `airflow-scheduler` in `docker-compose.yml`.
  - Construct PostgreSQL DSNs via `sqlalchemy.engine.URL.create` (or document URL-encoding constraints) so reserved password characters cannot corrupt URI parsing.
  - Update `migrate_default_workspace_graph()` (`backend/app/graph/neo4j_store.py:239, 251`) to fall back to `coalesce(nullif(s.id, ''), elementId(s))` / `coalesce(nullif(e.canonical_key, ''), elementId(e))`.

---

## Priority 2 (Operational Completeness & Hardening)

### P2-1: Surface Audit Persistence Failures & Expose RBAC Audit Read Endpoints
- **Addresses:** `AUD33-MED-04`
- **Changes:**
  - Upgrade `rbac.py:252-253` audit persistence failure logs from `DEBUG` to `ERROR`/`WARNING`.
  - Expose RBAC-protected endpoints in `routes_auth.py` wrapping `AuditLogStore.list_events(...)` for `PERM_WS_AUDIT_READ`, `PERM_ORG_AUDIT_READ`, and `PERM_PLATFORM_AUDIT_SUPPORT`.

### P2-2: Minimize Public Health Metadata Disclosure
- **Addresses:** `AUD33-LOW-01`
- **Changes:**
  - Omit `connectors_configured` from unauthenticated `/api/health` and `/api/ready` responses when authentication is active (`investigation_service.py:104-109, 308`).

---

## Verification Gate Checklist Before Advancing Beyond Phase 3.4 Planning

- [ ] `AUD33-HIGH-01` fixed + HTTP regression test passing.
- [ ] `AUD33-HIGH-02` & `AUD33-HIGH-03` fixed + Alembic `0003` + multi-worker PostgreSQL sequence/isolation tests passing.
- [ ] `AUD33-HIGH-04` fixed + PostgreSQL-backed token revocation & `exp` validation tested.
- [ ] `AUD33-HIGH-05` fixed + per-workspace model/mode integration tests passing.
- [ ] `postgres:16-alpine` live CI job added and passing on GitHub Actions alongside `neo4j-integration-ci`, `backend-ci`, `frontend-ci`, and `security-and-compose-ci` (including `--profile with-keycloak`).
- [ ] Docker full-stack smoke test verified on a Docker-enabled host (`postgres`, `neo4j`, `backend`, `frontend`, `keycloak`, `airflow`).
