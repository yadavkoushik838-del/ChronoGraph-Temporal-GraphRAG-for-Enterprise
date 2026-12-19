# ChronoGraph — Phase 3.3 Independent Enterprise Architecture & Security Audit

**Project:** ChronoGraph: Temporal GraphRAG for Enterprise Forensics
**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Audited Branch / Commit:** `main` @ `663ebe6fd5403e0bd4091578c6fe1c5a308a8dc4` (`5b8f6a5..663ebe6`)
**Audit Date:** 2026-12-20
**Audit Scope:** Strict read-only review of PostgreSQL control-plane & Alembic migrations, multi-tenant persistence isolation, OIDC/RBAC hardening, concurrency/transactions, Neo4j 5 & `LocalGraphStore` partitioning, Docker/Airflow readiness, and executable verification coverage.

---

## Executive Verdict

### **VERDICT: `APPROVED WITH CONDITIONS`**

**Can Phase 3.4 safely begin?**
- **Phase 3.4 architectural design & planning:** **Yes.**
- **Phase 3.4 feature implementation / multi-tenant production rollout:** **CONDITIONAL HOLD — NOT YET AUTHORIZED until P0 conditions below are closed.**

Phase 3.3 delivers a well-structured multi-tenant persistence foundation across Alembic migrations (`0001_identity_rbac`, `0002_tenant_persistence`), `IdentityStore`, SQL-backed data-plane stores (`ConversationStore`, `ConnectorStateStore`, `WorkspaceSettingsStore`, `AuditLogStore`), and scoped graph partitioning in both `LocalGraphStore` (schema v2) and Neo4j 5 `GraphStore` (compound uniqueness keys + universal `$org_id` / `$workspace_id` Cypher filtering). However, five **High**-severity security/correctness defects (`AUD33-HIGH-01` through `AUD33-HIGH-05`), five **Medium** reliability/compatibility issues (`AUD33-MED-01` through `AUD33-MED-05`), and the **complete absence of live PostgreSQL 16 test execution** (locally and in CI) prevent unconditional approval.

### Mandatory P0 Conditions Required Before Phase 3.4 Code Changes / Production Promotion
1. **Live PostgreSQL 16 CI (`AUD33-INFO-01`):** Add a real `postgres:16-alpine` service job in `.github/workflows/ci.yml` setting `CHRONOGRAPH_TEST_POSTGRES_URL` and executing Alembic upgrade/downgrade cycles, PostgreSQL concurrency tests, and multi-tenant HTTP/store tests under `APP_ENV=production`.
2. **Organization Identity Pinning Parity (`AUD33-HIGH-01`):** Enforce `allowed_oidc_issuer` and `allowed_entra_tid` checks inside `require_org_permission` (`backend/app/api/deps.py:544-565`).
3. **Conversation `session_id` Isolation & Sequence Concurrency (`AUD33-HIGH-02`, `AUD33-HIGH-03`):** Remove cross-tenant `session_id` collision/existence oracle (`403` vs `200`), pre-validate session access prior to SSE token streaming, lock the parent `conversations` row via `_for_update` before computing `seq_index`, enforce a unique index on sequence indices, and replace in-Python workspace message counting with SQL `COUNT` + `GROUP BY`.
4. **Distributed Token Revocation & `exp` Guard (`AUD33-HIGH-04`):** Back `TokenRevocationStore` with PostgreSQL (or Redis) instead of pod-local `revoked_tokens.json`, and reject/clamp caller-supplied `exp <= now` on `/api/v1/auth/tokens/revoke`.

Companion reports:
- Detailed findings catalog: [PHASE3_3_SECURITY_FINDINGS.md](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/docs/PHASE3_3_SECURITY_FINDINGS.md)
- Prioritized fix plan & verification checklist: [PHASE3_3_REMEDIATION_ROADMAP.md](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/docs/PHASE3_3_REMEDIATION_ROADMAP.md)

---

## 1. Git Baseline & Runtime Environment Verification

- **Git State:** Branch `main` at `663ebe6fd5403e0bd4091578c6fe1c5a308a8dc4`, synchronized with `origin/main`. Diff against `5b8f6a5` spans 51 files.
- **Preserved Files:** Untracked `docs/PHASE2_INDEPENDENT_REVIEW.md` remains untouched and untracked.
- **Local Infrastructure Probe:** TCP socket checks confirmed local infrastructure ports are closed (`PORT 5432: CLOSED`, `PORT 7474: CLOSED`, `PORT 7687: CLOSED`, `PORT 11434: CLOSED`).
- **Implication for Claims:** Live Neo4j 5 integration passed on GitHub Actions CI run `50523354221`, whereas **live PostgreSQL 16 has not been executed locally or in CI**; all SQL/alembic/concurrency assertions passed against **SQLite only**.

---

## 2. PostgreSQL Control-Plane & Migration Review

### Verified Strengths
- **Production SQLite Guard (`backend/app/db/database.py`):** Outside explicit `{"development", "dev", "local", "test", "testing"}` `APP_ENV` values, empty `IDENTITY_DATABASE_URL` and explicit `sqlite://` URLs raise `RuntimeError` fail-closed. `postgres://` and `postgresql://` URLs normalize cleanly to `postgresql+psycopg://`, with pooling configured (`pool_size=10, max_overflow=20`).
- **Schema & Alembic Parity (`backend/app/db/schema.py`, `backend/alembic/versions/`):**
  - `20261218_0001_identity_rbac_foundation.py` (`0001_identity_rbac`): creates `organizations`, `users`, `workspaces`, `organization_memberships`, and `workspace_memberships` with foreign keys and composite uniqueness constraints.
  - `20261218_0002_tenant_persistence_tables.py` (`0002_tenant_persistence`): creates `conversations`, `conversation_messages` (`ondelete="CASCADE"`), `connector_watermarks`, `workspace_settings`, and `audit_events` (intentionally omitting tenant FK on `audit_events` so audit history survives workspace/org deletion).
- **Alembic Config Safety (`backend/app/db/migrations.py`):** Escapes `%` in SQLAlchemy URLs (`line 33`) so URL-encoded password characters do not break Python `ConfigParser`.
- **Identity Concurrency (`backend/app/auth/store.py`):** `IdentityStore` uses `_for_update` (`SELECT ... FOR UPDATE` on PostgreSQL), `REPEATABLE READ` for `resolve_user_workspace_bundle`, atomic `upsert_org_membership`, and `deactivate_org_membership` to guard last-owner invariants and concurrent first-login `(oidc_issuer, oidc_sub)` provisioning.

### SQLite vs PostgreSQL Gaps & Risks Identified
1. **Unvalidated `VARCHAR(N)` Constraints (`AUD33-MED-01`):** SQLite silently accepts arbitrary string lengths, masking PostgreSQL `DataError` (`HTTP 500`) risks in `connector_watermarks.cursor` (`String(128)` at `schema.py:149`), `OrgProvisionRequest.org_id` / `WorkspaceCreateRequest.workspace_id` (`routes_auth.py:47, 59` missing `max_length=64`), `SettingsUpdateRequest.ollama_model` (`models.py:206` missing `max_length=128`), and untruncated `resource_id` in `AuditLogStore.record_event` (`tenant_stores.py:246`).
2. **Coarse In-Process `RLock` Over PostgreSQL Pool (`AUD33-MED-02`):** `IdentityStore` (`auth/store.py:204-951`), `ConversationStore` (`conversations/store.py:205-474`), and `ConnectorStateStore` (`connectors/base.py:206-353`) hold `self._lock = threading.RLock()` around synchronous DB calls and retry sleeps, serializing per-worker throughput across PostgreSQL connections.
3. **Non-Atomic Default Tenant Bootstrap (`AUD33-MED-02`):** `ensure_default_tenant` (`auth/store.py:155-198`) and `ensure_default_workspace_rows` (`database.py:158-195`) use check-then-insert without `ON CONFLICT DO NOTHING` (`FOR UPDATE` does not lock absent rows in PostgreSQL).
4. **Live PostgreSQL CI Missing (`AUD33-INFO-01`):** `backend/tests/test_phase3_3_migrations.py:167-183` (`test_live_postgres_migrations_and_store_when_configured`) skipped cleanly because `CHRONOGRAPH_TEST_POSTGRES_URL` is unset in local runs and `.github/workflows/ci.yml`; `test_phase3_3_concurrency.py` targets only SQLite.

---

## 3. Multi-Tenant Data Isolation Review

- **Knowledge Graph Isolation (`backend/app/graph/neo4j_store.py`, `backend/app/graph/schema.py`, `backend/app/graph/memory_store.py`):**
  - `schema.py` drops pre-Phase-3.3 global uniqueness constraints (`LEGACY_GLOBAL_CONSTRAINT_DROPS` matches `source_id_unique`, `ingestion_state_id_unique`, `entity_key_unique`, `timestamp_iso_unique`) and introduces tenant-scoped constraints (`scoped_id`, `scoped_canonical_key`, `scoped_iso_date`, `scoped_source_id`, `scoped_run_id`) plus `(org_id, workspace_id, ...)` composite indexes.
  - All Neo4j reads, batched `UNWIND` writes, neighborhood expansions, timelines, analytics, and ingestion recovery queries filter strictly on `$org_id` and `$workspace_id`. `LocalGraphStore` stores separate partitions per `(org_id, workspace_id)` under `schema_version: 2`.
  - **Gap (`AUD33-MED-05`):** `migrate_default_workspace_graph()` (`neo4j_store.py:239, 251`) uses `coalesce(s.id, '')` / `coalesce(e.canonical_key, '')`; multiple legacy nodes lacking `id`/`canonical_key` will collide on `'default-org::default-workspace::'` during unique constraint creation.
- **Conversations (`backend/app/conversations/store.py`, `backend/app/services/investigation_service.py`):**
  - Enforces `(org_id, workspace_id)` isolation on reads and `visibility` (`workspace` vs `private`) with creator/admin access controls.
  - **Gaps (`AUD33-HIGH-02`, `AUD33-HIGH-03`):** `append_turn` (`store.py:390-405`) looks up `session_id` globally, leaking cross-tenant `403` vs `200` existence oracles; `stream_query` (`investigation_service.py:525-577`) streams tokens before checking `append_turn` at line `560`; `seq_index` generation (`store.py:422-428`) lacks PostgreSQL `FOR UPDATE` row locking and unique constraint; workspace session counting loads all workspace `session_id` rows into Python (`store.py:211-215`).
- **Connectors (`backend/app/connectors/base.py`, `backend/app/connectors/manager.py`):**
  - `ConnectorStateStore` keys watermarks in PostgreSQL/SQL `connector_watermarks` by `(org_id, workspace_id, provider)`.
  - Global `.env` Slack/GitHub/Jira credentials apply only to `default-workspace`; non-default workspaces fail closed with `ConnectorAuthError` (`workspace_unconfigured`), preventing cross-tenant credential leakage.
- **Workspace Settings (`backend/app/db/tenant_stores.py`, `routes_ingestion.py`, `investigation_service.py`, `summarizer.py`):**
  - **Gap (`AUD33-HIGH-05`):** Only `/ingest/sample` reads `WorkspaceSettingsStore.get(...)` (`routes_ingestion.py:43-48`). `/ingest/records`, `/ingest/upload`, `run_query`, `stream_query`, and `summarize_graph_scope` ignore persisted workspace `ollama_model`, `extraction_mode`, and `synthesis_mode` overrides.
- **Audit Logging (`backend/app/db/tenant_stores.py`, `backend/app/auth/rbac.py`):**
  - **Gap (`AUD33-MED-04`):** `rbac.py:252-253` swallows DB audit persistence errors at `DEBUG` level, and no HTTP API exposes `AuditLogStore.list_events(...)` despite existing RBAC read permissions.

---

## 4. Identity, RBAC & Phase 3.2A Security Regression Verification

- **OIDC & JWKS (`backend/app/auth/oidc.py`):** `JWKSCache` enforces asymmetric keys (`{"RSA", "EC", "OKP"}`), rejects symmetric `oct` keys, and catches `PyJWKError`, `InvalidKeyError`, `TypeError`, and `ValueError`.
- **Token Revocation Gap (`AUD33-HIGH-04`):** `TokenRevocationStore` (`oidc.py:69-128`, instantiated in `container.py:307`) persists revoked JTIs to local disk (`revoked_tokens.json`) instead of PostgreSQL, and `/api/v1/auth/tokens/revoke` (`routes_auth.py:163-171`) honors caller-supplied `body.exp` (allowing past `exp=0` to immediately purge an active JTI upon `is_revoked()` check).
- **Org Route Issuer/TID Bypass (`AUD33-HIGH-01`):** `_resolve_workspace_tenant_context` (`deps.py:230-249`) and `_resolve_workspace_membership_manager_context` (`deps.py:358-366`) validate `allowed_oidc_issuer` and `allowed_entra_tid`, whereas `require_org_permission` (`deps.py:544-565`) omits both checks.
- **Phase 3.2A Security Remediations Preserved:**
  - `require_api_key` fails closed under `oidc` and non-migrating `hybrid` modes.
  - `upsert_workspace_membership` rejects `status="removed"` without an active parent org membership (`MembershipRuleError` -> HTTP `403`, preventing SQL FK `IntegrityError` `500`s).
  - Production startup / dependency validation (`validate_runtime_security` and `_ensure_production_auth_configured`) remains fail-closed when auth or DB requirements are missing.

---

## 5. Docker Compose, Entrypoint & Airflow Operational Assessment

- **Docker Compose Config Validation:** All four evaluated Compose configurations pass `docker-compose config --quiet` cleanly with zero syntax/interpolation errors.
- **Entrypoint Behavior (`backend/docker-entrypoint.sh:36-43`):** Runs `python -m alembic -c /app/alembic.ini upgrade head` on startup when `IDENTITY_DATABASE_URL` uses a PostgreSQL scheme (`ALEMBIC_RUN_ON_START=auto`). Both backend (`Dockerfile:27`) and Airflow (`airflow/Dockerfile:8`) execute as non-root users (`chronograph`, `airflow`).
- **Operational Gaps (`AUD33-MED-03`, `AUD33-LOW-01`):**
  - `airflow-webserver` and `airflow-scheduler` (`docker-compose.yml:196-203, 237-244`) pass `IDENTITY_DATABASE_URL` without `depends_on` (`postgres`, `backend`), risking race conditions on cold PostgreSQL boots before backend Alembic migrations finish.
  - `docker-compose.yml:58, 178, 221` interpolates `${POSTGRES_PASSWORD}` unescaped inside DSN URIs.
  - `airflow/dags/chronograph_ingestion_dag.py:196-234` runs strictly against the default workspace without multi-tenant DAG parameters.
  - `/api/health` and `/api/ready` continue exposing `connectors_configured` boolean flags when authentication is enabled (`investigation_service.py:104-109, 308`).
  - `.github/workflows/ci.yml:164-170` omits `--profile with-keycloak` from Compose validation.

---

## 6. Verification Evidence Matrix (Observed in This Audit)

| Check | Scope & Environment | Outcome | Notes |
| --- | --- | --- | --- |
| Port Connectivity Probe | Local Windows (`5432`, `7474`, `7687`, `11434`) | Observed Closed | No local Postgres, Neo4j, or Ollama running |
| Docker Compose Config | `default`, `with-airflow`, `with-ollama`, `with-keycloak` | **PASS** (exit `0`) | Schema & variable interpolation validated |
| Backend Lint (`ruff check app alembic tests ../airflow`) | Backend + Alembic + Tests + Airflow | **PASS** (`All checks passed!`) | Executed directly via `.venv` |
| Backend Bytecode (`compileall -q app alembic tests ../airflow`) | Backend + Alembic + Tests + Airflow | **PASS** (exit `0`) | Executed directly via `.venv` |
| Dependency Tree (`pip check`) | Backend `.venv` | **PASS** (`No broken requirements found.`) | Executed directly via `.venv` |
| Backend Unit & Isolation Suite (`pytest -q`) | SQLite + in-memory + mock Cypher | **89 passed, 8 skipped** (`179.84s`, `3` expected `DeprecationWarning`s) | Live Neo4j & PostgreSQL tests skipped |
| Frontend TypeScript (`npm run typecheck`) | Next.js / TS frontend | **PASS** (exit `0`) | Executed directly in `frontend/` |
| Frontend ESLint (`npm run lint`) | Next.js / ESLint | **PASS** (`No ESLint warnings or errors`) | Executed directly in `frontend/` |
| Frontend Jest (`npm test -- --watchAll=false`) | Mocked API/SSE unit suite | **PASS** (`1 passed`, `6 passed, 6 total`) | Executed directly in `frontend/` |
| Live Neo4j 5 Integration | GitHub Actions Run `50523354221` (commit `663ebe6`) | **PASS** (CI baseline) | Real Neo4j 5 container tested in CI |
| Live PostgreSQL 16 Integration | `.github/workflows/ci.yml` & local audit | **UNVERIFIED** | Not run anywhere; `test_live_postgres_migrations_and_store_when_configured` skipped |

---

## 7. Sign-Off Summary

Phase 3.3 substantially delivers its core multi-tenant persistence architecture, schema migrations, and tenant-scoped Neo4j/SQL partitioning. Addressing **P0-1 through P0-4** (especially adding live PostgreSQL CI verification, fixing `require_org_permission` issuer/TID pinning, eliminating the `session_id` oracle / stream/seq race, and moving token revocation to PostgreSQL) establishes a production-credible baseline for Phase 3.4 execution.
