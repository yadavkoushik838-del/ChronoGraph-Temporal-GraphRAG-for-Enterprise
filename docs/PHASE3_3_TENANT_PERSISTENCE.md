# ChronoGraph — Phase 3.3: PostgreSQL Foundation and Tenant-Aware Persistence

## Overview

Phase 3.3 replaces single-tenant file storage and implicit SQLite fallbacks with a PostgreSQL-ready control-plane schema, Alembic database migrations, transactional identity concurrency guarantees, and end-to-end `(org_id, workspace_id)` data-plane partitioning across conversations, connector watermarks, workspace settings, audit logs, ingestion states, `LocalGraphStore`, and Neo4j 5 `GraphStore`.

With all persistence layers partitioned and verified, `multi_tenant_data_plane_enabled` defaults to `True` (configurable via `MULTI_TENANT_DATA_PLANE_ENABLED`), enabling isolated non-default workspaces while preserving instant fail-closed rollback (`HTTP 501`) if set to `false`.

---

## Key Engineering Changes

### 1. Security & Authentication Hardening
- **Asymmetric JWKS Verification (`backend/app/auth/oidc.py`)**: `JWKSCache` restricts imported keys to asymmetric key types (`RSA`, `EC`, `OKP`), skips symmetric `oct` keys and malformed entries, and handles `PyJWKError`, `InvalidKeyError`, `TypeError`, and `ValueError`. `OIDCAuthenticator.verify_token` validates token `alg` against JWK `key_type` and pinned JWK `alg`, failing closed with `OIDCAuthError` (HTTP `401`) rather than raising HTTP `500`.
- **Membership Rule Validation (`backend/app/auth/store.py`)**: `upsert_workspace_membership` rejects blank identifiers and `status="removed"` upserts when a user lacks a parent `organization_memberships` row (`MembershipRuleError` -> HTTP `403`), preventing SQL foreign-key `IntegrityError` `500` responses.
- **Deprecated Legacy Helper (`backend/app/security.py`)**: `require_api_key` emits `DeprecationWarning` and honors `auth_mode` (`oidc` and non-migrating `hybrid` fail closed).

### 2. PostgreSQL Control-Plane & Alembic Migrations
- **Database Configuration (`backend/app/db/database.py`)**: `resolve_control_plane_database_url` prohibits implicit SQLite fallback and explicit SQLite URLs when `APP_ENV` is not in `{"development", "dev", "local", "test", "testing"}`. PostgreSQL schemes (`postgres://`, `postgresql://`) normalize to `postgresql+psycopg://`.
- **Schema & Revisions (`backend/app/db/schema.py`, `backend/alembic/versions/`)**:
  - `0001_identity_rbac`: `organizations`, `users`, `workspaces`, `organization_memberships`, `workspace_memberships`.
  - `0002_tenant_persistence`: `conversations`, `conversation_messages`, `connector_watermarks`, `workspace_settings`, `audit_events`.
- **Container & Compose Integration**:
  - `docker-compose.yml` provisions `postgres:16-alpine` (`postgres` service) with persistent volume `postgres_data` and injects `IDENTITY_DATABASE_URL` into `backend` and `airflow`.
  - `backend/docker-entrypoint.sh` executes `python -m alembic -c /app/alembic.ini upgrade head` on startup when `IDENTITY_DATABASE_URL` targets PostgreSQL (`ALEMBIC_RUN_ON_START=false` to disable).

### 3. Transactional Identity Concurrency
- **Locking & Isolation (`backend/app/auth/store.py`, `backend/app/db/database.py`)**: Write transactions acquire `BEGIN IMMEDIATE` on SQLite and row-level `SELECT ... FOR UPDATE` on PostgreSQL via `run_db_write_tx`.
- **Invariants Protected**:
  - Race-safe concurrent first-login provisioning in `get_or_provision_user` (handles unique constraint races cleanly).
  - Concurrent last-owner demotion/removal serialization across `upsert_org_membership` and atomic `deactivate_org_membership`.
  - Consistent single-transaction reads in `resolve_user_workspace_bundle` (`REPEATABLE READ` on PostgreSQL).

### 4. Tenant-Partitioned Control & Data Plane Stores
- **Conversations (`backend/app/conversations/store.py`)**: SQL-backed `conversations` and `conversation_messages` enforcing `(org_id, workspace_id)` ownership, `visibility` (`workspace` vs `private`), `created_by_user_id` ownership checks, and `PERM_WS_INVESTIGATION_MANAGE_ALL` moderation scope.
- **Connectors (`backend/app/connectors/base.py`, `backend/app/connectors/manager.py`)**: `ConnectorStateStore` persists per-workspace target watermarks in `connector_watermarks` keyed by `(org_id, workspace_id, provider)`. Global `.env` Slack/GitHub/Jira tokens apply strictly to `default-workspace`; non-default workspaces without workspace credentials report `credential_scope = "workspace_unconfigured"` and fail closed with `ConnectorAuthError`.
- **Workspace Settings & Audit Log (`backend/app/db/tenant_stores.py`)**: `WorkspaceSettingsStore` isolates per-workspace model/pipeline settings without mutating global runtime settings for non-default workspaces; `AuditLogStore` persists RBAC/security events via `set_audit_event_sink`.
- **Knowledge Graph (`backend/app/graph/schema.py`, `memory_store.py`, `neo4j_store.py`)**:
  - Neo4j nodes carry `org_id`, `workspace_id`, and scoped uniqueness keys (`scoped_id` on `Source`, `scoped_canonical_key` on `Entity`, `scoped_iso_date` on `Timestamp`, `scoped_source_id` on `IngestionState`, `scoped_run_id` on `IngestionRun`), plus composite indexes on `(org_id, workspace_id, ...)`.
  - All Cypher writes, reads, traversals, neighborhoods, timelines, analytics, and ingestion states filter on `$org_id` and `$workspace_id`.
  - `LocalGraphStore` stores per-`(org_id, workspace_id)` partitions in `graph_state.json` using `schema_version: 2`.
- **Ingestion & Recovery (`backend/app/services/ingestion_service.py`)**: Explicitly forwards `tenant_context` through staging, lock acquisition (`{org_id}::{workspace_id}::{source_id}`), extraction, persistence, failure tracking, and multi-tenant crash recovery (`recover_incomplete_ingestions`).

### 5. Idempotent Default-Workspace Backfill
- `migrate_default_tenant_all_stores(...)` (`backend/app/db/migrations.py`, CLI `python -m app.db.migrations`) performs an idempotent, repeatable upgrade:
  1. Applies Alembic migrations to `0002_tenant_persistence` (`head`) and ensures `default-org` / `default-workspace` rows exist.
  2. Imports legacy `conversations.json` records via `ConversationStore.migrate_legacy_json()`.
  3. Imports legacy `connector_state.json` watermarks via `ConnectorStateStore.migrate_legacy_json()`.
  4. Upgrades v1 `graph_state.json` to schema v2 (`LocalGraphStore.migrate_legacy_state()`).
  5. When Neo4j is reachable, drops legacy global uniqueness constraints (`LEGACY_GLOBAL_CONSTRAINT_DROPS`), applies tenant-scoped constraints/indexes (`ensure_schema()`), and tags untagged legacy nodes/relationships into `default-org` / `default-workspace` (`migrate_default_workspace_graph()`).

---

## Configuration Reference

| Variable | Default | Purpose |
| --- | --- | --- |
| `IDENTITY_DATABASE_URL` | `""` | Control-plane SQLAlchemy URL (PostgreSQL required outside dev/test) |
| `DEFAULT_ORG_ID` | `default-org` | Target organization for legacy default backfill |
| `DEFAULT_WORKSPACE_ID` | `default-workspace` | Target workspace for legacy default backfill and `.env` connectors |
| `MULTI_TENANT_DATA_PLANE_ENABLED` | `true` | Enables partitioned non-default workspaces (`false` = fail-closed `HTTP 501`) |
| `ALEMBIC_RUN_ON_START` | `auto` | Set to `false` to skip automatic entrypoint `alembic upgrade head` |

---

## Verification Scope

Phase 3.3 automated test suites added/updated in `backend/tests/`:
- `tests/test_phase3_3_security.py` — JWKS `oct`/mismatched-key safety, membership `403` handling, deprecated `require_api_key` alignment.
- `tests/test_phase3_3_migrations.py` — URL normalization, production SQLite guard, Alembic `upgrade`/`downgrade` cycle verification, optional live PostgreSQL test (`CHRONOGRAPH_TEST_POSTGRES_URL`).
- `tests/test_phase3_3_concurrency.py` — Concurrent first-login user creation, concurrent last-owner protection, transactional bundle & deactivation consistency.
- `tests/test_phase3_3_tenant_stores.py` — Tenant isolation and legacy JSON backfill for conversations, connector watermarks, workspace settings, and audit logs.
- `tests/test_phase3_3_graph_isolation.py` — End-to-end HTTP data-plane isolation across colliding IDs/entities, SSE streaming isolation, multi-tenant crash recovery, Neo4j Cypher tenant parameter verification, and repeatable multi-store backfill idempotency.
- `tests/test_graph_store.py` & `tests/test_neo4j_live.py` — Scoped Cypher mock assertions and live Neo4j 5 multi-tenant isolation & legacy backfill verification.
