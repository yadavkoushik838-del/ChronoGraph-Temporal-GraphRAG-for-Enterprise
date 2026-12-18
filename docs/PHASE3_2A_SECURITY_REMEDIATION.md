# ChronoGraph Phase 3.2A — Independent Security Review Remediation

> **Status**: Independent Phase 3.2 Review Findings Remediated & Locally Verified (CI pending push; Phase 3.3 PostgreSQL + Alembic + Neo4j partitioning prerequisites preserved)
>
> **Baseline Commit**: `4c6e8af5e407306a235ff254b10c4cd09b316de2` (`main`)

---

## 1. Remediated Findings Matrix

| Finding ID | Severity | Issue Summary | Implemented Remediation | Regression Coverage |
| --- | --- | --- | --- | --- |
| `REV-CRIT-01` | **Critical** | Non-default `/api/workspaces/{workspace_id}/*` routes executed against unpartitioned single-tenant storage/config. | Added `WorkspaceNotPartitionedError` (`HTTP 501`) and `enforce_default_workspace_data_plane()` in `backend/app/auth/context.py` + `backend/app/main.py`; enforced in `_resolve_workspace_tenant_context()` (`enforce_data_plane=True`), `run_query`, `stream_query`, `summarize_graph_scope`, `ingest_records_batch`, `persist_normalized_records`, `ConnectorManager.sync_connector`, and `BackgroundTaskManager.spawn` (`task_type in {"ingestion", "connector_sync", "query", "summarization"}`), while preserving default-workspace execution and non-default control-plane membership administration. | `test_non_default_workspace_data_plane_routes_and_services_fail_closed` (HTTP `501` across all 23 workspace data-plane endpoints + direct service/SSE/connector/background task assertions). |
| `REV-HIGH-01` | **High** | Organization Owners & Org Admins received `HTTP 403` onboarding initial workspace members on newly created workspaces. | Added `POST /api/v1/orgs/{org_id}/workspaces/{workspace_id}/memberships` (`require_org_permission(PERM_ORG_MEMBER_MANAGE_NON_OWNER)`) verifying same-org workspace membership ownership without granting Org Admins workspace data access, and updated `POST /api/v1/workspaces/{workspace_id}/memberships` to use `require_workspace_membership_manager()` (`Workspace Administrator` OR parent `Org Owner`/`Org Admin`), keeping `GET/POST` workspace data routes denied to Org Admins. | `test_workspace_onboarding_lifecycle_and_cross_org_isolation` (Org Owner/Admin workspace creation + initial member assignment, Workspace Admin delegation, Member `403`, cross-org `403`, Org Admin data-plane `403`, last-owner `409`). |
| `REV-HIGH-02` | **High** | Merging `platform_role` into org/workspace `RBACService.evaluate_effective_permissions()` allowed `Platform Admin + Org Admin` to assign `Organization Owner` via org routes and leaked `platform:*` scopes into `TenantContext`. | Split `RBACService` into `evaluate_platform_permissions()`, `evaluate_org_permissions()`, and `evaluate_workspace_permissions()` (updating `evaluate_effective_permissions()` to isolate scopes and `build_tenant_context()` to ignore `platform_role`); removed `PERM_PLATFORM_ROLE_ASSIGN` bypass from `authorize_org_role_assignment()` and added dedicated platform endpoints (`POST /api/v1/platform/orgs/{org_id}/owners`, `PATCH /api/v1/platform/users/{user_id}/platform-role`); removed `PERM_PLATFORM_METRICS_READ` from `LEGACY_API_KEY_PERMISSIONS`. | `test_platform_role_isolation_and_owner_escalation_prevention` (escalation blocked `403`, zero `platform:*`/`org:*` permissions in `TenantContext`, unchanged `acl_scope_hash`, platform owner bootstrap & role endpoints verified). |
| `REV-MED-02` | **Medium** | `AUTH_MODE` (`oidc` vs `legacy_api_key`), `LEGACY_API_KEY_MIGRATION=false`, HTTPS enforcement in production, and OIDC discovery issuer/redirect checks were unenforced. | Enforced `AUTH_MODE` and `LEGACY_API_KEY_MIGRATION` consistently across `authenticate_request()`, `validate_runtime_security()`, and `_ensure_production_auth_configured()`; enforced HTTPS for production `OIDC_ISSUER_URL` / `OIDC_JWKS_URL`, `JWKSCache(..., require_https=...)`, discovery `issuer` equality, and `follow_redirects=False` on HTTP discovery/JWKS calls. | `test_auth_mode_enforcement_https_discovery_and_oidc_health_metrics` (`AUTH_MODE=oidc`, `AUTH_MODE=legacy_api_key`, `LEGACY_API_KEY_MIGRATION=false`, prod HTTPS checks, `JWKSCache` redirect & issuer mismatch rejection). |
| `REV-MED-01` | **Medium** | `build_health_report()` only inspected `chronograph_api_key`, leaking public diagnostic flags/errors in OIDC-only deployments. | Updated `build_health_report()` and `/api/health` + `/api/ready` handlers to evaluate active `AUTH_MODE` + OIDC configuration alongside legacy API keys before deciding masking (`api_auth_enabled`, `connectors`, `neo4j_error`, `ollama_error`). | `test_auth_mode_enforcement_https_discovery_and_oidc_health_metrics` (OIDC-only `/api/health` and `/api/ready` assertions). |
| `REV-MED-04` | **Medium** | `/api/metrics` raised `500` when production auth was unconfigured, authenticated twice per OIDC request, and `PATCH /orgs/{id}/workspaces/{ws_id}/status` lacked an audit log event. | Updated `_require_metrics_access` in `routes_health.py` to resolve via `_ensure_production_auth_configured(request)` cleanly (`HTTP 503` when unconfigured) and verify OIDC once via `RBACService.evaluate_platform_permissions()`; added `log_authz_event(action="workspace_status_updated", ...)` in `routes_auth.py`; added explicit HTTP `POST /api/v1/auth/tokens/revoke` replay test. | `test_auth_mode_enforcement_https_discovery_and_oidc_health_metrics` (HTTP `503` + single-verification assertion) & `test_end_to_end_oidc_membership_rbac_and_tenant_isolation` (`workspace_status_updated` audit & token revocation assertions). |

---

## 2. Conversation Deletion Review (`REV-MED-04`)

- `DELETE /api/{...}/conversations/{session_id}` in `backend/app/api/routes_query.py` enforces `PERM_WS_INVESTIGATION_MANAGE_ALL` (granted to `Workspace Administrator`, plus `Analyst`).
- `ConversationStore` (`backend/app/conversations/store.py`) persists `conversations.json` with `(session_id, title, created_at, updated_at, messages)` and has no `created_by_user_id` or `visibility` (`private` vs `workspace`) columns in Phase 3.2A. Because `Analyst` holds `PERM_WS_INVESTIGATION_MANAGE_ALL` within a workspace (`backend/app/auth/rbac.py`), `Analyst` self-deletion of legacy sessions cannot yet distinguish another analyst's `private` session from workspace-shared sessions — preserving current `PERM_WS_INVESTIGATION_MANAGE_ALL` gating until Phase 3.3 migrates conversations to PostgreSQL with `(org_id, workspace_id, created_by_user_id, visibility)`.

---

## 3. Verification Results (Executed After Final Code Edits)

- **Backend `ruff check --config pyproject.toml app tests ../airflow/dags`**: `All checks passed!`
- **Backend `python -m compileall -q app tests ../airflow/dags`**: Passed (`exit 0`)
- **Backend `python -m pip check`**: `No broken requirements found.`
- **Backend Full `python -m pytest -v`**: **`71 passed, 6 skipped in 154.86s`** (`77` collected across all test modules)
  - `tests/test_identity_and_rbac.py`: `10 passed` (real RSA/EC JWT signatures, `httpx.MockTransport` OIDC discovery/JWKS, SQLite `tmp_path` store, full FastAPI `TestClient` end-to-end checks; no live external IdP server used).
  - `6 skipped`: 3 live SaaS connector auth tests (credentials unset) and 3 live Neo4j 5 integration tests (`test_neo4j_live.py`, Neo4j service stopped locally; covered by GitHub Actions `neo4j-integration-ci`).
- **Frontend (`frontend/`)**: `npm run typecheck` (`0` errors), `npm run lint` (`No ESLint warnings or errors`), `npm test -- --watchAll=false` (`6 passed, 6 total`), `npm run build` (`next build` succeeded, `exit 0`).
- **Docker Compose Config**: `docker compose config --quiet` passed across default, `--profile with-airflow`, `docker-compose.ollama.yml` (`--profile with-ollama`), and `--profile with-keycloak`.

---

## 4. Deferred Limitations & Phase 3.3 Prerequisites

The following items from `REV-CRIT-01`, `REV-MED-03`, `REV-MED-05`, and Phase 3.1 remain intentionally deferred to Phase 3.3+ and must be completed before enabling multi-tenant workspaces in production:
1. **Neo4j & Store Tenant Partitioning (`Phase 3.3`)**: Composite `{org_id}::{workspace_id}::...` keys and mandatory tenant predicates across `Neo4jGraphStore`, `LocalGraphStore`, PostgreSQL `conversations`, `connectors`, and `connector_watermarks`.
2. **PostgreSQL Control Plane & Alembic Migrations (`REV-MED-03`)**: Require PostgreSQL `IDENTITY_DATABASE_URL` in `APP_ENV=production` (replacing SQLite fallback), introduce Alembic migrations, add `SELECT ... FOR UPDATE` / transactional `resolve_user_workspace_bundle()` for multi-worker concurrency, and move token revocation / rate limiting / sync locks to PostgreSQL + Redis for `--workers > 1`.
3. **Frontend OIDC BFF & Live Keycloak Acceptance (`REV-MED-05`)**: Add Next.js BFF PKCE `HttpOnly` cookie session proxy replacing browser `sessionStorage` API keys, add Keycloak Compose healthcheck, and run live containerized Keycloak verification.
