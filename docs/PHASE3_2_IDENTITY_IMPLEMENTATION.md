# ChronoGraph Phase 3.2 — Identity Foundation & RBAC Implementation

> **Status**: Phase 3.2 Backend Identity Foundation & RBAC Remediated (Phase 3.2A — Non-default workspace data-plane endpoints fail closed `HTTP 501` pending Phase 3.3 partitioning; OIDC/JWKS verified with real RSA/EC signatures and `httpx.MockTransport`; Live Keycloak & Phase 3.3 Neo4j/Postgres migration remain future work). See [PHASE3_2A_SECURITY_REMEDIATION.md](PHASE3_2A_SECURITY_REMEDIATION.md).
>
> **Baseline Commit Prior to Phase 3.2**: `dfbf4e6cfc1d27cb323de5e77351334906ddf6bc`
>
> **Design Basis**: `docs/PHASE3_1_MULTI_TENANT_ARCHITECTURE.md`, `docs/PHASE3_1_IDENTITY_AND_RBAC.md`, `docs/PHASE3_1_TENANT_DATA_MODEL.md`, `docs/PHASE3_1_MIGRATION_STRATEGY.md`, `docs/PHASE3_1_SECURITY_THREAT_MODEL.md`

---

## 1. Architecture Summary

Phase 3.2 introduces ChronoGraph's provider-neutral OIDC authentication layer, SQLAlchemy-backed multi-tenant identity store, centralized 9-role RBAC policy engine, immutable server-side `TenantContext`, and backward-compatible legacy API-key scoping without altering Phase 2/2.1 ingestion provenance, temporal correctness, or Neo4j graph semantics (Phase 3.3 scope).

### Implemented Modules
- `backend/app/auth/context.py`: Immutable `TenantContext`, `compute_acl_scope_hash()`, and execution-scoped `ContextVar` helpers (`get_current_tenant_context`, `set_current_tenant_context`, `require_current_tenant_context`, `tenant_context_scope`).
- `backend/app/auth/oidc.py`: Provider-neutral `OIDCProviderConfig`, `VerifiedTokenClaims`, `TokenRevocationStore` (atomic JSON + expiration pruning), `JWKSCache` (single-flight per-issuer locking, discovery metadata lookup, cooldown refresh-storm protection, custom `httpx.BaseTransport` test injection), and fail-closed `OIDCAuthenticator`.
- `backend/app/auth/store.py`: SQLAlchemy 2.0 `IdentityStore` managing `organizations`, `workspaces`, `users` (`UNIQUE(oidc_issuer, oidc_sub)`), `organization_memberships`, and `workspace_memberships`, including composite foreign-key constraints and SQLite `PRAGMA foreign_keys=ON`.
- `backend/app/auth/rbac.py`: Centralized 9-role hierarchy (`ROLE_PLATFORM_ADMIN`, `ROLE_PLATFORM_SUPPORT`, `ROLE_ORG_OWNER`, `ROLE_ORG_ADMIN`, `ROLE_SECURITY_AUDITOR`, `ROLE_ORG_MEMBER`, `ROLE_WS_ADMIN`, `ROLE_ANALYST`, `ROLE_VIEWER`), capability constants (`platform:*`, `org:*`, `ws:*`), `RBACService`, and structured security audit logging (`chronograph.audit`).
- `backend/app/security.py`: Request credential extraction & verification (`authenticate_request`), client-spoofed header rejection (`FORBIDDEN_CLIENT_OVERRIDE_HEADERS`), CORS guard (`validate_cors_origins`), and legacy `require_api_key` compatibility wrapper.
- `backend/app/api/deps.py`: FastAPI dependencies resolving principals, enforcing platform/organization/workspace permissions, and constructing `TenantContext` safely for both standard async/sync routes and `StreamingResponse` SSE generators.
- `backend/app/api/routes_auth.py`: Identity & control-plane routes (`/api/v1/auth/me`, `/api/v1/auth/tokens/revoke`, `/api/v1/platform/*`, `/api/v1/orgs/*`, `/api/v1/workspaces/*`).
- Existing routers (`routes_query.py`, `routes_graph.py`, `routes_ingestion.py`, `routes_health.py`) and `main.py`: Mounted at both `/api/*` (scoped to `DEFAULT_WORKSPACE_ID`) and `/api/workspaces/{workspace_id}/*`, gated by granular `ws:*` permissions.

---

## 2. OIDC Authentication & JWT Validation Flow

1. **Pre-Auth Spoofing Defense**: `reject_forged_client_headers()` immediately rejects requests carrying client-supplied identity or tenant override headers (`X-Tenant-Context`, `X-Principal-ID`, `X-User-ID`, `X-Org-Role`, `X-Workspace-Role`, `X-Roles`, `X-Permissions`, `X-Tenant-ID`, `X-Org-ID`, `X-Workspace-ID`) with `HTTP 403`.
2. **Fail-Closed Cryptographic Verification** (`OIDCAuthenticator.verify_token`):
   - Rejects malformed tokens without 3 JWS segments.
   - Reads unverified header/claims only to inspect `alg` and `iss` before signature checks.
   - Enforces `ALLOWED_ASYMMETRIC_ALGS` (`RS256`, `RS384`, `RS512`, `ES256`, `ES384`, `ES512`, `EdDSA`) and rejects `"none"` or symmetric algorithms (`HS256` key-confusion attacks).
   - Verifies exact configured issuer trust (`iss`) and optional per-provider `entra_tenant_id` (`tid` claim) checks.
   - Fetches and caches JWKS keys via `JWKSCache.get_signing_key()` using per-issuer single-flight locks and `OIDC_JWKS_REFRESH_COOLDOWN_SECONDS` to block unknown-`kid` refresh storms.
   - Verifies signature, `exp`, `nbf`, `iss`, `aud`, and required claims (`iss`, `sub`, `aud`, `exp`, `nbf`) via PyJWT with bounded `leeway_seconds`.
   - Checks `TokenRevocationStore` (`jti` denylist) and `User.tokens_valid_after` cutoff (cascading org/user revocation).
3. **Global User Identity Mapping (`(oidc_issuer, oidc_sub)`)**:
   - Users are resolved strictly by `(oidc_issuer, oidc_sub)`.
   - Two distinct issuers with the same `sub` map to separate `user_id` rows; email changes do not grant cross-issuer access or merge accounts.
   - `status != "active"` rejects access with `HTTP 403` even when OIDC tokens remain cryptographically valid.
   - `OIDC_AUTO_PROVISION_USERS` defaults to `false` (pre-provisioned or admin-invited accounts required unless explicitly enabled for development).

---

## 3. Organization, Workspace & RBAC Model

### Hierarchy & Database Integrity
- `organizations` -> `workspaces` (`org_id` FK) -> `workspace_memberships` (`(org_id, workspace_id)` composite FK + `(org_id, user_id)` composite FK preventing cross-organization workspace membership attachment).
- `organizations` -> `organization_memberships` (`(org_id, user_id)` PK).
- Organization suspension/deletion updates child workspace availability and advances member `tokens_valid_after` cutoffs.
- `IdentityStore.deactivate_org_membership` blocks demoting or removing the last active `Organization Owner` (`IdentityConflictError` -> `HTTP 409`).

### Canonical 9 Roles & Approved Phase 3.2 Decisions
1. **Platform Roles** (`users.platform_role`):
   - `Platform Administrator`: `/api/v1/platform/orgs*`, `/api/v1/platform/health-summary`, admin token revocation.
   - `Platform Support`: Restricted read access to `/api/v1/platform/health-summary` and platform metrics without workspace investigation content access.
2. **Organization Roles** (`organization_memberships.org_role`):
   - `Organization Owner`, `Organization Administrator`, `Security Auditor`, `Member`.
   - **Isolation Rule**: High organization roles (`Organization Owner`, `Organization Administrator`, `Security Auditor`, `Member`) do **not** bypass missing `workspace_memberships` on workspace forensic routes (`/api/workspaces/{workspace_id}/*`).
3. **Workspace Roles** (`workspace_memberships.ws_role`):
   - `Workspace Administrator`: Full workspace management, ingestion, connectors, investigations, settings, and workspace membership assignment within their own organization.
   - `Analyst`: Forensics read access + creating/managing conversations & investigations (`POST /query`, `POST /query/stream`, `POST /summarize`, `/conversations*`).
   - `Viewer` (**Approved Phase 3.2 Behavior**): Allowed to execute read-only scoped queries (`POST /query`, `POST /query/stream`, `POST /summarize`) **without** creating or mutating persistent conversations; passing `session_id` on query/summarize or attempting write/mutation routes raises `PermissionError` -> `HTTP 403`.
4. **Archived Workspace Mode**: Workspaces with `status="archived"` dynamically strip `MUTATING_WORKSPACE_PERMISSIONS` (`ws:settings:write`, `ws:member:manage`, `ws:connector:write`, `ws:connector:sync`, `ws:ingestion:run`, `ws:investigation:create`, `ws:investigation:manage_all`, `ws:api_key:manage`), preserving read-only forensic inspection.
5. **Explicitly Deferred Items (Outside Phase 3.2)**:
   - Automatic service API key revocation when its creator leaves an organization (service API key lifecycle deferred to dedicated key management phase).
   - Cross-workspace investigation/source sharing (denied by default).
   - Neo4j `:Tenant` / `workspace_id` property partitioning of graph nodes/edges and PostgreSQL graph state migration (Phase 3.3).

---

## 4. `TenantContext` Construction & Propagation

`TenantContext` is an immutable dataclass carrying 9 server-computed fields:
`org_id`, `workspace_id`, `principal_id`, `principal_type`, `org_role`, `ws_role`, `permissions`, `correlation_id`, `acl_scope_hash`.

- Constructed strictly in `backend/app/api/deps.py` (`get_tenant_context` / `require_permission`) for standard HTTP handlers, SSE streaming (`investigation_service.stream_query`), and explicitly propagated into background worker threads via `BackgroundTaskManager.spawn(..., tenant_context=ctx, require_tenant_context=True)`.
- Background tasks invoked without a `TenantContext` fail closed unless explicitly exempted for internal startup system maintenance (`require_tenant_context=False`).
- `InvestigationService`, `EvidenceSummarizer`, `IngestionService`, and `ConnectorManager` accept optional `tenant_context` parameters and enforce permission bounds cleanly.

---

## 5. Legacy `CHRONOGRAPH_API_KEY` & Dev Bypass Compatibility

- **Legacy API Key (`CHRONOGRAPH_API_KEY`)**: When valid via `X-API-Key` or `Authorization: Bearer`, resolves `principal_type="api_key"` scoped strictly to `DEFAULT_ORG_ID` (`default-org`) / `DEFAULT_WORKSPACE_ID` (`default-workspace`) with `LEGACY_API_KEY_PERMISSIONS` (`Workspace Administrator` bundle + `platform:metrics:read`). It receives zero platform control-plane or cross-workspace permissions (`403` on `/api/v1/platform/*`, `/api/v1/orgs/*`, and non-default `/api/workspaces/{other_id}/*`).
- **Production Safety Guard**: `ServiceContainer.validate_runtime_security()` and `authenticate_request()` enforce fail-closed startup in `APP_ENV=production`:
  - At least one of `CHRONOGRAPH_API_KEY` (valid non-placeholder `>= 12` chars) or `OIDC_ISSUER_URL` + `OIDC_AUDIENCE` must be configured.
  - `AUTH_MODE=dev_bypass` raises `RuntimeError` during app initialization and returns `HTTP 503` if reached in production.
  - Wildcard `CORS_ORIGINS` with `allow_credentials=True` fails closed.

---

## 6. Configuration & Local Keycloak Setup

### Environment Variables Added (`.env.example`)
- `AUTH_MODE=auto` (`auto`, `dev_bypass`, `legacy_api_key`, `oidc`, `hybrid`)
- `OIDC_ISSUER_URL`, `OIDC_AUDIENCE=chronograph-api`, `OIDC_JWKS_URL`, `OIDC_ALLOWED_ALGS=RS256,ES256,EdDSA`, `OIDC_ENTRA_TENANT_ID`
- `OIDC_JWKS_CACHE_TTL_SECONDS=3600`, `OIDC_JWKS_REFRESH_COOLDOWN_SECONDS=30`, `OIDC_AUTO_PROVISION_USERS=false`
- `DEFAULT_ORG_ID=default-org`, `DEFAULT_WORKSPACE_ID=default-workspace`, `LEGACY_API_KEY_MIGRATION=true`, `IDENTITY_DATABASE_URL`
- Optional local Keycloak profile settings: `KEYCLOAK_ADMIN=admin`, `KEYCLOAK_ADMIN_PASSWORD`

### Local Keycloak Compose Profile (`with-keycloak`)
- `docker/keycloak/chronograph-realm.json` defines the `chronograph` realm with `chronograph-api` (bearer-only resource audience), `chronograph-web` (public Authorization Code + PKCE S256 client with audience mapper), and dev accounts (`dev-admin`, `dev-analyst`) without static password secrets in Git (`credentials` omitted).
- Start optional Keycloak locally:
  ```powershell
  docker compose --profile with-keycloak up -d keycloak
  ```
- Exposed strictly on loopback `127.0.0.1:8180:8080` with persistent volume `keycloak_data`.

---

## 7. Verification Scope & Limitations

### Automated Verification Executed After Final Edits
- **Backend Ruff Lint (`app`, `tests`, `airflow/dags`)**: `All checks passed!`
- **Backend `compileall`**: Passed (exit 0)
- **Backend `pip check`**: `No broken requirements found.` (`PyJWT[crypto]>=2.10.0` installed cleanly)
- **Backend `pytest -v`**: **`67 passed, 6 skipped`** (in `184.11s`)
  - Includes 6 comprehensive tests in `backend/tests/test_identity_and_rbac.py` covering RS256/ES256 signatures, expired/immature/`iss`/`aud`/missing claims, `"none"` and raw `HS256` algorithm confusion rejection, Entra `tid` validation, `jti` revocation, JWKS key rotation + 10-thread refresh-storm protection, `(oidc_issuer, oidc_sub)` cross-issuer separation, cascading org->workspace deactivation + last-owner invariant, full 9-role RBAC permission boundaries + Viewer read-only non-persistent Q&A, `TenantContext` propagation in background jobs, legacy API key workspace scoping, forged client headers (`403`), and `APP_ENV=production` + `AUTH_MODE=dev_bypass` blocking.
  - 6 skipped tests: 3 live SaaS connector auth tests (credentials unset) and 3 live Neo4j integration tests (Neo4j container stopped locally; validated via GitHub Actions `neo4j-integration-ci`).
- **Frontend**: `npm run typecheck` (`0` errors), `npm run lint` (`No ESLint warnings or errors`), `npm test -- --watchAll=false` (`6 passed, 6 total`), `npm run build` (`next build` production bundle succeeded cleanly).
- **Docker Compose Config**: `docker compose config --quiet` passed for default, `--profile with-airflow`, `docker-compose.ollama.yml` (`--profile with-ollama`), and `--profile with-keycloak`.

### Honest Scope Limitations
- All OIDC/JWKS tests use real cryptographic RSA/EC keys and `httpx.MockTransport`; live containerized Keycloak runtime startup and live OIDC login flow remain runtime-unverified until Keycloak is started with local admin credentials in Docker.
- Neo4j graph nodes/relationships and local JSON stores remain single-workspace logically scoped until Phase 3.3 adds Neo4j composite `(workspace_id, ...)` schema partitioning and migration backfill.
- In-process `TokenRevocationStore` (JSON file) and `JWKSCache` target single-worker `--workers 1` deployments; distributed Redis-backed revocation/JWKS coordination belongs to later horizontal scaling phases.
