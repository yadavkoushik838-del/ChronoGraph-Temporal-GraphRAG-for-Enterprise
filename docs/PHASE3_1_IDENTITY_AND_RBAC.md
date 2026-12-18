# ChronoGraph Phase 3.1 — Identity, OIDC Authentication & RBAC Specification

**Status**: Design Specification Only *(No code, dependencies, or schemas modified)*  
**Baseline Commit**: `cf195d152b01de5d579e351033d7ec705c8449f6` (`main`)  
**Companion Master Doc**: [PHASE3_1_MULTI_TENANT_ARCHITECTURE.md](PHASE3_1_MULTI_TENANT_ARCHITECTURE.md)

---

## 1. Authentication Architecture Goals

ChronoGraph replaces single-key authentication (`CHRONOGRAPH_API_KEY` in `backend/app/security.py`) with standards-compliant **OIDC / OAuth 2.0** user authentication and **workspace/organization-scoped service credentials**. ChronoGraph **never** implements local password storage, password hashing for human logins, password recovery flows, or bespoke MFA challenges.

---

## 2. OIDC / Managed Identity Provider Comparison

| Evaluation Axis | Keycloak (Self-Hosted) | Microsoft Entra ID | Auth0 / Okta | Generic OIDC Provider (Dex, Google, Ping) |
| --- | --- | --- | --- | --- |
| **Deployment Model** | Self-hosted container (`with-keycloak` dev/on-prem profile) | Cloud SaaS IAM | Cloud SaaS CIAM / Workforce IAM | Self-hosted or SaaS OIDC |
| **Air-Gapped / Sovereign Support** | Native (runs fully offline on customer network) | Cloud-dependent | Cloud-dependent | Depends on vendor |
| **PKCE + Authorization Code (`S256`)** | Native | Native | Native | Required (`code_challenge_method=S256`) |
| **Enterprise IdP Federation (SAML/OIDC)** | Built-in Identity Brokering | Native Azure/AD | Built-in Enterprise Connections | Standard OIDC upstream brokering |
| **Group / Claim Delivery** | Custom protocol mappers (`groups`, `org_hint`) | `groups` claim (`tid` identifies Entra tenant; >200 groups emits overage claim) | Namespaced custom claims (`https://chronograph.io/roles`) or Organizations API | Standard `sub`, `email`, `email_verified`, optional `groups` |
| **Operational Overhead** | Shared/dedicated DB + realm backup | Zero IdP infra | Zero IdP infra (SaaS cost) | Varies |
| **Role in ChronoGraph** | **Default Self-Hosted & Local Docker Reference IdP** | **First-Class Enterprise SSO Adapter** | **First-Class Enterprise SSO Adapter** | **Mandatory Baseline Compatibility Contract** |

### Provider-Neutral `IdentityProviderAdapter` Contract
All IdP providers MUST integrate through a single configuration & claim-extraction contract keyed per `oidc_connections` record (`platform_default` or per-Organization verified connection):
- **Discovery**: `issuer_url`, `.well-known/openid-configuration` (providing `authorization_endpoint`, `token_endpoint`, `jwks_uri`, `end_session_endpoint`).
- **Expected Token Properties**: `audience` (`"chronograph-api"`), `allowed_algs` (`RS256`, `ES256`, `EdDSA`), `subject_claim` (default `"sub"`), `email_claim` (default `"email"`), `email_verified_claim` (default `"email_verified"`), and optional `groups_claim` (for opt-in IdP group-to-role sync).
- **Important Trust Boundary**: **IdP tokens authenticate user identity (`(iss, sub)`). Authorization (which Organization and Workspace roles a user holds) comes from ChronoGraph's authoritative PostgreSQL `OrganizationMembership` / `WorkspaceMembership` tables** — never by blindly trusting raw unverified token tenant claims unless the Org explicitly opts into IdP-group mapping with mapped verified groups!

---

## 3. Browser OIDC Flow, PKCE & Session Management

### 3.1 Authorization Code Flow with PKCE via Next.js BFF
ChronoGraph eliminates the Phase 2 client-side credential pattern (`window.sessionStorage` key `chronograph_api_key` in `frontend/lib/api.ts`) in favor of a **Backend-for-Frontend (BFF) session proxy** inside Next.js server routes:
1. Browser clicks Sign In -> Next.js BFF (`/auth/login`) generates cryptographic `state` (32 bytes), `nonce` (32 bytes), and PKCE `code_verifier` (43–128 chars) + `code_challenge = BASE64URL(SHA256(code_verifier))`, storing ephemeral handshake state in an encrypted short-lived cookie/session store (`<= 5 min` TTL).
2. BFF redirects browser `302` to IdP `/authorize?response_type=code&code_challenge=...&code_challenge_method=S256&scope=openid profile email&state=...&nonce=...`.
3. IdP redirects back to `/auth/callback?code=...&state=...`.
4. Next.js BFF verifies `state` in constant time, exchanges `code` + `code_verifier` + confidential BFF `client_secret` server-to-server at IdP `/token`, verifies `nonce` + `id_token` signature, extracts tokens, stores `access_token`, `refresh_token`, `expires_at`, and `id_token` server-side (in-memory for `--workers 1` dev or encrypted Redis session for multi-replica prod), and returns **only an opaque signed `HttpOnly; Secure; SameSite=Lax` cookie (`__Host-cg_sid` under TLS)**.
5. All browser API and SSE calls go to BFF (`/api/proxy/...`), which attaches `Authorization: Bearer <access_token>` cleanly server-side without ever exposing tokens or keys to browser JavaScript or XSS payloads.

### 3.2 Refresh Token Rotation & Session Lifecycle
- **Access Token TTL**: `5–15 minutes` (short-lived to limit stolen bearer blast radius).
- **Refresh Strategy**: When a proxied request detects `expires_at - now < 60s`, Next.js BFF executes a single-flight lock (`refresh:{session_id}`) calling IdP `/token` (`grant_type=refresh_token`). Refresh tokens stay strictly inside server-side BFF storage.
- **Reuse Detection**: With rotating refresh tokens enabled on the IdP/BFF, replaying an already-rotated refresh token invalidates the entire session family and forces re-authentication.
- **Idle & Absolute Session Timeouts**: Default `idle_timeout = 8h`, `absolute_max_ttl = 24h` (configurable per Organization security policy).

### 3.3 Logout & Revocation Architecture
- **User Logout (`POST /auth/logout`)**:
  1. BFF deletes server-side session state and clears `cg_sid`.
  2. BFF calls FastAPI `/api/v1/auth/revoke` (or writes directly to shared revocation state) to record the current access token `jti` until `exp`.
  3. BFF revokes `refresh_token` via IdP `revocation_endpoint` (RFC 7009) and returns IdP `end_session_endpoint` URL (RP-Initiated Logout) so browser SSO session also terminates cleanly.
- **Administrative / Immediate Revocation**:
  - Revoking a user membership, changing user status (`suspended`), revoking a `service_api_key`, or detecting compromise increments `users.tokens_valid_after` (or deletes membership in PostgreSQL and publishes invalidation to Redis / local invalidation cache with TTL `<= 30s`).
  - Access tokens issued (`iat`) prior to `users.tokens_valid_after` are rejected immediately with `HTTP 401` even before token `exp`.

---

## 4. JWT Access Token Validation & JWKS Key Rotation

Every FastAPI request authenticated by Bearer JWT executes this strict ordered pipeline before constructing `TenantContext`:

```mermaid
flowchart TD
    Hdr["Extract Authorization: Bearer JWT"] --> Parse["Decode Unverified Header (alg, kid) & Unverified iss"]
    Parse --> AlgChk{"alg in allowed asymmetric set?\nRS256 / ES256 / EdDSA"}
    AlgChk -->|"No / HS256 / none"| Deny401["Reject HTTP 401 (Log invalid_alg)"]
    AlgChk -->|"Yes"| IssChk{"iss matches active\nregistered OIDC issuer?"}
    IssChk -->|"No"| Deny401
    IssChk -->|"Yes"| KidLookup["Lookup kid in local/Redis JWKS cache"]
    KidLookup -->|"Miss & cooldown elapsed"| JwksRefresh["Single-flight fetch jwks_uri (timeout <= 2s)"]
    JwksRefresh -->|"Found / Cached"| SigVerify["Verify Signature + exp + nbf + iat (skew <= 30s) + aud"]
    KidLookup -->|"Hit"| SigVerify
    KidLookup -->|"Miss in cooldown"| Deny401
    SigVerify -->|"Fail"| Deny401
    SigVerify -->|"Pass"| RevChk{"jti in denylist OR\niat < user.tokens_valid_after?"}
    RevChk -->|"Yes"| Deny401
    RevChk -->|"No"| ResolvePrincipal["Resolve Postgres User + Active OrgMembership + WorkspaceMembership"]
```

### Key Rotation Rules
1. **Graceful Overlapping Keys**: IdPs publish both current and next/previous signing keys under `jwks_uri`. ChronoGraph retains previous valid JWKS keys until cache expiry (`<= 1 hour`).
2. **DoS-Protected Unknown-`kid` Refresh**: Missing `kid` refreshes JWKS through a per-issuer single-flight lock with a strict `>= 30 second` cooldown between upstream HTTP calls so unauthenticated attackers cannot trigger upstream JWKS request floods using random `kid` headers.

---

## 5. Organization & Workspace Membership Model

1. **Multi-Tenancy Cardinality**: A single global `User` `(oidc_issuer, oidc_sub)` can hold multiple `OrganizationMembership` rows across independent Organizations and multiple `WorkspaceMembership` rows within each Organization.
2. **Authoritative Parent-Child Membership Rule**:
   - `WorkspaceMembership` requires `(org_id, user_id)` to exist in `OrganizationMembership` with `status == "active"`.
   - Suspending or deleting `OrganizationMembership` cascades logical deactivation to every `WorkspaceMembership` in that Organization inside the same SQL transaction and sets `tokens_valid_after = now()`.
3. **Role Assignment Model**:
   - Users receive exactly **one Organization role** per Organization (`Organization Owner`, `Organization Administrator`, `Security Auditor`, `Member`) and **at most one Workspace role** per Workspace (`Workspace Administrator`, `Analyst`, `Viewer`). Platform roles (`Platform Administrator`, `Platform Support`) sit at platform scope.

---

## 6. Complete Role-Permission Matrix

### 6.1 Canonical Permission Taxonomy

- **Platform Scope**: `platform:org:provision`, `platform:org:suspend`, `platform:idp:manage`, `platform:health:read`, `platform:metrics:read`, `platform:quota:manage`
- **Organization Scope**: `org:settings:read`, `org:settings:write`, `org:idp:manage`, `org:delete`, `org:workspace:create`, `org:workspace:list_all`, `org:workspace:archive`, `org:workspace:delete`, `org:member:invite`, `org:member:manage_non_owner`, `org:member:manage_owner`, `org:audit:read`, `org:api_key:manage`, `org:billing:manage`
- **Workspace Scope**: `ws:settings:read`, `ws:settings:write`, `ws:member:manage`, `ws:connector:read_masked`, `ws:connector:write`, `ws:connector:sync`, `ws:ingestion:run`, `ws:ingestion:history`, `ws:query:execute`, `ws:summarize:execute`, `ws:investigation:create`, `ws:investigation:read_shared`, `ws:investigation:manage_all`, `ws:graph:read`, `ws:timeline:read`, `ws:sources:read`, `ws:analytics:read`, `ws:audit:read`, `ws:api_key:manage`

### 6.2 Role-to-Permission Mapping (`✓` Granted | `C` Conditional/Self-Owned | `—` Denied)

| Permission / Capability | Platform Administrator | Platform Support | Organization Owner | Organization Administrator | Security Auditor | Member | Workspace Administrator | Analyst | Viewer |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `platform:org:provision` / `suspend` / `idp:manage` | ✓ | — | — | — | — | — | — | — | — |
| `platform:health:read` / `metrics:read` | ✓ | ✓ | — | — | — | — | — | — | — |
| `org:delete` / `org:idp:manage` / `org:member:manage_owner` | — | — | ✓ | — | — | — | — | — | — |
| `org:billing:manage` *(future)* | C *(plan caps)* | — | ✓ | C *(read invoices)* | — | — | — | — | — |
| `org:settings:write` / `org:member:invite` / `org:member:manage_non_owner` | — | — | ✓ | ✓ | — | — | — | — | — |
| `org:workspace:create` / `archive` / `delete` / `list_all` | — | C *(support meta)* | ✓ | ✓ | C *(list_all meta)* | — | — | — | — |
| `org:audit:read` / `org:settings:read` | — | C *(ticketed meta)* | ✓ | ✓ | ✓ | — | — | — | — |
| `org:api_key:manage` | — | — | ✓ | ✓ *(non-owner)* | C *(read meta)* | — | — | — | — |
| `ws:settings:write` / `ws:member:manage` | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | — | — | ✓ | — | — |
| `ws:connector:read_masked` | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | C *(org audit)* | — | ✓ | — | — |
| `ws:connector:write` / `sync` / `ws:ingestion:run` | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | — | — | ✓ | — *(optional `Ingestor` sub-role)* | — |
| `ws:api_key:manage` | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | — | — | ✓ | — | — |
| `ws:audit:read` | — | — | ✓ *(via `org:audit:read`)* | ✓ *(via `org:audit:read`)* | ✓ *(via `org:audit:read`)* | — | ✓ | — | — |
| `ws:query:execute` / `ws:summarize:execute` | — | — | — *(unless assigned Workspace membership)* | — *(unless assigned Workspace membership)* | — | — | ✓ | ✓ | C *(read-only Q&A if enabled; no write)* |
| `ws:investigation:create` | — | — | — | — | — | — | ✓ | ✓ | — |
| `ws:investigation:read_shared` | — | — | — | — | — | — | ✓ | ✓ | ✓ |
| `ws:investigation:manage_all` *(read/delete workspace sessions)* | — | — | — | — | — | — | ✓ | C *(own private + shared edits)* | — |
| `ws:graph:read` / `ws:timeline:read` / `ws:sources:read` / `ws:analytics:read` / `ws:ingestion:history` | — | — | — *(unless assigned Workspace membership)* | — *(unless assigned Workspace membership)* | C *(agg analytics)* | — | ✓ | ✓ | ✓ |

### 6.3 Permission Evaluation & Revocation Enforcement Rules
1. **Default-Deny Dependency Chain**: FastAPI route handlers depend on `require_permission("ws:...")` or `require_permission("org:...")` instead of generic `require_api_key`.
2. **Real-Time Revocation Check**: Access token revocation (`jti` denylist / `tokens_valid_after`), Organization status (`active`), Workspace status (`active` or `archived` for read-only routes), and Postgres membership status (`active`) are evaluated on every protected request (backed by short TTL cache `<= 5–15s` invalidated via Postgres/Redis on membership mutation or explicit revocation check for administrative actions).
3. **Archived Workspace Rule**: When `workspace.status == "archived"`, mutating permissions (`ws:connector:*`, `ws:ingestion:*`, `ws:member:*`, `ws:investigation:create`, `ws:api_key:*`) are masked out dynamically at `TenantContext` construction time regardless of stored `ws_role`.

---

## 7. Service-to-Service Authentication & API Key Transition

### 7.1 Dual Machine Authentication Models
1. **OAuth 2.0 Client Credentials** *(Preferred for Enterprise Services & Airflow)*:
   - Service principals stored in PostgreSQL `service_accounts` (`account_id`, `org_id`, `workspace_id | NULL`, `oidc_client_id`, assigned role/scopes, `status`).
   - Airflow / batch exporters obtain short-lived JWT access tokens (`sub = client_id`) validated via standard JWKS pipeline and mapped into `TenantContext(principal_type="service_account")`.
2. **ChronoGraph Scoped Service API Keys** *(Lightweight Automation)*:
   - Key format: `cg_live_<8-char-key_id>_<32-byte-secret>` (stored as prefix + salted HMAC-SHA256 hash in `service_api_keys`, bound strictly to `org_id` and `workspace_id | NULL`, `scopes[]`, `expires_at`, `revoked_at`).
   - Verification uses constant-time `hmac.compare_digest`, rejects expired/revoked keys (`HTTP 401`), checks `scopes` intersection with active workspace policy, and updates `last_used_at` asynchronously.

### 7.2 Migration from Legacy `CHRONOGRAPH_API_KEY`
1. **Single-Key Baseline (`cf195d1`)**: `require_api_key()` validates `CHRONOGRAPH_API_KEY`.
2. **Transition Adapter (`LEGACY_API_KEY_MIGRATION=true`)**:
   - Existing installations deploying Stage 3 auth keep legacy scripts operational by explicitly binding `CHRONOGRAPH_API_KEY` ONLY to `default-org` / `default-workspace` (`principal_id="legacy-api-key"`, `principal_type="api_key"`, configurable scoped permissions, emitting deprecation warning header `Deprecation: true` and audit log tag).
   - **Never** grants legacy `CHRONOGRAPH_API_KEY` access to newly provisioned multi-tenant organizations or workspaces!
3. **Production Sunset**: Setting `REQUIRE_OIDC_IN_PRODUCTION=true` (and disabling `LEGACY_API_KEY_MIGRATION`) causes startup `validate_runtime_security()` to reject legacy static API key fallback when `APP_ENV=production`.
4. **Local Development Bypass Preservation**: `AUTH_MODE=dev_bypass` (valid only when `APP_ENV != "production"`) injects `TenantContext(org_id="default-org", workspace_id="default-workspace", principal_type="dev_bypass", org_role="Organization Owner", ws_role="Workspace Administrator")` cleanly.

---

## 8. Security Test Cases (Mandatory Verification Suite Blueprint)

| Test ID | Scenario | Expected Verification Outcome |
| --- | --- | --- |
| `AUTH-01` | Valid RS256 OIDC JWT with matching `iss`, `aud`, valid `nbf`/`exp` | Authenticated; Postgres membership resolved; `TenantContext` constructed |
| `AUTH-02` | Forged `alg="none"` or `HS256` JWT signed with public PEM | Rejected with `HTTP 401` (`invalid_alg`) |
| `AUTH-03` | Valid JWT from untrusted issuer OR valid Entra token for different `tid` | Rejected with `HTTP 401` (untrusted issuer/tenant) |
| `AUTH-04` | Expired token (`exp`), future token (`nbf > now + 30s`), or wrong `aud` | Rejected with `HTTP 401` |
| `AUTH-05` | IdP JWKS rotates to new `kid`; valid token uses new `kid`; flood of 100 random unknown `kid` requests arrives | Valid rotated `kid` refreshes JWKS once & succeeds (`200`); unknown `kid` flood throttled by cooldown cleanly without upstream HTTP storm |
| `AUTH-06` | Browser PKCE callback tampered `state` or replayed rotated refresh token | State mismatch rejected (`400`); refresh reuse revokes entire session family |
| `AUTH-07` | User logged out or removed from Org -> immediate replay of still-unexpired access token | Rejected `HTTP 401` via `jti` denylist / `tokens_valid_after` check |
| `RBAC-01` | `Viewer` calls `POST /ingest/records`, `PATCH /connectors`, or `POST /api-keys` | Rejected `HTTP 403` + `audit_logs` denial recorded |
| `RBAC-02` | `Analyst` reads workspace graph/timeline/sources/shared investigations; attempts reading another analyst's `private` conversation | Workspace reads return `200`; private conversation returns `404` |
| `RBAC-03` | `Organization Administrator` (not added to confidential Workspace B) queries `/workspaces/{wsB}/sources` | Rejected `HTTP 403`/`404`; Org Admin controls lifecycle/audit only, not workspace data plane |
| `RBAC-04` | `Workspace Administrator` attempts assigning `Organization Owner` or minting Service Key with `org:delete` scope | Rejected `HTTP 403` (anti-elevation invariant) |
| `RBAC-05` | Archived Workspace receives `POST /query` vs `POST /ingest/records` vs `POST /connectors/slack/sync` | `POST /query` returns `200` (read-only); ingestion & connector sync return `409 Conflict` |
| `KEY-01` | Scoped Service API key minted for Workspace A called against Workspace B or using legacy `CHRONOGRAPH_API_KEY` against Org B | Rejected `HTTP 401`/`403`/`404`; legacy transition key scoped strictly to `default-workspace` |
