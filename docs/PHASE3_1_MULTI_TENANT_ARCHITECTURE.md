# ChronoGraph Phase 3.1 — Enterprise Identity, RBAC & Multi-Tenant Architecture Specification

**Status**: Design Specification Only *(No code, dependencies, or runtime schemas modified in Phase 3.1)*  
**Baseline Commit**: `cf195d152b01de5d579e351033d7ec705c8449f6` (`main`, synchronized with `origin/main`)  
**Prerequisite Baseline**: Phase 2 & Phase 2.1A–2.1F completed ([Audit Report](PHASE2_1_INDEPENDENT_ENTERPRISE_AUDIT.md), [Phase 2.1F Connector Remediation](PHASE2_1F_CONNECTOR_REMEDIATION.md), [Enterprise Target Architecture](ENTERPRISE_TARGET_ARCHITECTURE.md))  

---

## 1. Executive Summary & Design Boundaries

ChronoGraph (`cf195d1`) operates today as a single-tenant forensic GraphRAG system protected by a single static `CHRONOGRAPH_API_KEY` (`backend/app/security.py`), storing shared temporal graphs in Neo4j 5 (or demo `LocalGraphStore`), chat transcripts in `conversations.json` (`ConversationStore`), connector watermarks in `connector_state.json` (`ConnectorStateStore`), and runtime configuration in an in-memory `Settings` instance.

Phase 3.1 defines the enterprise architecture required to evolve ChronoGraph into a multi-organization, multi-workspace SaaS/enterprise platform while **preserving every existing evidence provenance, temporal accuracy, and fail-closed security guarantee**:

1. **Strict Scope Discipline**: Zero modifications to runtime code, dependencies, Dockerfiles, or Neo4j/Postgres schemas during this design phase.
2. **Evidence & Forensic Integrity Invariants**: Every `:Source`, extracted `:Entity`, temporal edge, `:Investigation`, and AI response remains anchored to verifiable primary records, UTC bounds, and fail-closed grounding gates within its owning tenant boundary.
3. **Unambiguous Tenancy & Ownership**: Organizations are security, billing, and IdP boundaries; Workspaces are operational forensic isolation boundaries inside an Organization.
4. **Standards-Based Identity & Fail-Closed AuthZ**: Delegate user identity to external OIDC/OAuth 2.0 providers (no custom password/IdP implementation), separate role assignment from fine-grained permissions, and verify tenant membership server-side on every request and async job.
5. **Dual-Layer Data Isolation**: Combine logical `(org_id, workspace_id)` partitioning inside shared Neo4j 5 and PostgreSQL 15+ stores as the universal baseline, with a topology routing abstraction for optional dedicated-database Enterprise isolation.

### Verified Current-State Persistence Inventory (`cf195d1`)

| Current Component / File | Mechanism & Scope Today | Phase 3+ Multi-Tenant Target |
| --- | --- | --- |
| Auth (`backend/app/security.py`) | Global static `CHRONOGRAPH_API_KEY` via `hmac.compare_digest`; blank allowed in dev | Provider-neutral OIDC/JWT + hashed scoped Service API Keys + dev compatibility mode |
| Frontend Auth (`frontend/lib/api.ts`) | Raw key in browser `window.sessionStorage` (`chronograph_api_key`), sent as `X-API-Key` | Next.js BFF OIDC session (`HttpOnly; Secure; SameSite=Lax` cookie), zero JWT/secret in browser storage |
| Graph DB (`backend/app/graph/schema.py`, `neo4j_store.py`) | Global `:Source`, `:Entity`, `:Timestamp`, `:IngestionState`, `:IngestionRun`, `:Investigation` | Composite tenant-scoped keys + mandatory `org_id` & `workspace_id` predicates on all Cypher reads/writes |
| Demo Fallback (`backend/app/graph/memory_store.py`) | Single `graph_state.json` under `CHRONOGRAPH_STORAGE_DIR` | Dev/test-only namespaced state `{storage_dir}/demo/{org_id}/{workspace_id}/graph_state.json`; disabled in prod |
| Conversations (`backend/app/conversations/store.py`) | Monolithic `conversations.json` keyed solely by `session_id` | PostgreSQL `conversations` & `conversation_messages` keyed by `(org_id, workspace_id, session_id)` |
| Connector Cursors & Config (`connectors/base.py`, `config.py`) | Global `.env` tokens + shared `connector_state.json` keyed by provider | PostgreSQL `connectors` (encrypted vault/KMS secret refs) + `connector_watermarks` per `(org_id, workspace_id, connector_id, target_key)` |
| Rate Limit & Metrics (`security.py`, `observability.py`) | In-process IP-keyed `SlidingWindowRateLimiter`; process-local `MetricsRegistry` & `BackgroundTaskManager` | In-process single-worker / Redis multi-worker sliding window per `(org_id, workspace_id, principal_id, tier)`; low-cardinality Prometheus + Postgres usage metering |
| Retrieval Caching (`temporal.py`, `investigation_service.py`) | No cross-request retrieval result cache exists today (`OllamaClientManager` caches `/api/tags` probe; Slack caches per-sync users) | When caching is added in Phase 3/4, mandatory key prefix `cg:v1:{org_id}:{workspace_id}:{acl_hash}:{query_hash}` |

---

## 2. Organization & Workspace Model

### 2.1 Logical Resource Hierarchy

```mermaid
flowchart TB
    Platform["Platform Control Plane (ChronoGraph Deployment)"]
    Platform -->|"1..N"| OrgA["Organization A (org_id, IdP Policy, Billing, Audit Log)"]
    Platform -->|"1..N"| OrgB["Organization B (Strictly Isolated Tenant)"]
    Platform -->|"Global Identities"| Users["Users (oidc_issuer + sub)"]
    Platform -->|"Global Roles"| PlatRoles["Platform Roles (Platform Admin / Support)"]

    OrgA -->|"N..M"| OrgMem["OrganizationMembership (org_role, status)"]
    Users --- OrgMem

    OrgA -->|"1..N"| WSA["Workspace A (Investigation Sandbox / Business Unit)"]
    OrgA -->|"1..N"| WSB["Workspace B (Confidential Incident Response)"]

    WSA --> WSMem["WorkspaceMembership (ws_role)"]
    OrgMem -.->|"Requires active Org membership"| WSMem

    WSA --> ConnA["Connectors (Slack/GitHub/Jira Config + Cursors)"]
    WSA --> SrcA["Sources + IngestionState + IngestionRuns"]
    WSA --> GraphA["Entities + Temporal Edges + Timestamps"]
    WSA --> InvA["Investigations + Conversations"]
```

### 2.2 Core Entity Definitions & Identifiers

1. **Platform**: The root administrative plane of a ChronoGraph installation (managing IdP trusts, tier entitlements, infrastructure health, maintenance windows, and organization provisioning). It owns **no forensic workspace data**.
2. **Organization (`org_id`)**:
   - **Identity**: Immutable UUIDv7 (`org_...`) primary key generated at creation + mutable URL-safe `slug` (`^[a-z0-9-]{3,48}$`, unique platform-wide) + display name + optional verified email domains and OIDC IdP group/connection bindings.
   - **Boundary Role**: Primary security, legal/compliance, OIDC SSO configuration, audit retention, quota/billing, and user-directory boundary.
3. **Workspace (`workspace_id`)**:
   - **Identity**: Immutable UUIDv7 (`ws_...`) primary key + `(org_id, slug)` uniqueness constraint + human-readable name and optional data classification label (`standard`, `restricted`, `incident`).
   - **Boundary Role**: Primary **data-plane isolation boundary** for connectors, ingestion pipelines, temporal graph entities/relationships, `:Source` documents, `:Timestamp` buckets, `:Investigation` history, `Conversation` sessions, and workspace API keys.
4. **Multi-Organization & Multi-Workspace Membership**:
   - **Yes — a single human `User` CAN belong to multiple Organizations and multiple Workspaces** (for example, external forensic consultants, holding-company security teams, or engineers working across business units).
   - Authentication establishes *who the user is* globally via immutable `(oidc_issuer, sub)` (linked to `users.user_id`), **not** a single fixed tenant.
   - Every UI session or API call explicitly selects an active workspace context (`ws_id`, resolving its unique parent `org_id`) rather than blending data across organizations or workspaces in a single query.
   - **Strict Membership Invariant**: A `WorkspaceMembership` (`(user_id, workspace_id, workspace_role)`) can exist and remain usable **only** while the user holds an `active` `OrganizationMembership` in the parent `org_id`. Suspending or removing a user at the Organization level immediately invalidates access across every Workspace inside that Organization without altering their memberships in unrelated Organizations.

### 2.3 Ownership & Cross-Workspace Sharing Rules

| Aspect | Formal Rule |
| --- | --- |
| **Organization Ownership** | Every Organization MUST have at least one active `Organization Owner`. Demoting or removing the last active `Organization Owner` is blocked (`HTTP 409`). |
| **Resource Ownership** | All connectors, ingested `:Source` records, extracted entities/edges, ingestion runs, service API keys, and audit logs are owned by the **Workspace / Organization** — **never** by the uploading or syncing individual user. Offboarding a user MUST NOT delete or break historical forensic evidence or connector watermarks. |
| **Conversation & Investigation Ownership** | Each `Conversation` carries `(org_id, workspace_id, created_by_user_id, visibility)`. Default visibility is `private` (creator + explicit escalation rules/none without audit) or `workspace` (shared with workspace Analysts/Admins). When a user is removed from a Workspace, their `workspace`-shared investigations remain accessible to the Workspace; `private` sessions stay archived under Organization retention policy without leaking outside the Workspace. |
| **Cross-Organization Access** | **Unconditionally Denied.** Zero queries, graph edges, entity canonical keys, shared `:Timestamp` nodes, connector secrets, or invitations may span two `org_id` values. |
| **Cross-Workspace Sharing** | **Default Deny** within an Organization (for example, M&A or Incident Workspaces remain invisible to General Engineering Workspaces). Future cross-workspace collaboration MUST use an explicit, time-bounded, read-only `WorkspaceShareGrant` (`source_workspace_id -> target_workspace_id`, approved by both a Workspace Admin of source and an Organization Admin, excluding raw SaaS credentials and respecting classification policies). Even with a grant, Neo4j edges and `:Entity` nodes remain strictly partitioned per `(org_id, workspace_id)`; federated queries execute scoped sub-queries and merge sanitized read DTOs at the service layer. |

### 2.4 Lifecycles

1. **Organization Lifecycle**:
   - `provisioning` (PostgreSQL org row + default workspace/indexes initializing) -> `active` (normal operation) -> `suspended` (API & ingestion halted fail-closed, scheduled Airflow/sync tasks paused, audit/export read by Platform Support only under explicit ticketed policy or Org Owner recovery) -> `pending_deletion` (irreversible grace period e.g. 30 days, reversible only by Platform Admin with Owner verification) -> `deleted` (hard purge of Neo4j `(n {org_id})`, Postgres cascades, Redis keys, object/volume backups aged out per SLA; immutable billing/platform tombstones retained without PII).
2. **Workspace Lifecycle**:
   - `active` -> `archived` (read-only forensic mode: queries/timeline/graph allowed for authorized members; ingestion/connectors/mutations disabled; Airflow triggers skipped) -> `pending_deletion` (inaccessible to workspace roles, scheduled async Neo4j & Postgres purge) -> `deleted`. Organizations maintain a minimum invariant or gracefully permit 0 active workspaces when archiving, though newly created Orgs start with one default `active` workspace.
3. **Invitation & Membership Lifecycle**:
   - Invitation created with `(org_id, optional workspace_id, target_email, intended_roles, invited_by_user_id, expires_at, token_hash)` in `pending` state.
   - Single-use high-entropy token delivered out-of-band; acceptance checks verified OIDC email match (or explicit email-change confirmation flow) -> transitions `pending -> accepted`, creating `OrganizationMembership` (and `WorkspaceMembership` if scoped) in a single DB transaction.
   - Revoked (`revoked`) or expired (`expired`) invitations cannot be redeemed; existing users invited to a second Organization accept using their existing global identity without creating duplicate user accounts.

---

## 3. Identity & Authentication Architecture

ChronoGraph **must not implement a custom username/password identity provider** (no password storage, password resets, or MFA enrollment engines). Authentication delegates cleanly to standards-compliant **OIDC / OAuth 2.0** providers behind a provider-neutral interface.

### 3.1 OIDC Provider Evaluation

| Provider Option | Deployment Fit | Strengths | Considerations | Verdict |
| --- | --- | --- | --- | --- |
| **Keycloak** | Docker Compose / K8s / Air-gapped on-prem | 100% open-source, self-hostable alongside ChronoGraph, full OIDC + SAML brokering, custom claims/groups | Requires operational DB & HA upkeep in prod | **Recommended Default for OSS / Docker / On-Prem** |
| **Microsoft Entra ID** | Enterprise Azure / M365 customers | Native corporate SSO, Conditional Access, SCIM/group claims | App-specific `groups` claim overage (Microsoft Graph fallback when >200 groups) | **First-Class Supported External IdP** |
| **Auth0 / Okta** | Cloud SaaS enterprises | Turnkey Enterprise SAML/OIDC federation, polished MFA & org switcher UI | SaaS dependency, licensing cost per MAU | **First-Class Supported External IdP** |
| **Generic OIDC Provider** | Google Workspace, Dex, PingFederate, Cognito | Zero vendor lock-in via `.well-known/openid-configuration` & standard JWTs | Group/tenant claim mapping varies (`groups`, `roles`, custom namespace) | **Enforced Common Interface** |

### 3.2 Provider-Neutral Authentication Interface

Define two clean ports in the future auth layer (implementation deferred to Phase 3.2+):
- `OIDCIdentityVerifier`: Configured from OIDC Discovery metadata (`issuer`, `authorization_endpoint`, `token_endpoint`, `jwks_uri`, `end_session_endpoint`) plus claim-mapping adapters (`subject_claim="sub"`, `email_claim="email"`, `name_claim="name"`, `groups_claim`). Supports configuring **multiple trusted IdP connections** (one global platform IdP plus per-Organization Enterprise SSO connections enforced by domain verification).
- `ServiceCredentialVerifier`: Verifies hashed scoped automation API keys (`X-API-Key` or `Authorization: Bearer cg_key_...`) or OAuth 2.0 Client Credentials tokens for headless Airflow DAGs and CI scripts.

### 3.3 Authentication & Token Lifecycle Flows

```mermaid
sequenceDiagram
    autonumber
    participant Browser as Browser UI (Next.js App)
    participant BFF as Next.js BFF (Auth Session Proxy)
    participant IdP as OIDC IdP (Keycloak / Entra / Auth0)
    participant API as FastAPI Backend
    participant Store as Session Store (In-Memory Single-Node / Redis Multi-Worker)
    participant PG as PostgreSQL (Users & Memberships)

    Browser->>BFF: GET /auth/login
    BFF->>Browser: 302 IdP /authorize (state, nonce, code_challenge S256)
    Browser->>IdP: Authenticate (SSO + MFA)
    IdP-->>Browser: 302 /auth/callback?code=...&state=...
    Browser->>BFF: Forward authorization code + state
    BFF->>IdP: POST /token (code + code_verifier + client_secret)
    IdP-->>BFF: id_token + short-lived access_token + refresh_token
    BFF->>Store: Store encrypted tokens under opaque session_id
    BFF-->>Browser: Set Cookie: cg_sid (HttpOnly, Secure, SameSite=Lax)

    Browser->>BFF: GET /api/v1/workspaces/{ws_id}/graph (Cookie: cg_sid)
    BFF->>Store: Lookup session (refresh server-side if expiring)
    BFF->>API: Forward request + Authorization: Bearer <access_token> + X-Correlation-ID
    API->>API: Validate JWT (JWKS sig, iss, aud, exp, nbf) & jti denylist
    API->>PG: Resolve User + Active OrganizationMembership + WorkspaceMembership
    API-->>BFF: 200 Graph DTO (Strictly scoped to org_id + workspace_id)
    BFF-->>Browser: JSON Response (Zero tokens exposed to client JS)
```

### 3.4 Token Validation, Key Rotation, Refresh & Revocation Standards

1. **Authorization Code Flow + PKCE (`S256`) via Next.js BFF**:
   - Browser JavaScript **never** handles raw access tokens, refresh tokens, or API keys in `localStorage`/`sessionStorage` (superseding the temporary Phase 2 `chronograph_api_key` pattern in `frontend/lib/api.ts`).
   - Browser authenticates through Next.js BFF routes receiving an `HttpOnly; Secure; SameSite=Lax` encrypted session cookie (`__Host-cg_sid` in production TLS).
2. **Strict Fail-Closed JWT Access Token Verification (FastAPI)**:
   - **Signature**: Asymmetric `RS256`, `ES256`, or `EdDSA` verified against IdP JWKS (`PyJWT` / `authlib`). Symmetric `HS256` and `alg="none"` are **rejected unconditionally**.
   - **Issuer (`iss`)**: Exact case-sensitive match against registered `oidc_connections` (`https://...`). Multi-tenant Entra tokens require validating the tenant-specific `tid` claim against the Organization's configured Entra tenant allowlist.
   - **Audience (`aud`)**: Must contain ChronoGraph's expected API audience (`chronograph-api`); rejects tokens issued for unrelated downstream APIs.
   - **Temporal Bounds (`exp` & `nbf` & `iat`)**: Both `exp` and `nbf` are required (`leeway <= 30s`); maximum recommended access token lifetime is `5–15 minutes`.
3. **Key Rotation & JWKS Caching**:
   - FastAPI caches JWKS keyed by `(issuer, kid)` in memory + Redis for `<= 1 hour`.
   - When an incoming JWT presents an unknown `kid`, trigger a single-flight, rate-limited background/coordinating JWKS refresh (`cooldown >= 30s` to prevent JWKS-flood DoS attacks using forged `kid` headers). Failed verification logs sanitized metrics and rejects HTTP `401`.
4. **Refresh Token Strategy**:
   - Refresh tokens live **only** inside the Next.js BFF encrypted Redis session store (rotated on every use).
   - Enable **Refresh Token Rotation + Reuse Detection**: if a previously rotated refresh token is presented twice, the BFF immediately invalidates the entire session family and clears the cookie.
5. **Logout & Session Revocation**:
   - `POST /auth/logout` deletes the BFF Redis session, adds active access-token `jti` (plus user-level `tokens_valid_after` timestamp stored in Postgres/cached in Redis) for immediate revocation before `exp`, clears cookies, and redirects to IdP `end_session_endpoint` when configured.
   - Password changes, membership removal, or org suspension update `users.revoked_before` / `membership.revoked_at` in PostgreSQL and publish invalidation to Redis so active access tokens become unusable immediately on next check.
6. **Service-to-Service Authentication & API Key Migration**:
   - External automation (Airflow DAGs, CI scripts) uses either **OAuth 2.0 Client Credentials** (`grant_type=client_credentials` tied to a Postgres `service_accounts` identity with explicit workspace roles) OR **Scoped ChronoGraph API Keys** (`cg_live_<key_id>_<secret>`).
   - Keys are stored as `SHA-256` / HMAC digests in PostgreSQL (`api_keys` table) with explicit `org_id`, `workspace_id`, `scopes`, `expires_at`, `created_by`, and `last_used_at` — **never** returned in plaintext after creation and **never** global across workspaces.
   - During migration from `CHRONOGRAPH_API_KEY`: support an explicit transitional adapter (`LEGACY_API_KEY_MIGRATION=true`) mapping the legacy shared secret only onto the single designated `default-workspace` (never onto multi-tenant workspaces) and refuse startup with `APP_ENV=production` once migration cutoff (`REQUIRE_OIDC_IN_PRODUCTION=true`) is enabled.
7. **Local Development Compatibility**:
   - Local single-developer workflows (`docker compose up` without enterprise SSO) remain frictionless via `AUTH_MODE=dev_bypass` (strictly blocked at startup whenever `APP_ENV=production`, preserving `validate_runtime_security()` invariants in `backend/app/services/container.py`).
   - `dev_bypass` injects a synthetic `Principal` bound to `default-org` / `default-workspace` with `Organization Owner` + `Workspace Administrator` roles, while an optional `with-keycloak` dev Compose profile allows testing genuine OIDC + PKCE locally.

---

## 4. Role-Based Access Control (RBAC) & Authorization Model

### 4.1 Core Principles: Roles vs. Permissions & Scope Separation

- **Permissions are granular capability strings** (`<scope>:<resource>:<action>`, e.g., `ws:graph:read`, `ws:ingestion:run`, `org:audit:read`). Code routes ALWAYS check **permissions** (`Depends(require_permission("ws:query:execute"))`), **never** hardcoded role names.
- **Roles are named bundles of permissions** assigned inside a concrete `Membership` at one explicit scope (`Platform`, `Organization`, or `Workspace`).
- **Control Plane vs. Data Plane Separation**:
  - **Platform roles** govern infrastructure health, tenant lifecycle provisioning, and billing — **not** tenant forensic evidence. `Platform Support` cannot browse an Organization's `:Source` records or chat history without a future explicit, time-limited, Organization-Owner-approved support grant logged to the Organization's audit log.
  - **Organization Administrators** manage organization settings, SSO/IdP connections, invitations, org-wide audit logs, and Workspace creation/deletion — they **do not** automatically hold read/write access inside a Workspace unless they also hold an explicit `WorkspaceMembership` on that Workspace (or invoke a policy-controlled, owner-approved break-glass action). **Organization Owners** additionally hold billing/ownership transfer and IdP root control.
  - **Workspace Administrators** control configuration, members, connectors, ingestion, source retention, and forensic operations strictly inside their assigned Workspace, with zero authority across sibling Workspaces or Org-wide SSO/audit policies.

### 4.2 Role Catalog & Scope Matrix

| Scope | Role Name | Intent & Trust Boundary |
| --- | --- | --- |
| **Platform** | `Platform Administrator` | Provisions/suspends Organizations, sets platform quotas, manages platform IdP configuration, views platform-wide low-cardinality operational metrics. Cannot run queries inside tenant Workspaces. |
| **Platform** | `Platform Support` | Views sanitized health/readiness, sanitized job statuses, and ticketed org metadata for troubleshooting. Strictly zero read access to `:Source` text, entities, conversations, or SaaS secrets. |
| **Organization** | `Organization Owner` | Ultimate tenant authority: transfers org ownership, manages billing/plan (future), configures OIDC/SAML SSO, deletes org, manages all org roles including `Organization Administrator` and `Security Auditor`. |
| **Organization** | `Organization Administrator` | Manages Workspace creation/archival, org member invitations/deprovisioning, org-level service key policies, and org audit monitoring. No implicit workspace data access unless explicitly added as a Workspace member. |
| **Organization** | `Security Auditor` | Read-only governance role: views org audit logs, workspace/member lists, connector configuration metadata (no tokens), and compliance reports across the Org. Cannot modify data, run ingestion, or read private user conversations. |
| **Organization** | `Member` | Base baseline org membership enabling the user to be added to specific Workspaces (`WorkspaceMembership`). Holds zero default access to any Workspace until explicitly assigned. |
| **Workspace** | `Workspace Administrator` | Full control inside one Workspace: assigns Workspace roles (`Analyst`, `Viewer`, `Workspace Admin`), manages workspace connectors & credentials, triggers/cancels ingestion, manages workspace API keys, reads/writes all GraphRAG features. |
| **Workspace** | `Analyst` | Primary forensic investigator inside one Workspace: runs `/query`, `/query/stream`, `/summarize`, explores graph/timeline/sources/analytics, creates/manages own conversations and shared investigations. Cannot alter connectors, upload raw corpus, or invite users. *(Note: optionally split/augment with a future `Ingestor` role or `ws:ingestion:run` permission if ingestion duties are separated from analysts.)* |
| **Workspace** | `Viewer` | Least-privilege read-only consumer inside one Workspace: executes read-only graph/timeline/source exploration, views workspace analytics and non-private shared investigations; optionally executes read-only Q&A if permitted by org policy without persistent mutation rights, OR strictly views published summaries/graphs without ingestion/mutations. |

### 4.3 Enterprise Permission Matrix

Legend: `✓` Permitted | `S` Scoped *(Self / Workspace-visibility / Read-only)* | `—` Denied (HTTP `403`)

| Capability Domain | Platform Administrator | Platform Support | Organization Owner | Organization Administrator | Security Auditor | Member | Workspace Administrator | Analyst | Viewer |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Organization Management** *(create/suspend/SSO/delete)* | ✓ *(prov/susp)* | S *(read meta)* | ✓ | S *(settings/no delete)* | S *(read)* | — | — | — | — |
| **Workspace Management** *(create/archive/delete WS)* | — | — | ✓ *(all org WS)* | ✓ *(all org WS)* | S *(list meta)* | — | S *(edit assigned WS meta)* | — | — |
| **Member Invitations & Role Assignment** | S *(platform/owner)* | — | ✓ *(org roles)* | ✓ *(non-owner org)* | — | — | ✓ *(org members into assigned WS)* | — | — |
| **Connector Configuration** *(add/edit/test creds)* | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | S *(masked status)* | — | ✓ *(assigned WS)* | — | — |
| **Ingestion Execution & Upload** *(/ingest/\*, /sync)* | — | — | — *(unless Workspace Administrator)* | — *(unless Workspace Administrator)* | — | — | ✓ *(assigned WS)* | — *(or explicit `Ingestor` grant)* | — |
| **Query & Summarize** *(/query, /query/stream, /summarize)* | — | — | — *(unless assigned Workspace membership)* | — *(unless assigned Workspace membership)* | — | — | ✓ | ✓ | S *(read-only WS Q&A; no saved write if strict)* |
| **Investigation & Conversation Management** | — | — | — | — | — | — | ✓ *(WS sessions + own)* | ✓ *(own + shared WS)* | S *(read shared WS only)* |
| **Graph & Neighborhood Access** *(/graph, /graph/node)* | — | — | — | — | S *(opt metadata)* | — | ✓ | ✓ | ✓ |
| **Timeline Access** *(/timeline)* | — | — | — | — | — | — | ✓ | ✓ | ✓ |
| **Source Evidence Inspection** *(/sources, /sources/{id})* | — | — | — | — | — | — | ✓ | ✓ | ✓ *(read-only)* |
| **Analytics** *(/analytics)* | — | — | — | — | S *(org summary)* | — | ✓ | ✓ | ✓ |
| **Audit Log Access** *(immutable org/WS audit events)* | S *(platform events)* | S *(ticketed meta)* | ✓ *(full org)* | ✓ *(full org)* | ✓ *(full org)* | — | S *(assigned WS audit only)* | — | — |
| **API Key Management** *(service credentials)* | ✓ *(platform bootstrap)* | — | ✓ *(org keys)* | ✓ *(non-owner org keys)* | S *(read meta)* | — | ✓ *(assigned WS keys)* | S *(optional own user token if enabled)* | — |
| **Billing Administration (Future)** | S *(tier limits)* | — | ✓ | S *(read invoices)* | — | — | — | — | — |

### 4.4 Anti-Escalation & Enforcement Rules

1. **Non-Self-Elevation Invariant**: A principal can only assign roles whose permission set is a strict subset of the caller's own verified permissions in that exact scope. `Workspace Administrator` **cannot** promote a user to `Organization Administrator` or invite arbitrary external domains bypassing Organization IdP allowlists (they can assign existing Organization Members into their Workspace or trigger an Org-Admin-approved invite workflow).
2. **Service Key Ceiling**: Service API keys can never be minted with permissions exceeding their creator at mint time, and if the creator is suspended or demoted, org-policy governs auto-suspension or immediate owner review of dependent automation keys.
3. **Server-Side Route Resolution**: Workspace-scoped endpoints (`/api/v1/workspaces/{workspace_id}/...`) resolve `workspace_id -> org_id` from PostgreSQL first, reject deleted/suspended orgs/workspaces with HTTP `403`/`404` (preferring `404` for non-members to prevent tenant/workspace ID enumeration), verify active `OrganizationMembership` + `WorkspaceMembership` + permission set, and **never** trust client-supplied `X-Tenant-ID`, `org_id`, or `tenant_id` headers without membership validation!

---

## 5. Tenant Isolation Architecture

### 5.1 Neo4j & Storage Strategy Comparison

| Strategy | Architecture | Pros | Cons | Compatibility with ChronoGraph |
| --- | --- | --- | --- | --- |
| **1. Shared Neo4j DB + Mandatory `org_id` & `workspace_id`** | Single Neo4j DB; all nodes/edges store `(org_id, workspace_id)` + deterministic scoped unique keys | Works identically on **Neo4j Community Edition** & Enterprise; zero provisioning overhead per new workspace; O(1) connection pooling; seamless Docker dev parity | Requires strict automated test gates ensuring zero un-scoped Cypher queries; noisy-neighbor resource limits handled via app quotas/rate limits | **Best Universal Baseline** |
| **2. Separate Neo4j DB per Organization** | Dynamic Neo4j database (`CREATE DATABASE org_xyz`) per Organization | Physical storage & index separation per Org; fast database drop/backup per Org | **Requires Neo4j Enterprise Edition** (Community allows only 1 user DB); connection & memory overhead breaks small multi-tenant SaaS density | **Incompatible with OSS Docker Dev Default** |
| **3. Hybrid Isolation (Logical Partitioning Default + Pluggable Dedicated DB/Instance Routing)** | Same `(org_id, workspace_id)` application query contract everywhere; `GraphTopologyResolver` maps standard Orgs -> shared DB and Enterprise Dedicated Orgs -> separate DB/cluster URI | Works identically across Neo4j Community (local/OSS) and Enterprise (dedicated DB tier); single query codebase; physical isolation upgrade path without rewriting Cypher/services | Requires small routing registry in PostgreSQL & isolated driver pool cache | **Recommended Enterprise Target** |

### 5.2 Concrete Recommendation for ChronoGraph

**Adopt Hybrid-Ready Logical Partitioning as the Phase 3 baseline**:
1. **Every Cypher statement and repository method MUST enforce mandatory `(org_id, workspace_id)` predicates and write scoped composite keys** (`Strategy 1` safety invariants at the data layer).
2. **Route Neo4j sessions through a `TenantGraphResolver`** backed by `organizations.graph_routing_profile` (`shared_default` pointing to `NEO4J_URI`/`NEO4J_DATABASE`, or `dedicated_db` / `dedicated_cluster` pointing to a named Enterprise database or encrypted cluster secret).
3. This gives single-instance Docker Compose, OSS deployments, and SaaS multi-tenant tiers full Community Edition compatibility immediately while offering physical isolation to regulated enterprise accounts as a pure operational configuration change.

### 5.3 Neo4j Constraint & Community-Edition Compatibility Architecture

A critical constraint observed in [backend/app/graph/schema.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/graph/schema.py#L41-L51): currently `s.id`, `st.source_id`, `e.canonical_key`, and `t.iso_date` have **single-property global `IS UNIQUE` constraints**. In Neo4j Community Edition 5, multi-property composite `IS NODE KEY` / multi-property uniqueness constraints are Enterprise-only features.

To guarantee cross-tenant uniqueness without cross-tenant key collisions on **both** Neo4j Community and Neo4j Enterprise:

| Node Label | Raw Domain Identifier (Preserved Property) | Scoped Unique Constraint Key (`IS UNIQUE`) | Partition Properties & Indexes |
| --- | --- | --- | --- |
| `:Source` | `s.id` *(original Slack/GitHub/Jira ID)* | `s.scoped_id = "{org_id}::{workspace_id}::{id}"` | `org_id`, `workspace_id` + `(org_id, workspace_id, timestamp)` index |
| `:Entity` | `e.name`, `e.entity_type` | `e.scoped_canonical_key = "{org_id}::{workspace_id}::{entity_type}:{name_lower}"` | `org_id`, `workspace_id`, `canonical_key` + `(org_id, workspace_id, name)` index |
| `:Timestamp` | `t.iso_date` | `t.scoped_iso_date = "{org_id}::{workspace_id}::{iso_date}"` | `org_id`, `workspace_id`, `iso_date` *(MUST NOT share `:Timestamp` across tenants!)* |
| `:IngestionState` | `st.source_id` | `st.scoped_id = "{org_id}::{workspace_id}::{source_id}"` | `org_id`, `workspace_id`, `status` + `(org_id, workspace_id, status)` index |
| `:IngestionRun` | `r.run_id` | `r.scoped_run_id = "{org_id}::{workspace_id}::{run_id}"` | `org_id`, `workspace_id`, `completed_at` |
| `:Investigation` | `i.session_id` | `i.scoped_turn_id` *(optional unique turn key)* | `org_id`, `workspace_id`, `session_id`, `created_by_user_id` |
| **All Relationships** | `r.source_id`, `r.valid_from`, `r.timestamp` | Edges link nodes only inside same `(org_id, workspace_id)` | Every edge stores `org_id`, `workspace_id`; Cypher asserts `r.org_id = $org_id AND r.workspace_id = $workspace_id` |

> **Why `:Timestamp` MUST Be Partitioned**: If Tenant A and Tenant B shared a global `(:Timestamp {iso_date: "2024-05-01"})` supernode, variable-length path traversals or missing edge filters could fan out across tenants and leak metadata via graph degree statistics. Keying `:Timestamp` per `(org_id, workspace_id, iso_date)` makes every Workspace's subgraph a strictly disconnected connected-component set!

```mermaid
erDiagram
    ORGANIZATION ||--o{ WORKSPACE : owns
    ORGANIZATION ||--o{ ORG_MEMBERSHIP : has
    USER ||--o{ ORG_MEMBERSHIP : holds
    WORKSPACE ||--o{ WS_MEMBERSHIP : grants
    USER ||--o{ WS_MEMBERSHIP : holds
    WORKSPACE ||--o{ CONNECTOR : configures
    CONNECTOR ||--o{ CONNECTOR_WATERMARK : checkpoints
    WORKSPACE ||--o{ CONVERSATION : scopes
    CONVERSATION ||--o{ CONVERSATION_MESSAGE : contains
    WORKSPACE ||--o{ INGESTION_JOB : executes
    WORKSPACE ||--o{ SERVICE_API_KEY : authenticates
    ORGANIZATION ||--o{ AUDIT_LOG : records

    ORGANIZATION {
        uuid org_id PK
        string slug UK
        string status
        string oidc_connection_id
        string graph_routing_profile
    }
    WORKSPACE {
        uuid workspace_id PK
        uuid org_id FK
        string slug
        string classification
        string status
    }
    USER {
        uuid user_id PK
        string oidc_issuer
        string oidc_sub
        string email
        timestamp revoked_before
    }
    ORG_MEMBERSHIP {
        uuid org_id FK
        uuid user_id FK
        string org_role
        string status
    }
    WS_MEMBERSHIP {
        uuid workspace_id FK
        uuid org_id FK
        uuid user_id FK
        string ws_role
    }
    CONNECTOR {
        uuid connector_id PK
        uuid org_id FK
        uuid workspace_id FK
        string provider
        string secret_ref
        jsonb config_targets
    }
    CONNECTOR_WATERMARK {
        uuid connector_id FK
        uuid org_id FK
        uuid workspace_id FK
        string target_key
        string cursor_value
        string last_error
    }
    CONVERSATION {
        uuid session_id PK
        uuid org_id FK
        uuid workspace_id FK
        uuid created_by_user_id FK
        string visibility
        string title
    }
    CONVERSATION_MESSAGE {
        uuid message_id PK
        uuid session_id FK
        string role
        text content
        jsonb metadata
    }
    INGESTION_JOB {
        uuid job_id PK
        uuid org_id FK
        uuid workspace_id FK
        uuid actor_id
        string correlation_id
        string status
    }
    SERVICE_API_KEY {
        uuid key_id PK
        uuid org_id FK
        uuid workspace_id FK
        string key_prefix
        string secret_hash
        jsonb scopes
        timestamp expires_at
    }
    AUDIT_LOG {
        uuid event_id PK
        uuid org_id FK
        uuid workspace_id
        uuid actor_id
        string action
        string decision
        string correlation_id
        timestamp created_at
    }
```

### 5.4 Component-by-Component Partitioning & Operational State Rules

| Subsystem | Mandatory Multi-Tenant Partitioning Design |
| --- | --- |
| **Connector Configurations** | Move credentials out of global `.env` ([backend/app/config.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/config.py#L72-L85)) into PostgreSQL `connectors` scoped by `(org_id, workspace_id, provider, connector_id)`. SaaS tokens (Slack/GitHub/Jira) are stored via envelope encryption (`secret_ciphertext` encrypted with KMS/envelope DEK or external secret manager reference) and **never** shared across workspaces. |
| **Connector Cursors** | Replace monolithic `connector_state.json` ([backend/app/connectors/base.py](file:///C:/Users/Asus/Downloads/ChronoGraph_Project/ChronoGraph/backend/app/connectors/base.py#L36-L85)) with PostgreSQL `connector_watermarks` keyed by `(org_id, workspace_id, connector_id, target_key)` using atomic SQL `INSERT ... ON CONFLICT DO UPDATE`, eliminating cross-container file races (`AUD-OPS-01`) and preserving Phase 2.1F target isolation. |
| **Ingestion State & Locks** | Scope Neo4j `:IngestionState` by `scoped_id` + `(org_id, workspace_id)`; replace process-local `_SOURCE_LOCKS` (`ingestion_service.py`) and `_TargetSyncCoordinator` (`manager.py`) with short-lease Redis distributed locks keyed by `lock:ingest:{org_id}:{workspace_id}:{source_id}` and `lock:sync:{org_id}:{workspace_id}:{connector_id}:{target}` for multi-worker deployments (`--workers > 1`). |
| **Conversations & Investigations** | Replace `conversations.json` (`ConversationStore`) with PostgreSQL `conversations` + `conversation_messages` keyed by `(org_id, workspace_id, session_id)` enforcing `visibility` (`private` vs `workspace`) at SQL predicate level. Scope Neo4j `:Investigation` nodes with `org_id` + `workspace_id`. |
| **Background Tasks & Airflow** | Dispatched async worker jobs and Airflow DAG triggers (`airflow/dags/chronograph_ingestion_dag.py`) carry signed/verified `(org_id, workspace_id, connector_id, triggered_by, correlation_id)`. Workers instantiate `TenantContext` strictly from PostgreSQL `ingestion_jobs` before invoking ingestion/connectors. |
| **Analytics & Rate Limiting** | `get_analytics()` passes `$org_id` and `$workspace_id` into every Neo4j aggregation query; `SlidingWindowRateLimiter` moves to Redis keyed by `(org_id, workspace_id, principal_id, route_tier)` plus trusted-proxy CIDR IP limits (`AUD-SEC-02`). |
| **Metrics (`Observability`)** | Preserve **low-cardinality Prometheus metrics** (`backend/app/observability.py`): DO NOT attach `org_id`, `workspace_id`, `user_id`, or `source_id` labels to `/api/metrics` Prometheus counters/histograms (prevents cardinality explosion). Record per-tenant consumption counters (`queries`, `records_ingested`, `llm_tokens`) in PostgreSQL metering rollups / structured JSON audit logs. |
| **Audit Records** | Append-only PostgreSQL `audit_logs` table recording `(org_id, workspace_id, actor_type, actor_id, role, action, resource_type, resource_id, decision, correlation_id, timestamp)` for logins, key minting/revocation, invitations, connector mutations, ingestion runs, forensic queries, exports, and permission denials (`403`). |
| **JSON Persistence** | Eliminate shared `graph_state.json`, `conversations.json`, and `connector_state.json` from production multi-worker deployments (`APP_ENV=production` rejects file-backed fallback startup). Keep optional file-backed dev mode strictly partitioned under `{storage_dir}/demo/{org_id}/{workspace_id}/` when `APP_ENV=development`. |
| **Cached Retrieval Results** | While ChronoGraph `cf195d1` currently executes direct queries without a retrieval result cache, any Phase 3/4 Redis cache (for RAG query results, graph summaries, analytics snapshots, or precomputed communities) **MUST** incorporate `{org_id}:{workspace_id}:{principal_acl_hash}:{query_params_hash}` and invalidate cleanly on workspace ingestion completion. |

### 5.5 Mandatory `TenantContext` Propagation & Query Guardrails

```mermaid
flowchart LR
    Req["HTTP Request / Worker Job"] --> Auth["JWT / Service Key Verifier"]
    Auth --> Policy["AuthZ Dependency: Resolve Workspace + Org + Verify Membership & Permission"]
    Policy -->|"Construct immutable"| Ctx["TenantContext(org_id, workspace_id, principal_id, principal_type, org_role, ws_role, permissions, correlation_id, acl_scope_hash)"]
    Ctx --> Service["Domain Service (Ingestion / Investigation / Connectors)"]
    Service --> Guard{"Required ctx parameter?\n(Non-optional)"}
    Guard -->|"Yes"| Neo["Neo4jRepository(ctx): ALL Cypher filters $org_id & $workspace_id"]
    Guard -->|"Yes"| PG["PostgresRepository(ctx): RLS / WHERE org_id = $1 AND workspace_id = $2"]
    Guard -->|"Yes"| AI["AI Gateway / Worker: Tagged audit + no cross-tenant prompt cache"]
```

**Mandatory Enforcement Invariants**:
1. **Required Context Signature**: Repository functions (`query_temporal`, `get_graph_view`, `get_node_neighborhood`, `get_timeline`, `get_sources`, `get_source_by_id`, `write_extraction`, `ConversationRepo`, `ConnectorRepo`) MUST accept `ctx: TenantContext` as a required parameter with **no default value**.
2. **PostgreSQL Row-Level Security (RLS) Defense-in-Depth**: Enable PostgreSQL RLS policies (`app.current_org_id`, `app.current_workspace_id` set per transaction on checked-out connections) in addition to explicit SQL `WHERE` clauses so even an omitted predicate fails closed.
3. **Cypher AST / Parameterization Enforcement**: Every Cypher `MATCH` / `MERGE` on `:Source`, `:Entity`, `:Timestamp`, `:IngestionState`, `:IngestionRun`, `:Investigation`, and edge patterns MUST filter `node.org_id = $ctx_org_id AND node.workspace_id = $ctx_workspace_id` (verified by both repository unit tests and adversarial cross-tenant integration tests).
4. **LLM Prompt & Evidence Isolation**: Prompt contexts (`<HISTORICAL_EVIDENCE>`, `<UNTRUSTED_RECORD_CONTENT>`) are populated exclusively from `TenantContext`-scoped retrieval results; conversation history lookup verifies `(org_id, workspace_id, session_id)` membership before loading prior turns.

---

## 6. Tenant-Aware Ingestion & Airflow Orchestration

To replace `cf195d1`'s global sample-dataset scheduling and global `.env` SaaS connector syncs:

1. **Connector Secrets Isolation**: Remove single-tenant reliance on global `SLACK_BOT_TOKEN` / `GITHUB_TOKEN` / `JIRA_API_TOKEN` for multi-tenant deployments; each Workspace binds explicit `connectors` rows with independent `secret_ref`, `targets`, and `connector_watermarks`.
2. **Ingestion Entrypoints (`API Upload`, `API Records`, `Connector Sync`)**:
   - Require `ws:ingestion:run` permission inside the resolved `TenantContext`.
   - Enforce per-Workspace & per-Organization ingestion quotas (max batch size, active job concurrency, monthly source limits) before dispatching to the async worker queue.
   - Stage `:IngestionState` nodes with `org_id`, `workspace_id`, `scoped_id`, and `job_id`; `get_seen_id_hashes(ctx)` checks **only** completed sources inside that `(org_id, workspace_id)` so Tenant A ingesting Slack message `M1` never triggers duplicate-skip for Tenant B ingesting an identical message.
3. **Airflow Multi-Tenant Dispatch**:
   - Replace the shared `backend_state` file mount concurrency risk (`AUD-OPS-01`) with Airflow calling authenticated internal/worker APIs or querying PostgreSQL for due `connectors` schedules `(schedule_cron, next_run_at)` per `(org_id, workspace_id)`.
   - Airflow passes **only** `(job_id, org_id, workspace_id, connector_id)` (never raw SaaS secrets via XCom or task logs).

---

## 7. Migration Architecture (Single-Tenant `cf195d1` -> Multi-Tenant Phase 3)

### 7.1 Four-Stage Non-Breaking Rollout Plan

| Stage | Objective & Operations | Backwards Compatibility & Rollback Safety |
| --- | --- | --- |
| **Stage 1: Control-Plane Foundation** | Provision dedicated `chronograph_app` PostgreSQL database + Alembic migrations (`organizations`, `workspaces`, `users`, `*memberships`, `connectors`, `connector_watermarks`, `conversations`, `ingestion_jobs`, `service_api_keys`, `audit_logs`). Provision canonical **`default-org`** and **`default-workspace`**. | Zero runtime traffic impact; existing Neo4j & JSON stores remain active behind feature flags. |
| **Stage 2: Dual-Write & Idempotent Backfill** | Run idempotent offline/online backfill CLI tagging existing Neo4j nodes/edges with `org_id = default_org`, `workspace_id = default_workspace`, creating `scoped_id` / `scoped_canonical_key` / `scoped_iso_date` / `scoped_run_id` constraints, and importing `conversations.json`, `connector_state.json`, `graph_state.json`, and runtime AI settings into PostgreSQL. | Non-destructive: preserves original un-prefixed `id` / `canonical_key` / `iso_date` fields; backfill script verifies row/checksum parity before cutover. |
| **Stage 3: OIDC & Tenant-Scoped API Adoption** | Deploy `/api/v1/orgs/...` and `/api/v1/workspaces/{workspace_id}/...` routes alongside Next.js BFF OIDC login (`Keycloak` dev/staging or enterprise IdP). Enable transitional shim mapping legacy `/api/*` + `CHRONOGRAPH_API_KEY` (only when `LEGACY_API_KEY_MIGRATION=true`) onto `default-workspace`. | Existing tests, local CLI tooling, and Phase 2 frontend clients continue functioning while workspaces onboard onto OIDC + BFF cookies. |
| **Stage 4: Enforcement & Multi-Worker Cutover** | Drop legacy global `UNIQUE` constraints on bare `s.id` / `e.canonical_key` / `t.iso_date` once multi-tenant writes begin; disable `LEGACY_API_KEY_MIGRATION` and un-scoped `/api/*` mutations in production; switch backend rate limiter & locks to Redis and deploy `--workers > 1` stateless FastAPI replicas. | Verified by adversarial cross-tenant isolation tests, zero cross-workspace Neo4j leakage checks, and live Keycloak + Postgres + Neo4j 5 integration suite. |

### 7.2 Preserving Local Developer Ergonomics During & After Migration

- Single-developer `docker compose up` setups continue booting locally without requiring an external SaaS IdP:
  - When `APP_ENV=development` and `AUTH_MODE=dev_bypass` (explicitly blocked in `APP_ENV=production`), requests resolve directly to the pre-seeded `DevPrincipal` inside `default-workspace`.
  - Developers working on enterprise auth flows activate `with-keycloak` (future Compose profile) alongside existing `with-airflow` and `with-ollama` profiles.

---

## 8. Phase 3 Implementation Sequence & Verification Gates

1. **Phase 3.2 (Database & Auth Foundation)**: Alembic Postgres schema (`chronograph_app`), OIDC/JWT + Next.js BFF auth, Scoped Service Keys, RBAC dependency framework, immutable `audit_logs`, and dual `AUTH_MODE=dev_bypass|oidc` startup validation.
2. **Phase 3.3 (Data Isolation & Migration Tools)**: `TenantContext` enforcement across `Neo4jGraphStore`, `ConnectorStateStore`, `ConversationStore`, and ingestion; `:Timestamp` / `:Source` / `:Entity` scoped constraint migration CLI; Redis rate limiter & distributed locks when scaling multi-worker Uvicorn.
3. **Phase 3.4 (Verification Gate)**: Adversarial multi-tenant test suite proving zero cross-org/cross-workspace read/write/graph/citation/cache/cursor leakage across 2+ synthetic orgs & workspaces running concurrently on multiple FastAPI workers against PostgreSQL 15 + Neo4j 5 (plus Redis in multi-worker profile).

---

## 9. Architecture Decision Review & Companion Documents

### 9.1 Architectural Justifications

| Design Question | Phase 3.1 Decision | Engineering Rationale & Boundary Conditions |
| --- | --- | --- |
| **Why shared Neo4j logical partitioning initially?** | Shared Neo4j 5 DB with mandatory `org_id` + `workspace_id` + single-property `scoped_*` unique keys | Works identically on **Neo4j Community Edition** (already deployed in `docker-compose.yml` with `mem_limit: 1280m`), avoids per-tenant heap/connection multiplication, supports instant Workspace provisioning, and isolates supernodes via partitioned `:Timestamp` keys. |
| **When do dedicated Neo4j databases become appropriate?** | Opt-in per Organization via `TenantGraphResolver` (`dedicated_db` / `dedicated_cluster`) on Enterprise Edition | Triggered by strict regulatory isolation (FedRAMP/HIPAA/EU data residency), customer-managed encryption keys (CMEK), independent org backup/restore SLAs, or high-volume noisy-neighbor graphs (`> 500k` records / high ingest churn). Application Cypher contracts remain unchanged. |
| **Is PostgreSQL mandatory immediately or incremental?** | Mandatory for **multi-user multi-tenant control plane**, introduced cleanly via repository ports (not rewriting Neo4j storage) | Multi-user RBAC, `OrganizationMembership`, `WorkspaceMembership`, hashed `service_api_keys`, encrypted `connectors`, concurrent `connector_watermarks`, `conversations`, and immutable `audit_logs` cannot be safely backed by JSON files (`AUD-OPS-01`). `docker-compose.yml` already ships `postgres:15-alpine` (`chronograph-airflow-db`), so hosting `chronograph_app` adds zero new runtime database technology. Single-tenant dev/test runs (`LocalGraphStore` / demo mode) can retain optional minimal adapter fallbacks during transition without blocking CI unit tests. |
| **Is Redis required before multi-worker deployment?** | **No for `--workers 1`; Mandatory for `--workers > 1` or distributed worker containers** | Keeping `SessionStore`, `RateLimiter`, `RevocationStore`, and `LockProvider` behind thin Python/BFF abstractions lets small `--workers 1` installations run with in-process memory (`SlidingWindowRateLimiter`, `_TargetSyncCoordinator`, `_SOURCE_LOCKS`) without deploying Redis. Redis becomes mandatory as soon as an installation runs multiple FastAPI workers/replicas, multiple Next.js BFF instances, async background job queues, or cross-replica shared retrieval caches. |
| **How does ChronoGraph remain deployable for small installations?** | Preserve minimal Docker Compose core (`neo4j` + `postgres` + `backend --workers 1` + `frontend`) + `AUTH_MODE=dev_bypass` | Small teams/local developers run `docker compose up` with zero external OIDC SaaS or Redis requirement via `AUTH_MODE=dev_bypass` (`default-org` / `default-workspace`, strictly rejected in `APP_ENV=production`), enabling Keycloak (`with-keycloak`), Redis (`with-scale`), Ollama (`with-ollama`), or Airflow (`with-airflow`) only when needed. |

### 9.2 Complete Phase 3.1 Specification Suite

| Document | Focus Area |
| --- | --- |
| [PHASE3_1_MULTI_TENANT_ARCHITECTURE.md](PHASE3_1_MULTI_TENANT_ARCHITECTURE.md) | Master hierarchy, lifecycle rules, high-level auth & isolation blueprints, and architecture decisions |
| [PHASE3_1_IDENTITY_AND_RBAC.md](PHASE3_1_IDENTITY_AND_RBAC.md) | OIDC/PKCE flows, IdP comparison, JWT/JWKS validation, membership resolution, granular role-permission matrix, and service-key transition |
| [PHASE3_1_TENANT_DATA_MODEL.md](PHASE3_1_TENANT_DATA_MODEL.md) | PostgreSQL RLS schema, `TenantContext` contract, Community-compatible Neo4j scoped keys, anti-cross-edge guarantees, and Cypher templates |
| [PHASE3_1_MIGRATION_STRATEGY.md](PHASE3_1_MIGRATION_STRATEGY.md) | Non-destructive single-tenant (`cf195d1`) -> multi-tenant backfill, JSON/watermark/API-key transition, reconciliation, backups, and rollback |
| [PHASE3_1_SECURITY_THREAT_MODEL.md](PHASE3_1_SECURITY_THREAT_MODEL.md) | Threat analysis across 11 attack vectors (IDOR, JWT substitution, traversal bypass, context loss, cache collisions, support abuse, etc.) |
