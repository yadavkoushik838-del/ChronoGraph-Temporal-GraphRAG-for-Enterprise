# ChronoGraph Phase 3.1 — Multi-Tenant Security Threat Model

**Status**: Design Specification Only *(No code, dependencies, or schemas modified)*  
**Baseline Commit**: `cf195d152b01de5d579e351033d7ec705c8449f6` (`main`)  
**Companion Master Doc**: [PHASE3_1_MULTI_TENANT_ARCHITECTURE.md](PHASE3_1_MULTI_TENANT_ARCHITECTURE.md)

---

## 1. Threat Modeling Scope & Trust Boundaries

ChronoGraph handles sensitive enterprise engineering forensics (private Slack threads, GitHub commits/PRs, Jira incidents, architecture decisions). Moving from single-tenant `CHRONOGRAPH_API_KEY` (`backend/app/security.py`) to multi-organization, multi-workspace deployment expands the threat surface across browser sessions, JWT verification, database isolation, connector secret handling, background queues, and support operations.

```mermaid
flowchart TB
    Attacker["Untrusted Client / Compromised User in Org A"] -->|"JWT / Cookie / Query"| Edge["Next.js BFF + FastAPI Gateway"]
    Edge -->|"Verified Principal + AuthZ Check"| PG[("PostgreSQL 15+ (Memberships, Secrets, RLS)")]
    Edge -->|"TenantContext"| Graph[("Neo4j 5 (Shared / Dedicated Graph)")]
    Edge -->|"Signed Job Payload"| Queue["Async Worker / Airflow"]
    Queue --> SaaS["External Slack / GitHub / Jira APIs"]
```

---

## 2. Detailed Multi-Tenant Threat Analysis (11 Threat Scenarios)

### T-01: Cross-Tenant Data Leakage (Queries, Graph Views, Timeline, Sources)
- **Attack Scenario**: User in Organization A sends a GraphRAG query (`/query`), analytics request (`/analytics`), or source search using terms matching documents ingested by Organization B inside a shared Neo4j database.
- **Impact**: **Critical** — Unauthorized disclosure of another customer's confidential engineering decisions, incidents, emails, and source records.
- **Mitigation**:
  1. Require `ctx: TenantContext` on every service and repository method (`no optional default`).
  2. Inject `org_id` and `workspace_id` filters server-side into every Cypher query and SQL query (`SET LOCAL app.current_org_id/workspace_id` PostgreSQL RLS defense-in-depth).
  3. Prefix all Neo4j unique constraints with `{org_id}::{workspace_id}::`, including `:Timestamp` buckets.
- **Regression Test**: Dual-tenant fixture seeding colliding `source_id`, `Alice`, `AWS->GCP` facts into Org A and Org B; assert Org A's `/query`, `/query/stream`, `/graph`, `/timeline`, `/sources`, `/analytics`, `/summarize` return zero nodes/edges/citations belonging to Org B.
- **Residual Risk**: **Low** *(Medium only if raw ad-hoc Cypher is added outside repository wrappers; mitigated by static Cypher tenant-predicate lint gate + Dedicated DB option for high-compliance Orgs)*.

---

### T-02: Insecure Direct Object Reference (IDOR) Across Workspaces or Conversations
- **Attack Scenario**: User authorized in `Workspace A` guesses or reuses a `session_id`, `source_id`, `connector_id`, or `job_id` UUID from `Workspace B` (same or different Org) directly on `/conversations/{session_id}`, `/sources/{source_id}`, or `/jobs/{job_id}`.
- **Impact**: **High** — Unauthorized read/deletion of private investigations, job logs, or raw documents belonging to another workspace or user (`visibility="private"`).
- **Mitigation**:
  1. All resource endpoints anchor inside `/api/v1/workspaces/{workspace_id}/...` AND query DB/Neo4j by composite predicate `(org_id = ctx.org_id AND workspace_id = ctx.workspace_id AND resource_id = $id)`.
  2. `Conversation` queries additionally check `(visibility = 'workspace' OR created_by_user_id = ctx.principal_id OR 'ws:investigation:manage_all' IN ctx.permissions)`.
  3. Return uniform `HTTP 404` on cross-workspace or inaccessible resource lookups (preventing existence probing).
- **Regression Test**: Automated cross-workspace IDOR matrix attempting `GET`/`DELETE` on sibling workspace `session_id`, `source_id`, `connector_id`, `job_id`, plus cross-user read of a colleague's `private` conversation.
- **Residual Risk**: **Low** *(Residual exposure limited to metadata inside public org-shared conversations if a user misconfigures visibility from `private` to `workspace`)*.

---

### T-03: JWT Substitution, Algorithm Confusion, or Forged Claims
- **Attack Scenario**: Attacker captures a valid JWT issued for a third-party app sharing an IdP, submits an `alg="none"` / `HS256` token signed using the IdP's public key, or crafts an Entra ID token from an external Microsoft tenant (`tid` spoofing).
- **Impact**: **Critical** — Full authentication bypass or cross-organization identity spoofing.
- **Mitigation**:
  1. Allow ONLY asymmetric `RS256`, `ES256`, `EdDSA` verified via cached OIDC `jwks_uri`.
  2. Validate exact `iss`, exact `aud` (`"chronograph-api"`), `exp`, `nbf`, and for multi-tenant issuers (Entra ID) require exact `tid` match against the Organization's verified `oidc_connections` record.
  3. Authorize tenant access strictly via Postgres `(oidc_issuer, oidc_sub) -> OrganizationMembership/WorkspaceMembership` lookup, never trusting unmapped client claims.
- **Regression Test**: Submit `alg=none`, `HS256`-with-PEM, wrong `aud`, untrusted `iss`, wrong Entra `tid`, and expired tokens to protected routes; verify `HTTP 401` across all cases.
- **Residual Risk**: **Low** *(Dependent on external IdP key hygiene; mitigated by short 5–15 min access token lifetimes and JWKS rotation support)*.

---

### T-04: Horizontal or Vertical Role Escalation
- **Attack Scenario**: (a) A `Workspace Administrator` attempts calling Org admin APIs or promoting themselves to `Organization Owner`; (b) an `Organization Administrator` without explicit membership accesses restricted Incident `Workspace B` data; (c) a user mints a `service_api_key` with broader permissions than they hold.
- **Impact**: **High** — Privilege escalation into billing/SSO controls, audit tampering, or confidential forensic workspaces.
- **Mitigation**:
  1. Permission checks enforce strict scope containment (`org:*` vs `ws:*`); role assignment APIs verify assigned permissions are a strict subset of caller permissions in that scope and enforce non-empty `Organization Owner` count.
  2. Separate control plane from data plane (`Organization Administrator` cannot query workspace data without explicit `WorkspaceMembership`).
  3. Enforce `service_api_key.scopes <= creator.permissions` at creation AND effective runtime ceiling.
- **Regression Test**: Test `Workspace Administrator` creating `Organization Owner` -> `403`; `Analyst` minting `ws:connector:write` key -> `403`; non-member `Organization Administrator` accessing restricted workspace `/sources` -> `403`/`404`.
- **Residual Risk**: **Low** *(Organization Owner/Admin intentionally holds power to invite themselves unless dual-approval break-glass policy is later enabled)*.

---

### T-05: Malicious Workspace Switching & Confused-Deputy Headers
- **Attack Scenario**: Attacker intercepts a legitimate browser BFF request and injects mismatched `X-Workspace-ID`, `X-Tenant-ID`, JSON body `workspace_id`, or races workspace-switching tabs mid-query/upload so a mutation lands in the wrong Workspace.
- **Impact**: **High** — Ingestion or audit action written to an unintended Workspace (data poisoning / cross-workspace confusion).
- **Mitigation**:
  1. Authoritative workspace target comes strictly from the URL path `/api/v1/workspaces/{workspace_id}/...`; unverified client headers (`X-Tenant-ID`) and conflicting body IDs are ignored or rejected (`400`).
  2. UI frontend uses per-route App Router workspace URLs (`/orgs/{orgSlug}/ws/{wsSlug}/...`) rather than global mutable React/session state.
- **Regression Test**: Send request to `/api/v1/workspaces/{wsA}/ingest/records` alongside `X-Tenant-ID: wsB` header or conflicting body target; confirm rejection (`400`) or strict confinement to `wsA`.
- **Residual Risk**: **Low** *(Human error in UI mitigated by clear workspace badge + URL-based workspace scoping)*.

---

### T-06: Connector Credential Exposure (SaaS Tokens in Logs, Errors, Shared State, or Sibling Workspaces)
- **Attack Scenario**: Slack `xoxb-`, GitHub `ghp_`, or Jira tokens from Workspace A leak via `GET /connectors`, exception stack traces, Airflow XCom logs, error strings, or global fallback `.env` leakage into Workspace B.
- **Impact**: **Critical** — External corporate SaaS workspace compromise.
- **Mitigation**:
  1. Store per-connector tokens encrypted at rest (`connectors.secret_ciphertext` via envelope KMS/key or external Secret Manager `secret_ref`), decrypted **only** inside worker/connector execution for that owning `connector_id`.
  2. Never pass tokens in URLs, Airflow XCom payloads, HTTP response bodies, or frontend bundles; continue routing all exceptions/logs through `redact_secrets()` (`observability.py`) and explicit masked DTOs (`token_configured: true`).
  3. Disallow global `.env` connector tokens when multi-tenant mode (`MULTI_TENANT_ENABLED=true`) is active.
- **Regression Test**: Inject mock SaaS HTTP `500`/network exceptions containing secret substrings; verify redacted responses/logs + zero plaintext secrets in `GET /connectors`, Airflow XCom metadata, or audit logs.
- **Residual Risk**: **Low** *(Compromise of runtime memory inside the worker process executing a sync exposes the currently active connector secret; mitigated by dedicated worker isolation and short secret leases)*.

---

### T-07: Graph Traversal Bypass via Multi-Hop Paths & Shared Nodes
- **Attack Scenario**: Query calls `/api/graph/node/{id}?hops=3` or `query_temporal` where an entity edge or shared `:Timestamp` / intermediate node bridges across workspace boundaries during variable-length Cypher traversal.
- **Impact**: **Critical** — Hidden leakage of entity names, counts, or source texts from another tenant during neighborhood expansion.
- **Mitigation**:
  1. Partition `:Timestamp` (`t.scoped_iso_date = "{org_id}::{workspace_id}::{iso_date}"`), `:Entity`, and `:Source` nodes so zero physical edges exist across tenants.
  2. Enforce `ALL(r IN rels WHERE r.org_id = $org_id AND r.workspace_id = $workspace_id)` AND `ALL(n IN nodes(p) WHERE n.org_id = $org_id AND n.workspace_id = $workspace_id)` inside every variable-length Cypher path.
- **Regression Test**: Construct adversarial Neo4j unit/integration test injecting an unauthorized cross-tenant relationship in raw Cypher directly between Org A node and Org B node; verify `get_node_neighborhood(..., hops=3)` and `query_temporal` fail closed and never traverse or surface Org B data.
- **Residual Risk**: **Very Low** *(Requires both direct un-audited DB edge injection AND bypassing query-level `ALL(...)` predicate; physical Dedicated DB profile eliminates shared graph space completely)*.

---

### T-08: Background Task & Airflow Tenant-Context Loss
- **Attack Scenario**: Async ingestion upload (`/ingest/upload`), scheduled Airflow DAG sync (`chronograph_ingestion_dag.py`), or startup crash recovery (`recover_incomplete_ingestions`) loses HTTP `Request` context and executes under global/default credentials or mixes records across queued tenant jobs.
- **Impact**: **Critical** — Tenant A's uploaded file or synced SaaS channel ingests into `default-workspace` or Tenant B's graph, or runs with un-scoped permissions.
- **Mitigation**:
  1. Every async queue message and Airflow trigger passes only `(job_id, org_id, workspace_id, connector_id)` verified against PostgreSQL `ingestion_jobs` before execution; jobs without valid non-suspended `(org_id, workspace_id)` abort immediately.
  2. Startup recovery groups incomplete `:IngestionState` rows strictly by `(org_id, workspace_id)`, reconstructing an immutable `TenantContext` per group and passing it explicitly to `write_extraction(ctx, ...)`.
  3. Airflow DAG validates job API response ownership (`job.org_id == requested.org_id`) rather than running un-scoped local file reads.
- **Regression Test**: Enqueue concurrent background uploads and simulated crashed `:IngestionState` recoveries for Org A and Org B simultaneously; verify 100% of persisted `:Source` and `:Entity` nodes land solely in their originating `(org_id, workspace_id)`.
- **Residual Risk**: **Low** *(Operational bug risking dropped jobs fails closed into `failed` job state rather than misrouting data)*.

---

### T-09: Cache Poisoning & Cross-Tenant Cache Collisions
- **Attack Scenario**: Performance optimizations add caching for query responses, graph projections, analytics snapshots, precomputed communities, or Ollama/LLM semantic caches keyed solely by question string or `node_id`, causing Org B to receive Org A's cached answer/graph.
- **Impact**: **Critical** — Direct cross-tenant disclosure via cache hit.
- **Mitigation**:
  1. Every future cache entry (Redis response cache, analytics projection, vector embedding cache, community summary cache) **MUST** use deterministic namespaced keys: `cg:v1:{org_id}:{workspace_id}:{acl_scope_hash}:{cache_namespace}:{params_hash}`.
  2. `acl_scope_hash` varies by workspace visibility scopes (e.g., excluding private conversations); ingestion/deletion increments a workspace `cache_epoch` version stored in Redis/Postgres.
  3. Never cache raw cross-tenant LLM prompt responses across organizations (`LLM` calls are never prompt-cached globally across tenants).
- **Regression Test**: Issue identical query `"Why did we migrate from AWS?"` with identical parameters sequentially from Org A and Org B (and Analyst vs Viewer with differing visibility); verify distinct cache keys, zero cross-tenant hits, and automatic epoch invalidation after ingestion.
- **Residual Risk**: **Low** *(ChronoGraph `cf195d1` currently executes direct un-cached graph/LLM calls; strict cache key builder prevents unsafe future ad-hoc caching)*.

---

### T-10: Stale Memberships & Post-Revocation Access Window
- **Attack Scenario**: An employee is offboarded from the Organization (IdP deactivated or `OrganizationMembership` removed/suspended), yet continues querying forensic data using a still-valid 15-minute access token or cached session, or via an orphaned workspace `service_api_key`.
- **Impact**: **High** — Unauthorized continued access by separated personnel.
- **Mitigation**:
  1. Org removal sets `OrganizationMembership.status = 'removed'`, cascades to all child `WorkspaceMembership` rows, updates `users.tokens_valid_after = now()`, and clears BFF sessions in Redis.
  2. Auth middleware enforces `iat >= tokens_valid_after` + `jti` denylist + live/short-TTL (`<= 15s`) membership status check (immediate bypass cache invalidation via Redis pub/sub on offboarding).
  3. Creator suspension triggers immediate review/optional auto-disable policy on creator-minted `service_api_keys` (org setting `revoke_keys_on_creator_removal`, auditing active service accounts separately).
- **Regression Test**: Authenticate User U -> remove User U from Organization -> replay valid unexpired Bearer JWT + BFF cookie within 1 second -> verify immediate `HTTP 401`/`403`.
- **Residual Risk**: **Very Low** *(Bounded by single SQL check or `<= 5–15s` membership cache invalidation window; immediate Redis invalidation reduces window near zero)*.

---

### T-11: Abuse of Administrative & Platform Support Access
- **Attack Scenario**: A malicious or compromised `Platform Support` engineer, `Platform Administrator`, or `Organization Administrator` leverages elevated system privileges to quietly inspect confidential M&A/Incident Workspace sources, conversations, or connector secrets.
- **Impact**: **High** — Insider breach and compliance violation (SOC 2 / ISO 27001).
- **Mitigation**:
  1. **Zero Blanket Data-Plane Access**: `Platform Administrator` and `Platform Support` have **zero** permissions on workspace query/source/conversation/connector-secret routes by design.
  2. **Customer-Consented Break-Glass Only**: Any future support troubleshooting feature requires an explicit, time-boxed (`<= 1–4 hours`), scope-limited access grant approved by an `Organization Owner`, triggering real-time notification + immutable `audit_logs` entries visible to the Organization's `Security Auditor`.
  3. **Org Admin vs. Confidential Workspace Separation**: `Organization Administrator` cannot query restricted Workspace evidence unless explicitly listed as a `WorkspaceMembership` member (which itself creates an auditable trail).
- **Regression Test**: Authenticate as `Platform Support`, `Platform Administrator`, and non-member `Organization Administrator`; verify `HTTP 403`/`404` on `/workspaces/{ws_id}/query`, `/sources`, `/conversations`, and `/connectors`, plus immutable `audit_logs` generation on any granted/denied access check.
- **Residual Risk**: **Low** *(Infrastructure DB superusers/K8s cluster admins still have host/DB-level trust boundary — mitigated outside application via encrypted EBS/KMS volumes, Bastion auditing, and Dedicated Cluster deployment for sensitive tenants)*.
