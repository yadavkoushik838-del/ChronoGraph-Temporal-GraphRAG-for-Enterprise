# ChronoGraph — Enterprise Transformation Roadmap

**Baseline:** Commit `6e7549a` on `main` (Phase 1 Architecture Audit completed 2026-12-16)  
**Guiding Constraints:** Zero feature deletion, preserve strict evidence provenance & anti-hallucination guarantees, zero secret exposure, keep local open-source stack first-class, and pass strict automated + live verification gates at the end of every phase.

---

## 1. Prioritized Top-15 Enterprise Improvements

| Rank | Priority | Improvement | Target Phase |
| --- | --- | --- | --- |
| 1 | **P0** | Fail-closed auth, OIDC/JWT RBAC + non-dev secret guard (`security.py`, `config.py`) | Phase 3 |
| 2 | **P0** | Tenant isolation & source-level ACL filtering in Neo4j & API queries | Phase 3 |
| 3 | **P0** | Migrate `conversations.json`, `connector_state.json`, `settings`, and audit trail to PostgreSQL | Phase 3 |
| 4 | **P0** | Disable eager `graph_state.json` disk rewrites in Neo4j mode & wrap writes in `execute_write` `UNWIND` batches | Phase 2 |
| 5 | **P0** | Fix incremental connector update drops (`allow_overwrite_ids` on hash change) + per-target cursors (`slack.py`, `github.py`, `jira.py`, `manager.py`) | Phase 2 |
| 6 | **P0** | Refactor `main.py` globals into service/repository DI (`app.state`) & unify triplicated ingestion orchestration | Phase 2 |
| 7 | **P0** | Replace O(N) Neo4j `CONTAINS` scans with Full-Text + Vector HNSW indexes & RRF hybrid retrieval | Phase 4 |
| 8 | **P0** | Add GitHub Actions CI/CD (lint, typecheck, pytest + Neo4j service, Jest, build, security & container scan) | Phase 2 |
| 9 | **P1** | Async background job queue (Redis + worker container) for `/api/ingest/*` and `/api/connectors/*/sync` | Phase 4 |
| 10 | **P1** | Replace hardcoded `_KNOWN_ENTITIES` / `aliases` / single decision anchor with graph-driven entity linking + bitemporal `valid_to` | Phase 4 |
| 11 | **P1** | Pluggable AI provider gateway (Ollama + vLLM/OpenAI-compatible + Embeddings) with backoff retries, circuit breaker & RAG eval harness | Phase 5 |
| 12 | **P1** | Fix `GraphStore.get_node_neighborhood` empty `neighbors: []`, `QueryRequest.as_of`, precompute communities | Phase 2 |
| 13 | **P1** | Frontend App Router pages, debounced `AbortController` fetches, fixed `streamQueryGraphRAG` auth & `SettingsView` LLM sync flag, ELK graph + A11y | Phase 5 |
| 14 | **P1** | OpenTelemetry tracing, Prometheus `/metrics`, structured JSON logging & Neo4j/Postgres backup/DR automation | Phase 6 |
| 15 | **P2** | Playwright live E2E suite, k6 load testing (50k+ nodes), live SaaS sandbox tests & Next 16 migration in Linux CI | Phase 6 |

---

## 2. Phased Implementation Plan

### Phase 2 — Correctness Fixes, Modular Core & CI Foundation (P0/P1 Quick Wins)
**Objective:** Fix confirmed behavioral bugs, eliminate ingestion code duplication, establish CI automation, and unlock safe multi-module refactoring without altering external infrastructure topology yet.

- **Key Workstreams:**
  1. **Service Extraction & Ingestion Unification:** Split `main.py` routes into modular routers; wire `GraphStore`, `OllamaClientManager`, `ConnectorManager`, `ConversationStore` via `app.state` DI; unify `_ingest_raw_batch`, `ConnectorManager.sync_connector`, and Airflow DAG task onto a shared `IngestionService`.
  2. **Neo4j Write Atomicity & Bug Fixes:** Wrap `GraphStore.write_extraction` in single `session.execute_write` transactions with `UNWIND` batching; disable automatic `local_store` file writes whenever `self.available` is `True`; populate `neighbors` in `GraphStore.get_node_neighborhood`; expose explicit `as_of` on `QueryRequest`; fail startup if `APP_ENV=production` retains default `chronograph_dev_password` or empty `CHRONOGRAPH_API_KEY`.
  3. **Connector Incremental Reconciliation:** Split `ConnectorStateStore` cursors per `(provider, target_scope)` (channel / repo / project); pass `allow_overwrite_ids=True` when `content_hash` changes for existing `source_id`s and reconcile obsolete source-scoped edges transactionally; remove arbitrary 20/25 reply/comment/review caps via paginated fetches; escape JQL targets; fix transient 5xx retries.
  4. **Frontend Targeted Bug Fixes:** Pass `X-API-Key` in `streamQueryGraphRAG`; honor `useLlm` on `uploadRecordsFile` and remove hardcoded `use_llm_extraction: false` in `SettingsView`; add 300ms debouncing + `AbortController` to filter hooks; map `Organization` & `Problem` in `graphLayout.ts`; align rate-limit UI fallback to `120`.
  5. **CI/CD Baseline:** Create `.github/workflows/ci.yml` running `ruff`, `pytest` (isolated + ephemeral `neo4j:5` container running `test_neo4j_live.py`), `tsc --noEmit`, `eslint`, `jest`, `next build`, and secret scan (`gitleaks`).
- **Dependencies:** Phase 1 audit complete (`6e7549a`).
- **Estimated Complexity:** Medium (~1–2 engineering weeks).
- **Acceptance Criteria:**
  - All existing 25 unit tests + live Neo4j integration test pass **plus** new regression tests for updated GitHub PRs/Jira tickets re-ingesting cleanly without duplicate/stale edges, multi-channel cursor isolation, `GraphStore.get_node_neighborhood` returning non-empty `neighbors`, and explicit `QueryRequest.as_of`.
  - Writing to Neo4j no longer mutates `graph_state.json`.
  - GitHub Actions CI passes green cleanly on PR.

---

### Phase 3 — Persistence Migration, Enterprise Auth & Multi-Tenancy (P0 Core)
**Objective:** Eliminate single-node JSON bottlenecks, enforce enterprise identity/RBAC, and guarantee tenant & source-ACL isolation across every query path.

- **Key Workstreams:**
  1. **PostgreSQL Operational Database + Alembic:** Provision dedicated `chronograph` database/schema in PostgreSQL 15+ (reusing existing Postgres service locally / managed RDS in prod) for `conversations`, `conversation_messages`, `connector_watermarks`, `runtime_settings`, `audit_logs`, and `tenants`. Provide an idempotent CLI migrator importing existing `conversations.json` / `connector_state.json`.
  2. **OIDC / JWT Authentication & RBAC:** Implement FastAPI JWT verification middleware supporting IdP JWKS (`Okta`/`Entra`/`Keycloak`) alongside scoped automation service keys; protect ALL `/api/*` endpoints (read and write) with roles (`viewer`, `analyst`, `ingestor`, `admin`); add Next.js BFF login/cookie session flow replacing `sessionStorage`.
  3. **Tenant & Source ACL Isolation:** Add `tenant_id` and `acl_principals` (`public` vs. restricted channel/repo/project member IDs) to `:Source`, `:Entity`, and `:IngestionRun` nodes and enforce `(tenant_id, principal)` predicates across all Cypher read queries (`query_temporal`, `get_graph`, `get_timeline`, `get_sources`, `get_analytics`).
  4. **Distributed Rate Limiter & Immutable Audit Trail:** Replace in-memory `SlidingWindowRateLimiter` with Redis token/sliding window per `(tenant_id, user_id, route_tier)`; emit immutable `audit_logs` on queries, exports, ingestion, connector syncs, and settings updates.
- **Dependencies:** Phase 2 service DI & modular routers.
- **Estimated Complexity:** High (~2–3 engineering weeks).
- **Acceptance Criteria:**
  - `uvicorn --workers 4` handles concurrent chat sessions, connector syncs, and settings mutations cleanly with zero file corruption or state drift.
  - Cross-tenant and unauthorized restricted-channel queries return empty/403 verified by automated isolation tests.
  - Startup refuses `APP_ENV=production` without valid non-default auth/DB/signing secrets.

---

### Phase 4 — Hybrid Temporal GraphRAG, Bitemporal Schema & Async Workers (P0/P1 Core)
**Objective:** Scale knowledge retrieval to tens/hundreds of thousands of enterprise records with semantic search, true bitemporal state tracking, and non-blocking async ingestion.

- **Key Workstreams:**
  1. **Neo4j Full-Text + Vector Indexes & Embedding Pipeline:** Integrate pluggable embedding generation (`nomic-embed-text` locally, cluster embeddings in prod), create Neo4j `FULLTEXT` and `VECTOR` HNSW indexes, and replace `CONTAINS` scans in `query_temporal` / `search_sources` / `get_timeline` with 3-channel Entity + Full-Text + Vector RRF retrieval.
  2. **Dynamic Entity Linking & Bitemporal State Validity:** Remove hardcoded `_KNOWN_ENTITIES` and sample-specific rules from `query_planner.py`, `answer.py`, and `rule_extractor.py`; build dynamic graph-backed entity & alias resolution; model `valid_from` + `valid_to` + `SUPERSEDED_BY` edges; scope relative `"before/after decision"` anchors per entity/project context instead of global `anchors[0]`.
  3. **Redis + Async Ingestion Worker + Decoupled Airflow:** Move `/api/ingest/upload`, `/api/ingest/records`, and `/api/connectors/*/sync` execution onto an async worker container (`Arq`/`Celery`) with `GET /api/jobs/{job_id}` progress/errors tracking; switch Airflow DAG to dispatch & poll worker jobs instead of passing full record payloads via Postgres XCom.
  4. **Precomputed Graph Communities & Ranked `/api/graph`:** Store/cache modularity community assignments incrementally and order `/api/graph` queries by node centrality/recency instead of unordered `LIMIT` + per-request Python NetworkX recomputation.
- **Dependencies:** Phase 3 Postgres job tables & Redis broker.
- **Estimated Complexity:** High (~3 engineering weeks).
- **Acceptance Criteria:**
  - Hybrid GraphRAG passes semantic-paraphrase queries (without exact keyword match) while keeping out-of-scope rejection precision at `100%`.
  - Ingestion of 500 records returns HTTP `202 Accepted` immediately and completes asynchronously with retry & dead-letter visibility.
  - `p95` retrieval latency stays `< 250 ms` on a seeded 25,000-record synthetic benchmark graph.

---

### Phase 5 — Pluggable AI Gateway, RAG Evals & Frontend App Router Upgrade (P1)
**Objective:** Decouple model hosting from local-only Ollama, establish measurable AI quality benchmarks, and upgrade the frontend into an accessible, deep-linkable forensic workspace.

- **Key Workstreams:**
  1. **Provider-Agnostic AI Gateway:** Abstract `LLMProvider` (`OllamaProvider`, `OpenAICompatibleProvider` for vLLM/TGI/LiteLLM), single-call schema extraction without unguarded double timeouts, jittered retries, concurrency semaphores, circuit breaker, and verified `with-ollama` smoke test in Linux CI.
  2. **Automated RAG Evaluation Suite:** Build `backend/evals/` golden dataset testing Extraction F1, Chronological Recall, Out-of-Scope Refusal Precision, Citation Validity, and Claim-to-Evidence NLI Faithfulness across model configurations.
  3. **Frontend App Router, Markdown, Graph Clustering & A11y:** Split `app/page.tsx` into Next.js App Router pages (`/chat/[id]`, `/graph`, `/timeline`, `/sources/[id]`, `/analytics`, `/settings`) with CSP headers in `next.config.ts`; add click-to-scroll citation highlights, clean Markdown formatting, ELK/Dagre collision-free layout + node clustering, full keyboard accessibility, and ESLint gate.
- **Dependencies:** Phase 3 auth BFF & Phase 4 hybrid retrieval APIs.
- **Estimated Complexity:** High (~2–3 engineering weeks).
- **Acceptance Criteria:**
  - Golden RAG eval passes defined thresholds (`100%` OOS refusal, `100%` valid citation grounding, `>= 90%` temporal ordering accuracy).
  - Keyboard-only navigation & Lighthouse/axe automated checks report zero critical A11y violations across all 7 App Router pages.
  - Live `Ollama` vs `vLLM` (mocked OpenAI-compatible HTTP server in CI) passes shared contract tests.

---

### Phase 6 — SRE Observability, DR Automation, Scale & Live SaaS Sign-Off (P1/P2)
**Objective:** Achieve enterprise SRE readiness, verify live SaaS integrations with stakeholder sandbox workspaces, validate performance under load, and eliminate remaining dependency CVEs.

- **Key Workstreams:**
  1. **Observability Stack:** Structured `structlog` JSON logs with `X-Request-ID`, OpenTelemetry traces across FastAPI/Postgres/Neo4j/AI calls, Prometheus `/metrics`, Grafana dashboard definitions & alerting rules.
  2. **Backup, DR & Staging/Prod Deployment:** Kubernetes Helm chart / production Compose overlay, automated `neo4j-admin database dump` & `pg_dump` backups + documented verified restore drill.
  3. **End-to-End Load, Security & Live SaaS Certification:**
     - Add Playwright live E2E tests covering real browser workflows.
     - Execute k6 load test (`25k` records seeded, concurrent SSE chat queries + filtered graph renders).
     - Execute live `test_live_slack_connector_auth`, `test_live_github_connector_auth`, `test_live_jira_connector_auth` against provisioned sandbox workspaces.
     - Resolve remaining `next@15.5.31` PostCSS advisories by validating `next@16.x` inside Linux CI containers alongside `trivy` container image scanning.
- **Dependencies:** Phases 2–5 complete + stakeholder SaaS sandbox credentials provisioned cleanly in CI/staging vault.
- **Estimated Complexity:** Medium-High (~2 engineering weeks).
- **Acceptance Criteria:**
  - 0 `critical`/`high` vulnerabilities in `npm audit --omit=dev`, Python OSV scan, and Trivy image scan.
  - Live Slack/GitHub/Jira sync + Neo4j persistence + backup restore drill pass without manual intervention.
  - p95 SLOs (`< 250 ms` retrieval, `< 2.0 s` TTFT on local or `< 600 ms` on cluster LLM, `0` dropped incremental updates) verified in CI/staging report.
