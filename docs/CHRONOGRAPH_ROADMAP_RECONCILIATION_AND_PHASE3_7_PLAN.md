# ChronoGraph — Roadmap Reconciliation & Phase 3.7 Plan

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `17d3511259e7be478eea95bdc1c8b917bf73baed` (Phase 3.6I closed, CI 9/9 green)
**Phase 3.7 Status:** **NOT STARTED** (planning proposal awaiting review and approval)

---

## 1. Original Project Roadmap & Status

Recovered from `README.md`, `IMPLEMENTATION_STATUS.md`, and repository history. All core original deliverables are complete except live external SaaS workspace tests (no Slack/GitHub/Jira credentials provisioned).

| Original Objective | Status | Key Evidence |
|---|---|---|
| **1. Multi-source ingestion & extraction** (JSON, Slack, GitHub, Jira, UTC normalization, SHA-256 dedup, LlamaIndex + Ollama + fallback) | **Complete** (live SaaS connectors unit-tested only) | `backend/app/ingestion/`, `backend/app/connectors/`, `backend/app/extraction/`, `test_ingestion.py`, `test_connectors.py`, `test_extractor.py`; live Airflow DAG ingest & idempotent re-run documented in `IMPLEMENTATION_STATUS.md` |
| **2. Knowledge graph construction** (Neo4j 5 temporal graph + Demo Graph fallback) | **Complete** | `backend/app/graph/`, batched `UNWIND` `execute_write`, `test_graph_store.py`, `test_neo4j_live.py`, live staging `cg-staging-neo4j` (`2f91f66`) |
| **3. Temporal GraphRAG retrieval** (date ranges, `as_of`, before/after anchors, out-of-scope rejection) | **Complete** | `backend/app/retrieval/`, `backend/app/temporal_rag/`, `test_rag_and_api.py`, commit `7fc05b4` |
| **4. Natural-language querying & citations** (verified `[source_id]` chips, fabricated-citation scrubbing, conversations) | **Complete** | `backend/app/conversations/`, `backend/app/temporal_rag/`, `test_rag_and_api.py` |
| **5. Graph summarization & follow-ups** (entity/community summarization, pronoun follow-ups) | **Complete** | `backend/app/summarization/`, `POST /api/summarize`, `POST /api/query` |
| **6. Frontend, visualization & validation** (7 UI views, React Flow, Docker Compose, Airflow, docs, CI) | **Complete** | `frontend/components/`, `frontend/__tests__/`, `docker-compose.yml`, `airflow/`, upgraded to Next.js `16.5.3` + ESLint `9` (PR #1, `2f91f66`) |

*Note:* All original project deliverables are **implemented and verified**; remaining enterprise items below are **additional production-grade engineering milestones**, not missing original features.

---

## 2. Enterprise Transformation Roadmap (Phases 2–3.6)

| Phase | Scope | Commit(s) | Status | Outstanding Work |
|---|---|---|---|---|
| **Phase 2 / 2.1A–F** | Service DI, Neo4j `UNWIND` batching, fail-closed API auth, failure-safe ingestion, Jira pagination/timezone, temporal correctness, observability/correlation IDs, connector concurrency | `c4c733f`, `7fc05b4`, `cf195d1`, `fdc9c0f` | **Complete** | None (tracked by CI) |
| **Phase 3.1** | Multi-tenant architecture, identity/RBAC, threat model, data model, migration strategy docs | `dfbf4e6` | **Complete** | Design baseline only |
| **Phase 3.2 / 3.2A** | OIDC/JWT verification, identity store, RBAC, tenant context, fail-closed workspace guards | `c2f7889`, `5b8f6a5` | **Complete** | Real enterprise IdP live test pending |
| **Phase 3.3 / 3.3A** | PostgreSQL 16 control plane, Alembic migrations (`0001`–`0003`), tenant-scoped conversations/revocation, live PG CI | `663ebe6`, `5a2de61`, `fdfd7bb` | **Complete** | None |
| **Phase 3.4** | Bitemporal versioning (`0004`), hybrid RAG, PostgreSQL async worker queue | `1c9483d`, `6435798`, `cf07e61`, `b13a6d1`, `1c41e17` | **Complete** | None |
| **Phase 3.5** | AI Gateway (routing/retries/circuit breaker/quotas), evaluation framework, investigation workspace (`0005_phase35_gateway_eval`) | `419c70b`, `a73983c`, `28c1ae3`, `ef31ce3` | **Complete** | None |
| **Phase 3.6A–B** | Independent SRE audit, PG readiness (`/api/ready`), pooling, Neo4j timeouts, worker/DAG hardening | `df16271`, `8d439fb` | **Complete** | None |
| **Phase 3.6C–D** | PG 16 backup/restore scripts, Keycloak PG/TLS override, Airflow Fernet/PG 15 backups, scheduled backup scripts, off-host replication script, cross-store DR drill | `69b6cee`, `781906b` | **Complete** | Live scheduled cron & off-host immutable storage pending |
| **Phase 3.6E** | Caddy TLS override, Next.js security headers, Prometheus/Alertmanager/Grafana stack, `pip-audit`/Trivy CI workflow, bounded benchmark script | `0a61758`, `70982ff` | **Complete** | Live TLS & monitoring container deployment pending |
| **Phase 3.6F** | Production readiness audit, dependency tree inspection, stale host container drift report | `e7600b2` | **Complete** | See Gap Analysis below |
| **Phase 3.6G** | Frontend `npm audit` deep-dive (6 advisories documented, zero forced overrides) | `2243d6a` | **Complete** | Superseded by 3.6H for PostCSS |
| **Phase 3.6H (PR #1)** | Next.js `16.5.3` + ESLint `9` flat config migration — **all 4 PostCSS advisories resolved** | `30dbf35`, `2f91f66` | **Complete** | 4 dev-only `parse5` entries + 13 lint warnings |
| **Phase 3.6I** | Isolated live staging deploy (`2f91f66`), fail-closed guards, live PG 16 + Neo4j 5 + Ollama, Next.js `16.5.3` headers, DR restore (`45,554` B in `6.16s`), live benchmark | `17d3511` | **Complete (Closed)** | External prerequisites below |

---

## 3. Production-Readiness Gap Analysis

| Gap / Item | Classification | Current Evidence & Blocker |
|---|---|---|
| **Public TLS, DNS & ACME certificates** | **Blocked by external prerequisites** | `docker/caddy/Caddyfile` & `docker-compose.tls.yml` validated statically; no public domain/DNS/ACME email on workstation |
| **Production monitoring & alerting stack** | **Partially complete** | `/api/metrics?format=prometheus` live-verified (`401` unauth / `200` with `X-API-Key`); Prometheus/Grafana/Alertmanager configs validated in pytest; live containers, bearer-token secret file & Alertmanager notification receivers not yet deployed |
| **Off-site encrypted backups** | **Blocked by external prerequisites** | `scripts/dr/replicate_backups.sh` & GPG/age support implemented; no remote immutable bucket/object storage configured |
| **PostgreSQL 16 & Airflow PG 15 backup automation** | **Partially complete** | Scripts & isolated restores verified (3.6C/3.6D/3.6I); scheduler (`register_backup_schedule.ps1` / cron) not active on production host (`chronograph-postgres` absent on dev host where `medicore-postgres` owns `5432`) |
| **Disaster recovery & RPO/RTO validation** | **Partially complete** | Isolated single-store PG 16 restore (`6.16s`, `45,554` B) and cross-store PG 16 + Neo4j 5 drill verified; formal production RPO/RTO SLA drill on target host with realistic data volume pending |
| **Frontend `parse5@7.3.0` dev advisory (`GHSA-wp8c-jm64-5g84`)** | **Requires formal risk acceptance** | Strictly dev/test-only (`jest-environment-jsdom@29.7.0` / `jsdom`); even `jest-environment-jsdom@30.4.1` pins `jsdom@^26.1.0`. Never bundled in `.next/` |
| **CI security artifact triage (`pip-audit` & Trivy)** | **Partially complete** | Workflows succeed 4/4 and upload JSON/SARIF artifacts (`exit-code: "0"` non-blocking); formal CVE triage & promotion to blocking severity policy pending |
| **13 ESLint React Compiler warnings** | **Not started** | `react-hooks/set-state-in-effect` (12) and `react-hooks/purity` (1) set to `"warn"` in `frontend/eslint.config.mjs` |
| **Running dev-host container rebuild & Airflow scheduler RAM** | **Partially complete** | Dev host still runs stale pre-3.6B `:8000` & pre-3.6E `:3000` containers; `chronograph-airflow-scheduler` at `83.81%` of `1GiB` |
| **Multi-worker Uvicorn / sustained load & chaos testing** | **Not started** | Single-worker isolated Docker benchmark verified (`126.35` RPS `/api/live`, `22.66` RPS `/api/ready`); multi-worker Linux load/soak/failover test pending |
| **Live Slack / GitHub / Jira / OIDC IdP integration** | **Blocked by external prerequisites** | Mock-tested and OIDC-validated; requires real tenant credentials & test workspaces |

---

## 4. Proposed Phase 3.7 Roadmap (NOT STARTED)

Focused on closing **actual production-readiness gaps** without adding unnecessary features.

### Stage 3.7A — Code Quality, Security Triage & Operational Tuning *(no external infra required)*
- **Objective:** Eliminate preventable code/CI debt before target-host cutover.
- **Tasks:**
  1. Download and triage uploaded `pip-audit`, `trivy-fs`, `trivy-backend-image`, and `trivy-frontend-image` artifacts; fix any actionable `HIGH`/`CRITICAL` library/base-image CVEs and document explicit exceptions.
  2. Promote `Supply-Chain Security Scan` from advisory (`exit-code: "0"`) to blocking for newly introduced `CRITICAL` unexcepted issues.
  3. Incrementally refactor the 13 `react-hooks/*` warnings in `frontend/` and restore strict `"error"` level in `frontend/eslint.config.mjs`.
  4. Document recommended Airflow scheduler memory limit (`1.5g`–`2g`) and Uvicorn multi-worker command settings (`--workers 2..4 --proxy-headers`).
- **Acceptance criteria:** Zero actionable unaccepted `CRITICAL`/`HIGH` CVEs; `eslint .` passes with `0 errors, 0 warnings`; Jest/Pytest/CI green.

### Stage 3.7B — Live Observability & Alerting Validation *(requires Docker Hub image pull)*
- **Objective:** Prove Prometheus, Alertmanager, and Grafana end-to-end against live ChronoGraph backend.
- **Tasks:**
  1. Deploy `docker-compose.observability.yml` in an isolated environment with bearer-token secret file scraping `/api/metrics?format=prometheus`.
  2. Verify all 8 Grafana dashboard panels populate with real metrics.
  3. Verify all 7 Prometheus alert rules load (`promtool check rules`) and fire a controlled synthetic alert into Alertmanager (test webhook receiver).
- **Acceptance criteria:** Targets `UP`, Grafana panels live, synthetic alert delivered, zero unauthenticated public admin exposure.

### Stage 3.7C — Production Infrastructure Cutover, TLS & Scheduled DR *(requires external prerequisites)*
- **Prerequisites:** Dedicated Linux/cloud host (no `medicore-*` collision), domain + DNS, ACME email, object storage bucket for immutable backups, real Alertmanager receiver secrets.
- **Tasks:**
  1. Deploy `main` with `docker-compose.yml` + `docker-compose.tls.yml` + `docker-compose.observability.yml`.
  2. Verify real ACME HTTPS issuance, HTTP→HTTPS redirect, security headers, `/api/metrics` `403` external block, and SSE streaming through Caddy.
  3. Activate scheduled encrypted PG 16 + Airflow PG 15 backups with off-host immutable replication and run a realistic RPO/RTO restore drill.
  4. Run bounded multi-worker Uvicorn load/soak test and document final p50/p95/p99 SLIs.
- **Acceptance criteria:** Valid TLS cert, live observability & alerts, verified encrypted off-host backup + restore meeting documented RPO/RTO, load test within latency/error budget.

### Stage 3.7D — Formal External Integrations & Release Sign-Off *(optional / credential-gated)*
- **Prerequisites:** Real Slack/GitHub/Jira sandbox workspaces and real OIDC IdP (e.g. Keycloak PG/TLS or Entra ID).
- **Tasks:** Run live connector sync + idempotency checks, live OIDC login/RBAC/tenant-isolation smoke test, formally record `parse5` dev-only risk acceptance, and cut `v1.0.0-enterprise` release tag.

---

## 5. Explicit Exclusions & Deferred Work

- No new GraphRAG features, UI redesigns, or microservices.
- No blind upgrade to `jsdom@31+` or ESLint `10` until upstream plugins declare compatibility.
- No modification to `medicore-*` containers, volumes, databases, or files.
- **Phase 3.7 implementation remains NOT STARTED pending user review and approval of this plan.**
