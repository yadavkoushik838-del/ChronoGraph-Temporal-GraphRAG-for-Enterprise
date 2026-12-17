# ChronoGraph — Enterprise Target Architecture

**Baseline Context:** Evolved incrementally from ChronoGraph (`main` @ `6e7549a`) without decomposing into unnecessary microservices. Retains **FastAPI + Next.js + Neo4j 5 + Airflow + Local/Cluster LLM**, consolidating state safely in **PostgreSQL** and **Redis**.

---

## 1. Architectural Principles

1. **Modular Monolith + Async Worker (No Microservice Sprawl):** Refactor `backend/app/main.py` into thin HTTP routers (`api/routes/*.py`) delegating to domain services (`services/ingestion.py`, `services/investigation.py`, `services/connectors.py`, `services/graph_admin.py`) backed by repository interfaces. Offload bulk ingestion/extraction to a worker container sharing the same Python codebase rather than splitting dozens of networked services.
2. **Evidence-First Invariant Preserved:** Every generated fact remains anchored to an immutable `:Source` ID, timestamp (`valid_from` / `valid_to`), origin URL/reference, and subject-grounding fail-closed gate.
3. **Environment Parity & Fail-Closed Production:** Demo in-memory mode remains supported strictly when `APP_ENV=development` (or explicit `ALLOW_DEMO_MODE=true`); `APP_ENV=production` rejects default passwords, blank auth configuration, and unencrypted state fallbacks at startup.
4. **Local-First Developer Ergonomics:** Developers still run `docker compose up` with Ollama (`llama3.2:3b` + lightweight local embedding model such as `nomic-embed-text` / `bge-small`), while staging/production plug into vLLM / OpenAI-compatible inference clusters via environment config.

---

## 2. Target System Architecture

```mermaid
flowchart TB
    User["Enterprise Investigator / Admin Browser"] -->|"HTTPS + OIDC Cookie / CSP"| NextUI["Next.js App Router UI (BFF Proxy, ELK Graph, URL State)"]
    NextUI -->|"REST / SSE + JWT + X-Request-ID"| Gateway["FastAPI Modular API (Stateless Replicas)"]

    subgraph DataAndQueue["Operational State & Queue"]
        PG[("PostgreSQL 15+ (App Schema: Users, Tenants, Sessions, Cursors, Jobs, AuditLog, Settings)")]
        Redis[("Redis (Distributed Rate Limit, Cache, Worker Queue Broker)")]
    end

    subgraph KnowledgeAndAI["Temporal Knowledge Graph & AI Gateway"]
        Neo4j[("Neo4j 5 (Constraints, FullText + Vector HNSW Indexes, Bitemporal Graph + ACLs)")]
        AIGateway["AI Provider Gateway (Ollama Dev / vLLM-OpenAI Prod + Embeddings + Circuit Breaker)"]
    end

    subgraph IngestionPlane["Async Ingestion & Orchestration"]
        Worker["ChronoGraph Async Worker (Queued Uploads, Connector Backfills, Re-indexing)"]
        Airflow["Apache Airflow 2.10 (Scheduled Connector & Quality DAGs -> Triggers API/Worker)"]
        SaaS["Slack / GitHub / Jira APIs (Per-Target Watermarks & Incremental Upsert)"]
    end

    Gateway <--> PG
    Gateway <--> Redis
    Gateway <--> Neo4j
    Gateway <--> AIGateway
    Gateway -->|"Enqueue Job"| Redis
    Redis --> Worker
    Worker <--> PG
    Worker <--> Neo4j
    Worker <--> AIGateway
    Worker <--> SaaS
    Airflow -->|"Dispatch Incremental Runs"| Worker
```

---

## 3. Component Design Decisions

### 3.1 FastAPI Modular Core & Dependency Injection
- Replace module-level globals in `backend/app/main.py` with `lifespan` initialization on `app.state` (`neo4j_driver`, `pg_pool`, `redis_client`, `ai_gateway`, `services`).
- Introduce versioned API routers under `/api/v1/` (keeping `/api/*` aliases during migration for backward compatibility):
  - `routes/health.py` (`/api/health`, `/api/ready`, `/metrics`)
  - `routes/investigations.py` (`/api/query`, `/api/query/stream`, `/api/conversations*`, `/api/summarize`)
  - `routes/ingestion.py` (`/api/ingest/records`, `/api/ingest/upload`, `/api/jobs/{job_id}`)
  - `routes/connectors.py` (`/api/connectors*`)
  - `routes/graph_explore.py` (`/api/graph*`, `/api/timeline`, `/api/sources*`, `/api/analytics`)
  - `routes/admin.py` (`/api/settings*`, `/api/audit-logs`)
- Add `GraphStore.write_extraction` single-transaction `execute_write` `UNWIND` batching and remove synchronous writes to `LocalGraphStore` whenever Neo4j is primary (`demo_mode=False`).

### 3.2 Operational Persistence Migration (Replacing Monolithic JSON Files)
Replace synchronous local JSON files with Alembic-versioned PostgreSQL tables (separate `chronograph` database or schema alongside Airflow metadata DB):
- `conversations` & `conversation_messages` (indexed by `(tenant_id, user_id, session_id, created_at)`; citations linked by normalized `source_ids` rather than duplicating full 10 KB `evidence` blobs per turn).
- `connector_watermarks` (`(tenant_id, provider, target_scope)` storing per-Slack-channel / per-GitHub-repo / per-Jira-project `cursor`, `last_sync_at`, `etag`, and `last_error`).
- `ingestion_jobs` & `ingestion_job_errors` (`job_id`, `status`, `progress`, `records_received`, `records_valid`, `records_updated`, `records_skipped`).
- `runtime_settings` (persisted AI model/mode config surviving container restarts across replicas).
- `audit_logs` (append-only actor, tenant, action, target `source_id`/`provider`, IP, request ID, timestamp).

### 3.3 Bitemporal Knowledge Graph & Hybrid Retrieval (Neo4j 5)
1. **Schema & Multi-Tenant Partitioning:**
   - Every `:Source`, `:Entity`, and `:IngestionRun` carries `tenant_id` (plus `acl_principals` / `visibility` tag synced from private vs. public Slack channels / GitHub repo access / Jira project permissions).
   - Unify `canonical_key = "{tenant_id}:{entity_type}:{canonical_name_lower}"` with Neo4j Full-Text Lucene Index (`CREATE FULLTEXT INDEX source_text_ft`) and Neo4j Vector HNSW Index (`CREATE VECTOR INDEX source_embedding_vec`) on `:Source` chunks + `:Entity` descriptions.
2. **True Bitemporal Relationships (`valid_from`, `valid_to`, `tx_from`, `SUPERSEDED_BY`):**
   - Preserve assertion timestamp (`tx_from` / `timestamp`) AND state validity window (`valid_from`, `valid_to`). When an extraction writes `(GCP)-[:REPLACED]->(AWS)` or transitions status in Jira (`In Review` → `Approved`), link supersession edges or close `valid_to` on superseded active state relationships while never deleting historical edges.
3. **Hybrid Retrieval Pipeline:**
   - **Step A (Query Planner + ACL Context):** Accepts explicit `as_of`, `start_date`, `end_date`, `scope_entities`, `source_types` in `QueryRequest`; resolves entities dynamically against Neo4j Full-Text + Entity Catalog (removing hardcoded `_KNOWN_ENTITIES`).
   - **Step B (3-Channel Recall + RRF Fusion):**
     1. Entity-anchored 1-to-2 hop graph neighborhood traversal within tenant & time bounds.
     2. Neo4j Full-Text Lucene search (replacing O(N) `CONTAINS` scan).
     3. Dense vector similarity search (`source_embedding_vec` via local `nomic-embed-text` / cluster embeddings).
   - **Step C (Chronological & Subject Gate):** Fuse scores via Reciprocal Rank Fusion (RRF), enforce subject/date grounding gate (`_evidence_supports_subject`), sort final top-K chronologically, and surface structured graph paths (`get_node_neighborhood` fixed to return actual `neighbors`).
4. **Connector Incremental Reconciliation:**
   - Track `content_hash` + `external_updated_at` on `:Source`. When an updated PR review/comment or Jira transition changes `content_hash` for an existing `source_id`, perform an idempotent re-extraction & source-scoped relationship replacement (`DELETE` prior edges where `rel.source_id = $source_id` inside the same `execute_write` transaction before `MERGE`ing updated triples).

### 3.4 Pluggable AI Infrastructure & Evaluation
- Define `LLMProvider` and `EmbeddingProvider` protocols in `backend/app/ai/providers.py`:
  - `OllamaProvider` (local dev/air-gapped via `llama3.2:3b` + `nomic-embed-text`).
  - `OpenAICompatibleProvider` (enterprise vLLM, TGI, LiteLLM, Azure/Private cluster via `BASE_URL` + TLS + Bearer key).
- Wrap all inference calls with bounded retry + jitter (`tenacity`), semaphore concurrency limits (`MAX_CONCURRENT_LLM_CALLS`), single-pass JSON schema extraction (eliminating unguarded double calls on timeouts), and circuit-breaker fallback to grounded heuristic synthesis.
- Embed offline evaluation (`backend/evals/run_eval.py`) running curated forensic scenarios and measuring Retrieval Recall@K, Chronological Order Accuracy, Out-of-Scope Rejection Rate (`100%` target), Citation Precision, and Claim Faithfulness.

### 3.5 Security, Multi-Tenancy & Enterprise Auth
- Authenticate browser sessions via **Next.js BFF + OIDC/SAML IdP (Okta / Entra ID / Keycloak)** issuing `HttpOnly; Secure; SameSite=Lax` cookies; backend FastAPI verifies short-lived RS256 JWTs (`python-jose` / `PyJWT` with JWKS cache) plus optional service-to-service API keys (`X-API-Key` for Airflow/CLI automation).
- Enforce RBAC scopes: `viewer` (read graph/sources/ask queries within permitted ACLs), `analyst` (manage own sessions, export citations), `ingestor` (upload/trigger connectors), `admin` (settings, audit logs, tenant management).
- Enforce CSP, HSTS (behind TLS ingress), CORS allowlist, Redis-backed sliding-window rate limiting per `(tenant_id, user_id, route_tier)`, and startup secret validation rejecting default `chronograph_dev_password` when `APP_ENV=production`.

### 3.6 Frontend Enterprise Workspace
- Refactor `frontend/app/page.tsx` single-component switcher into proper **Next.js App Router** routes: `/`, `/chat`, `/chat/[sessionId]`, `/graph`, `/timeline`, `/sources`, `/sources/[sourceId]`, `/analytics`, `/settings` (with shared persistent sidebar shell and URL query parameters).
- Fix `api.ts` auth consistency & `AbortController` + 300ms debounced filters across Graph/Timeline/Sources, pass `useLlm` properly on uploads and connector syncs, replace `<div onClick>`/`<article onClick>` with semantic `<button>` / accessible listbox roles, integrate lightweight Markdown rendering (`react-markdown` / sanitized AST without `dangerouslySetInnerHTML`) + click-to-scroll citations, and adopt ELK/Dagre collision-free hierarchical graph layout with node clustering above 75 nodes.

### 3.7 DevOps, Observability & SRE Targets
- **CI/CD (`.github/workflows/ci.yml`):** Automated gates on PRs/main for backend (`ruff`, `mypy`, `pytest` unit + ephemeral Neo4j 5 service container integration), frontend (`eslint`, `tsc --noEmit`, `jest`, `next build`, Playwright E2E), security (`gitleaks`, `pip-audit`/OSV, `npm audit`, `trivy`), and Docker multi-stage build verification.
- **Observability:** Structured JSON logs (`structlog` + `X-Request-ID`), OpenTelemetry instrumentation (`fastapi`, `httpx`, `neo4j`, `sqlalchemy`), Prometheus `/metrics` endpoint (`http_request_duration_seconds`, `graphrag_retrieval_duration_seconds`, `llm_tokens_generated_total`, `connector_sync_records_total`).
- **Backup & Recovery:** Scheduled `neo4j-admin database dump` and `pg_dump` CronJobs / container scripts with tested restore verification (`RPO <= 1 hour` for Postgres, `RPO <= 24 hours` for Neo4j rebuildable from `:Source`/connectors; `RTO <= 30 minutes`).

---

## 4. Hardware-Calibrated Performance SLO Targets

| Workload Dimension | Current Local Dev Baseline (16 GB WSL2 + Host Ollama 3B) | Phase 3+ Target (Containerized Postgres + Neo4j Indexes + Hybrid Search) | Production Cluster Target (32+ GB RAM, GPU vLLM / Managed Neo4j) |
| --- | --- | --- | --- |
| Corpus Scale | 26 synthetic records (24–119 nodes) | Up to 25,000 records / 250k edges | 500,000+ records / 5M+ edges |
| Graph Retrieval (`p95`) | Unindexed full scan (<100ms at 26 recs) | **< 250 ms** (Full-Text + Vector + 2-hop) | **< 350 ms** across 500k records |
| `/api/graph` Render Query (`p95`) | Live `nx` community recompute per call | **< 200 ms** (cached/precomputed communities, capped 150 top-degree nodes) | **< 250 ms** with server clustering |
| End-to-End Query First Token (`TTFT`) | 1–4s warm Ollama 3B (cold start >15s) | **< 2.0 s** (async warmup + SSE metadata first) | **< 600 ms** (vLLM continuous batching) |
| Bulk Ingestion Throughput | Synchronous loop (~0.2–2 rec/sec with LLM) | **>= 10–30 rec/sec** async batched (`UNWIND` + bounded worker pool) | **>= 100+ rec/sec** horizontally scaled workers |
| Connector Sync Reliability | Drops updated PRs/Jira tickets | **100%** update reconciliation via `content_hash` + per-target cursors | Zero skipped updates + automatic DLQ replay |
