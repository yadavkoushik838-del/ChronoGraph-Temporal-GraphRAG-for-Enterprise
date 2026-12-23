# ChronoGraph Phase 3.6A — Independent SRE & Production Readiness Audit

- **Audit Date:** 2026-12-22
- **Auditor Role:** Independent Principal Site Reliability Engineer, Cloud Architect & Enterprise Security Auditor
- **Baseline Commit (`HEAD` == `origin/main`):** `ef31ce305134c722a7ca5d4f8e738eaf67122bf3` (`main`)
- **Latest Code Fix Commit (`28c1ae3`):** `28c1ae31367c71fe766e94579623a28c0721f7a9`
- **CI Baseline Run (`ef31ce3`):** [GitHub Actions Run `51002629764`](https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise/actions/runs/51002629764) (`5/5` jobs `success`)
- **Strict Scope:** Read-only engineering & operational audit. Zero source code, configuration, migration, workflow, test, or existing documentation files were modified.

---

## 1. Executive Summary

ChronoGraph (`ef31ce3`) delivers strong **application-level** engineering foundations across enterprise bitemporal GraphRAG, multi-tenant SQL control-plane persistence (PostgreSQL 16 + Alembic `0001`..`0005`), OIDC/RBAC security guards, transactional Neo4j `UNWIND` batching, durable `FOR UPDATE SKIP LOCKED` async workers, and fail-closed production startup checks. All five automated CI suites (`Backend Lint/Unit`, `PostgreSQL 16 Live`, `Neo4j 5 Live`, `Frontend Build/Test`, and `Gitleaks/Compose`) passed cleanly on `ef31ce3`.

However, from a **production SRE, scalability, disaster recovery, and cloud operations** perspective, ChronoGraph is currently **architected as a single-host / single-worker deployment** rather than a horizontally scalable, fault-tolerant multi-replica SaaS service. No load/stress benchmarks, chaos tests, or live backup-restore drills have been executed. Deploying straight to multi-user internet production without addressing PostgreSQL readiness checks, multi-worker coordination (rate limiting, metrics, circuit breakers, embedded workers), TLS termination, automated backup/PITR, and container vulnerability scanning carries unacceptable availability and operational risk.

**Overall Production-Readiness Verdict:** **NOT READY FOR UNATTENDED PRODUCTION** (Approved only for **Controlled Staging & Single-Instance Load Testing** after P0 fixes, primarily **P0-REL-01**: `/api/ready` PostgreSQL probe gap and **P0-SEC-01**: TLS/ingress + Keycloak `start-dev`/H2 replacement).

---

## 2. Architecture Assessment

### 2.1 Topology Observed (`docker-compose.yml`, `backend/Dockerfile`, `frontend/Dockerfile`)
- **Runtime Topology (`docker-compose.yml`):**
  - Core stack: `neo4j:5` (`1280m` mem limit, single node), `postgres:16-alpine` (`512m` mem limit, single node), `backend` (FastAPI/Uvicorn single worker, `1536m`), `frontend` (Next.js `15.5.31` SSR/static server on Node `22-alpine`, `768m`).
  - Optional profiles: `with-ollama` (`ollama/ollama:latest`), `with-airflow` (`postgres:15-alpine`, `airflow-init`, `airflow-webserver`, `airflow-scheduler` using `LocalExecutor`), `with-keycloak` (`quay.io/keycloak/keycloak:26.0` in `start-dev` + embedded H2 file DB), `with-worker` (standalone `python -m app.workers.cli`, `1024m`).
  - Ports bind safely to `${CHRONOGRAPH_BIND_HOST:-127.0.0.1}` by default.
- **Architectural Strengths (`VERIFIED`):**
  - Clean FastAPI lifespan & `ServiceContainer` (`app.state.services`) with ordered shutdown draining (`backend/app/main.py:44-103`, `backend/app/services/container.py:182-341`).
  - Fail-closed production config validation (`validate_runtime_security()` in `container.py:368-419`): blocks `AUTH_MODE=dev_bypass`, weak `CHRONOGRAPH_API_KEY`, default `NEO4J_PASSWORD`, wildcard `CORS_ORIGINS`, plaintext HTTP OIDC endpoints, and implicit/explicit SQLite URLs.
  - PostgreSQL durable worker queue with atomic `FOR UPDATE SKIP LOCKED` claiming, lease expiration recovery, exponential backoff, and dead-letter queue (`backend/app/workers/store.py:254-354`).
  - Provider-independent `AIGateway` with per-provider circuit breaker, bounded retries, quota enforcement, and deterministic offline fallback (`backend/app/ai_gateway/gateway.py`).
- **Architectural Limits (`VERIFIED`):**
  - **Single-process assumptions everywhere:** `SlidingWindowRateLimiter`, `MetricsRegistry`, `CircuitBreaker`, `OllamaClientManager._models_cache`, `settings_lock`/`update_runtime_settings()`, and default `WORKER_EMBEDDED_ENABLED=true` (`backend/app/config.py:79`) are all process-local (`docs/OPERATIONS_RUNBOOK.md:252`).
  - **No shared distributed coordination layer:** Zero Redis/Valkey cache, rate-limiter, or pub/sub; zero PgBouncer connection pooler; zero Kubernetes/Helm/Terraform IaC; zero reverse proxy/TLS termination layer.

---

## 3. Reliability Findings

| ID | Finding & Evidence | Status | Severity |
| --- | --- | --- | --- |
| **REL-01** | **`/api/ready` and `/api/health` do not probe PostgreSQL connectivity.** `build_health_report()` (`backend/app/services/investigation_service.py:70-245`, `backend/app/api/routes_health.py:120-146`) only checks `graph_store` (Neo4j) and `ollama_manager` (Ollama). If PostgreSQL 16 stops or exhausts connections, `/api/ready` still returns HTTP `200` (`ready: true`) while RBAC, OIDC user resolution, token revocation, conversations, quotas, investigations, and job queues fail. | `VERIFIED` | **P0** |
| **REL-02** | **Docker container `HEALTHCHECK` probes `/api/health` (cached liveness) rather than `/api/ready`.** Both `backend/Dockerfile:31-32` and `docker-compose.yml:77-78` probe `/api/health` (`probe_dependencies=False`), so `frontend`, `airflow-*`, and `worker` `depends_on: condition: service_healthy` transitions pass even if Neo4j/Ollama/Postgres readiness has degraded (`?allow_demo=true` or non-probing `/health`). | `VERIFIED` | **P1** |
| **REL-03** | **PostgreSQL SQLAlchemy pool parameters are hardcoded & unguarded for multi-process scaling.** `create_control_plane_engine()` (`backend/app/db/database.py:143-148`) hardcodes `pool_size=10, max_overflow=20` (`30` conns/process) with no configurable env tuning, no `pool_recycle`, no `pool_timeout` override, and no server `connect_timeout`/`statement_timeout`. Running `backend` + `worker` + `airflow` + multiple API replicas risks exhausting PostgreSQL `max_connections=100` without PgBouncer. | `VERIFIED` | **P1** |
| **REL-04** | **`worker` Compose profile leaves `WORKER_EMBEDDED_ENABLED=true` default active on `backend`.** `docker-compose.yml:56-70` omits `WORKER_EMBEDDED_ENABLED: "false"` on `backend`, whereas `worker` sets `WORKER_EMBEDDED_ENABLED: "false"` on itself (`line 311`) and `settings.worker_embedded_enabled` defaults to `True` (`config.py:79`). Unless `.env` sets `WORKER_EMBEDDED_ENABLED=false` (`.env.example:33`), starting `--profile with-worker` runs duplicate worker loops inside `backend`. | `VERIFIED` | **P1** |
| **REL-05** | **Multiple replicas racing `alembic upgrade head` on container start & missing graceful Uvicorn flag.** `backend/docker-entrypoint.sh:39-44` runs `alembic upgrade head` on every `backend` boot without an init-job or PostgreSQL advisory lock, and `backend/Dockerfile:35` does not pass `--timeout-graceful-shutdown` matching `SHUTDOWN_TIMEOUT_SECONDS` (`5.0s`) and Compose `stop_grace_period: 20s`. | `VERIFIED` | **P2** |
| **REL-06** | **Neo4j driver lacks pool cap / Cypher query timeouts and risks silent demo split-brain.** `GraphStore._connect()` (`backend/app/graph/neo4j_store.py:108-113`) sets `connection_timeout=1.2, connection_acquisition_timeout=1.5` (tight under load spikes) with default unlimited transaction/query execution time and no `max_connection_pool_size` cap. On transient Bolt drop, methods delegate to per-container `LocalGraphStore` (`graph_state.json`), which diverges from Neo4j across restarts/replicas. | `VERIFIED` | **P1** |
| **REL-07** | **Airflow DAG overlaps, XCom bloat, and unguarded synthetic ingestion.** `airflow/dags/chronograph_ingestion_dag.py:322-351` schedules `@hourly` without `max_active_runs=1`, passes the full dataset array via XCom (`task_load_sources`), and shares `/app/state` (`connector_state.json`) across `backend` and Airflow containers without a cross-container file lock (`docs/OPERATIONS_RUNBOOK.md:253`). Also `worker/cli.py:34-47` omits `ai_gateway` and `evaluation_store` arguments when constructing its `WorkerRunner` (`run_evaluation` and AI gateway routing differ from `ServiceContainer`'s `WorkerRunner`!). | `VERIFIED` | **P1** |
| **REL-08** | **Liveness `/api/live`, graceful drain, retry/circuit breaker, and `BackgroundJobStore` DLQ mechanics work as designed.** `/api/live` does zero blocking I/O (`routes_health.py:80-97`), `try_begin_operation`/`begin_shutdown`/`ServiceContainer.close` cleanly drains requests (`container.py:182-341`), `AIGateway` enforces circuit breakers + bounded retries (`gateway.py:50-190`), and `BackgroundJobStore` implements `SKIP LOCKED`, leases, retries, and `dead_letter` (`workers/store.py:254-354`). | `VERIFIED` | **Info** |

> **Critical Code Discrepancy Caught in Audit (`REL-07`):** In `backend/app/workers/cli.py:34-47`, standalone `run_standalone_worker()` instantiates `WorkerRunner(...)` **without** passing `ai_gateway=services.ai_gateway` or `evaluation_store=services.evaluation_store`, unlike `ServiceContainer.__post_init__` / `build_services()` (`container.py:143-154, 494-505`). Therefore standalone `--profile with-worker` workers lack shared `ai_gateway` circuit-breaker/metering integration and `evaluation_store` for `run_evaluation` jobs!

---

## 4. Performance and Scalability Findings

| ID | Finding & Evidence | Status | Severity |
| --- | --- | --- | --- |
| **PERF-01** | **Process-local scaling ceiling (`--workers 1` constraint).** FastAPI runs a single `uvicorn` worker (`backend/Dockerfile:35`). Because `SlidingWindowRateLimiter`, `MetricsRegistry`, `CircuitBreaker`, `OllamaClientManager._models_cache`, `update_runtime_settings()`, and `local_store` (`graph_state.json`) live in process memory (`docs/OPERATIONS_RUNBOOK.md:252`), horizontal scaling behind a load balancer causes split rate limits, fragmented metrics, inconsistent settings, and stale caches. | `VERIFIED` | **P1** |
| **PERF-02** | **Per-call `httpx.Client` construction without HTTP keep-alive connection pooling.** `OpenAICompatibleProviderAdapter` (`backend/app/ai_gateway/providers.py:275-278, 347-350`) and `OllamaClientManager.list_models()` (`backend/app/extraction/ollama_client.py:93`) open and close a new `httpx.Client` on every request instead of reusing a persistent pooled client (paying full TCP/TLS handshake latency on each LLM/embedding call), and `OpenAICompatibleProviderAdapter.stream_chat` buffers the full response synchronously before yielding tokens (`lines 327-335`). | `VERIFIED` | **P2** |
| **PERF-03** | **Synchronous blocking endpoints & threadpool saturation risk.** FastAPI routes (`routes_query.py`, `routes_ingestion.py`, `routes_graph.py`) are mostly sync `def` functions running in AnyIO's default 40-thread worker pool while heavy LLM/Neo4j/analytics work holds threads synchronously; additionally `OllamaProviderAdapter.chat_completion` spawns a new `ThreadPoolExecutor(max_workers=1)` on every LLM call (`providers.py:93`). | `VERIFIED` | **P2** |
| **PERF-04** | **No Graph/API response caching and unbounded in-memory file buffering on upload.** `ingest_upload` (`routes_ingestion.py:208-210`) reads full upload bytes into memory before rejecting `> 5MB`, and repeated `/api/analytics` calls recompute full graph analytics (`routes_graph.py:198`) without TTL caching. `GET /api/metrics` and `/api/analytics` are uncached under concurrent pollers. | `VERIFIED` | **P2** |
| **PERF-05** | **Frontend `apiFetch` lacks default request timeouts and SSR caching controls.** `frontend/lib/api.ts:64-85` uses `fetch()` without `AbortSignal.timeout()` unless callers pass a signal, risking hung UI pending states during backend stalls. | `VERIFIED` | **P3** |
| **PERF-06** | **Neo4j `1280m` container cap & SQLite dev fallback bottlenecks.** `docker-compose.yml:7-12` caps `neo4j` at `1280m` (`512m` heap, `256m` pagecache), `postgres` at `512m`, and `backend` at `1536m`. SQLite `BEGIN IMMEDIATE` serialization (`database.py:137-140`) is strictly single-node dev/test only. | `VERIFIED` | **P2** |
| **PERF-07** | **Throughput, concurrency, CPU/RAM under load, and live Ollama/Neo4j latency benchmarks are absent.** Aside from offline unit evaluation timing (`chronograph_core_forensics_v1`: `mean_latency_ms: 59.54`, `p95_latency_ms: 80.75` recorded offline on `backend/evals/baseline_report_v1.json`), **zero sustained concurrent load benchmarks** (`RPS`, `p95`/`p99` API latency, DB pool wait, Neo4j traversal latency under >10k nodes, or GPU/CPU Ollama throughput) exist. | `NOT TESTED` | **P1** |

---

## 5. Disaster Recovery Findings

| ID | Finding & Evidence | Status | Severity |
| --- | --- | --- | --- |
| **DR-01** | **Manual backup procedures documented ONLY for Neo4j and `backend_state`; NO PostgreSQL 16 backup/restore runbook.** `docs/OPERATIONS_RUNBOOK.md` sections 3 & 4 document `neo4j-admin database dump/load` (requiring full write stop) and `backend_state` tarballs, **but contain zero `pg_dump`/`pg_restore` or WAL/PITR procedure for `postgres_data`** (control-plane identities, RBAC memberships, conversations, jobs, AI quotas, investigations, evals) nor for `keycloak_data` / `airflow_db_data`! | `NOT IMPLEMENTED` | **P0** |
| **DR-02** | **No automated scheduled backups, off-host replication, backup encryption, or retention policy.** Zero cron jobs, sidecars, pgBackRest/Barman WAL archiving, S3/object-storage upload targets, KMS/GPG encryption, or retention TTLs exist anywhere in Compose or scripts. | `NOT IMPLEMENTED` | **P1** |
| **DR-03** | **No defined or tested RPO / RTO targets; zero backup-restore drills executed.** Neither `docs/OPERATIONS_RUNBOOK.md` nor Phase 3 specs establish numeric RPO/RTO SLAs, and restore commands in the runbook remain unexecuted/unverified in automated CI or staging drills. | `NOT TESTED` | **P1** |
| **DR-04** | **Cross-store backup skew risk (PostgreSQL vs Neo4j).** Control-plane tables (`connector_watermarks`, `background_jobs`, `source_embeddings`, `investigations`) live in PostgreSQL while graph nodes/edges/`:IngestionState` live in Neo4j. Non-synchronized cold snapshots risk watermark/graph drift (`cursor` ahead of Neo4j nodes or vice versa). | `PARTIALLY VERIFIED` | **P2** |
| **DR-05** | **Worker & ingestion crash recovery works cleanly after single-host restart.** Startup `recover_incomplete_ingestions()` + `BackgroundJobStore` lease expiration reclaims stalled `"running"` jobs automatically after restart (`main.py:52-57`, `workers/store.py:268-271`), verified by unit and live PostgreSQL tests. | `VERIFIED` | **Info** |

---

## 6. Observability Findings

| ID | Finding & Evidence | Status | Severity |
| --- | --- | --- | --- |
| **OBS-01** | **Structured JSON logging, `correlation_id` propagation, and `RedactingLogFilter` are strong.** Single-line JSON logs, regex + runtime secret redaction (`RedactingLogFilter`, `sanitize_log_value`, `redact_secrets`), and `X-Correlation-ID` response headers + `BackgroundTaskManager` propagation are implemented and unit-tested (`backend/app/observability.py:122-370`, `main.py:131-206`). | `VERIFIED` | **Info** |
| **OBS-02** | **Prometheus metrics endpoint exists, but Prometheus/Grafana/Alertmanager infrastructure and alerting rules are absent.** `GET /api/metrics?format=prometheus` renders HTTP/ingestion/connector/query/AI/background counters + histograms (`routes_health.py:149-179`, `observability.py:387-603`), but there is no Prometheus server, Grafana dashboard JSON, Alertmanager config, SLO burn alerts, queue-backlog alert, or DLQ spike alert in the repo. | `NOT IMPLEMENTED` | **P1** |
| **OBS-03** | **No distributed tracing across FastAPI -> Worker -> PostgreSQL -> Neo4j -> Ollama/Connectors.** Although `opentelemetry-api==1.46.1` is installed transitively in `.venv`, it is never imported or instrumented in `backend/app/`. Only `X-Correlation-ID` links logs in-process; SQLAlchemy/Neo4j/HTTPX/Airflow spans do not emit OTLP traces. | `NOT IMPLEMENTED` | **P2** |
| **OBS-04** | **No external error-tracking / crash aggregation backend.** Unhandled exceptions rely on stderr container logs (`TRACE_SUMMARY` truncated to `1000` chars) and an in-memory `deque(maxlen=20)` (`_recent_failures`); zero Sentry/OpenTelemetry/log-shipper integration exists. | `NOT IMPLEMENTED` | **P2** |
| **OBS-05** | **Tenant-aware observability relies on SQL `ai_usage_events`/`audit_events`, NOT Prometheus labels.** `MetricsRegistry` intentionally avoids `org_id`/`workspace_id` labels to keep cardinality low (`observability.py:388`); per-tenant observability requires querying SQL tables (`AIUsageMeterStore`, `AuditLogStore`), and there is no tenant-scoped operational dashboard or anomaly alerting. | `PARTIALLY VERIFIED` | **P2** |
| **OBS-06** | **Log redaction caveat on non-standard PII fields.** `RedactingLogFilter` scrubs known secret keys/patterns (`_SENSITIVE_KEY_EXACT`, bearer/API tokens, private keys, `email`, `phone`), though raw user question text (`QueryRequest.question`) or unkeyed error substrings passed via external library exceptions must still be guarded if strict PII redaction in logs is required by compliance. | `PARTIALLY VERIFIED` | **P3** |

---

## 7. Security Findings

| ID | Finding & Evidence | Status | Severity |
| --- | --- | --- | --- |
| **SEC-01** | **No TLS / HTTPS termination anywhere in deployment stack.** `docker-compose.yml` exposes plain HTTP on `backend:8000`, `frontend:3000`, `airflow-webserver:8080`, and `keycloak:8180`, plus unencrypted `bolt://neo4j:7687` and unencrypted Postgres DSN (`sslmode` unset). No Caddy/Nginx/Traefik TLS reverse proxy, HSTS header, or Bolt TLS config exists. Additionally, Compose does not configure Uvicorn `--proxy-headers` or trusted-proxy `X-Forwarded-For` parsing for `SlidingWindowRateLimiter` (`security.py:297`). | `NOT IMPLEMENTED` | **P0** |
| **SEC-02** | **Keycloak Compose profile runs in non-production dev mode (`start-dev`, H2 DB, HTTP enabled).** `docker-compose.yml:268-286` runs `start-dev --import-realm` with `KC_HTTP_ENABLED=true`, `KC_HOSTNAME_STRICT=false`, and embedded H2 (`keycloak_data:/opt/keycloak/data/h2`) rather than PostgreSQL-backed Keycloak `start` with TLS. | `VERIFIED` | **P1** |
| **SEC-03** | **Frontend (`frontend/`) has 2 production npm vulnerabilities (`1 moderate`, `1 high`) and 6 total (`1 moderate`, `5 high`), plus missing security headers & OIDC login UI.** Live `npm audit --omit=dev` on `2026-12-22` reported **`postcss <=8.5.22` (`high`, 4 advisories: `GHSA-qx2v-qp2m-jg93`, `GHSA-6g55-p6wh-862q`, `GHSA-fxqj-rqcc-2cmp`, `GHSA-r28c-9q8g-f849`)** transitive inside `next@15.5.31` (`moderate`), remediable only by breaking major upgrade to `next@16.5.3`. Dev dependencies add `parse5`/`jsdom` (`GHSA-wp8c-jm64-5g84`). Also `frontend/next.config.ts:1-3` sets zero CSP/HSTS/frame-ancestors headers, and `frontend/lib/api.ts` implements only `X-API-Key` (`sessionStorage`) without a browser OIDC PKCE flow. | `VERIFIED` | **P1** |
| **SEC-04** | **Python CVE scanning and container image vulnerability/SBOM scanning missing in CI.** CI runs `pip check` (`No broken requirements found.` locally too) and `gitleaks-action@v2`, **but runs zero `pip-audit`, `safety`, `Trivy`, `Grype`, or `hadolint` checks**, and `backend/requirements.txt` uses open `>=` lower bounds without hash-locked lockfiles (`uv.lock`/`pip-compile` hashes). Python packages (`fastapi 0.168.0`, `PyJWT 2.15.1`, `cryptography 51.0.1`, etc.) were not CVE-audited locally (`pip-audit` not installed in `.venv`). | `NOT TESTED` / `NOT IMPLEMENTED` | **P1** |
| **SEC-05** | **Authentication, RBAC, anti-spoofing, and SQL/Neo4j tenant isolation controls are strong (`Phase 3.3A`-`3.5`).** `validate_runtime_security()` fails closed in production (`container.py:368-419`), `reject_forged_client_headers()` blocks spoofed tenant/role headers (`security.py:69-85`), `IdentityStore`/`OIDCAuthenticator` enforces issuer + `tid` + Postgres `revoked_tokens`, `hmac.compare_digest` is used for API keys, non-root `chronograph` / `airflow` users run all containers, and `Gitleaks` + `.gitignore` guard secrets. | `VERIFIED` | **Info** |
| **SEC-06** | **Rate limiting is process-local and omits graph/read/auth routes; Airflow uses default secret fallback.** `SlidingWindowRateLimiter` (`security.py:288-323`) protects mutation/query/AI/eval routes, but **omits** `routes_graph.py` (`/api/graph`, `/api/graph/node/{id}`, `/api/timeline`, `/api/sources*`, `/api/analytics`), `routes_auth.py`, `routes_jobs.py` `GET` routes, and `routes_health.py` `/settings`. In `docker-compose.yml:181`, `AIRFLOW__WEBSERVER__SECRET_KEY` falls back to `chronograph_dev_airflow_secret` if unset, and `backend/Dockerfile:25` sets `/app/state` permissions to `chmod 1777` (sticky world-writable inside container for shared Airflow/backend UID compatibility). | `VERIFIED` | **P2** |
| **SEC-07** | **Default setting `MULTI_TENANT_DATA_PLANE_ENABLED=true` opens GraphStore tenant partitioning by default.** While `Neo4j` schema uses `org_id`/`workspace_id` scoped constraints (`schema.py:49-68`), verify multi-org Neo4j graph isolation regression tests (`test_phase3_3_graph_isolation.py` + `test_neo4j_live.py`) cover every new Phase 3.4/3.5 Cypher path before enabling multi-org tenants in production; additionally `.env.example` sets `MULTI_TENANT_DATA_PLANE_ENABLED=true` without documenting staging gate criteria. | `PARTIALLY VERIFIED` | **P2** |

---

## 8. Load-Testing Readiness Assessment

**Verdict:** **CONDITIONALLY READY FOR CONTROLLED SINGLE-HOST STAGING LOAD TESTING ONLY** — **NOT READY** for multi-worker or unattended production load testing until **REL-01** (`/api/ready` PostgreSQL check), **REL-03** (pool sizing + statement timeouts), and **REL-04** (`WORKER_EMBEDDED_ENABLED=false` when external worker active) are configured.

### 8.1 Recommended Controlled Test Scenarios (k6 / Locust in Staging)
1. **Scenario A — Read & Forensic Exploration Mix (60% traffic):** `GET /api/live`, `GET /api/graph`, `GET /api/timeline`, `GET /api/investigations`, `GET /api/sources/{id}` across 2 seeded tenants.
2. **Scenario B — Hybrid Temporal GraphRAG Query & Streaming (25% traffic):** `POST /api/query` (`hybrid`, `as_of`, `tx_as_of`) and `POST /api/query/stream` (SSE) against warm heuristic/deterministic mode and separately against live `Ollama` / `openai_compatible`.
3. **Scenario C — Async Ingestion & Worker Contention (10% traffic):** `POST /api/ingest/records?async_mode=true` (`20–50` records/batch with `idempotency_key` deduplication) + `GET /api/jobs/{id}` polling under `with-worker` (`concurrency=2..4`).
4. **Scenario D — Optimistic Concurrency & Quota Guard (5% traffic):** Concurrent `PATCH /api/investigations/{id}` (`409 Conflict` check), concurrent `POST /api/ai/quota` exhaustion (`429 QuotaExceeded`), and `POST /api/evaluations/run?async_mode=true`.

### 8.2 Target Concurrency, Throughput & Latency SLOs (Single-Node Baseline)
> *Note: Baseline limits below are **staging pass/fail targets to measure first** (not observed measurements, as no load test has been executed).*
- **Concurrent Virtual Users (VUs):** Ramp `10 -> 25 -> 50` sustained VUs for `15 min` (heuristic/cache reads) and `5 -> 10 -> 20` VUs for live LLM queries (bounded by Ollama GPU/CPU serialization).
- **Throughput Targets:** `>= 25 RPS` sustained mixed read/query traffic (heuristic mode); `>= 100 RPS` on lightweight `/api/live` & DB-backed metadata endpoints.
- **Latency Targets:**
  - Read / Graph / Investigation CRUD: `p95 <= 300 ms`, `p99 <= 750 ms`
  - Hybrid Retrieval Query (heuristic synthesis): `p95 <= 1,200 ms`, `p99 <= 2,500 ms`
  - Live LLM (`llama3.2:3b`) Query Time-to-First-Token (SSE): `p95 <= 4,000 ms`, total completion within `AI_REQUEST_TIMEOUT_SECONDS` (`60s`).

### 8.3 Mandatory Failure Injection Scenarios (Controlled Chaos)
1. **PostgreSQL pause/restart (`docker compose stop postgres` for 15s):** Verify `/api/ready` flips `503` (currently **FAILS** due to **REL-01**!) and API recovers without stale pool errors.
2. **Neo4j restart under worker backlog:** Verify `:IngestionState` stays retryable, no partial data corrupts graph, and workers recover cleanly after Bolt reconnects.
3. **Ollama killed/blackholed:** Verify `CircuitBreaker` trips cleanly within `ai_circuit_failure_threshold=3` without tying up request threads past `ai_request_timeout_seconds`, falling back cleanly.
4. **Worker `SIGTERM` mid-job:** Verify `stop()` releases leases (`release_worker_jobs`) cleanly within `stop_grace_period=20s` and another worker resumes safely.

### 8.4 Resource Monitoring & Pass/Fail Criteria
- **Monitor continuously during test:** Container CPU/RAM (`docker stats` against `neo4j 1280m`, `postgres 512m`, `backend 1536m`, `worker 1024m`), PostgreSQL `pg_stat_activity` active/idle/waiting counts, Neo4j heap/GC pauses, AnyIO thread saturation, and `/api/metrics?format=prometheus` (`chronograph_http_request_duration_seconds`, `chronograph_http_errors_total`, `chronograph_ai_latency_seconds`, `chronograph_background_tasks_total`).
- **Hard Pass/Fail Gates:**
  - **PASS:** `< 0.5%` unexpected `5xx` rate (`409`/`429` expected on conflict/quota tests), zero container OOM kills, zero leaked PostgreSQL connections after 2m cooldown, `0` cross-tenant data leaks, zero deadlocked background jobs (`running` stuck past `lease_seconds * 2`).
  - **FAIL:** Any `5xx` > `1%`, OOM kill on `1280m`/`1536m`/`512m` containers, PostgreSQL `QueuePool limit` timeouts, orphaned worker jobs staying stuck, or `/api/ready` falsely reporting `200` during Postgres outage.

---

## 9. Prioritized Findings Summary (`P0` / `P1` / `P2` / `P3`)

| Priority | Count | IDs & Summary |
| --- | --- | --- |
| **P0 (Blocker)** | **3** | **REL-01** (`/api/ready` omits PostgreSQL probe); **DR-01** (missing PostgreSQL `pg_dump`/PITR backup & restore procedure); **SEC-01** (zero TLS/HTTPS reverse proxy, plaintext Bolt/DB, missing `--proxy-headers` / trusted proxy handling). |
| **P1 (High)** | **8** | **REL-02** (Docker HEALTHCHECK hits `/api/health` not `/api/ready`); **REL-03** (hardcoded SQLAlchemy `10+20` pool + missing statement/connect timeouts & PgBouncer); **REL-04** (`backend` leaves embedded worker enabled when `with-worker` runs); **REL-06** (Neo4j missing pool cap/query timeout + local JSON split-brain on drop); **REL-07** (`workers/cli.py` omits `ai_gateway`/`evaluation_store`; Airflow missing `max_active_runs=1` & file lock); **PERF-01** (`--workers 1` ceiling from in-memory limiter/metrics/breaker); **PERF-07** (`NOT TESTED` zero sustained load benchmarks); **DR-02 / DR-03** (no automated/encrypted backups, RPO/RTO or restore drills); **OBS-02** (no Prometheus/Alertmanager/Grafana stack); **SEC-02** (Keycloak `start-dev` + H2); **SEC-03** (`npm audit` 2 prod vulns in Next/PostCSS + missing Next.js CSP/HSTS + no UI OIDC PKCE login); **SEC-04** (CI missing `pip-audit` & container image/Trivy scan + lockfile hashes). *(Grouped into key workstreams above.)* |
| **P2 (Medium)** | **7** | **REL-05** (multi-replica Alembic startup race + Uvicorn `--timeout-graceful-shutdown`); **PERF-02** (per-call `httpx.Client` without keep-alive pooling + fake streaming on OpenAI-compat); **PERF-03** (sync routes & per-call executor overhead); **PERF-04** (unbounded upload buffer before 5MB check + uncached analytics); **PERF-06** (Neo4j `1280m` / PG `512m` tuning headroom); **DR-04** (cross-DB backup skew between PG & Neo4j); **OBS-03 / OBS-04 / OBS-05** (no OpenTelemetry spans, no Sentry/crash aggregator, metrics lack tenant drilldown); **SEC-06 / SEC-07** (rate-limit gaps on graph/auth GETs, Airflow default secret fallback, `/app/state 1777`, multi-org graph rollout gate). |
| **P3 (Low)** | **2** | **PERF-05** (`apiFetch` lacks default request timeout); **OBS-06** (review strict PII filtering on raw user query exceptions/logs). |

---

## 10. Evidence & Affected Files

- **Baseline & CI Verification Executed During Audit (`2026-12-22`):**
  - `git status --short`: clean (`?? docs/PHASE2_INDEPENDENT_REVIEW.md` preserved)
  - `git fetch origin` + `git rev-parse HEAD` / `origin/main`: `ef31ce305134c722a7ca5d4f8e738eaf67122bf3`
  - `pip check` (local `.venv`): `No broken requirements found.`
  - `npm audit --omit=dev` (live registry check): `2 vulnerabilities (1 moderate, 1 high)` (`next` / `postcss`); full `npm audit`: `6 vulnerabilities (1 moderate, 5 high)`.
- **Primary Files Audited:**
  - Deployment & Containers: `docker-compose.yml`, `docker-compose.ollama.yml`, `backend/Dockerfile`, `backend/docker-entrypoint.sh`, `frontend/Dockerfile`, `frontend/next.config.ts`, `airflow/Dockerfile`, `airflow/dags/chronograph_ingestion_dag.py`, `docker/keycloak/chronograph-realm.json`, `.env.example`, `.github/workflows/ci.yml`
  - Backend Runtime & Reliability: `backend/app/config.py`, `backend/app/main.py`, `backend/app/services/container.py`, `backend/app/services/investigation_service.py`, `backend/app/api/routes_health.py`, `backend/app/api/routes_ingestion.py`, `backend/app/api/routes_graph.py`, `backend/app/api/routes_auth.py`, `backend/app/db/database.py`, `backend/app/graph/neo4j_store.py`, `backend/app/graph/schema.py`, `backend/app/workers/store.py`, `backend/app/workers/runner.py`, `backend/app/workers/cli.py`, `backend/app/ai_gateway/gateway.py`, `backend/app/ai_gateway/providers.py`, `backend/app/extraction/ollama_client.py`, `backend/app/observability.py`, `backend/app/security.py`, `backend/app/auth/context.py`, `backend/app/models.py`, `backend/requirements.txt`
  - Frontend & Docs: `frontend/package.json`, `frontend/lib/api.ts`, `docs/OPERATIONS_RUNBOOK.md`, `docs/PHASE3_5_IMPLEMENTATION_REPORT.md`

---

## 11. Recommended Remediation Roadmap (Phase 3.6B Candidate Scope)

### Wave 1 — Pre-Staging / Load-Test Blockers (`P0` + Quick `P1` Fixes)
1. **Fix `/api/ready` PostgreSQL probe (`REL-01`)** and switch Docker `backend` healthcheck (`REL-02`) to a lightweight probe or `ready?allow_demo=false` once dependencies settle; pass `--timeout-graceful-shutdown` in `backend/Dockerfile`.
2. **Fix `workers/cli.py` parity (`REL-07`)** by injecting `ai_gateway=services.ai_gateway` and `evaluation_store=services.evaluation_store`, and set `WORKER_EMBEDDED_ENABLED=false` cleanly in Compose `backend` overrides when `with-worker` runs (`REL-04`).
3. **Make SQLAlchemy/Neo4j pooling & statement timeouts configurable (`REL-03`, `REL-06`)** (`pool_size`, `max_overflow`, `pool_recycle`, `connect_timeout`, `statement_timeout`, `max_connection_pool_size`).
4. **Add automated PostgreSQL `pg_dump` + Neo4j backup/restore runbook & script (`DR-01`)**, plus staging restore drill checklist and documented RPO/RTO SLAs (`DR-03`).

### Wave 2 — Production Hardening & Multi-Replica Architecture (`P0` SEC + `P1`/`P2`)
5. **Add TLS reverse proxy / ingress template (Nginx/Caddy/Traefik) + Next.js security headers (`SEC-01`, `SEC-03`)** with HSTS, CSP, TLS 1.2+, trusted `--proxy-headers`, and Bolt/Postgres TLS options; replace Keycloak `start-dev`/H2 with PostgreSQL-backed production Keycloak profile (`SEC-02`).
6. **Introduce Redis for distributed `SlidingWindowRateLimiter`, shared model cache, and Prometheus/OpenTelemetry observability bundle (`PERF-01`, `OBS-02`, `OBS-03`)** (`prometheus.yml`, Alertmanager SLO rules, Grafana dashboard, OTLP exporter).
7. **Reuse pooled `httpx.Client` instances (`PERF-02`), harden CI with `pip-audit` + `Trivy` (`SEC-04`), harden Airflow (`max_active_runs=1`, stop auto-running synthetic data in prod mode), and plan Major Next.js 16 upgrade cleanly (`SEC-03`)** alongside frontend OIDC PKCE support.
8. **Execute Wave 1 -> run controlled k6/Locust load & chaos benchmark (`Section 8`)** and record actual `p50`/`p95`/`p99`, max VUs, and DR recovery timings before production cutover.

---

## 12. Final Production-Readiness Verdict

| Dimension | Verdict | Classification Summary |
| --- | --- | --- |
| Core Forensic / AI / Tenant Software Correctness | **Strong Baseline** | `VERIFIED` via 116 local backend tests, 8 frontend tests, and 5/5 green CI suites (`ef31ce3`). |
| Reliability & Failover Readiness | **Needs P0/P1 Remediation** | `PARTIALLY VERIFIED` (`/api/ready` misses Postgres; single-worker constraints; `workers/cli.py` missing `ai_gateway`/`evaluation_store`). |
| Performance & Horizontal Scalability | **Single-Host Only / Unbenchmarked** | `NOT TESTED` under sustained load; `VERIFIED` process-local limits (`--workers 1`). |
| Disaster Recovery (Backup/PITR/RTO/RPO) | **Incomplete** | `NOT IMPLEMENTED` for PostgreSQL automation & encryption; `NOT TESTED` for restore drills. |
| Observability & Alerting | **Logs & Metrics API Good; Ops Stack Missing** | `VERIFIED` JSON logs/Prometheus scrape endpoint; `NOT IMPLEMENTED` for Alertmanager, Grafana, and OpenTelemetry tracing. |
| Production Infrastructure Security | **Needs TLS, Scan CI & Keycloak Hardening** | `VERIFIED` strong app RBAC/auth guards; `NOT IMPLEMENTED` TLS ingress/container CVE CI; `2` prod npm vulns (`next`/`postcss`). |

**Gate Decision:** Hold general enterprise production deployment. Approve **Phase 3.6 Remediation (`Wave 1` -> `Controlled Load & Chaos Test` -> `Wave 2`)** cleanly before production launch.
