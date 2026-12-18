# ChronoGraph Operations, Backup & Recovery Runbook

> **Safety & Evidence Notice**: Commands in this runbook are non-destructive unless explicitly marked as **Maintenance Only (Destructive / Overwrites Target)**. Never commit `.env` files, print raw secrets to logs, or run `docker compose down -v` in production.

---

## Verification Scope Matrix

| Area | Status | Notes |
| --- | --- | --- |
| Liveness (`/api/live`, `/api/health`) & Readiness (`/api/ready`) | **Automated + CI Verified** | Verified via unit/API tests (`backend/tests/test_observability_and_ops.py`, `test_rag_and_api.py`), timeout mocks, and Compose health checks. |
| Structured JSON Logging, Correlation IDs & Secret Redaction | **Automated Verified** | Verified via logging/filter/middleware tests across normal, error, connector, and ingestion flows. |
| Lightweight Metrics (`/api/metrics` JSON & Prometheus) | **Automated Verified** | Verified low-cardinality HTTP, ingestion, query, connector, and background task metrics + auth enforcement. |
| Graceful Shutdown, Draining & Cleanup Failure Isolation | **Automated Verified** | Verified active-request draining, HTTP 503 rejection during shutdown, warmup cancellation, and idempotent close. |
| Atomic Local State Persistence & Thread Concurrency | **Automated Verified** | Verified temp-file + `os.replace` writes and concurrent ingestion/store/conversation threads. |
| Neo4j 5 Ingestion & Recovery (`:IngestionState`) | **Live Neo4j Verified (CI & Prior Live Run)** | Executed in GitHub Actions `Neo4j 5 Live Integration Suite` (`neo4j:5`). |
| Neo4j `neo4j-admin database dump/load` & Volume Backup/Restore | **Documented Operational Procedure** | Standard Neo4j 5 Community / Docker backup/restore workflow; test restore in staging before production cutover. |
| API Key & SaaS Credential Rotation | **Documented Operational Procedure** | Supported by runtime `Settings`, fail-closed startup guards, and incremental `ConnectorStateStore` continuity. |

---

## 1. Health, Readiness & Metrics Reference

ChronoGraph strictly separates **liveness**, **readiness**, and **authenticated metrics**:

| Endpoint | Auth Required | Purpose | Timeout / Analytics Behavior |
| --- | --- | --- | --- |
| `GET /api/live` | Public | Pure process liveness check (`status: "ok"` or `"shutting_down"`). | Zero blocking I/O, no Neo4j/Ollama calls, no analytics. |
| `GET /api/health` | Public | Liveness + cached dependency summary & lightweight scalar `totals` for Docker healthcheck & UI header. | Non-blocking (no Neo4j TCP reconnect); bounded cached Ollama probe (`<= 1s`); skips community/histogram analytics. Sanitizes errors; omits URIs/credentials. |
| `GET /api/ready` | Public | Strict readiness check probing configured Neo4j (`attempt_reconnect=True`) and Ollama concurrently (`?allow_demo=true` permits HTTP `200` in demo fallback unless shutting down). | Bounded by `READINESS_PROBE_TIMEOUT_SECONDS` (default `2.5s`); skips analytics completely; honors optional Ollama when `EXTRACTION_MODE=heuristic` and `SYNTHESIS_MODE=heuristic`. Returns HTTP `503` during shutdown or when required dependencies fail/timeout. |
| `GET /api/metrics` | Protected (`X-API-Key` / `Bearer` when configured) | In-process low-cardinality HTTP, ingestion, connector, query, and background-task counters + latency histograms, dependency gauges, and `recent_background_failures`. | Supports `?format=json` (default) and `?format=prometheus` (`Accept: text/plain`). |

### Routine Health Checks (PowerShell)

```powershell
# 1. Pure liveness check
Invoke-RestMethod -Uri "http://localhost:8000/api/live"

# 2. Strict production readiness check (expects HTTP 200 when Neo4j & Ollama/heuristic modes are ready)
Invoke-RestMethod -Uri "http://localhost:8000/api/ready"

# 3. Authenticated metrics snapshot (JSON or Prometheus text)
$headers = @{ "X-API-Key" = $env:CHRONOGRAPH_API_KEY }
Invoke-RestMethod -Uri "http://localhost:8000/api/metrics" -Headers $headers
Invoke-RestMethod -Uri "http://localhost:8000/api/metrics?format=prometheus" -Headers $headers

# 4. Docker Compose container health status
docker compose ps
```

---

## 2. Configuration & Environment Validation

ChronoGraph validates runtime security via `validate_runtime_security()` at `create_app()`, FastAPI `lifespan()` startup, and dependency resolution:

1. **Required Variables in Production (`APP_ENV=production`)**:
   - Either `CHRONOGRAPH_API_KEY` (non-placeholder secret `>= 12` characters) OR configured OIDC identity provider settings (`OIDC_ISSUER_URL` + `OIDC_AUDIENCE`) must be configured (fails closed with `RuntimeError` / HTTP `503` if neither is configured or if `AUTH_MODE=dev_bypass` is set in production).
   - `NEO4J_URI`, `NEO4J_USERNAME`, `NEO4J_PASSWORD`: Non-default Neo4j credentials (rejects `chronograph_dev_password`, `neo4j`, `password`, `changeme`, `admin`).
   - `CORS_ORIGINS`: Explicit origin list (`http://...` / `https://...`); wildcards (`*`) are rejected when `allow_credentials=true`.
2. **Identity, OIDC & RBAC Variables (Phase 3.2)**:
   - `AUTH_MODE`: `auto` (default), `oidc`, `hybrid`, `legacy_api_key`, or `dev_bypass` (blocked in `APP_ENV=production`).
   - `OIDC_ISSUER_URL`, `OIDC_AUDIENCE` (default `chronograph-api`), `OIDC_JWKS_URL`, `OIDC_ALLOWED_ALGS` (default `RS256,ES256,EdDSA`), `OIDC_ENTRA_TENANT_ID`, `OIDC_JWKS_CACHE_TTL_SECONDS`, `OIDC_JWKS_REFRESH_COOLDOWN_SECONDS`, `OIDC_AUTO_PROVISION_USERS`.
   - `DEFAULT_ORG_ID` (default `default-org`), `DEFAULT_WORKSPACE_ID` (default `default-workspace`), `LEGACY_API_KEY_MIGRATION`, `IDENTITY_DATABASE_URL` (defaults to SQLite inside `CHRONOGRAPH_STORAGE_DIR`).
   - Optional local dev Keycloak profile: `docker compose --profile with-keycloak up -d keycloak` (`127.0.0.1:8180`, realm `chronograph`, no pre-seeded static passwords).
3. **Operational Observability Variables**:
   - `LOG_LEVEL`: `INFO` (default), `DEBUG`, `WARNING`, or `ERROR`.
   - `LOG_FORMAT`: `json` (default single-line structured JSON with `correlation_id` and secret redaction) or `text`.
   - `READINESS_PROBE_TIMEOUT_SECONDS`: Bounded `/api/ready` wait budget in seconds (`0.2`–`30.0`, default `2.5`).
   - `SHUTDOWN_TIMEOUT_SECONDS`: Graceful request-drain & resource cleanup budget (`0.5`–`60.0`, default `5.0`).
4. **Optional Connector & AI Variables**:
   - `OLLAMA_BASE_URL`, `OLLAMA_MODEL`, `OLLAMA_TIMEOUT_SECONDS`, `EXTRACTION_MODE`, `SYNTHESIS_MODE`.
   - `SLACK_BOT_TOKEN`, `SLACK_CHANNEL_IDS`, `GITHUB_TOKEN`, `GITHUB_REPOS`, `JIRA_BASE_URL`, `JIRA_EMAIL`, `JIRA_API_TOKEN`, `JIRA_PROJECT_KEYS`.

**Non-destructive Pre-Flight Validation**:

```powershell
# Validate Docker Compose syntax & profiles (without printing secrets)
docker compose config --quiet

# Verify backend runtime settings & security guards cleanly inside venv
cd backend
.\.venv\Scripts\python.exe -c "from app.services.container import validate_runtime_security; validate_runtime_security(); print('Security configuration OK')"
```

---

## 3. Neo4j 5 Backup & Restoration (Documented Procedure)

> **Never run `docker compose down -v`**: `-v` permanently deletes `neo4j_data`, `backend_state`, `ollama_data`, and `airflow_db_data`.

### Non-Destructive Neo4j Backup (`neo4j_data` Volume & Database Dump)

For consistent Neo4j Community Edition database dumps, schedule a brief maintenance pause of Neo4j or back up cleanly:

```powershell
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
New-Item -ItemType Directory -Force -Path ".\backups\neo4j-$stamp" | Out-Null

# 1. Stop writes gracefully (preserves containers and volumes)
docker compose stop backend airflow-scheduler airflow-webserver neo4j

# 2. Export Neo4j database dump using official Neo4j 5 image (non-destructive read of neo4j_data)
docker run --rm `
  -v chronograph_neo4j_data:/data:ro `
  -v "${PWD}\backups\neo4j-$stamp:/backups" `
  neo4j:5 neo4j-admin database dump neo4j --to-path=/backups

# 3. Also archive raw volume snapshot as secondary defense
docker run --rm `
  -v chronograph_neo4j_data:/data:ro `
  -v "${PWD}\backups\neo4j-$stamp:/backups" `
  alpine:3 tar -czf /backups/neo4j_data_volume.tar.gz -C /data .

# 4. Restart services cleanly
docker compose start neo4j backend
```

### Neo4j Restoration Procedure (**Maintenance Window — Overwrites Target DB**)

```powershell
$restoreDir = "${PWD}\backups\neo4j-YYYYMMDD-HHMMSS"

# 1. Take a safety snapshot of current state first, then stop dependents
docker compose stop backend airflow-scheduler airflow-webserver neo4j

# 2. Load database dump into neo4j_data volume (replaces database 'neo4j' contents)
docker run --rm `
  -v chronograph_neo4j_data:/data `
  -v "${restoreDir}:/backups:ro" `
  neo4j:5 neo4j-admin database load neo4j --from-path=/backups --overwrite-destination=true

# 3. Start Neo4j and backend, then verify schema & analytics
docker compose start neo4j backend
Invoke-RestMethod -Uri "http://localhost:8000/api/ready"
Invoke-RestMethod -Uri "http://localhost:8000/api/analytics" -Headers @{ "X-API-Key" = $env:CHRONOGRAPH_API_KEY }
```

*Note: Inspect actual Docker volume name via `docker volume ls` (`chronograph_neo4j_data` vs `<project>_neo4j_data`).*

---

## 4. Local State Store Backup & Recovery (`backend_state`)

ChronoGraph persists JSON state files in `CHRONOGRAPH_STORAGE_DIR` (in Docker: volume `backend_state` mounted at `/app/state`):
- `graph_state.json`: Demo-mode fallback graph, ingestion runs, investigations, and staged `:IngestionState` ledger when Neo4j is offline.
- `connector_state.json`: Incremental SaaS per-target cursors (`target_cursors`, `last_sync_at`, `last_error`; stores no API tokens or passwords).
- `conversations.json`: Multi-turn forensic chat sessions.

All three files are written atomically via unique temp files and `os.replace(...)`.

### Backup

```powershell
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
New-Item -ItemType Directory -Force -Path ".\backups\state-$stamp" | Out-Null

# Docker volume backup (non-destructive)
docker run --rm `
  -v chronograph_backend_state:/state:ro `
  -v "${PWD}\backups\state-$stamp:/backups" `
  alpine:3 tar -czf /backups/backend_state.tar.gz -C /state .
```

### Restore (**Maintenance Window**)

```powershell
$restoreFile = "${PWD}\backups\state-YYYYMMDD-HHMMSS\backend_state.tar.gz"
docker compose stop backend airflow-scheduler airflow-webserver

docker run --rm `
  -v chronograph_backend_state:/state `
  -v "${PWD}\backups\state-YYYYMMDD-HHMMSS:/backups:ro" `
  alpine:3 sh -c "tar -xzf /backups/backend_state.tar.gz -C /state && chown 999:999 /state/*.json 2>/dev/null || true"

docker compose start backend
```

*(For local non-Docker execution, copy the `.chronograph_state` directory while the `uvicorn` process is stopped.)*

---

## 5. Credential & API Key Rotation Procedures

### A. Rotating `CHRONOGRAPH_API_KEY`
1. Generate a new cryptographically random key (`>= 32` characters recommended; minimum `12` required in production):
   ```powershell
   .\backend\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(32))"
   ```
2. Update `CHRONOGRAPH_API_KEY` in `.env` (or deployment secret manager) without modifying volumes.
3. Perform a rolling/graceful restart (`docker compose up -d backend`) so active requests drain within `SHUTDOWN_TIMEOUT_SECONDS`.
4. Verify old keys return HTTP `401` and the new key restores HTTP `200` on `/api/metrics`.
5. Operators using the web UI re-enter the new session key when prompted on HTTP `401` in **Settings → Session X-API-Key** (stored in browser `sessionStorage` only).

### B. Rotating `NEO4J_PASSWORD`
1. Update the database password inside Neo4j first (e.g. `ALTER CURRENT USER SET PASSWORD FROM '<old>' TO '<new>'` via `cypher-shell`), keeping `neo4j_data` intact.
2. Update `NEO4J_PASSWORD` in `.env` to match.
3. Restart dependent services (`docker compose up -d backend airflow-webserver airflow-scheduler`).
4. Verify `GET /api/ready` reports `neo4j_available: true` and `ready: true`.

### C. Rotating SaaS Connector Tokens (`SLACK_BOT_TOKEN`, `GITHUB_TOKEN`, `JIRA_API_TOKEN`)
1. Generate replacement tokens with the same read scopes documented in [docs/CONNECTORS.md](CONNECTORS.md).
2. Update the corresponding environment variables in `.env` (do **not** delete `connector_state.json`, so incremental `target_cursors` remain preserved).
3. Restart backend / Airflow services (`docker compose up -d backend`).
4. Verify credentials via authenticated `POST /api/connectors/{provider}/test` and inspect `GET /api/connectors`.

---

## 6. Graceful Shutdown, Restart & Ingestion Recovery

### Restart & Graceful Shutdown Semantics
- `docker-compose.yml` configures `stop_grace_period: 20s` on `backend`, `30s` on `neo4j`, and `15s` on `frontend`.
- During FastAPI shutdown (`ServiceContainer.close()`):
  1. `shutting_down` flips to `true`; `GET /api/ready` immediately returns HTTP `503` (`blockers: ["service_shutting_down"]`), and new operational API requests return HTTP `503` with an `X-Correlation-ID` header.
  2. Active in-flight HTTP/ingestion requests are allowed to drain up to `min(SHUTDOWN_TIMEOUT_SECONDS * 0.5, 3.0)` seconds.
  3. Any background Ollama warmup thread is signaled via `stop_event` and joined up to a bounded timeout.
  4. Tracked `BackgroundTaskManager` threads are signaled and joined; `Neo4j` driver connections close idempotently (`try/except` isolated so one failure never skips closing remaining resources).

```powershell
# Safe restart without data loss
docker compose restart backend

# Stop entire stack cleanly while preserving all volumes
docker compose --profile with-ollama --profile with-airflow down
```

### Recovery After Interrupted or Failed Ingestion
ChronoGraph uses a durable `:IngestionState` lifecycle (`pending` -> `processing` -> `completed` / `failed`):
1. **Automatic Startup Recovery**: On every backend start, `recover_incomplete_ingestions(..., include_failed=False)` re-processes `pending` and crashed-runtime `processing` records (up to `DEFAULT_RECOVERY_MAX_ATTEMPTS = 3`) safely and idempotently.
2. **Retrying Failed Records**:
   - Inspect `/api/ingest/history` and `/api/metrics` (`recent_background_failures` + `chronograph_ingestion_records_total{outcome="failed"}`) or trace logs via `correlation_id`.
   - Re-run `POST /api/ingest/records` with the failed batch, run `POST /api/connectors/{provider}/sync` (failed target cursors were held automatically in Phase 2.1C), or pass `?force_reingest=true` on `POST /api/ingest/sample` if forcing re-extraction.
   - If running Airflow (`--profile with-airflow`), clear/retry failed DAG tasks in `chronograph_temporal_graph_ingestion`.

---

## 7. Common Failure Troubleshooting

| Symptom | Likely Cause | Diagnostic & Action |
| --- | --- | --- |
| `503 Service Unavailable` on `/api/ready` with `neo4j_unavailable` or `neo4j_probe_timeout` | Neo4j container still starting, stopped, or network blocked. | Check `docker compose ps` and `docker compose logs --tail=100 neo4j`; verify Bolt port `7687` healthcheck (`RETURN 1`). If developing offline without Neo4j, query `/api/ready?allow_demo=true`. |
| `ollama_unavailable` or `ollama_model_missing` on `/api/ready` | Local/containerized Ollama offline or `llama3.2:3b` not pulled. | Verify host `ollama list` or `docker compose exec ollama ollama pull llama3.2:3b`. If running intentionally without LLM, set `EXTRACTION_MODE=heuristic` and `SYNTHESIS_MODE=heuristic` (Ollama then becomes optional in `/api/ready`). |
| `RuntimeError` on startup (`CHRONOGRAPH_API_KEY` / `NEO4J_PASSWORD` / `CORS_ORIGINS`) | `APP_ENV=production` fail-closed guard triggered by weak/missing secrets or wildcard CORS `*`. | Set non-placeholder `CHRONOGRAPH_API_KEY` (>=12 chars), strong `NEO4J_PASSWORD`, and explicit `CORS_ORIGINS` before restarting. |
| `HTTP 503` `ChronoGraph backend is shutting down` | Backend container is draining active requests during shutdown/restart. | Wait for container restart to finish and poll `GET /api/ready` until HTTP `200`. |
| `HTTP 429` Rate Limit Exceeded | Client exceeded `RATE_LIMIT_REQUESTS_PER_MINUTE` on query/ingest/sync routes. | Wait 60 seconds or adjust `RATE_LIMIT_REQUESTS_PER_MINUTE` if legitimate burst traffic requires a higher allowance. |
| Logs missing or hard to correlate across services | Client did not pass `X-Correlation-ID` or inspect generated ID. | Read `X-Correlation-ID` response header on any API response/error and grep structured JSON logs (`docker compose logs backend | Select-String <cid>`). |

---

## 8. Multi-Worker & Operational Limitations

1. **In-Process Coordination Scope**: `SlidingWindowRateLimiter`, `MetricsRegistry`, `_SOURCE_LOCKS`, `BackgroundTaskManager`, and `Runtime settings_lock` operate per Python worker process. Run the FastAPI backend with `--workers 1` unless external Redis rate-limiting, Prometheus multi-process aggregation, and distributed locking are added in Phase 3.
2. **Shared Storage Volume Across Backend & Airflow**: When running Airflow (`--profile with-airflow`) alongside the backend against the shared `backend_state` volume, atomic `os.replace()` prevents torn JSON files for `connector_state.json`, but there is no cross-container `flock` file lock between concurrent Airflow workers and manual API `POST /api/connectors/{provider}/sync` calls. Avoid running manual connector sync simultaneously with scheduled Airflow DAG connector syncs; Neo4j 5 itself handles transactional concurrency via `:IngestionState` + `UNWIND` `execute_write`.
3. **Host Ollama Resource Overhead**: In `with-ollama` mode, pulling `llama3.2:3b` consumes ~2.0 GB of `ollama_data` disk and RAM; on workstations where host Ollama Desktop is already installed, prefer the default Compose configuration (`http://host.docker.internal:11434`).
