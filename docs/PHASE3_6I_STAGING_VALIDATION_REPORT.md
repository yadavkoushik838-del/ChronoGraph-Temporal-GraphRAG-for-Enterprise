# ChronoGraph — Phase 3.6I Controlled Staging Deployment & Validation Report

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Deployed Commit:** `2f91f663df77fbbed78986239e910e136cc4a338` (PR #1 merged: Phase 3.6H — Next.js `16.5.3` + ESLint `9` flat config)
**Isolation Guarantee:** Deployed exclusively on a separate Docker network (`chronograph-staging-net`), separate localhost ports (`3001`, `8001`, `5433`, `7475`, `7688`), and disposable volumes (`cg_staging_pg`, `cg_staging_neo4j`, `cg_staging_state`). Zero `medicore-*` or existing `chronograph-*` containers/volumes were touched.

---

## 1. Deployment & Image Build Summary

| Component | Image / Tag | Staging Port | Status | Notes |
|---|---|---|---|---|
| Backend | `chronograph-backend:staging-2f91f66` (`python:3.11-slim`, non-root `chronograph`) | `127.0.0.1:8001` | **Deployed & Verified** | Built cleanly from `2f91f66`; `APP_ENV=staging`, `AUTH_MODE=legacy_api_key` |
| Frontend | `chronograph-frontend:staging-2f91f66` (`node:22-alpine`, Next.js `16.5.3` Turbopack, non-root `chronograph`) | `127.0.0.1:3001` | **Deployed & Verified** | Booted in `696ms`; `npm ci` reported 4 dev-only high advisories (`parse5`) |
| PostgreSQL | `postgres:16-alpine` | `127.0.0.1:5433` | **Deployed & Verified** | Alembic head `0005_phase35_gateway_eval`, `20` public tables |
| Neo4j | `neo4j:5` | `127.0.0.1:7475` / `7688` | **Deployed & Verified** | `"storage_mode": "neo4j"`, background workers started (`concurrency=2`) |
| Airflow | *(not redeployed in staging)* | — | **Existing dev stack intact** | Preserved untouched on `chronograph_default` |
| Caddy TLS | `caddy:2.8-alpine` | — | **Blocked (external prerequisite)** | Image not cached locally; no public domain/ACME DNS on this workstation |
| Prometheus / Grafana / Alertmanager | `prom/prometheus:v2.55.1`, `grafana/grafana:11.3.1`, `prom/alertmanager:v0.27.0` | — | **Blocked (local images unavailable)** | `/api/metrics?format=prometheus` verified live (`401` unauth / `200`, `6,132` B with `X-API-Key`) |

---

## 2. Live Verification Results

### Backend Startup Guards & Probes (`http://127.0.0.1:8001`)
- **Fail-closed PostgreSQL guard:** First boot without `IDENTITY_DATABASE_URL` under `APP_ENV=staging` failed closed with `RuntimeError: IDENTITY_DATABASE_URL must be configured with a PostgreSQL URL when APP_ENV is not development/test; implicit SQLite fallback is prohibited in production.`
- **Strict Pydantic `AUTH_MODE` validation:** Invalid literal `AUTH_MODE=api_key` was rejected at startup; `AUTH_MODE=legacy_api_key` succeeded cleanly.
- **`GET /api/live`:** HTTP **`200`** — `{"status":"ok","probe_type":"liveness","shutting_down":false,"backend":{"available":true,"version":"1.0.0","env":"staging"}}`
- **`GET /api/health`:** HTTP **`200`** — `"ready": true`, `"database_available": true` (`postgresql`), `"neo4j_available": true`, `"ollama_available": true`, `"ollama_ready": true` (`llama3.2:3b`), `"api_auth_enabled": true`, `"blockers": []`.
- **`GET /api/ready`:** HTTP **`200`** — `"status": "ok"`, `"readiness_status": "ready"`, `"ready": true`, `"blockers": []`.
- **`GET /api/metrics?format=prometheus`:**
  - Unauthenticated: HTTP **`401`** (fail-closed confirmed)
  - With `X-API-Key`: HTTP **`200`**, **`6,132`** bytes Prometheus exposition output.

### Frontend Security Headers (`http://127.0.0.1:3001/`, Next.js `16.5.3`)
- HTTP **`200`**
- `Content-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self' http://localhost:8001; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'`
- `X-Content-Type-Options: nosniff`
- `X-Frame-Options: DENY`
- `Referrer-Policy: strict-origin-when-cross-origin`
- `Permissions-Policy: camera=(), microphone=(), geolocation=(), interest-cohort=()`
- `X-Powered-By`: *(absent / stripped)*

### PostgreSQL 16 Schema Check (`cg-staging-postgres`)
- `alembic_version`: **`0005_phase35_gateway_eval`**
- Public tables count: **`20`**

---

## 3. Isolated Disaster Recovery Verification (`cg-staging-postgres`)

Executed `pg_dump -Fc` -> SHA-256 checksum -> disposable `chronograph_restore_check` database -> `pg_restore` -> schema & revision verification -> cleanup:
- **Result:** **`PASS`**
- **Dump size:** **`45,554`** bytes
- **SHA-256:** `a7701f1154e1e40b2ec11839d52543ce599caeaa558594357f0395058c009510`
- **Restored Alembic revision:** `0005_phase35_gateway_eval`
- **Restored table count:** `20`
- **Elapsed time:** **`6.16s`**

---

## 4. Live Staging Performance Benchmark (`scripts/perf/benchmark_api.py --mode live`)

Target: `http://127.0.0.1:8001` (`concurrency=8`, `requests=120` per endpoint, backed by live PG 16 + Neo4j 5 + Ollama):

| Endpoint | Requests | Errors | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `GET /api/live` | 120 | 0 | **126.35** | **38.77** | 295.04 | 307.33 | 307.69 |
| `GET /api/health` | 120 | 0 | **20.09** | **380.50** | 494.71 | 529.58 | 566.71 |
| `GET /api/ready?allow_demo=true` | 120 | 0 | **22.66** | **349.58** | 457.15 | 524.48 | 528.52 |

*(Substantially faster than the stale pre-3.6B `:8000` container measured in Phase 3.6F: `p50` improved from `1811ms` → `380.5ms` on `/api/health` and `1863ms` → `349.6ms` on `/api/ready`.)*

### Staging Container Resource Snapshot (`docker stats --no-stream`)

| Container | CPU % | Memory Usage / Limit | Memory % |
|---|---:|---:|---:|
| `cg-staging-backend` | `3.58%` | `210.3MiB / 1GiB` | `20.54%` |
| `cg-staging-frontend` | `0.00%` | `141.9MiB / 512MiB` | `27.72%` |
| `cg-staging-postgres` | `2.65%` | `49.44MiB / 512MiB` | `9.66%` |
| `cg-staging-neo4j` | `1.36%` | `758.3MiB / 1GiB` | `74.06%` |

---

## 5. Security Notes & Remaining Production Blockers

1. **Dev-only `parse5@7.3.0` (`GHSA-wp8c-jm64-5g84`):** Confirmed inside `frontend` `npm ci` build output (`4 high severity vulnerabilities`). All 4 production-bundled PostCSS advisories remain resolved (`next@16.5.3` -> `postcss@8.5.23`).
2. **External Prerequisites (Blocked on this workstation):**
   - Public staging domain, DNS, and ACME email for live Caddy TLS issuance & HTTP→HTTPS redirect verification.
   - Local pull/deploy of Prometheus, Alertmanager, and Grafana containers with real bearer-token scraping and notification receivers.
   - Production off-host encrypted backup destination for scheduled PG 16 / PG 15 backups.
3. **Disposable Staging Cleanup:** Temporary `cg-staging-*` containers, `cg_staging_*` volumes, `chronograph-staging-net`, and temporary staging credential env file are removed after validation; `medicore-*` and existing `chronograph-*` dev containers/volumes remain untouched.
