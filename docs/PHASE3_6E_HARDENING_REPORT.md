# ChronoGraph — Phase 3.6E Hardening Report

**Scope:** Reverse Proxy TLS (`SEC-01`), Frontend Security Headers (`SEC-03`), Observability Stack (`OBS-02`), CI Supply-Chain Security (`SEC-04`), and Controlled API Performance Benchmark (`PERF-07`).
**Branch:** `main`
**Baseline Commit:** `781906b467c082ea8b10d3d7b4fb3f0d3afe5e48` (Phase 3.6D, CI `51939953639` 5/5 green)

---

## 1. Deliverables Implemented

### SEC-01 — Reverse Proxy TLS (Caddy)
- Added [docker/caddy/Caddyfile](../docker/caddy/Caddyfile) and optional Compose override [docker-compose.tls.yml](../docker-compose.tls.yml) (`--profile with-tls`).
- Provides HTTPS ingress with automatic HTTP-to-HTTPS redirect, modern protocols (`h1 h2 h3`), `admin off`, JSON structured logs, and persistent `caddy_data` / `caddy_config` volumes.
- Enforces `10MB` request body limit, strips `Server` and `X-Powered-By`, and sets `Strict-Transport-Security`, `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`, and `Permissions-Policy`.
- Routes `/api/query/stream` with `flush_interval -1` and `180s` read/write timeouts for SSE streaming, `/api/*` to `backend:8000`, and `/*` to `frontend:3000`.
- Blocks public access to `/api/metrics` (`403 Forbidden`) so Prometheus scrapes internally over the Docker network.
- Keeps local development unchanged when the override is omitted.

### SEC-03 — Frontend Security Headers (Next.js)
- Updated [frontend/next.config.ts](../frontend/next.config.ts) with `poweredByHeader: false` and `buildSecurityHeaders()` applied to `/(.*)`.
- Emits `Content-Security-Policy` (restricting `default-src`, `script-src`, `style-src`, `img-src`, `font-src`, `connect-src`, `frame-ancestors 'none'`, `base-uri 'self'`, `form-action 'self'`, `object-src 'none'`), `X-Content-Type-Options: nosniff`, `Referrer-Policy: strict-origin-when-cross-origin`, `Permissions-Policy`, and `X-Frame-Options: DENY`.
- Emits `Strict-Transport-Security: max-age=31536000; includeSubDomains` in production builds when `NEXT_PUBLIC_API_URL` uses `https://` or `NEXT_PUBLIC_ENABLE_HSTS=true`.
- Added unit test suite [frontend/__tests__/securityHeaders.test.ts](../frontend/__tests__/securityHeaders.test.ts).

### OBS-02 — Observability Stack (Prometheus, Alertmanager, Grafana)
- Added optional Compose override [docker-compose.observability.yml](../docker-compose.observability.yml) (`--profile with-observability`) with named persistent volumes (`prometheus_data`, `alertmanager_data`, `grafana_data`) and localhost-only (`127.0.0.1`) port bindings.
- Grafana runs with `GF_AUTH_ANONYMOUS_ENABLED=false`, `GF_USERS_ALLOW_SIGN_UP=false`, and configurable `GF_SECURITY_ADMIN_USER` / `GF_SECURITY_ADMIN_PASSWORD`.
- Added [monitoring/prometheus/prometheus.yml](../monitoring/prometheus/prometheus.yml) scraping `backend:8000/api/metrics?format=prometheus` (with documented production `authorization` bearer-token block), Prometheus self-scrape, and Alertmanager.
- Added [monitoring/prometheus/alerts.yml](../monitoring/prometheus/alerts.yml) with 7 rules referencing exact exported backend metrics:
  - `ChronoGraphBackendDown`
  - `ChronoGraphDatabaseUnavailable` (`chronograph_database_available`)
  - `ChronoGraphGraphUnavailable` (`chronograph_graph_available`)
  - `ChronoGraphHighHttp5xxRate` (`chronograph_http_errors_total`, `chronograph_http_requests_total`)
  - `ChronoGraphHighQueryLatencyP95` (`chronograph_query_duration_seconds_bucket`)
  - `ChronoGraphConnectorFailuresDetected` (`chronograph_connector_failures_total`)
  - `ChronoGraphAIQuotaRejectionsHigh` (`chronograph_ai_quota_rejections_total`)
- Added [monitoring/alertmanager/alertmanager.yml](../monitoring/alertmanager/alertmanager.yml) with routing scaffold and placeholder `default-null` receiver (no committed webhooks or secrets).
- Added Grafana provisioning ([datasources/prometheus.yml](../monitoring/grafana/provisioning/datasources/prometheus.yml), [dashboards/dashboards.yml](../monitoring/grafana/provisioning/dashboards/dashboards.yml)) and [chronograph-overview.json](../monitoring/grafana/dashboards/chronograph-overview.json) (8 panels covering DB/graph/Ollama availability, in-flight requests, HTTP RPS & p95 latency, GraphRAG query p95 latency, and AI gateway requests).

### SEC-04 — CI Supply-Chain Security Workflow
- Added [.github/workflows/security.yml](../.github/workflows/security.yml) running on `push` to `main`, `pull_request` to `main`, weekly cron (`0 4 * * 1`), and `workflow_dispatch`.
- Jobs:
  - `pip-audit`: scans `backend/requirements.txt` and uploads `pip-audit-report.json` (30-day retention).
  - `trivy-filesystem`: scans repository filesystem for `HIGH,CRITICAL` and uploads `trivy-fs-report.json` and `trivy-fs-report.sarif`.
  - `trivy-container-images`: builds and scans both `backend` and `frontend` Docker images for `HIGH,CRITICAL` (`ignore-unfixed: true`) and uploads JSON artifacts.
- Scans currently emit artifacts non-destructively (`exit-code: "0"` / `continue-on-error: true`) so existing upstream transitive advisories can be triaged transparently without silent suppression.

### PERF-07 — Controlled API Performance Benchmark
- Added [scripts/perf/benchmark_api.py](../scripts/perf/benchmark_api.py) supporting bounded read-only runs in both `--mode testclient` (isolated temporary storage) and `--mode live` (`--base-url`).
- Caps requests (`<= 500`) and concurrency (`<= 32`).

---

## 2. Verification Results

### Automated Checks
- **Backend Ruff:** `All checks passed!` (`backend/tests/test_phase3_6e_hardening.py`, `scripts/perf/benchmark_api.py`)
- **Backend `compileall`:** Exit code `0`
- **Backend `pytest`:** `6 passed in 0.51s` (`test_phase3_6e_hardening.py`, `test_docker_config.py`)
- **Docker Compose Validation:** `docker compose -f docker-compose.yml -f docker-compose.tls.yml -f docker-compose.observability.yml --profile with-tls --profile with-observability config --quiet` — exit code `0`
- **Frontend `typecheck`:** Exit code `0` (`tsc --noEmit`)
- **Frontend `lint`:** `No ESLint warnings or errors`
- **Frontend `jest`:** `2 passed, 2 total` test suites; `12 passed, 12 total` tests (including `securityHeaders.test.ts`)
- **Frontend `build`:** Exit code `0` (`Next.js 15.5.31`, compiled in `18.5s`, static prerender `4/4`, `/` `90.9 kB` / `194 kB` First Load JS)
- **`git diff --check`:** Clean (exit code `0`)

### PERF-07 Controlled Benchmark Results (`--mode testclient --requests 60 --concurrency 6`)
Executed locally with isolated temporary SQLite/state storage (zero external database or production traffic):

| Endpoint | Requests | Errors | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `GET /api/live` | 60 | 0 | 103.82 | 53.83 | 70.79 | 73.64 | 73.64 |
| `GET /api/health` | 60 | 0 | 48.82 | 115.41 | 167.61 | 216.74 | 216.74 |
| `GET /api/metrics?format=prometheus` | 60 | 0 | 92.58 | 62.37 | 75.45 | 79.66 | 79.66 |

---

## 3. Known Limitations & Deployment Notes

1. **Known Upstream `npm` Advisory:** As noted in Phase 3.6A, `next@15.5.31` carries transitive `postcss` high advisories whose only automated fix is a breaking major upgrade to Next.js 16. No blind major upgrade was performed in Phase 3.6E.
2. **Production Prometheus Auth:** When `AUTH_MODE` enforces API-key authentication in production, operators must mount a read-only token file and uncomment the `authorization:` block in `monitoring/prometheus/prometheus.yml`.
3. **Alertmanager Receivers:** `alertmanager.yml` ships with a safe `default-null` receiver; real Slack/PagerDuty/SMTP receivers must be injected via deployment secrets.
4. **Live Stack / Tool Verification:** Caddy TLS certificate issuance (ACME), live Prometheus/Grafana scraping, `promtool`, `pip-audit`, and `Trivy` scans are verified via GitHub Actions CI / staging deployment rather than against local production containers (`medicore-*` and existing DB volumes were untouched).
5. **TestClient Latency Overhead:** In-process `TestClient` latency includes ASGI/HTTPX serialization and single-process GIL contention; live multi-worker Uvicorn staging benchmarks should be collected after deploying the observability override.
