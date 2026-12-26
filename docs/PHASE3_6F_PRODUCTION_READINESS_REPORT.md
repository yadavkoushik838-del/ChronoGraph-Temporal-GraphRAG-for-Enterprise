# ChronoGraph — Phase 3.6F Production Readiness Report

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`  
**Branch:** `main`  
**Baseline Commit:** `70982ffa17da72f9005bddf9ede6c7f098bababf` (Phase 3.6E, both `ChronoGraph CI` and `Supply-Chain Security Scan` green)  
**Assessment Mode:** Verification-first audit (zero unrelated features added, zero `medicore-*` containers/volumes modified, zero security suppressions added).

---

## 1. Executive Summary & Readiness Classification

| Area | Requirement | Classification | Evidence / Notes |
|---|---|---|---|
| Baseline & Git | Clean `main`, synced with `origin/main`, `docs/PHASE2_INDEPENDENT_REVIEW.md` preserved | **Implemented and verified** | `HEAD == origin/main == 70982ff`; working tree clean aside from untracked review doc |
| Python deps | Broken dependency check (`pip check`) | **Implemented and verified** | `No broken requirements found.` |
| Frontend deps | `npm audit` & PostCSS/Next.js tree inspection | **Implemented and verified** (remediation pending major upgrade) | 6 advisories (1 moderate, 5 high); top-level `postcss` already `8.5.35`, only `next@15.5.31`'s nested `postcss@8.4.31` & dev-only `jsdom`/`parse5` flagged |
| Supply-chain CI | `pip-audit` + Trivy FS/image workflows | **Implemented and verified** | Run `51944348422`: 4/4 jobs succeeded; 4 artifacts uploaded (`pip-audit-report`, `trivy-fs-reports`, `trivy-backend-image-report`, `trivy-frontend-image-report`) |
| Artifact triage | Download & inspect CI JSON/SARIF artifacts locally | **Pending** | GitHub artifact downloads require authenticated CLI (`gh` is not installed locally; `trivy`/`pip-audit` not installed locally) |
| SEC-01 TLS | Caddy config & Compose override | **Implemented but not live-verified** | Static config & Compose validated; `caddy:2.8-alpine` not cached locally, no public domain/ACME DNS on this Windows host |
| SEC-03 Headers | Next.js security headers in `next.config.ts` | **Implemented and verified** (live container rebuild pending) | Jest `securityHeaders.test.ts` + build passed; running `chronograph-frontend` (`:3000`) was built prior to Phase 3.6E |
| OBS-02 Stack | Prometheus, Alertmanager, Grafana override & dashboards | **Implemented but not live-verified** | All YAML/JSON configs & metric names validated by `pytest`; `prom/*` and `grafana/*` images not cached locally; Prometheus auth token & Alertmanager receivers require deployment secrets |
| PERF-07 | Live Uvicorn HTTP benchmark vs Phase 3.6E baseline | **Implemented and verified** | Isolated Uvicorn (`:8019`): `/api/live` `310.71` RPS (p50 `22.38ms`), `/api/health` `89.83` RPS (p50 `87.47ms`), `/api/metrics` HTTP `200` (`4,827` B in `15ms`) |
| Live containers | Rebuild running `chronograph-backend` / `chronograph-frontend` | **Pending** | Currently running `:8000` returned `404` on `/api/live` and `:3000` lacked Phase 3.6E headers (built from older commits) |
| Multi-worker Uvicorn | `--workers > 1` container/staging benchmark | **Pending** | Single-worker isolated Uvicorn verified on Windows; multi-worker staging test should run on Linux target host |
| DR (PG 16 & Neo4j 5) | Backup/restore scripts & cross-store drill | **Implemented and verified** (scheduled prod run blocked) | Phase 3.6C/3.6D isolated PG 16 + Neo4j 5 drills passed previously; `chronograph-postgres` is not running on this host (`medicore-postgres` occupies `127.0.0.1:5432`) |
| DR (Airflow PG 15) | Dedicated Airflow backup script | **Implemented but not live-verified** | Scripts present in `scripts/dr/backup_airflow_postgres.{ps1,sh}`; scheduled cron/Task Scheduler + off-host replication not active on this host |

---

## 2. Phase 1 & 2 — Security & Dependency Audit Findings

### Frontend `npm audit --audit-level=moderate`
- **Total:** **6 vulnerabilities** (`1 moderate`, `5 high`)
- **Production-bundled tree (4 High):**
  - `postcss <= 8.5.22` (resolved at `node_modules/next/node_modules/postcss`, version **`8.4.31`**)
  - Advisories: `GHSA-qx2v-qp2m-jg93`, `GHSA-6g55-p6wh-862q`, `GHSA-fxqj-rqcc-2cmp`, `GHSA-r28c-9q8g-f849`
  - Top-level `postcss` (used by `tailwindcss@3.4.19` and `autoprefixer@10.7.1`) is **already patched at `8.5.35`**.
  - Only `next@15.5.31` pins nested `postcss@8.4.31`. Automated remediation requires a breaking major upgrade to **`next@16.5.3`**. No blind major upgrade was performed in Phase 3.6F.
- **Dev/test-only tree (High/Moderate):**
  - `parse5 7.0.0 - 8.1.0` via `jest-environment-jsdom` -> `jsdom` -> `parse5` (`GHSA-wp8c-jm64-5g84`).
  - Fix requires breaking upgrade to `jsdom@31.3.0`; **not bundled in production Next.js output**.

### Backend Python Environment
- `pip check`: **`No broken requirements found.`**
- `requirements.txt` uses current compatible lower bounds (`fastapi>=0.115.6`, `uvicorn[standard]>=0.34.0`, `PyJWT[crypto]>=2.10.0`, `sqlalchemy>=2.0.36,<2.1.0`, `alembic>=1.14.0,<2.0.0`, `psycopg[binary]>=3.2.0,<4.0.0`).
- Local `pip-audit` and `trivy` binaries are not installed on this Windows host; GitHub Actions run `51944348422` (`Supply-Chain Security Scan`) succeeded 4/4 and generated downloadable JSON/SARIF artifacts:
  - `pip-audit-report` (`2,302` bytes)
  - `trivy-fs-reports` (`9,384` bytes)
  - `trivy-backend-image-report` (`49,895` bytes)
  - `trivy-frontend-image-report` (`66,735` bytes)

### Local Running Host Observation
Read-only `docker ps` confirmed:
- **ChronoGraph running:** `chronograph-frontend` (`:3000`), `chronograph-backend` (`:8000`), `chronograph-airflow-webserver` (`:8080`), `chronograph-airflow-scheduler`, `chronograph-airflow-db` (`postgres:15-alpine`), `chronograph-neo4j` (`neo4j:5`, `:7474`/`:7687`).
- **Unrelated host stack (untouched):** `medicore-frontend`, `medicore-backend`, `medicore-postgres` (`postgres:16-alpine` on `127.0.0.1:5432`).
- **Drift detected:**
  - `GET http://127.0.0.1:8000/api/live` returned **`404`** (running container predates Phase 3.6B).
  - `GET http://127.0.0.1:3000/` returned **`200`** with **none** of the Phase 3.6E security headers (running container predates Phase 3.6E).

---

## 3. Phase 3 & 4 — TLS & Observability Validation Status

- **Caddy TLS (`SEC-01`):** `docker/caddy/Caddyfile` and `docker-compose.tls.yml` pass full Compose validation and unit tests. Live ACME certificate issuance, HTTP→HTTPS redirect, and SSE streaming through Caddy are **not live-verified** because `caddy:2.8-alpine` is not cached locally and no public DNS domain is bound to this workstation.
- **Observability (`OBS-02`):** `docker-compose.observability.yml`, `prometheus.yml`, `alerts.yml` (7 rules), `alertmanager.yml`, Grafana provisioning, and `chronograph-overview.json` (8 panels) pass `pytest` structural checks and Compose validation. On the isolated Uvicorn instance (`:8019`), `GET /api/metrics?format=prometheus` returned **HTTP `200`, `4,827` bytes in `15.0ms`**. Live Prometheus/Grafana/Alertmanager container startup is **not live-verified** because those images are not cached locally.

---

## 4. Phase 5 — Performance Validation & Comparison

All benchmarks ran read-only with `scripts/perf/benchmark_api.py`.

| Endpoint | Phase 3.6E `TestClient` (`c=6, n=60`) | Phase 3.6F Stale Docker `:8000` (`c=8, n=120`) | Phase 3.6F Isolated Uvicorn `:8019` (`c=8, n=120`) |
|---|---:|---:|---:|
| `GET /api/live` | `103.82` RPS, p50 `53.83ms`, p95 `70.79ms`, p99 `73.64ms` (`0%` err) | `404` (`100%` err — stale image) | **`310.71` RPS**, p50 **`22.38ms`**, p95 **`43.43ms`**, p99 **`53.89ms`** (`0%` err) |
| `GET /api/health` | `48.82` RPS, p50 `115.41ms`, p95 `167.61ms`, p99 `216.74ms` (`0%` err) | `4.41` RPS, p50 `1811.23ms`, p95 `2051.81ms`, p99 `2139.31ms` (`0%` err) | **`89.83` RPS**, p50 **`87.47ms`**, p95 **`109.52ms`**, p99 **`119.35ms`** (`0%` err) |
| `GET /api/ready?allow_demo=true` | *(not measured in 3.6E)* | `4.14` RPS, p50 `1863.49ms`, p95 `3010.03ms`, p99 `3175.02ms` (`0%` err) | `3.15` RPS, p50 `2526.28ms`, p95 `2587.88ms`, p99 `2619.87ms` (`0%` err) |
| `GET /api/metrics?format=prometheus` | `92.58` RPS, p50 `62.37ms`, p95 `75.45ms` (`0%` err) | *(not measured)* | HTTP `200`, `4,827` B (`15.0ms`) |

*Note:* `GET /api/ready?allow_demo=true` latency (`~2.53s`) reflects the bounded `READINESS_PROBE_TIMEOUT_SECONDS=2.5` when Neo4j/Ollama are unreachable in the isolated temp-storage run.

### Running Container Resource Snapshot (`docker stats --no-stream`)

| Container | CPU % | Memory Usage / Limit | Memory % |
|---|---:|---:|---:|
| `chronograph-backend` | `144.49%` | `215.5MiB / 1.5GiB` | `14.03%` |
| `chronograph-frontend` | `0.00%` | `153.7MiB / 768MiB` | `20.01%` |
| `chronograph-neo4j` | `17.94%` | `826.3MiB / 1.25GiB` | `64.55%` |
| `chronograph-airflow-webserver` | `0.09%` | `716.6MiB / 1GiB` | `69.98%` |
| `chronograph-airflow-scheduler` | `112.33%` | `858.2MiB / 1GiB` | `83.81%` |
| `chronograph-airflow-db` | `12.61%` | `52.84MiB / 512MiB` | `10.32%` |

---

## 5. Phase 6 — Disaster Recovery Status

- All DR scripts are present in `scripts/dr/`: `backup_postgres.{ps1,sh}`, `verify_postgres_restore.{ps1,sh}`, `backup_airflow_postgres.{ps1,sh}`, `register_backup_schedule.ps1`, `chronograph-backup.cron.example`, `replicate_backups.sh`, `run_cross_store_drill.py`.
- Regression check: `pytest tests/test_phase3_6d_hardening.py tests/test_phase3_6e_hardening.py tests/test_docker_config.py` passed (`9 passed, 1 skipped in 7.27s`).
- Live scheduled PG 16 backups and off-host replication are **blocked by infrastructure** on this workstation because `chronograph-postgres` is not running (`medicore-postgres` owns `127.0.0.1:5432`) and no remote immutable backup bucket is mounted.

---

## 6. Remaining Blockers Before Production Cutover

1. **Rebuild running Docker images** (`chronograph-backend`, `chronograph-frontend`) from current `main` on a host with a dedicated `chronograph-postgres` port (avoiding `medicore-postgres` on `5432`).
2. **Triage CI security artifacts** (`pip-audit-report`, `trivy-fs-reports`, `trivy-backend-image-report`, `trivy-frontend-image-report`) using authenticated GitHub CLI or UI, and plan a dedicated **Next.js 16 migration** to eliminate the 4 nested `postcss@8.4.31` advisories.
3. **Provision staging TLS & observability secrets**: domain + ACME email for Caddy, bearer token file for `prometheus.yml`, and real notification receivers for `alertmanager.yml`, then execute live HTTPS/SSE/Grafana/Alertmanager smoke tests.
4. **Reduce Airflow scheduler memory pressure** (currently `83.81%` of `1GiB` limit) or raise its `mem_limit` to `1.5g`–`2g` on production hosts.
5. **Enable scheduled PG 16 / PG 15 backups** with GPG/age encryption and off-host immutable replication on the target production host.
