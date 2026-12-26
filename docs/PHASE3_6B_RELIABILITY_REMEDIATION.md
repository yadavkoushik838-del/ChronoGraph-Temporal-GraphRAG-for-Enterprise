# ChronoGraph Phase 3.6B — Wave 1 Reliability Remediation Report

- **Original Audit Baseline:** `ef31ce305134c722a7ca5d4f8e738eaf67122bf3` (`docs/PHASE3_6A_INDEPENDENT_SRE_AUDIT.md`)
- **Repository Baseline Before Phase 3.6B Commit:** `5b717db77fd17fb2d161be0ab6b5395d1417e4d1` (`main`, preserving commits `df16271`, `6c0e45f`, and `5b717db`)
- **Scope:** Wave 1 Reliability Remediation (`REL-01`, `REL-02`, `REL-03`, `REL-04`, `REL-06`, `REL-07`, and graceful shutdown flag from `REL-05`)
- **Production Readiness Status:** **NOT PRODUCTION READY** (`DR-01`, `SEC-01`, `SEC-02`, `SEC-03`, `SEC-04`, `OBS-02`, `PERF-01`, and `PERF-07` remain open)

---

## 1. Findings Addressed

| ID | Original Severity | Remediation Summary | Status |
| --- | --- | --- | --- |
| **REL-01** | **P0** | Added lightweight, timeout-bounded control-plane DB probe (`IdentityStore.check_health()` using `SELECT 1` and PostgreSQL `SET LOCAL statement_timeout`) into `build_health_report()`, `/api/ready`, `/api/health`, and `/api/metrics` (`database_available` gauge). `/api/ready` returns HTTP `503` with `database_unavailable` or `database_probe_timeout` (sanitized via `sanitize_dependency_error` / `redact_secrets`, never leaking DSNs or credentials), and `?allow_demo=true` does **not** bypass an unavailable database. `/api/live` remains pure zero-I/O process liveness. | **Remediated (code + unit tests; live PG gated on CI)** |
| **REL-02** | **P1** | Switched backend container `HEALTHCHECK` in `backend/Dockerfile` and `docker-compose.yml` from `/api/health` to `/api/live` so temporary dependency outages do not unnecessarily mark the process dead or trigger restart churn. Set `start_period: 20s` on `backend`, `frontend`, and `worker` healthchecks while keeping `interval: 15s–20s` and `timeout: 5s`. | **Remediated** |
| **REL-03** | **P1** | Replaced hardcoded `pool_size=10, max_overflow=20` in `create_control_plane_engine()` with configurable `DB_POOL_SIZE` (default `5`), `DB_MAX_OVERFLOW` (default `10`), `DB_POOL_TIMEOUT_SECONDS` (`15.0`), `DB_POOL_RECYCLE_SECONDS` (`1800`), `DB_CONNECT_TIMEOUT_SECONDS` (`5`), and `DB_STATEMENT_TIMEOUT_MS` (`30000`). Lowered Compose `worker` defaults (`WORKER_DB_POOL_SIZE=3`, `WORKER_DB_MAX_OVERFLOW=5`) and bounded worker healthcheck timeouts (`connect_timeout=3, statement_timeout_ms=3000`) to avoid exhausting PostgreSQL `max_connections=100` across services. | **Remediated (unit + Compose validated; live PG gated on CI)** |
| **REL-04** | **P1** | Exposed `WORKER_EMBEDDED_ENABLED: ${WORKER_EMBEDDED_ENABLED:-true}` explicitly on the Compose `backend` service (while keeping `WORKER_EMBEDDED_ENABLED: "false"` on `worker`) so operators running `--profile with-worker` can disable duplicate embedded loops cleanly via `.env`. | **Remediated** |
| **REL-05 (partial)** | **P2** | Added `--timeout-graceful-shutdown 15` to Uvicorn `CMD` in `backend/Dockerfile` to align with Compose `stop_grace_period: 20s`. *(Multi-replica Alembic advisory lock / init-job remains pending.)* | **Partially Remediated** |
| **REL-06** | **P1** | Added configurable Neo4j driver resource controls (`NEO4J_MAX_CONNECTION_POOL_SIZE=50`, `NEO4J_CONNECTION_TIMEOUT_SECONDS=3.0`, `NEO4J_CONNECTION_ACQUISITION_TIMEOUT_SECONDS=5.0`, `NEO4J_MAX_CONNECTION_LIFETIME_SECONDS=1800`, `NEO4J_MAX_TRANSACTION_RETRY_TIME_SECONDS=15.0`, `NEO4J_QUERY_TIMEOUT_SECONDS=15.0`). Added `_TimedNeo4jSession` proxy wrapping Neo4j Cypher strings in `Query(..., timeout=...)` and managed transactions (`execute_read`/`execute_write`) in `unit_of_work(timeout=...)` while preserving compatibility with test mock drivers. Lowered Compose `worker` Neo4j pool default to `30`. Redacted Neo4j password in schema-init warning logs. *(Fallback to `LocalGraphStore` on Bolt drop remains unchanged for demo-mode compatibility.)* | **Partially Remediated (controls added; split-brain fallback still open for multi-replica prod)** |
| **REL-07** | **P1** | Updated `backend/app/workers/cli.py` (`_resolve_worker_runner` / `run_standalone_worker`) to reuse `runtime.worker_runner` or pass `ai_gateway`, `evaluation_store`, and `metrics` explicitly, matching `ServiceContainer` wiring, with structured startup/signal/shutdown logging and optional DI parameters for testing. Updated `airflow/dags/chronograph_ingestion_dag.py` with `max_active_runs=1`, `execution_timeout=timedelta(minutes=45)`, `_should_ingest_samples()` (honoring `dag_run.conf["ingest_samples"]`, `CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES`, and disabling samples by default when `APP_ENV=production`), and `max_active_runs` on the non-Airflow fallback stub. *(XCom dataset sizing and cross-container `connector_state.json` locking remain pending.)* | **Partially Remediated** |

---

## 2. Files Modified & Preserved

### Modified in Phase 3.6B Commit
- `backend/app/config.py` — Added Neo4j and SQLAlchemy pool/timeout settings.
- `backend/app/db/database.py` — Parameterized `create_control_plane_engine()` with pool size, overflow, timeout, recycle, `connect_timeout`, and PostgreSQL `statement_timeout`.
- `backend/app/auth/store.py` — Added `IdentityStore.check_health(probe=..., timeout_seconds=...)` with cached fallback, `SET LOCAL statement_timeout`, and DSN/credential redaction.
- `backend/app/services/investigation_service.py` — Added concurrent `database` readiness probe (`max_workers=3`), `database_available` / `database_error` / `database` fields, `database_unavailable` and `database_probe_timeout` blockers, and shutdown fields in `build_health_report()`.
- `backend/app/api/routes_health.py` — Passed `services.identity_store` to `build_health_report()` for `/api/health` and `/api/ready`, enforced HTTP `503` whenever `database_available` is `False` (even with `?allow_demo=true`), and exposed `database_available` gauge in `/api/metrics`.
- `backend/app/graph/neo4j_store.py` — Added `_TimedNeo4jSession`, `_open_session()`, configurable driver pool/timeout parameters, redacted schema warning logs, and updated all `self.driver.session()` call sites to `self._open_session()`.
- `backend/app/workers/cli.py` — Wired `ai_gateway`, `evaluation_store`, and `metrics` via `_resolve_worker_runner()`, added structured lifecycle logs, and enabled clean testable shutdown injection.
- `airflow/dags/chronograph_ingestion_dag.py` — Added `max_active_runs=1`, `execution_timeout=timedelta(minutes=45)`, `_should_ingest_samples()` guard (forwarding `**context` in `task_validate_and_normalize`), and `max_active_runs` on fallback `DAG` stub.
- `backend/Dockerfile` — Changed `HEALTHCHECK` endpoint from `/api/health` to `/api/live` (`--start-period=20s`) and added `--timeout-graceful-shutdown 15`.
- `docker-compose.yml` — Switched `backend` healthcheck to `/api/live`, added `WORKER_EMBEDDED_ENABLED`, Neo4j/DB pool/timeout env vars on `backend` and `worker`, tightened `worker` DB healthcheck timeouts, and aligned `start_period: 20s`.
- `backend/tests/test_observability_and_ops.py` — Added `test_database_readiness_available_unavailable_and_timeout`.
- `backend/tests/test_graph_store.py` — Added `test_neo4j_driver_pool_limits_query_timeout_and_error_redaction`.
- `backend/tests/test_phase3_4_workers.py` — Added `test_sqlalchemy_pool_config_worker_cli_dependencies_and_airflow_guards`.
- `backend/tests/test_docker_config.py` — Added assertions for `/api/live` healthchecks, `--timeout-graceful-shutdown`, `WORKER_EMBEDDED_ENABLED`, `DB_POOL_SIZE`, and `NEO4J_QUERY_TIMEOUT_SECONDS`.
- `backend/tests/test_postgres_live.py` — Added `test_postgres_live_readiness_probe_and_pool_config` (runs in CI when `CHRONOGRAPH_TEST_POSTGRES_URL` is configured).
- `backend/tests/test_neo4j_live.py` — Added `test_live_neo4j_driver_pool_and_query_timeout` (runs in CI when Neo4j Bolt is reachable).

### Already Committed & Preserved on `main`
- `docs/PHASE3_6A_INDEPENDENT_SRE_AUDIT.md` (committed in `df16271`).
- `.env.example` (committed in `6c0e45f`, including Neo4j/DB pool variables and `CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES=false` disabling synthetic ingestion by default).
- `README.md` (committed in `5b717db`).
- `docs/PHASE2_INDEPENDENT_REVIEW.md` (preserved untracked).

---

## 3. Architectural Decisions

1. **Liveness vs. Readiness Separation:** Container `HEALTHCHECK` probes `/api/live` (zero I/O) to avoid cascading restarts during transient DB/Neo4j/Ollama blips. Load balancers and deployment readiness gates probe `/api/ready`, which checks PostgreSQL (`SELECT 1`), Neo4j, and required Ollama models concurrently within `READINESS_PROBE_TIMEOUT_SECONDS`.
2. **Database Health Is Non-Demo-Bypassable:** Unlike optional Neo4j demo fallback, an unreachable control-plane database breaks authentication, RBAC, revocation, conversations, quotas, investigations, and job queues. Therefore `/api/ready?allow_demo=true` still returns HTTP `503` when `database_available` is `False`.
3. **Budgeted Connection Capacity:** Total connections scale conservatively by default (`backend`: `5 + 10 = 15`, `worker`: `3 + 5 = 8`), leaving headroom inside PostgreSQL `max_connections=100` for Airflow, migrations, admin shells, and health probes prior to introducing PgBouncer.
4. **Transparent Neo4j Timeout Proxy:** `_TimedNeo4jSession` enforces `Query(..., timeout=...)` and `unit_of_work(timeout=...)` on real `neo4j.*` sessions without altering method signatures or breaking lightweight mock sessions in unit tests. DDL operations in `ensure_schema()` allow `max(query_timeout_seconds, 30.0)`.
5. **Sample Ingestion Opt-In in `.env.example`:** Preserving commit `6c0e45f`, `.env.example` sets `CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES=false` so scheduled DAG runs do not accidentally inject synthetic fixtures into real environments unless explicitly opted in via environment or `dag_run.conf={"ingest_samples": true}`.

---

## 4. Operational Configuration Reference

| Variable | Default (`config.py` / `.env.example`) | Compose `backend` | Compose `worker` |
| --- | --- | --- | --- |
| `DB_POOL_SIZE` | `5` | `${DB_POOL_SIZE:-5}` | `${WORKER_DB_POOL_SIZE:-3}` |
| `DB_MAX_OVERFLOW` | `10` | `${DB_MAX_OVERFLOW:-10}` | `${WORKER_DB_MAX_OVERFLOW:-5}` |
| `DB_POOL_TIMEOUT_SECONDS` | `15.0` | `${DB_POOL_TIMEOUT_SECONDS:-15.0}` | config default |
| `DB_POOL_RECYCLE_SECONDS` | `1800` | `${DB_POOL_RECYCLE_SECONDS:-1800}` | config default |
| `DB_CONNECT_TIMEOUT_SECONDS` | `5` | `${DB_CONNECT_TIMEOUT_SECONDS:-5}` | `${DB_CONNECT_TIMEOUT_SECONDS:-5}` |
| `DB_STATEMENT_TIMEOUT_MS` | `30000` | `${DB_STATEMENT_TIMEOUT_MS:-30000}` | `${DB_STATEMENT_TIMEOUT_MS:-30000}` |
| `NEO4J_MAX_CONNECTION_POOL_SIZE` | `50` | `${NEO4J_MAX_CONNECTION_POOL_SIZE:-50}` | `${NEO4J_MAX_CONNECTION_POOL_SIZE:-30}` |
| `NEO4J_CONNECTION_TIMEOUT_SECONDS` | `3.0` | `${NEO4J_CONNECTION_TIMEOUT_SECONDS:-3.0}` | `${NEO4J_CONNECTION_TIMEOUT_SECONDS:-3.0}` |
| `NEO4J_CONNECTION_ACQUISITION_TIMEOUT_SECONDS` | `5.0` | `${NEO4J_CONNECTION_ACQUISITION_TIMEOUT_SECONDS:-5.0}` | `${NEO4J_CONNECTION_ACQUISITION_TIMEOUT_SECONDS:-5.0}` |
| `NEO4J_MAX_CONNECTION_LIFETIME_SECONDS` | `1800` | config default | config default |
| `NEO4J_MAX_TRANSACTION_RETRY_TIME_SECONDS` | `15.0` | config default | config default |
| `NEO4J_QUERY_TIMEOUT_SECONDS` | `15.0` | `${NEO4J_QUERY_TIMEOUT_SECONDS:-15.0}` | `${NEO4J_QUERY_TIMEOUT_SECONDS:-15.0}` |
| `WORKER_EMBEDDED_ENABLED` | `true` (`config.py`) / `false` (`.env.example`) | `${WORKER_EMBEDDED_ENABLED:-true}` | `"false"` |
| `CHRONOGRAPH_AIRFLOW_INGEST_SAMPLES` | non-prod default / `false` (`.env.example`) | N/A | N/A (Airflow) |

---

## 5. Local Verification Results

- **`python -m pip check` (`backend/`):** `No broken requirements found.`
- **`ruff check --config pyproject.toml app tests ..\airflow\dags`:** `All checks passed!`
- **`python -m compileall -q app tests ..\airflow\dags`:** Exit `0`
- **`python -m pytest --ignore=tests/test_neo4j_live.py -q -ra`:** **`119 passed, 12 skipped, 3 warnings in 440.10s`**
  - *Skipped locally:* `3` live SaaS connector tests (`tests/test_connectors.py`, require `RUN_LIVE_SAAS_TESTS=1` and tokens), `1` live PostgreSQL migration test (`tests/test_phase3_3_migrations.py`), and `8` live PostgreSQL 16 tests (`tests/test_postgres_live.py`, require `CHRONOGRAPH_TEST_POSTGRES_URL`).
  - *Excluded locally:* `tests/test_neo4j_live.py` (Docker Engine pipe access denied in Windows sandbox, `npipe:////./pipe/docker_engine`).
- **Frontend (`frontend/`):**
  - `npm run typecheck` (`tsc --noEmit`): Exit `0`
  - `npm run lint` (`next lint`): `No ESLint warnings or errors`
  - `npm test -- --watchAll=false`: `Test Suites: 1 passed, 1 total`, `Tests: 8 passed, 8 total`
  - `npm run build` (`next build`, Next.js `15.5.31`): `✓ Compiled successfully in 17.2s`, Exit `0`
- **Docker Compose validation (`docker-compose --env-file .env.example ... config --quiet`):**
  - Base stack: Exit `0`
  - `--profile with-worker --profile with-airflow --profile with-keycloak`: Exit `0`
  - `-f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama`: Exit `0`
- **Local secret pattern check (`git grep`):** Zero matches for AWS keys, GitHub PATs, or PEM private key headers. Full Gitleaks scan executes in GitHub Actions.
- **Note on Live PostgreSQL 16 & Neo4j 5 Verification:** Live database suites were **not** executed against local containers inside this Windows sandbox and are verified via GitHub Actions CI after pushing this commit.

---

## 6. Remaining P0 / P1 / P2 Blockers (Explicitly NOT Resolved by Phase 3.6B)

- **P0 — `DR-01` (OPEN):** No PostgreSQL 16 `pg_dump`/PITR backup & restore runbook or automation (nor `keycloak_data` / `airflow_db_data` backup docs).
- **P0 — `SEC-01` (OPEN):** No TLS/HTTPS reverse proxy/ingress termination, HSTS, Bolt TLS, PostgreSQL `sslmode`, or trusted `--proxy-headers` handling.
- **P1 — `PERF-01` / `PERF-07` (OPEN):** Process-local rate limiter, metrics, and circuit breaker restrict FastAPI to `--workers 1`; zero sustained k6/Locust load or chaos tests have been executed.
- **P1 — `DR-02` / `DR-03` (OPEN):** No automated, encrypted off-host backups, retention policy, defined RPO/RTO SLAs, or tested restore drills.
- **P1 — `OBS-02` (OPEN):** Prometheus server, Grafana dashboards, and Alertmanager SLO/DLQ alerting rules are not implemented.
- **P1 — `SEC-02` / `SEC-03` / `SEC-04` (OPEN):** Keycloak Compose profile uses `start-dev` + H2 DB; `frontend/` carries `2` prod npm vulnerabilities (`next` / `postcss` per Phase 3.6A audit) plus missing CSP/HSTS headers and browser OIDC PKCE flow; CI lacks `pip-audit` and container/SBOM scanning (`Trivy`/`Grype`).
- **P1/P2 Partial Items Carried Forward:** Multi-replica Alembic startup advisory lock / init-job (`REL-05`), Neo4j drop split-brain vs. demo fallback policy (`REL-06`), Airflow XCom payload reduction & cross-container `connector_state.json` lock (`REL-07`).

**Gate Status:** Controlled single-host staging load testing may proceed **only** once Phase 3.6B CI is green across all 5 mandatory jobs. Do **not** proceed to production rollout until `DR-01`, `SEC-01`, remaining `P1` items, load tests, and restore drills are completed and independently verified.
