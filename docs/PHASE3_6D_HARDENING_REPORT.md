# ChronoGraph Phase 3.6D — Security & Operational Hardening (Wave 2)

- **Baseline Commit:** `69b6cee7aab75c7dcec564e5e820fc07421ef334` (`main`, Phase 3.6C complete, 5/5 CI passed)
- **Scope:** `SEC-02` (Keycloak PostgreSQL & TLS), Airflow Fernet key & dedicated PG 15 backup scripts, `DR-02` (scheduling, encrypted off-host replication, WAL/PITR design), and `DR-03`/`DR-04` (controlled live isolated cross-store PostgreSQL 16 + Neo4j 5 recovery drill)
- **Safety:** Zero existing database volumes deleted or overwritten; zero modifications to `medicore-*` containers or data; `docs/PHASE2_INDEPENDENT_REVIEW.md` preserved untouched.

---

## 1. Completed Wave 2 Workstreams

### 1.1 `SEC-02` — Keycloak Migration from H2 to PostgreSQL 16 + TLS Override
- Added dedicated **`keycloak-postgres`** (`postgres:16-alpine`, `keycloak_db_data` volume, healthcheck) inside the `with-keycloak` profile in `docker-compose.yml`.
- Migrated **`keycloak`** (`quay.io/keycloak/keycloak:26.0`) to `KC_DB=postgres` with `KC_DB_URL=jdbc:postgresql://keycloak-postgres:5432/${KEYCLOAK_DB_NAME:-keycloak}?sslmode=${KEYCLOAK_DB_SSLMODE:-prefer}`, `depends_on: keycloak-postgres: service_healthy`, `KC_METRICS_ENABLED=true`, and a `/health/ready` healthcheck.
- Removed the embedded H2 mount (`/opt/keycloak/data/h2`) from `keycloak` while **preserving the `keycloak_data` volume declaration** so existing dev data is never deleted automatically.
- Added **`docker-compose.keycloak-tls.yml`** production override enforcing `start` mode, `KC_HTTP_ENABLED=false`, `KC_HOSTNAME_STRICT=true`, `KC_PROXY_HEADERS=xforwarded`, TLS cert/key mounts, and `sslmode=require`.
- Added `docker/keycloak/tls/`, `*.key`, and `*.pem` to `.gitignore`.

### 1.2 Airflow Security — `AIRFLOW__CORE__FERNET_KEY` & Dedicated PG 15 Backup
- Wired `AIRFLOW__CORE__FERNET_KEY: ${AIRFLOW_FERNET_KEY:-}` on **`airflow-init`**, **`airflow-webserver`**, and **`airflow-scheduler`** in `docker-compose.yml`, and documented secure key generation in `.env.example` (no literal secret committed).
- Added dedicated Airflow metadata backup scripts:
  - **`scripts/dr/backup_airflow_postgres.ps1`** (Windows PowerShell 5.1+ quote-safe)
  - **`scripts/dr/backup_airflow_postgres.sh`** (POSIX Bash with `EXIT`/`INT`/`TERM` traps, `MSYS_NO_PATHCONV=1`, portable SHA-256 & Python resolver)
- Both scripts enforce a fail-closed allowlist targeting **only** `chronograph` / `airflow-postgres` / `chronograph-airflow-db` / DB `airflow` / **PostgreSQL major version `15`**, explicitly rejecting `postgres`, `chronograph-postgres`, `medicore-postgres`, and `keycloak-postgres`.
- Emit BOM-free UTF-8 `schema_version: 2` manifests with `fernet_key_reminder` and strictly scoped `chronograph-airflow-*` dry-run retention.

### 1.3 `DR-02` — Scheduled Backups, Off-Host Immutable Replication & WAL/PITR Design
- **`scripts/dr/register_backup_schedule.ps1`** — Dry-run by default; previews (or registers with `-Apply`) a daily Windows Task Scheduler backup job.
- **`scripts/dr/chronograph-backup.cron.example`** — Linux cron schedule template (`02:00 UTC` PG 16, `02:15 UTC` Airflow PG 15, `02:30 UTC` off-host replication).
- **`scripts/dr/replicate_backups.sh`** — Dry-run by default; verifies `.sha256` sidecars before uploading to `s3://` (`--sse aws:kms`) or `gs://`, and **refuses plaintext `.dump` uploads** unless `ALLOW_PLAINTEXT_UPLOAD=true` is set explicitly.

#### WAL Archiving & Point-in-Time Recovery (PITR) Design
Current Compose runs standalone `postgres:16-alpine` logical snapshots (`pg_dump`), giving daily/hourly RPO (`<= 24h` or `<= 1h`). To reach **`RPO <= 5–15 min`** in production:
1. Enable `wal_level=replica`, `archive_mode=on`, and `archive_command` pushing compressed WAL segments to Object Lock / WORM object storage (via **pgBackRest** or **Barman**), OR migrate control-plane PostgreSQL to a managed service with native continuous PITR (AWS RDS/Aurora, GCP Cloud SQL, Azure Flexible Server).
2. Store encryption keys (`age`/GPG/KMS) and `AIRFLOW_FERNET_KEY` in a separate secret manager (not alongside backup buckets).
3. Monitor backup freshness and WAL lag with Prometheus alerts (`time() - last_backup_success_ts > 90000` for daily snapshots).

### 1.4 `DR-03` / `DR-04` — Controlled Cross-Store Recovery Drill (PG 16 + Neo4j 5)
Added **`scripts/dr/run_cross_store_drill.py`** and executed it live against disposable isolated `--rm --network none` containers (`postgres:16-alpine` + `neo4j:5`, zero impact on existing volumes or `medicore-*`).

**Key operational lesson caught during drill:** Stopping Neo4j with `docker rm -f` (`SIGKILL`) leaves an active logical log causing `neo4j-admin database dump` to fail. Using graceful `docker stop -t 45` before dumping succeeded cleanly.

**Measured Live Cross-Store Drill Results (`2026-12-26`):**
| Metric | Measured Value |
| --- | --- |
| Overall Drill Status | **`PASSED`** |
| Restored Alembic Revision | `0005_phase35_gateway_eval` |
| PostgreSQL Control-Plane Tables Verified | **`20 / 20`** |
| PostgreSQL Custom Dump Size | `45,287` bytes (`sha256: 67787b2d...0b3e`) |
| Neo4j 5 Dump Size | `14,109` bytes (`sha256: c74e5b74...4b3d`) |
| Cross-Store Watermark Matched (`connector_watermarks.cursor` -> Neo4j `:Source.id`) | `drill-src-001` (`1` matched source) |
| Backup Phase Elapsed (PG dump + clean stop + Neo4j dump) | **`27.12 s`** |
| Restore Phase Elapsed (PG restore + Neo4j load + startup) | **`52.27 s`** |
| Total End-to-End Drill Duration (incl. seed & verify) | **`133.23 s`** |

---

## 2. Automated Validation Results (`2026-12-26`)

| Check | Result |
| --- | --- |
| `ruff check --config pyproject.toml tests/test_phase3_6d_hardening.py ../scripts/dr/run_cross_store_drill.py` | Exit `0` (`All checks passed!`) |
| `python -m compileall -q tests/test_phase3_6d_hardening.py ../scripts/dr/run_cross_store_drill.py` | Exit `0` |
| `bash -n scripts/dr/backup_airflow_postgres.sh scripts/dr/replicate_backups.sh` | Exit `0` |
| `docker compose --env-file .env.example config --quiet` (base, `with-airflow`, `with-keycloak`, and `with-keycloak` + `docker-compose.keycloak-tls.yml`) | Exit `0` (`COMPOSE_36D_OK:0`) |
| `pytest tests/test_phase3_6d_hardening.py tests/test_docker_config.py -v` | **6 passed in 10.30s** |
| Live `scripts/dr/run_cross_store_drill.py` (PG 16 + Neo4j 5) | **`PASSED`** (`27.12s` backup / `52.27s` restore / `133.23s` total) |
| `git diff --check` | Exit `0` |

---

## 3. Remaining Limitations & External Prerequisites
1. **Live Keycloak container startup not run locally:** `docker-compose.yml` and `docker-compose.keycloak-tls.yml` were validated statically; pulling `quay.io/keycloak/keycloak:26.0` and provisioning production TLS certificates + PostgreSQL SSL certs remain deployment prerequisites.
2. **Existing `chronograph-airflow-db` & `chronograph-postgres`:** `medicore-postgres` still holds host `127.0.0.1:5432`; primary `chronograph-postgres` has not yet been started on this host.
3. **Production host scheduling & immutable buckets:** `register_backup_schedule.ps1`, `chronograph-backup.cron.example`, and `replicate_backups.sh` run dry-run by default until cloud buckets/KMS/encryption keys are provisioned.
4. **WAL/PITR (`pgBackRest`/managed RDS)** and **live `gpg`/`age` keyring encryption** remain deployment-stage items.
5. **Recommended Next Milestone:** **Phase 3.6E — Observability Stack, Reverse Proxy TLS & CI Supply-Chain Scanning** (`SEC-01` Caddy/Nginx TLS ingress + Next.js security headers, `SEC-04` `pip-audit`/Trivy CI checks, `OBS-02` Prometheus/Grafana/Alertmanager bundle, and controlled load benchmark `PERF-07`).
