# ChronoGraph — Phase 3.7C Prerequisite Assessment

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Verified Baseline Commit:** `2720bdfb782c61326a08eee0d327c37b60331ed4` (Phase 3.7B closed, CI 9/9 green)
**Assessment Type:** Read-only prerequisite check (no deployment, no cloud resources created, no containers/volumes modified).

---

## Readiness Decision

**`NOT READY` — Blocked by external infrastructure and user-provided secrets/configuration.**
All code, Docker Compose overrides, TLS/observability configs, and backup/restore scripts are ready and tested; Phase 3.7C execution must wait until the missing prerequisites below are provisioned.

---

## Prerequisite Classification Matrix

| # | Prerequisite | Classification | Evidence / Required Action |
|---|---|---|---|
| **1** | **Dedicated Linux / cloud host** (4+ vCPU, 8–16 GB RAM, Docker Engine + Compose v2, no port collision with `medicore-postgres` on `5432`) | **Missing** | Current environment is a Windows workstation where `medicore-postgres` holds `127.0.0.1:5432` and `chronograph-postgres` is not running. |
| **2** | **Domain, DNS `A`/`AAAA` records & ACME email** (`CHRONOGRAPH_DOMAIN`, `CADDY_ACME_EMAIL`, inbound TCP `80`/`443`) | **Requires user action** | `docker/caddy/Caddyfile` & `docker-compose.tls.yml` validated statically; no domain, public DNS, or ACME email present in local `.env`. |
| **3** | **Encrypted off-host backup storage & tooling** (`gpg` or `age`, plus `aws`/`rclone` or S3-compatible immutable bucket with Object Lock) | **Missing** | `scripts/dr/replicate_backups.sh` exists, but none of `gpg`, `age`, `aws`, or `rclone` are installed locally, and no remote backup bucket is configured. |
| **4** | **PostgreSQL 16 & Airflow PG 15 backup scheduling** (`cron` via `scripts/dr/chronograph-backup.cron.example` or Task Scheduler via `register_backup_schedule.ps1`) | **Available but unverified** | Scripts tested individually; live scheduled execution requires target Linux host with running `chronograph-postgres` (PG 16) and `chronograph-airflow-db` (PG 15). |
| **5** | **Restore & formal RPO/RTO verification procedures** (`verify_postgres_restore.{sh,ps1}`, `run_cross_store_drill.py`) | **Available and verified** (isolated scale) | Isolated PG 16 restore (`45,554` B in `6.16s`) and cross-store PG 16 + Neo4j 5 drill verified; production-scale RPO/RTO SLA drill requires target host & populated dataset. |
| **6** | **Multi-worker Linux load & soak testing** (`uvicorn --workers 2..4 --proxy-headers` with `WORKER_EMBEDDED_ENABLED=false`, dedicated worker container, `scripts/perf/benchmark_api.py --mode live`) | **Missing** | Requires target Linux host; single-worker Windows/Docker benchmark already verified in Phase 3.6I (`126.35` RPS `/api/live`, `22.66` RPS `/api/ready`). |
| **7** | **Production secrets & credentials** (`CHRONOGRAPH_API_KEY`, `POSTGRES_PASSWORD`, `NEO4J_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET`, `GRAFANA_ADMIN_PASSWORD`, Prometheus bearer-token file, real Alertmanager receiver config/webhooks, optional OIDC/Slack/GitHub/Jira credentials) | **Requires user action** | Local `.env` exists but contains **none** of the Phase 3.7C keys (`DOMAIN`, `ACME`, `CADDY`, `BACKUP`, `FERNET`, `GRAFANA`, `PROMETHEUS`, `ALERT`, `OIDC`, `AUTH_MODE`, `POSTGRES`). No secret values were printed or logged. |

---

## Exact Missing Prerequisites to Unblock Phase 3.7C

1. Provision a dedicated Linux host (4+ vCPU, 8–16 GB RAM, Docker + Compose v2, ports `80`/`443` open).
2. Point a real domain's DNS to that host and supply `CHRONOGRAPH_DOMAIN` + `CADDY_ACME_EMAIL`.
3. Provision an immutable S3-compatible/off-host backup bucket and install `age`/`gpg` + `aws`/`rclone` on the host.
4. Inject production secrets (never committed to Git): PG/Neo4j passwords, `CHRONOGRAPH_API_KEY`, `AIRFLOW_FERNET_KEY`, `GRAFANA_ADMIN_PASSWORD`, Prometheus bearer-token secret file, and real Alertmanager receiver configuration.
5. Confirm target RPO/RTO SLA numbers and authorized load-test concurrency window.
