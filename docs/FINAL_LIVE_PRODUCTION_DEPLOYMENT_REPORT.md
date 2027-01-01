# ChronoGraph — Final Live Production Deployment Report (₹0 Budget)

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `257c5f54f4bcea88173dbbf59f4a2431314b8c42`
**Hosting Budget:** `₹0 / month` (no paid services, subscriptions, or cloud resources created)

---

## 1. Acceptance Status Table

| Requirement | Status | Evidence |
|---|---|---|
| **Linux production server** | **Blocked** (user account/card verification required) | Automated provisioning & deploy scripts created and syntax-verified (`scripts/deploy/provision_ubuntu.sh`, `scripts/deploy/deploy_prod.sh`). No live server exists yet. |
| **Domain and DNS** | **Blocked** (user registration & server IP required) | Caddy ACME HTTPS config verified statically (`docker/caddy/Caddyfile`, `docker-compose.tls.yml`). No real domain/IP/certificate provisioned. |
| **Immutable off-site backups** | **Blocked** (user B2 account & `age` keypair required) | Backblaze B2 (`10 GB` permanently free, **no credit card**, S3-compatible, native **Object Lock WORM**) selected. PG 16 + Airflow PG 15 + new `scripts/dr/backup_neo4j.sh` scripts verified locally (`83/83` DR tests + `bash -n`). |
| **Production monitoring notifications** | **Blocked** (user Telegram bot token / SMTP creds required) | Expanded `monitoring/prometheus/alerts.yml` to **12 rules** (backend, frontend, PG, Neo4j, 5xx, latency, connectors, AI quotas, CPU, memory, disk, backup overdue) + created free Telegram/Gmail SMTP template `monitoring/alertmanager/alertmanager.prod.yml.example`. Live webhook delivery was verified in Phase 3.7B; real Telegram/email delivery awaits user tokens. |

---

## 2. Selected ₹0 Free-Tier Stack & Disclosures

| Layer | Selected Option | Cost (INR) | Card Required? | Key Limits & Notes |
|---|---|---:|---|---|
| **Linux Server** | **Oracle Cloud Always Free** (Ubuntu 24.04 LTS, Ampere A1 ARM) | **₹0 / mo** | **Yes** (identity verification hold only, not billed on Free Tier) | **2 OCPUs, 12 GB RAM** (halved from older 4/24 GB limit); Home Region lock; idle instances may be reclaimed; strict anti-fraud card filter. |
| **Domain / DNS** | **DuckDNS** (`<name>.duckdns.org`) | **₹0 / mo** | **No** | Free community DDNS compatible with Caddy ACME HTTP-01/TLS-ALPN-01. Note: occasional `SERVFAIL`; Let's Encrypt uses **64-day** default cert lifetimes (auto-renewed by Caddy). |
| **Immutable Backups** | **Backblaze B2** (`10 GB` free, S3-compatible) | **₹0 / mo** | **No** | Native **Object Lock** (Governance & Compliance WORM immutability), free egress up to 3x monthly storage, free Class A/B/C API calls. |
| **Alert Notifications** | **Telegram Bot API** (`@BotFather`) + optional **Gmail SMTP** (App Password) | **₹0 / mo** | **No** | Free, unlimited instant push alerts with recovery notifications (`send_resolved: true`). |

---

## 3. Repository Automation Added

1. **[`scripts/deploy/provision_ubuntu.sh`](../scripts/deploy/provision_ubuntu.sh)** — Non-destructive Ubuntu 24.04 LTS bootstrap (Docker Engine + Compose v2, `ufw` allowing only `22`/`80`/`443`, `fail2ban`, `age`, `rclone`, `jq`, `cron`, secure directory permissions).
2. **[`scripts/deploy/deploy_prod.sh`](../scripts/deploy/deploy_prod.sh)** — Validates `.env` has no `CHANGE_ME` / `example.com` placeholders, validates combined Compose config, builds & starts with TLS + observability profiles without deleting volumes, probes `/api/ready`, and verifies public `/api/metrics` returns `403`.
3. **[`scripts/dr/backup_neo4j.sh`](../scripts/dr/backup_neo4j.sh)** — Safe offline Neo4j 5 dump wrapper with graceful stop (`-t 45`), `--network none` read-only volume mount, optional `age` encryption, and SHA-256 checksum (refuses any container matching `medicore`).
4. **[`monitoring/prometheus/alerts.yml`](../monitoring/prometheus/alerts.yml)** — Expanded from 7 to **12 alert rules** (added `ChronoGraphFrontendDown`, `ChronoGraphHostHighCpu`, `ChronoGraphHostHighMemory`, `ChronoGraphHostDiskLow`, and `ChronoGraphBackupFailed`).
5. **[`monitoring/alertmanager/alertmanager.prod.yml.example`](../monitoring/alertmanager/alertmanager.prod.yml.example)** — Free Telegram + Gmail SMTP receiver template with severity routing and `send_resolved: true` (zero secrets committed; default `alertmanager.yml` kept safe).

---

## 4. Exact Manual Steps Required from User to Go Live (₹0)

1. **Oracle Cloud Always Free:** Register at `cloud.oracle.com` (complete card verification hold, pick nearest region with Ampere A1 capacity), launch **Ubuntu 24.04 LTS ARM (2 OCPU, 12 GB RAM)**, open ingress TCP `80`/`443` in VCN Security List, SSH in, and run:
   ```bash
   sudo bash scripts/deploy/provision_ubuntu.sh
   ```
2. **DuckDNS:** Register at `duckdns.org`, create `<name>.duckdns.org`, and point it to the VM's public IP.
3. **Backblaze B2 + `age`:** Register free (no card) at `backblaze.com/b2`, create a bucket with **Object Lock** enabled, create a scoped Application Key, generate an offline `age` keypair (`age-keygen -o chronograph-backup.agekey`), and configure `rclone` + `cron` backup jobs (`backup_postgres.sh`, `backup_airflow_postgres.sh`, `backup_neo4j.sh`, `replicate_backups.sh`).
4. **Telegram Bot / Gmail SMTP:** Message `@BotFather` on Telegram for a free bot token, get your chat ID, copy `monitoring/alertmanager/alertmanager.prod.yml.example` outside Git (`/opt/chronograph/secrets/alertmanager.yml`), fill in real values, and mount it into Alertmanager.
5. **Deploy & Verify:** Populate `/opt/chronograph/.env` (`chmod 600`) and run `bash scripts/deploy/deploy_prod.sh`.

---

## 5. Verification Results (This Pass)

- **Hardening & YAML tests:** `pytest tests/test_phase3_6e_hardening.py tests/test_docker_config.py -q` → **`6 passed in 0.37s`**; `YAML_OK` for `alerts.yml` and `alertmanager.prod.yml.example`.
- **Bash syntax checks (`bash -n`):** `provision_ubuntu.sh`, `deploy_prod.sh`, `backup_neo4j.sh` → **`BASH_SYNTAX_EXIT=0`**.
- **Prior verified baselines preserved:** Full backend `pytest` (`168 passed, 61 skipped, 0 failed`), DR suite (`83/83 passed`), frontend `typecheck`/`lint`/`jest`/`build` all green, `trivy-fs` & `trivy-frontend` **`0 HIGH / 0 CRITICAL`**.
- **Live deployment URL:** *None yet — application is not publicly live until steps 1–5 above are executed on a provisioned server.*
