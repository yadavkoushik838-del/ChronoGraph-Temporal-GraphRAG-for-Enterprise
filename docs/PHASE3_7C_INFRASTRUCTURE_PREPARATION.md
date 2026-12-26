# ChronoGraph — Phase 3.7C Infrastructure Preparation Guide

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `f8f13f701d004fcb11355decafec1026fbcc6d4d`
**Mode:** Documentation & placeholder templates only. No cloud resources provisioned, no live deployment executed, no real secrets included.

---

## 1. Dedicated Linux Host Setup

### Minimum Sizing
- **OS:** Ubuntu 24.04 LTS (or Debian 12)
- **Compute / RAM:** `4+ vCPU`, `8–16 GB RAM` (`16 GB` recommended with Airflow + Ollama + observability)
- **Disk:** `80+ GB SSD` (separate volume recommended for `/var/lib/docker`)
- **Firewall:** Allow inbound TCP `22` (SSH, IP-restricted), `80` (ACME HTTP-01 + redirect), `443` (HTTPS). Keep `5432`, `7474`, `7687`, `8000`, `3000`, `8080`, `9090`, `9093`, `3001` bound to `127.0.0.1` only.

### Bootstrap Commands (run on target host)
```bash
sudo apt-get update && sudo apt-get upgrade -y
sudo apt-get install -y ca-certificates curl gnupg jq age cron ufw
# Install Docker Engine + Compose v2 plugin from official Docker repo
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker "$USER"
sudo ufw allow OpenSSH
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw --force enable
# Install AWS CLI v2 or rclone for S3-compatible off-host replication
# (Choose one based on your backup provider)
```

---

## 2. Domain, DNS & Caddy ACME TLS Configuration

1. Create DNS records pointing to the host's public IP:
   - `A` record: `<YOUR_DOMAIN>` -> `<HOST_PUBLIC_IPV4>`
   - `AAAA` record (optional): `<YOUR_DOMAIN>` -> `<HOST_PUBLIC_IPV6>`
2. Verify resolution before starting Caddy:
   ```bash
   dig +short <YOUR_DOMAIN> A
   ```
3. Set `CHRONOGRAPH_DOMAIN` and `CADDY_ACME_EMAIL` in `.env` (see Section 3).
4. `docker/caddy/Caddyfile` automatically provisions and renews Let's Encrypt/ZeroSSL certificates, redirects HTTP→HTTPS, sets `Strict-Transport-Security`, strips `Server`/`X-Powered-By`, disables buffering on `/api/query/stream`, enforces a `10MB` body limit, and returns `403 Forbidden` on public `/api/metrics`.

---

## 3. Production Environment Variable Template (Placeholders Only)

Copy to `.env` on the target host (`chmod 600 .env`) and **never commit `.env` to Git**:

```env
# --- Runtime & Auth ---
APP_ENV=production
AUTH_MODE=legacy_api_key
CHRONOGRAPH_API_KEY=<GENERATE_32+_BYTE_SECRET>
CORS_ORIGINS=https://<YOUR_DOMAIN>

# --- TLS Ingress (Caddy) ---
CHRONOGRAPH_DOMAIN=<YOUR_DOMAIN>
CADDY_ACME_EMAIL=<OPS_EMAIL@YOUR_DOMAIN>
CHRONOGRAPH_TLS_BIND_HOST=0.0.0.0

# --- Frontend ---
NEXT_PUBLIC_API_URL=https://<YOUR_DOMAIN>

# --- PostgreSQL 16 (Primary Control Plane) ---
POSTGRES_DB=chronograph
POSTGRES_USER=chronograph
POSTGRES_PASSWORD=<GENERATE_STRONG_PG_PASSWORD>
DOCKER_IDENTITY_DATABASE_URL=postgresql+psycopg://chronograph:<URL_ENCODED_PG_PASSWORD>@postgres:5432/chronograph

# --- Neo4j 5 ---
NEO4J_USERNAME=neo4j
NEO4J_PASSWORD=<GENERATE_STRONG_NEO4J_PASSWORD>

# --- Airflow (when enabling --profile with-airflow) ---
AIRFLOW_DB_USER=airflow
AIRFLOW_DB_PASSWORD=<GENERATE_STRONG_AIRFLOW_DB_PASSWORD>
AIRFLOW_DB_NAME=airflow
AIRFLOW_ADMIN_USER=airflow
AIRFLOW_ADMIN_PASSWORD=<GENERATE_STRONG_AIRFLOW_ADMIN_PASSWORD>
AIRFLOW_FERNET_KEY=<GENERATE_FERNET_KEY_BASE64>
AIRFLOW_WEBSERVER_SECRET=<GENERATE_32+_BYTE_SECRET>
AIRFLOW_SCHEDULER_MEM_LIMIT=2g

# --- Observability ---
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=<GENERATE_STRONG_GRAFANA_PASSWORD>
PROMETHEUS_RETENTION=30d
```

Generate secret values locally on the host:
```bash
# Random hex secret:
openssl rand -hex 32
# Airflow Fernet key:
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

---

## 4. Immutable Off-Host Backup Storage (S3 / Compatible)

1. Create a dedicated bucket (e.g. `chronograph-prod-backups`) with:
   - **Versioning:** Enabled
   - **Object Lock:** Enabled (`COMPLIANCE` or `GOVERNANCE` mode, e.g., `30`-day default retention)
   - **Public Access:** Blocked
   - **Encryption at Rest:** SSE-S3 or SSE-KMS
2. Create a least-privilege IAM policy allowing `s3:PutObject`, `s3:ListBucket`, and `s3:GetObject` only on `arn:aws:s3:::<BUCKET_NAME>/chronograph/*` (deny `s3:DeleteObject` for backup writer role).

---

## 5. Encryption (`age` / `GPG`) & Off-Host Replication

1. Generate an `age` keypair (keep the **private key offline** in a password manager / HSM; place only the **public key** on the backup host):
   ```bash
   age-keygen -o /secure-offline/chronograph-backup.agekey
   ```
2. Encrypt & verify checksums via existing DR scripts:
   - PostgreSQL 16: `scripts/dr/backup_postgres.sh` (generates `.dump`, `.sha256`, and v2 JSON manifest; refuses non-ChronoGraph targets).
   - Airflow PG 15: `scripts/dr/backup_airflow_postgres.sh`.
3. Replicate encrypted artifacts off-host with `scripts/dr/replicate_backups.sh` (uses `aws s3 cp` / `rclone` without deleting local copies before upload verification).

---

## 6. Backup Scheduling (Linux `cron`)

Install using `scripts/dr/chronograph-backup.cron.example` as a template (`crontab -e`):

```cron
# Daily PostgreSQL 16 backup at 02:00 UTC
0 2 * * * /opt/chronograph/scripts/dr/backup_postgres.sh >> /var/log/chronograph/backup-pg.log 2>&1
# Daily Airflow PostgreSQL 15 backup at 02:30 UTC
30 2 * * * /opt/chronograph/scripts/dr/backup_airflow_postgres.sh >> /var/log/chronograph/backup-airflow.log 2>&1
# Off-host encrypted replication at 03:00 UTC
0 3 * * * /opt/chronograph/scripts/dr/replicate_backups.sh >> /var/log/chronograph/replicate.log 2>&1
```

---

## 7. Multi-Worker Linux Load & Soak Testing

1. Run backend with `WORKER_EMBEDDED_ENABLED=false` (plus a dedicated worker process) and multiple Uvicorn workers behind Caddy:
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 2 --proxy-headers --forwarded-allow-ips="*" --timeout-graceful-shutdown 15
   ```
2. Execute bounded read-only benchmark against staging HTTPS:
   ```bash
   python3 scripts/perf/benchmark_api.py --mode live --base-url https://<YOUR_DOMAIN> --requests 300 --concurrency 16
   ```
3. Record `RPS`, `p50`, `p95`, `p99`, error rate, and `docker stats --no-stream`.

---

## 8. Production Deployment & Rollback Procedure

### Deploy
```bash
git clone https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise.git /opt/chronograph
cd /opt/chronograph
# Mount read-only Prometheus bearer token file matching CHRONOGRAPH_API_KEY
# Configure real Alertmanager receivers in monitoring/alertmanager/alertmanager.yml (never commit secrets)
docker compose -f docker-compose.yml -f docker-compose.tls.yml -f docker-compose.observability.yml \
  --profile with-tls --profile with-observability up -d --build
# Verify health
curl -fsS https://<YOUR_DOMAIN>/api/ready
curl -fsS -o /dev/null -w "%{http_code}\n" https://<YOUR_DOMAIN>/api/metrics   # Expect 403
```

### Rollback
```bash
git checkout <PREVIOUS_VERIFIED_COMMIT_SHA>
docker compose -f docker-compose.yml -f docker-compose.tls.yml -f docker-compose.observability.yml \
  --profile with-tls --profile with-observability up -d --build
# Restore DB only if a schema migration must be reversed (isolated check first!):
# scripts/dr/verify_postgres_restore.sh <BACKUP_DUMP_FILE>
```

---

## 9. User-Action Checklist Before Phase 3.7C Cutover

- [ ] Provision dedicated Linux host (4+ vCPU, 8–16 GB RAM, Docker + Compose v2)
- [ ] Configure DNS `A`/`AAAA` records and open TCP `80`/`443`
- [ ] Supply `CHRONOGRAPH_DOMAIN` and `CADDY_ACME_EMAIL`
- [ ] Provision immutable S3-compatible bucket + least-privilege backup IAM credentials
- [ ] Generate offline `age` (or GPG) keypair and store private key safely
- [ ] Populate `.env` (`chmod 600`) with generated production secrets
- [ ] Mount read-only Prometheus bearer-token file & uncomment `authorization:` in `monitoring/prometheus/prometheus.yml`
- [ ] Configure real Alertmanager notification receiver (Slack/PagerDuty/SMTP) outside Git
- [ ] Confirm target RPO/RTO SLAs and approved load-test window
