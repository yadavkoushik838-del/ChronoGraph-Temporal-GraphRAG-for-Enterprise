# ChronoGraph Phase 3.6C — Disaster Recovery Audit & PostgreSQL 16 Backup Strategy

- **Audit Baseline:** `8d439fb0642ca41bd72c05dcbd9b0f93164c3207` (`main`, synchronized with `origin/main`)
- **Prior Audit Reference:** `docs/PHASE3_6A_INDEPENDENT_SRE_AUDIT.md` (`DR-01`, `DR-02`, `DR-03`, `DR-04`)
- **Scope:** Disaster-recovery audit, fail-closed PostgreSQL 16 backup & isolated restore-verification automation, encrypted storage/retention guidance, Airflow/Keycloak/Neo4j separation assessment, and recovery runbooks
- **Git Status:** Phase 3.6C implementation & verification ready for commit on `main` (`8d439fb`)
- **Verification & Readiness Status:** **LIVE ISOLATED RESTORE VERIFIED; FULL STACK BACKUP DRILL PENDING** — Both `verify_postgres_restore.ps1` (`15.92s`) and `verify_postgres_restore.sh` (`17.77s`) passed live inside isolated `postgres:16-alpine` (`--rm`, `--network none`, zero named volumes) containers against a `45,119`-byte custom-format dump of the 20-table control-plane schema (`alembic_version == 0005_phase35_gateway_eval`). Live `backup_postgres.{ps1,sh}` execution against a running `chronograph-postgres` container has **not** yet been run on this host because:
  1. Docker Desktop Engine is running on this host with `chronograph-neo4j`, `chronograph-backend`, `chronograph-frontend`, and `--profile with-airflow` containers (`chronograph-airflow-db` PG 15), **plus** an unrelated stack (`medicore-postgres` PG 16 bound to `127.0.0.1:5432`).
  2. The dedicated ChronoGraph primary **`chronograph-postgres` (`postgres:16-alpine`) container and `postgres_data` volume do NOT currently exist** on this Docker host.
  3. Automated backup scheduling, off-host WORM replication, and WAL/PITR archiving (`DR-02`) remain Wave 2 operational items.

---

## 1. Disaster-Recovery Audit of Stateful Services & Volumes

Inspected `docker-compose.yml`, `backend/alembic/env.py`, `backend/app/db/schema.py`, `backend/app/db/migrations.py`, `docs/DOCKER.md`, `docs/AIRFLOW.md`, and `docs/OPERATIONS_RUNBOOK.md`, plus read-only Docker container/volume state (`docker ps -a`, `docker volume ls`).

| Service / Profile | Engine / Format | Docker Volume | Mount Path | Authoritative Data | Separate Backup Required? | Current DR State |
| --- | --- | --- | --- | --- | --- | --- |
| **`postgres`** (default) | `postgres:16-alpine` (`mem_limit: 512m`) | `postgres_data` *(not yet created on host)* | `/var/lib/postgresql/data` | 19 control-plane tables + `alembic_version` (`0005_phase35_gateway_eval`): orgs, users, workspaces, RBAC memberships, conversations/messages, connector watermarks, workspace settings, audit events, revoked tokens, background jobs/attempts, source embeddings, AI usage/quotas, investigations/notes, evaluation runs | **Yes — Primary** | Hardened scripts added (`scripts/dr/`); **isolated restore scripts verified live on PG 16**; live Compose `backup_postgres` drill pending |
| **`neo4j`** (default) | `neo4j:5` (`mem_limit: 1280m`) | `neo4j_data` *(present on host)* | `/data` | `:Source`, `:SourceVersion`, `:Entity`, `:Timestamp`, `:IngestionState`, `:IngestionRun`, constraints, vector/fulltext indexes | **Yes — Coordinated** | Documented in `docs/OPERATIONS_RUNBOOK.md` (`neo4j-admin database dump/load`, cold stop for Community Edition); **restore drill pending** |
| **`backend` / `worker` / `airflow-*`** | JSON / SQLite dev files on shared volume | `backend_state` *(present on host)* | `/app/state` / `/opt/chronograph/state` | Legacy/demo fallback (`graph_state.json`, `connector_state.json`, `conversations.json`) | **Yes (if demo/legacy fallback used)** | Tarball procedure in `docs/OPERATIONS_RUNBOOK.md` |
| **`airflow-postgres`** (`with-airflow`) | `postgres:15-alpine` (`mem_limit: 512m`) | `airflow_db_data` *(present on host)* | `/var/lib/postgresql/data` | Airflow DAG runs, task states, schedules, XComs, users, Connections, Variables | **Yes — Separate PG 15 procedure** | Rejected by `backup_postgres.{ps1,sh}`; manual container copy-out procedure in Section 7.1 |
| **`airflow-webserver` / `scheduler`** (`with-airflow`) | Task log files | `airflow_logs` *(present on host)* | `/opt/airflow/logs` | Airflow task logs | Optional (observability) | Non-authoritative; ship to centralized log sink in prod |
| **`keycloak`** (`with-keycloak`) | `keycloak:26.0` (`start-dev`, **H2 file DB**) | `keycloak_data` *(not yet created)* | `/opt/keycloak/data/h2` | Users, credentials, sessions, client/realm state (realm JSON has no pre-seeded static passwords) | **Yes — Separate procedure + prod migration off H2** | **Not production-safe** (H2 cannot be safely hot-backed-up) |
| **`ollama`** (`with-ollama`) | Pullable model weights | `ollama_data` | `/root/.ollama` | Downloaded weights (`llama3.2:3b`, ~2 GB) | No (re-pullable cache) | Documented re-pull procedure |

### Key Audit Observations
1. **No secrets modified or exposed:** `.env` was neither modified nor printed. Both backup and restore scripts never query `docker inspect Config.Env` and never pass `POSTGRES_PASSWORD` as a CLI argument to `pg_dump` or `psql`.
2. **PostgreSQL major-version split:** ChronoGraph primary `postgres` uses **`postgres:16-alpine`** while `airflow-postgres` uses **`postgres:15-alpine`** (and unrelated host container `medicore-postgres` also runs `postgres:16-alpine` on `127.0.0.1:5432`). Always run each database's matching `pg_dump` inside its verified container rather than cross-version client binaries.
3. **Required `COMPOSE_PROJECT_NAME=chronograph`:** `docker-compose.yml` does not specify a top-level `name: chronograph` property, so Docker Compose derives `com.docker.compose.project` from the working directory name unless `COMPOSE_PROJECT_NAME` is set. Because the backup scripts require `com.docker.compose.project == "chronograph"`, export `COMPOSE_PROJECT_NAME=chronograph` before starting Compose or running backups whenever the checkout directory is named anything other than `chronograph` (case-normalized):
   ```powershell
   $env:COMPOSE_PROJECT_NAME = "chronograph"
   ```
   ```bash
   export COMPOSE_PROJECT_NAME=chronograph
   ```
4. **Missing `AIRFLOW__CORE__FERNET_KEY`:** `docker-compose.yml` does not explicitly define `AIRFLOW__CORE__FERNET_KEY` on `airflow-*` services. Any Airflow Connections/Variables encrypted with an auto-generated key become unreadable after container/DB recovery unless a stable Fernet key is managed in a secret store.
5. **Keycloak H2 `sub` binding risk:** ChronoGraph maps users strictly by `(oidc_issuer, oidc_sub)`. Losing `keycloak_data` or regenerating users with new `sub` UUIDs orphans existing `users` and RBAC memberships inside ChronoGraph PostgreSQL 16.
6. **No PITR / WAL archiving yet:** The current Compose stack runs standalone `postgres:16-alpine` without `archive_mode=on`, WAL shipping, pgBackRest, or Barman. Logical `pg_dump` provides snapshot recovery only (RPO bounded by backup frequency, not minutes).
7. **`.gitignore` guards strengthened:** Added `backups/`, `*.dump`, `*.dump.gpg`, `*.dump.age`, `*.dump.sha256`, `*.dump.toc`, `*.dump.manifest.json`, and `*.dump.partial` to `.gitignore` to prevent accidentally committing dump archives, partial scratch files, checksums, or metadata manifests.

---

## 2. PostgreSQL 16 Backup Strategy (`pg_dump`)

Implemented non-destructive scripts (zero modifications to active DB data, volumes, `.env`, or app logic):
- **Windows PowerShell:** `scripts/dr/backup_postgres.ps1`
- **Linux / POSIX Bash:** `scripts/dr/backup_postgres.sh`

### Target Allowlist & Fail-Closed Preflight Guards
Before creating `BackupDir` or running `pg_dump`, both scripts enforce an exact fail-closed allowlist:
- **Required project / service / container / DB:**
  - `Service` / `CHRONOGRAPH_BACKUP_SERVICE` must equal exact lowercase `postgres`.
  - Optional `DatabaseName` / `CHRONOGRAPH_BACKUP_DB` must equal exact lowercase `chronograph`.
  - `docker compose -f <file> ps -q postgres` must return **exactly 1** running container.
  - `docker inspect` (reading only `.Name`, `com.docker.compose.project`, and `com.docker.compose.service`) must match:
    - Compose project label `== "chronograph"`
    - Compose service label `== "postgres"`
    - Container name `== "chronograph-postgres"`
  - Resolved `POSTGRES_DB` and live `SELECT current_database()` must both equal `chronograph`.
  - Live PostgreSQL server version (`server_version_num` and `server_version`) must be major version **16** (`160000 <= server_version_num < 170000` and `^16(\.|$)`).
- **Explicit forbidden target rejections:** `airflow-postgres`, `medicore-postgres`, `chronograph-airflow-db`, and any container name matching `airflow` or `medicore` (case-insensitive) are rejected immediately with a non-zero exit code before touching `BackupDir` or calling `pg_dump`.
- **Pre-dump tool checks:** Required encryption executables (`gpg`, or `age` in Bash) and `python3` (Bash) are verified **before** `pg_dump` runs, and `-RemovePlaintextAfterEncrypt` / `CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT=true` fails fast if encryption is not requested—preventing orphaned unencrypted `.dump` files.

### Design & Security Guarantees
- **Archive Format:** `pg_dump --format=custom --compress=6 --no-owner --no-acl` (MVCC consistent snapshot without blocking readers or writers, portable across role names).
- **Binary-Safe & Windows PowerShell 5.1 Quote-Safe Execution:**
  - `backup_postgres.ps1` writes the dump to container `/tmp/cg-dump-<UTC>.dump`, validates it via `pg_restore --list`, copies it out via **`docker cp`** to a `.partial` staging file (avoiding Windows PowerShell 5.1 `>` UTF-16/CRLF binary corruption), and atomically promotes it only on success.
  - Both `.ps1` scripts resolve paths using `$ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath(...)` (respecting PowerShell `Set-Location`), use Go template backtick keys in `docker inspect`, and avoid inner double quotes in native `sh -c` arguments so Windows PowerShell 5.1 `CreateProcess` argv quoting never strips delimiters.
- **Git Bash / MSYS2 & macOS Compatibility (`.sh`):** Both Bash scripts disable MSYS2 automatic POSIX-to-Windows container argument rewriting (`MSYS_NO_PATHCONV=1`, `MSYS2_ARG_CONV_EXCL="*"`), convert host paths via `cygpath -w` when invoking Windows `docker`/`python` executables, probe `python3`/`python` (`>=3`) via `resolve_python_bin()`, and hash archives portably (`sha256sum` -> `shasum -a 256` -> Python `hashlib`).
- **BOM-Free UTF-8 Compatibility:** `backup_postgres.ps1` writes `.toc` and `.manifest.json` using `[System.Text.UTF8Encoding]::new($false)` (BOM-free UTF-8), ensuring manifests generated on Windows parse cleanly in Bash/Python (`verify_postgres_restore.sh`). `verify_postgres_restore.ps1` explicitly reads manifests with `-Encoding UTF8`.
- **Complete Signal-Safe Failure Cleanup:** On any failure or interruption (`finally` in PowerShell; `trap ... EXIT`, `INT`, `TERM` with idempotent cleanup guard in Bash), container temp files (`/tmp/cg-dump-*`, `/tmp/cg-toc-*`), host `.partial` files, partial sidecars (`.sha256`, `.toc`, `.manifest.json`, `.dump`, `.gpg`, `.age`), and an empty newly created backup directory are removed automatically.
- **Manifest Consistency (`schema_version: 2`):**
  - `backup_file` and `backup_bytes` always describe the **actual surviving backup artifact** (the `.dump.gpg` or `.dump.age` file and its byte count when plaintext was deleted after encryption; the `.dump` file and its byte count otherwise).
  - Plaintext and encrypted attributes (`plaintext_file`, `plaintext_bytes`, `plaintext_sha256`, `sha256`, `encrypted_file`, `encrypted_bytes`, `encrypted_sha256`) are always recorded explicitly so decrypted archives still validate against `plaintext_sha256`.
  - Non-empty `alembic_revision` and non-empty `table_row_counts` (including `alembic_version`) are mandatory; PowerShell checks `$LASTEXITCODE` on every `docker`, `psql`, `pg_restore`, and `gpg` call.
- **Scoped Retention Cleanup (Dry-Run by Default):** Lists artifacts older than `RetentionDays` (default `30`) in **`[DRY-RUN]`** mode and deletes only when `-ApplyRetentionDelete` (`.ps1`) or `CHRONOGRAPH_APPLY_RETENTION_DELETE=true` (`.sh`) is set. Matching is strictly restricted to `^chronograph-postgres-[0-9]{8}T[0-9]{6}Z\.dump(\.gpg|\.age)?(\.sha256|\.toc|\.manifest\.json)?$` so Airflow dumps, notes, `.bak` files, and unrelated backups are never touched. *(Note: GNU/POSIX `find -mtime +N` targets artifacts strictly older than `N+1` full 24-hour periods, whereas PowerShell compares `LastWriteTimeUtc < UtcNow - N days`.)*

### Usage Examples (Non-Destructive)

```powershell
# PowerShell (ensure COMPOSE_PROJECT_NAME=chronograph if directory name differs)
$env:COMPOSE_PROJECT_NAME = "chronograph"
.\scripts\dr\backup_postgres.ps1 -BackupDir .\backups -RetentionDays 30

# PowerShell optional client-side GPG encryption + plaintext removal (uses default GPG trust model)
.\scripts\dr\backup_postgres.ps1 -BackupDir .\backups -EncryptWithGpgRecipient "dr-backups@your-org.example" -RemovePlaintextAfterEncrypt
```

```bash
# POSIX Bash (Linux / CI / macOS)
COMPOSE_PROJECT_NAME=chronograph CHRONOGRAPH_BACKUP_DIR=./backups ./scripts/dr/backup_postgres.sh

# Bash optional client-side encryption via age or gpg
CHRONOGRAPH_AGE_RECIPIENT="age1..." CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT=true ./scripts/dr/backup_postgres.sh
```

---

## 3. Backup Integrity, Snapshot Consistency & Encryption Parity

### Two-Layer Integrity Verification
1. **At backup time (read-only):**
   - Non-zero byte length check on `.dump.partial` and encrypted archive (when enabled).
   - `pg_restore --list` validates the custom-format archive header and TOC without writing to any database.
   - SHA-256 digest generated into `.sha256` and recorded in `schema_version: 2` `.manifest.json`.
   - Server version, non-empty `alembic_version`, and all `public` table row counts captured in `.manifest.json`.
2. **During restore verification (isolated target):**
   - SHA-256 digest verified before touching Docker (`verify_postgres_restore.ps1` and `.sh` both warn explicitly if no `.sha256` sidecar exists, and fail on invalid or mismatched digests).
   - Manifest pre-validated up front (fails closed before container launch if `alembic_revision` is blank, `table_row_counts` is empty or missing any of the 20 expected tables, or `plaintext_sha256`/`sha256` mismatches the `.dump`).
   - Ephemeral container verified as PostgreSQL major version **16** (`server_version_num` in `160000..169999`).
   - Full `pg_restore --exit-on-error --single-transaction --no-owner --no-acl` into an isolated database.
   - Presence of **all 20 tables** (`alembic_version` + 19 tables from `backend/app/db/schema.py`) verified.
   - Exact `alembic_version` revision and per-table row counts matched against `.manifest.json`.

### Concurrency Limitation (Dump vs. Metadata Snapshot)
Inside the backup scripts, the `alembic_version` query and all `public` table `count(*)` queries execute together inside a **single** `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; ... COMMIT;` transaction (`snapshot_consistent: "metadata_repeatable_read_separate_from_pg_dump"`), guaranteeing mutual consistency across those metadata values. However, **`pg_dump` runs in its own separate prior `REPEATABLE READ` snapshot** because Dockerized `pg_dump` manages its own PostgreSQL connection/snapshot independently of `psql`. Therefore, if concurrent writers insert/delete rows on an active database between the start of `pg_dump` and the post-dump metadata query, restored table row counts can differ from the manifest and trigger a mismatch failure in `verify_postgres_restore.*`. For exact row-count verification on live environments, pause writers (`docker compose stop backend worker airflow-scheduler airflow-webserver`) before backing up (Section 6.1).

### Encryption Support Comparison (PowerShell vs. Bash)

| Capability | `scripts/dr/backup_postgres.ps1` (PowerShell) | `scripts/dr/backup_postgres.sh` (POSIX Bash) |
| --- | --- | --- |
| **GPG Encryption** | Supported (`-EncryptWithGpgRecipient`) | Supported (`CHRONOGRAPH_GPG_RECIPIENT`) |
| **GPG Trust Validation** | Enabled by default; `--trust-model always` passed **only** with `-AllowUntrustedGpgKey` | Enabled by default; `--trust-model always` passed **only** with `CHRONOGRAPH_GPG_ALLOW_UNTRUSTED_KEY=true` |
| **`age` Encryption** | **Not supported natively** (use GPG in PowerShell, run `backup_postgres.sh` via WSL/Linux, or encrypt afterward with `age`) | Supported (`CHRONOGRAPH_AGE_RECIPIENT`; mutually exclusive with `CHRONOGRAPH_GPG_RECIPIENT`) |
| **Delete Plaintext After Encrypt** | Supported (`-RemovePlaintextAfterEncrypt`) | Supported (`CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT=true`) |
| **Pre-Dump Tool Check** | Fails closed before Docker/mkdir if `gpg` missing | Fails closed before Docker/mkdir if `gpg`/`age` or `python3` missing |

---

## 4. Isolated Restore-Testing Procedure

Implemented strictly isolated verification scripts:
- **Windows PowerShell:** `scripts/dr/verify_postgres_restore.ps1`
- **Linux / POSIX Bash:** `scripts/dr/verify_postgres_restore.sh`

### Isolation Safeguards
- **Refuses active/system DB names:** Aborts if target DB is `chronograph`, `postgres`, `template0`, `template1`, or `airflow` (case-insensitive in both `.ps1` and `.sh`).
- **Disposable Container Only:** Launches a fresh `postgres:16-alpine` container (`--rm`, `--network none`, **zero named volumes**, mounting backup directory read-only at `/backups:ro`).
- **TCP Readiness & Initdb Race Protection:** Both restore scripts poll `pg_isready -h 127.0.0.1 -U verify_admin -d postgres` so `docker-entrypoint.sh`'s temporary `initdb` Unix-socket server (`--listen_addresses=''`) never causes premature readiness before the restart completes.
- **Version Guard:** Verifies the ephemeral restore container runs PostgreSQL major version **16** (`160000 <= server_version_num < 170000`).
- **Ephemeral Credentials & Signal Cleanup:** Generates a random 24-byte password per run; never prints it and forcibly removes the ephemeral container in `finally` (`.ps1`) or `EXIT`/`INT`/`TERM` traps (`.sh`).
- **Encrypted Archives:** Refuses to pass `.gpg`/`.age` directly; operator decrypts to a restricted temporary file (`umask 077`) before verification and deletes the decrypted temp file afterward.

### Usage Examples (Zero Impact on Active Stack)

```powershell
.\scripts\dr\verify_postgres_restore.ps1 -BackupFile .\backups\chronograph-postgres-YYYYMMDDTHHmmssZ.dump
```

```bash
./scripts/dr/verify_postgres_restore.sh ./backups/chronograph-postgres-YYYYMMDDTHHmmssZ.dump
```

---

## 5. Encrypted Backup Storage, Retention & Recovery Objectives

### Encrypted Storage & Off-Host Replication Recommendations
1. **Client-Side Encryption Before Upload:** Encrypt dumps locally before off-host upload using `age` (via `backup_postgres.sh` on Linux/CI/WSL) or `gpg` (supported by both `backup_postgres.ps1` and `backup_postgres.sh`, maintaining GPG keyring trust rather than bypassing trust validation in production), with plaintext removed after encryption (`RemovePlaintextAfterEncrypt`).
2. **Off-Host Immutable Object Storage:** Replicate encrypted artifacts + `.sha256` + `.manifest.json` to separate-account/region S3, GCS, or Azure Blob Storage with:
   - Server-side encryption with customer-managed KMS keys (SSE-KMS / CMEK).
   - Versioning + **Object Lock / WORM retention** (protecting against ransomware or accidental deletion).
   - Least-privilege write-only credentials on backup jobs (no delete permission).
3. **Separated Key Custody:** Store decryption private keys (`age` identity / GPG private key / KMS decrypt permission) and `AIRFLOW__CORE__FERNET_KEY` in a dedicated secret manager (AWS Secrets Manager, GCP Secret Manager, Azure Key Vault, HashiCorp Vault) separate from the backup bucket.

### Proposed Retention Schedule *(Target Policy — Requires Operational Sign-Off)*

| Backup Tier | Frequency | Retention | Storage Class / Location |
| --- | --- | --- | --- |
| Hourly / Continuous WAL *(future Wave 2)* | Every 15 min / continuous | 7 days | Hot encrypted object storage (PITR) |
| Daily Snapshot (`pg_dump` + Neo4j) | Daily (`02:00 UTC`) | 30 days | Standard encrypted off-host storage |
| Weekly Snapshot | Weekly (Sunday) | 12 weeks | Cold/IA immutable encrypted storage |
| Monthly Archive | 1st of month | 12 months (or per compliance policy) | Glacier/Archive immutable storage |

### Proposed Recovery Objectives *(Targets Only — NOT Yet Measured by Live Drills)*

| Tier | Current Architecture (`pg_dump` daily/hourly) | Target With WAL/PITR (Wave 2) | Verification Required |
| --- | --- | --- | --- |
| **RPO (Max Data Loss)** | `<= 24h` (daily dump) or `<= 1h` (hourly dump) | `<= 5–15 min` (pgBackRest / Barman WAL archiving or managed RDS/Cloud SQL PITR) | Automated schedule monitoring + missing-backup alerts |
| **RTO (Max Recovery Time)** | `<= 60 min` (single-host cold restore of PG 16 + Neo4j 5 + service restart) | `<= 15–30 min` (managed failover / automated restore runbook) | Timed end-to-end staging restore drill |

---

## 6. Recovery Procedures for PostgreSQL 16 & Dependent Services

> **WARNING:** Never execute destructive restores against the active database without first capturing a forensic safety backup of the current state (if readable) and obtaining maintenance-window approval. Never run `docker compose down -v`.

### 6.1 Coordinated Backup & Cross-Store Consistency
Because `connector_watermarks`, `background_jobs`, `source_embeddings`, `investigations`, and `users` reside in **PostgreSQL 16**, while `:Source`, `:SourceVersion`, `:Entity`, `:Timestamp`, and `:IngestionState` reside in **Neo4j 5**:
1. Briefly pause writes to achieve a consistent cross-store checkpoint (and eliminate `pg_dump`-vs-metadata row-count skew):
   `docker compose stop backend worker airflow-scheduler airflow-webserver`
2. Capture PostgreSQL 16 dump (`scripts/dr/backup_postgres.ps1` / `.sh`).
3. Capture Neo4j 5 dump (`neo4j-admin database dump neo4j` per `docs/OPERATIONS_RUNBOOK.md` Section 3) while `neo4j` is stopped.
4. Capture `backend_state` tarball only if legacy/demo JSON fallback files are used.
5. Record all timestamps and SHA-256 manifests together under a single change/backup ID.
6. Restart services (`docker compose start neo4j postgres backend` + optional `worker`/`airflow-*`).

### 6.2 Production/Staging PostgreSQL 16 Recovery Runbook (**Maintenance Window**)
1. **Verify target backup first** using `verify_postgres_restore.ps1` / `.sh` in an isolated container.
2. **Stop dependent writers** (keep `postgres` running for `pg_restore`, or restore into a fresh replacement database/volume):
   ```powershell
   docker compose stop backend worker airflow-scheduler airflow-webserver
   ```
3. **Preserve damaged state:** Take a volume tarball or dump of the existing `postgres` state if still readable before replacing.
4. **Restore into a clean target database** (preferred: restore into a new DB name or new replacement cluster/volume, run `python -m alembic upgrade head` only if restoring an older schema revision, validate row counts & `SELECT version_num FROM alembic_version`), then swap configuration or cut over.
5. **Reconcile Neo4j vs. PostgreSQL skew (if snapshots differ in timestamp):**
   - Inspect `connector_watermarks` (`last_sync_at`, `cursor`, `target_cursors_json`) vs. latest Neo4j `:IngestionRun` / `:Source.tx_from`.
   - Re-run `POST /api/jobs/reindex-embeddings` if `source_embeddings` lagged behind Neo4j `:Source` nodes.
   - Check `background_jobs` for stalled `status = 'running'` rows (expired leases automatically reclaim on worker restart) or `dead_letter` jobs.
6. **Start dependent services cleanly in order:**
   `docker compose start postgres neo4j` -> wait for `service_healthy` -> `docker compose start backend` -> verify `GET /api/live`, `GET /api/ready` (`database_available: true`, `neo4j_available: true`), and authenticated `GET /api/metrics` -> start `worker` / `airflow-*` / `frontend`.
7. **Post-Recovery Smoke Check:** Authenticate (`GET /api/v1/auth/me`), confirm `/api/investigations` count, `/api/analytics` graph totals, and one temporal `POST /api/query` with citations.

### 6.3 Common Recovery Scenarios

| Scenario | Recommended Action |
| --- | --- |
| **Accidental table drop, bad migration, or tenant data corruption** | Verify latest pre-incident backup with `verify_postgres_restore.*`, stop writers (`backend`, `worker`, `airflow-*`), capture damaged DB snapshot, restore clean dump into fresh DB/volume, reconcile Neo4j/embedding watermarks (Step 5 above). |
| **Total PostgreSQL volume loss (`postgres_data`)** | Recreate empty PostgreSQL 16 volume, restore latest verified custom-format dump (`--exit-on-error --single-transaction --no-owner --no-acl`), confirm `alembic_version`, re-index embeddings if Neo4j is newer (`POST /api/jobs/reindex-embeddings`), and re-sync connectors from last `connector_watermarks`. |
| **Corrupted backup archive detected pre-restore** | `verify_postgres_restore.*` aborts before modifying any database on `.sha256` / `manifest` mismatch or `pg_restore --list` failure; fall back to previous snapshot in immutable off-host storage. |
| **Keycloak identity loss (`keycloak_data`)** | Restore `keycloak_data` (or dedicated PG DB once migrated off H2). Never regenerate Keycloak users with new `sub` UUIDs without remapping `users.(oidc_issuer, oidc_sub)`. |

---

## 7. Separate Backup Procedures: Airflow & Keycloak

### 7.1 Apache Airflow (`airflow-postgres`, PG 15 + `airflow_logs`)
- **Requires a separate backup procedure:** `scripts/dr/backup_postgres.{ps1,sh}` **intentionally reject** `airflow-postgres` and `chronograph-airflow-db` because Airflow runs on **PostgreSQL 15** (`postgres:15-alpine`). Always dump using `airflow-postgres`'s own PG 15 binary, copy the archive to host storage, and delete the container temp file cleanly:

```powershell
# PowerShell: Separate PG 15 backup for airflow-postgres (copies out + cleans container /tmp)
New-Item -ItemType Directory -Force -Path .\backups | Out-Null
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$cTmp = "/tmp/airflow-$stamp.dump"
$hOut = ".\backups\chronograph-airflow-$stamp.dump"
try {
    docker compose --profile with-airflow exec -T -e "AF_OUT=$cTmp" airflow-postgres sh -c 'set -eu; PGPASSWORD="${POSTGRES_PASSWORD:-}" pg_dump --format=custom --no-owner --no-acl -U "${POSTGRES_USER:-airflow}" -d "${POSTGRES_DB:-airflow}" --file="$AF_OUT"'
    docker cp "chronograph-airflow-db:$cTmp" $hOut
    docker compose --profile with-airflow exec -T airflow-postgres pg_restore --list $cTmp | Set-Content -LiteralPath "$hOut.toc" -Encoding UTF8
    $sha = (Get-FileHash -LiteralPath $hOut -Algorithm SHA256).Hash.ToLowerInvariant()
    "$sha  $([System.IO.Path]::GetFileName($hOut))" | Set-Content -LiteralPath "$hOut.sha256" -Encoding ASCII
} finally {
    docker compose --profile with-airflow exec -T airflow-postgres rm -f $cTmp *> $null
}
```

```bash
# POSIX Bash: Separate PG 15 backup for airflow-postgres (streams/copies out + traps container /tmp cleanup)
mkdir -p ./backups
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
C_TMP="/tmp/airflow-${STAMP}.dump"
H_OUT="./backups/chronograph-airflow-${STAMP}.dump"
cleanup_airflow() {
  docker compose --profile with-airflow exec -T airflow-postgres rm -f "$C_TMP" >/dev/null 2>&1 || true
}
trap cleanup_airflow EXIT
docker compose --profile with-airflow exec -T -e "AF_OUT=${C_TMP}" airflow-postgres sh -c \
  'set -eu; PGPASSWORD="${POSTGRES_PASSWORD:-}" pg_dump --format=custom --no-owner --no-acl -U "${POSTGRES_USER:-airflow}" -d "${POSTGRES_DB:-airflow}" --file="$AF_OUT"'
docker cp "chronograph-airflow-db:${C_TMP}" "$H_OUT"
sha256sum "$H_OUT" > "${H_OUT}.sha256"
```

- **Secret dependency:** Persist `AIRFLOW__CORE__FERNET_KEY` (once explicitly configured in production) alongside `AIRFLOW_WEBSERVER_SECRET` in a secret manager; without the Fernet key, encrypted Connections/Variables in `airflow_db_data` cannot be decrypted after restore.
- **`airflow_logs`:** Non-authoritative execution logs; centralize in Loki/CloudWatch/Datadog in production or archive periodically if audit retention requires raw task logs.

### 7.2 Keycloak (`keycloak_data`, H2 Dev Mode)
- **Requires a separate backup procedure — and MUST migrate off H2 before production.**
- In current `docker-compose.yml`, Keycloak runs `start-dev --import-realm` backed by embedded H2 (`keycloak_data:/opt/keycloak/data/h2`). H2 files cannot be reliably snapshotted hot.
- **Dev backup option (cold stop only):** Stop `keycloak` -> archive `keycloak_data` volume via `alpine:3 tar -czf` -> verify archive -> restart `keycloak` (or run `kc.sh export --dir /backups --users realm_file` while stopped).
- **Production requirement (`SEC-02`):** Switch Keycloak to `start` mode with TLS and a dedicated PostgreSQL database (`KC_DB=postgres`), backed up separately via `pg_dump`, so user `sub` identifiers remain durable and aligned with ChronoGraph's `users.(oidc_issuer, oidc_sub)` uniqueness constraint.

---

## 8. Actual Validation Results & Remaining Limitations

### Executed & Passed (`2026-12-26`)
- **Git baseline & cleanliness:** `main` at `8d439fb0642ca41bd72c05dcbd9b0f93164c3207` (`HEAD` == `origin/main`); `docs/PHASE2_INDEPENDENT_REVIEW.md` preserved untouched (`22029` bytes); zero active DB volumes or `.env` touched; `git diff --check` exited `0`.
- **Lint & Bytecode Compilation (`backend/` & `airflow/`):**
  - `ruff check --config pyproject.toml app tests ../airflow/dags`: `All checks passed!`
  - `python -m compileall -q app tests ../airflow/dags`: exit `0`
- **Live Isolated PostgreSQL 16 Restore Verification (Ephemeral `postgres:16-alpine`, `--rm --network none`, zero named volumes):**
  - Generated a real custom-format `pg_dump` (`45,119` bytes) from the SQLAlchemy 20-table control-plane DDL (`backend/app/db/schema.py`, `alembic_version == 0005_phase35_gateway_eval`) inside an isolated `postgres:16-alpine` container and verified end-to-end with both restore scripts (with `.sha256` + `schema_version: 2` `.manifest.json`):
    - **`verify_postgres_restore.ps1`:** exit `0` in `15.92s` (`SHA-256 checksum verified`, `Manifest pre-validation passed`, `Archive TOC verified`, `Isolated transactional pg_restore succeeded`, `Restored Alembic revision: 0005_phase35_gateway_eval`, `All 20 expected control-plane tables verified present`, `All 20 manifest table row counts matched exactly`).
    - **`verify_postgres_restore.sh` (Git Bash):** exit `0` in `17.77s` (`SHA-256 checksum verified`, `Manifest pre-validation passed`, `Restored Alembic revision: 0005_phase35_gateway_eval`, `All 20 manifest table row counts matched exactly`).
- **DR & Docker Config Automated Suite (`tests/test_dr_scripts.py` + `tests/test_docker_config.py`, `85` tests collected):**
  - **All 85 passed** (PowerShell AST parse checks, static safety/allowlist/quote-safety/TCP-readiness assertions, `.gitignore` checks, 20-table checks, PowerShell & Bash invalid-target/mismatch/PG-16/`psql`-failure rejections, PowerShell & Bash positive-path backup + `chronograph-postgres-*` retention scoping + GPG trust & `age` encryption + failure cleanup, Bash `SIGTERM` signal cleanup, PowerShell & Bash restore validation, cross-platform PowerShell-manifest → Bash-restore UTF-8 regression, and Compose/CI YAML validation).
- **Backend Regression Suite (`pytest tests --ignore=tests/test_neo4j_live.py --ignore=tests/test_dr_scripts.py`):**
  - **119 passed, 12 skipped** in `452.98s` (skips: 3 live external Slack/GitHub/Jira auth tests and 9 live PostgreSQL tests requiring `CHRONOGRAPH_TEST_POSTGRES_URL`, covered by CI job `postgres-integration-ci`).
- **POSIX Bash syntax validation (`C:\Program Files\Git\bin\bash.exe -n`):**
  - `scripts/dr/backup_postgres.sh`: exit `0`
  - `scripts/dr/verify_postgres_restore.sh`: exit `0`
- **Line-ending check (`scripts/dr/*`):** All 4 scripts use `LF`.
- **Docker Compose static validation (`docker compose --env-file .env.example ... config --quiet`):**
  - Base stack: exit `0`
  - `--profile with-worker --profile with-airflow --profile with-keycloak`: exit `0`
  - `-f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama`: exit `0`

### NOT Verified Locally (Honest Limitations)
1. **Live `backup_postgres.{ps1,sh}` run against `chronograph-postgres` NOT executed locally:** On this host, **`chronograph-postgres` (`postgres:16-alpine`) and `postgres_data` do NOT yet exist** (`docker ps -a` / `docker volume ls` show `chronograph-neo4j`, `chronograph-backend`, `chronograph-frontend`, `chronograph-airflow-*`, plus unrelated `medicore-postgres` holding host `127.0.0.1:5432`). `backup_postgres.{ps1,sh}` behavior was verified via mocked `docker` tests and live `docker inspect` / PG 16 quoting probes, whereas **`verify_postgres_restore.{ps1,sh}` were verified live against `postgres:16-alpine`**.
2. **Real `gpg` / `age` keyring encryption NOT exercised end-to-end:** Mocked positive-path encryption and pre-dump missing-binary fail-closed paths are verified; live host `gpg` keyring trust / `age` encryption remains unexecuted.
3. **Concurrent-write snapshot skew caveat remains:** `pg_dump` runs before the `REPEATABLE READ READ ONLY` metadata snapshot query unless writers are paused (Section 3 & Section 6.1).
4. **No automated backup scheduler, off-host WORM replication, or WAL/PITR exists yet (`DR-02`).**
5. **No timed production RPO/RTO or cross-store Neo4j + PostgreSQL restore drill executed yet (`DR-03`, `DR-04`).**
6. **Airflow PG 15 automation script, `AIRFLOW__CORE__FERNET_KEY`, and Keycloak migration off H2 (`SEC-02`) remain open.**

---

## 9. Controlled Live Backup Validation Prerequisites

When validating live `backup_postgres.{ps1,sh}` against `chronograph-postgres` on this host:
1. Ensure host port `5432` is free or set a non-conflicting `POSTGRES_PORT` (for example `5433` in `.env` while keeping container-internal `POSTGRES_PORT=5432`) because `medicore-postgres` currently binds `127.0.0.1:5432`.
2. Start the ChronoGraph primary stack with explicit project name:
   ```powershell
   $env:COMPOSE_PROJECT_NAME = "chronograph"
   docker compose up -d postgres neo4j backend
   ```
3. Run a controlled backup + isolated restore drill against `chronograph-postgres`:
   ```powershell
   .\scripts\dr\backup_postgres.ps1 -BackupDir .\backups
   .\scripts\dr\verify_postgres_restore.ps1 -BackupFile .\backups\chronograph-postgres-<UTC>.dump
   ```
4. Record the `backup_postgres` duration and dump size alongside the verified restore baseline (`15.92s` PS1 / `17.77s` Bash on 20-table empty schema).
