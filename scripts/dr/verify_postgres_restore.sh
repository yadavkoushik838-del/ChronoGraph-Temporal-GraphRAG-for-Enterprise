#!/usr/bin/env bash
set -euo pipefail
umask 077

# Prevent MSYS2/Git Bash on Windows from rewriting container-internal POSIX paths (/backups/...).
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

# Isolated PostgreSQL 16 restore verification script for ChronoGraph backups.
# Runs strictly inside an ephemeral container (--rm, --network none, NO named volumes).

if [ "$#" -lt 1 ]; then
  echo "Usage: $0 <path-to-backup.dump> [manifest.json] [checksum.sha256]" >&2
  exit 2
fi

DUMP_PATH="$(realpath "$1")"
MANIFEST_PATH="${2:-}"
CHECKSUM_PATH="${3:-}"
PG_IMAGE="${CHRONOGRAPH_VERIFY_PG_IMAGE:-postgres:16-alpine}"
VERIFY_DB="${CHRONOGRAPH_VERIFY_DB_NAME:-chronograph_restore_verify}"

shopt -s nocasematch
case "$VERIFY_DB" in
  chronograph|postgres|template0|template1|airflow)
    shopt -u nocasematch
    echo "ERROR: Refusing unsafe VERIFY_DB='${VERIFY_DB}'." >&2
    exit 2
    ;;
esac
shopt -u nocasematch
if ! [[ "$VERIFY_DB" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "ERROR: VERIFY_DB contains invalid characters." >&2
  exit 2
fi
if [ ! -f "$DUMP_PATH" ]; then
  echo "ERROR: Backup file not found: ${DUMP_PATH}" >&2
  exit 1
fi
case "$DUMP_PATH" in
  *.gpg|*.age)
    echo "ERROR: Decrypt backup to a temporary file before running restore verification." >&2
    exit 2
    ;;
esac
resolve_python_bin() {
  for cand in "${PYTHON_BIN:-}" python3 python; do
    [ -z "$cand" ] && continue
    if command -v "$cand" >/dev/null 2>&1 && "$cand" -c "import sys; raise SystemExit(0 if sys.version_info[0] >= 3 else 1)" >/dev/null 2>&1; then
      printf '%s' "$cand"
      return 0
    fi
  done
  return 1
}
PYTHON_BIN="$(resolve_python_bin || true)"
if [ -z "$PYTHON_BIN" ]; then
  echo "ERROR: python3/python (>=3) not installed; required for manifest and table verification." >&2
  exit 2
fi
PYTHON_IS_WIN=false
if command -v cygpath >/dev/null 2>&1; then
  if [ "$("$PYTHON_BIN" -c 'import os; print(os.name)')" = "nt" ]; then
    PYTHON_IS_WIN=true
  fi
fi

to_python_path() {
  if [ "$PYTHON_IS_WIN" = "true" ]; then
    cygpath -w "$1"
  else
    printf '%s' "$1"
  fi
}

[ -z "$CHECKSUM_PATH" ] && [ -f "${DUMP_PATH}.sha256" ] && CHECKSUM_PATH="${DUMP_PATH}.sha256"
[ -z "$MANIFEST_PATH" ] && [ -f "${DUMP_PATH}.manifest.json" ] && MANIFEST_PATH="${DUMP_PATH}.manifest.json"

compute_sha256() {
  local target_file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$target_file" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$target_file" | awk '{print tolower($1)}'
  else
    "$PYTHON_BIN" -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$(to_python_path "$target_file")"
  fi
}

ACTUAL_SHA="$(compute_sha256 "$DUMP_PATH")"
if [ -n "$CHECKSUM_PATH" ]; then
  if [ ! -f "$CHECKSUM_PATH" ]; then
    echo "ERROR: Checksum file not found: ${CHECKSUM_PATH}" >&2
    exit 1
  fi
  EXPECTED_SHA="$(awk 'NR==1 {print tolower($1)}' "$CHECKSUM_PATH")"
  if ! [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{64}$ ]]; then
    echo "ERROR: Invalid SHA-256 checksum format in '${CHECKSUM_PATH}'." >&2
    exit 1
  fi
  if [ "$EXPECTED_SHA" != "$ACTUAL_SHA" ]; then
    echo "ERROR: SHA-256 mismatch! expected=${EXPECTED_SHA} actual=${ACTUAL_SHA}" >&2
    exit 1
  fi
  echo "SHA-256 checksum verified."
else
  echo "WARNING: No .sha256 checksum file supplied or found; skipping checksum comparison." >&2
fi

if [ -n "$MANIFEST_PATH" ]; then
  if [ ! -f "$MANIFEST_PATH" ]; then
    echo "ERROR: Manifest file not found: ${MANIFEST_PATH}" >&2
    exit 1
  fi
  MANIFEST_PY_PATH="$(to_python_path "$MANIFEST_PATH")"
  "$PYTHON_BIN" - "$MANIFEST_PY_PATH" "$ACTUAL_SHA" <<'PY'
import json, re, sys

manifest_path, actual_sha = sys.argv[1:3]
expected_tables = {
    "alembic_version",
    "organizations",
    "users",
    "workspaces",
    "organization_memberships",
    "workspace_memberships",
    "conversations",
    "conversation_messages",
    "connector_watermarks",
    "workspace_settings",
    "audit_events",
    "revoked_tokens",
    "background_jobs",
    "background_job_attempts",
    "source_embeddings",
    "ai_usage_events",
    "workspace_ai_quotas",
    "investigations",
    "investigation_notes",
    "evaluation_runs",
}
with open(manifest_path, "r", encoding="utf-8") as fh:
    manifest = json.load(fh)
if not isinstance(manifest, dict):
    raise SystemExit(f"ERROR: Manifest is not a JSON object: {manifest_path}")
alembic_rev = str(manifest.get("alembic_revision") or "").strip()
if not alembic_rev:
    raise SystemExit(f"ERROR: Manifest is missing required non-empty 'alembic_revision': {manifest_path}")
counts = manifest.get("table_row_counts")
if not isinstance(counts, dict) or not counts:
    raise SystemExit(f"ERROR: Manifest is missing required non-empty 'table_row_counts': {manifest_path}")
missing = sorted(expected_tables - set(counts.keys()))
if missing:
    raise SystemExit(f"ERROR: Manifest 'table_row_counts' missing expected tables: {missing}")
plain_sha = str(manifest.get("plaintext_sha256") or manifest.get("sha256") or "").strip().lower()
if plain_sha:
    if not re.fullmatch(r"[0-9a-f]{64}", plain_sha):
        raise SystemExit("ERROR: Manifest contains invalid SHA-256 format.")
    if plain_sha != actual_sha:
        raise SystemExit(f"ERROR: Dump SHA-256 mismatch against manifest: manifest={plain_sha} actual={actual_sha}")
print("Manifest pre-validation passed.")
PY
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
CONTAINER_NAME="chronograph-dr-verify-${STAMP}"
EPHEMERAL_PW="$("$PYTHON_BIN" -c 'import secrets; print(secrets.token_urlsafe(24))')"
DUMP_DIR="$(dirname "$DUMP_PATH")"
HOST_DUMP_DIR="$DUMP_DIR"
if command -v cygpath >/dev/null 2>&1; then
  HOST_DUMP_DIR="$(cygpath -w "$DUMP_DIR")"
fi
DUMP_NAME="$(basename "$DUMP_PATH")"
CONTAINER_ATTEMPTED=false
_CLEANUP_DONE=false

cleanup() {
  if [ "$_CLEANUP_DONE" = "true" ]; then
    return
  fi
  _CLEANUP_DONE=true
  if [ "$CONTAINER_ATTEMPTED" = "true" ]; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  fi
}
trap 'rc=$?; trap - EXIT INT TERM; cleanup; exit "$rc"' EXIT
trap 'trap - EXIT INT TERM; cleanup; exit 130' INT
trap 'trap - EXIT INT TERM; cleanup; exit 143' TERM

echo "Launching isolated container '${CONTAINER_NAME}' (--rm, --network none, no named volumes)..."
CONTAINER_ATTEMPTED=true
docker run -d --rm \
  --name "$CONTAINER_NAME" \
  --network none \
  -e "POSTGRES_USER=verify_admin" \
  -e "POSTGRES_DB=postgres" \
  -e "POSTGRES_PASSWORD=${EPHEMERAL_PW}" \
  -v "${HOST_DUMP_DIR}:/backups:ro" \
  "$PG_IMAGE" >/dev/null

# Wait for ephemeral PostgreSQL readiness on TCP (ignores initdb temporary Unix-socket server)
READY=0
for _ in $(seq 1 30); do
  if docker exec "$CONTAINER_NAME" pg_isready -h 127.0.0.1 -U verify_admin -d postgres >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 1
done
if [ "$READY" -ne 1 ]; then
  echo "ERROR: Isolated PostgreSQL container failed readiness check." >&2
  exit 1
fi

VERIFY_VER_RAW="$(docker exec "$CONTAINER_NAME" sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -AtF "|" -U verify_admin -d postgres -c "SELECT current_setting('\''server_version_num'\''), current_setting('\''server_version'\'');"')"
if [ -z "$VERIFY_VER_RAW" ] || [[ "$VERIFY_VER_RAW" != *"|"* ]]; then
  echo "ERROR: Failed querying isolated PostgreSQL version." >&2
  exit 1
fi
IFS='|' read -r VERIFY_VER_NUM VERIFY_VER <<< "$VERIFY_VER_RAW"
if ! [[ "$VERIFY_VER_NUM" =~ ^[0-9]+$ ]] || [ "$VERIFY_VER_NUM" -lt 160000 ] || [ "$VERIFY_VER_NUM" -ge 170000 ] || ! [[ "$VERIFY_VER" =~ ^16(\.|$) ]]; then
  echo "ERROR: Refusing isolated PostgreSQL image '${PG_IMAGE}' with version '${VERIFY_VER_RAW}'. Only PostgreSQL major version 16 is permitted." >&2
  exit 2
fi

docker exec "$CONTAINER_NAME" pg_restore --list "/backups/${DUMP_NAME}" >/dev/null
docker exec -e "CG_DB=${VERIFY_DB}" "$CONTAINER_NAME" sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" createdb -U verify_admin "$CG_DB"'
docker exec -e "CG_DB=${VERIFY_DB}" -e "CG_DUMP=/backups/${DUMP_NAME}" "$CONTAINER_NAME" sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" pg_restore --exit-on-error --single-transaction --no-owner --no-acl -U verify_admin -d "$CG_DB" "$CG_DUMP"'

RESTORED_REV="$(docker exec -e "CG_DB=${VERIFY_DB}" "$CONTAINER_NAME" sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -Atc "SELECT version_num FROM alembic_version LIMIT 1;" -U verify_admin -d "$CG_DB"')"
if [ -z "$RESTORED_REV" ]; then
  echo "ERROR: Restored database is missing alembic_version revision." >&2
  exit 1
fi
echo "Restored Alembic revision: ${RESTORED_REV}"

ROWS_CSV="$(docker exec -e "CG_DB=${VERIFY_DB}" "$CONTAINER_NAME" sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -AtF "," -U verify_admin -d "$CG_DB" -c "SELECT tablename, (xpath('\''/row/cnt/text()'\'', query_to_xml(format('\''SELECT count(*) AS cnt FROM %I.%I'\'', schemaname, tablename), false, true, '\'''\'')))[1]::text::int AS row_count FROM pg_tables WHERE schemaname = '\''public'\'' ORDER BY tablename;"')"

MANIFEST_PY_PATH=""
if [ -n "$MANIFEST_PATH" ]; then
  MANIFEST_PY_PATH="$(to_python_path "$MANIFEST_PATH")"
fi
"$PYTHON_BIN" - "$MANIFEST_PY_PATH" "$RESTORED_REV" "$ROWS_CSV" <<'PY'
import json, sys

manifest_path, restored_rev, rows_csv = sys.argv[1:4]
expected_tables = {
    "alembic_version",
    "organizations",
    "users",
    "workspaces",
    "organization_memberships",
    "workspace_memberships",
    "conversations",
    "conversation_messages",
    "connector_watermarks",
    "workspace_settings",
    "audit_events",
    "revoked_tokens",
    "background_jobs",
    "background_job_attempts",
    "source_embeddings",
    "ai_usage_events",
    "workspace_ai_quotas",
    "investigations",
    "investigation_notes",
    "evaluation_runs",
}
actual = {}
for line in rows_csv.splitlines():
    if "," in line:
        k, v = line.split(",", 1)
        if v.isdigit():
            actual[k] = int(v)

missing = sorted(expected_tables - set(actual.keys()))
if missing:
    raise SystemExit(f"ERROR: Restored DB missing tables: {missing}")

if manifest_path:
    with open(manifest_path, "r", encoding="utf-8") as fh:
        manifest = json.load(fh)
    manifest_rev = str(manifest.get("alembic_revision") or "").strip()
    if not manifest_rev:
        raise SystemExit("ERROR: Manifest is missing required non-empty 'alembic_revision'.")
    if manifest_rev != restored_rev:
        raise SystemExit(
            f"ERROR: Alembic revision mismatch: manifest={manifest_rev} restored={restored_rev}"
        )
    counts = manifest.get("table_row_counts")
    if not isinstance(counts, dict) or not counts:
        raise SystemExit("ERROR: Manifest is missing required non-empty 'table_row_counts'.")
    for tname, exp in counts.items():
        if tname not in actual:
            raise SystemExit(f"ERROR: Manifest table '{tname}' missing after restore.")
        if actual[tname] != int(exp):
            raise SystemExit(
                f"ERROR: Row count mismatch for {tname}: manifest={exp} restored={actual[tname]}"
            )
    print(f"All {len(counts)} manifest table row counts matched exactly.")
else:
    print("All 20 expected control-plane tables verified present.")
PY

echo "ISOLATED RESTORE VERIFICATION PASSED."
