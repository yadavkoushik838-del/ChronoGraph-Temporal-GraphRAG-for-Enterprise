#!/usr/bin/env bash
set -euo pipefail
umask 077

export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

# Non-destructive PostgreSQL 15 backup script for ChronoGraph Airflow metadata (pg_dump custom format).
# Strictly targets ONLY airflow-postgres / chronograph-airflow-db (PG 15, DB airflow).

SERVICE="${CHRONOGRAPH_AIRFLOW_BACKUP_SERVICE-airflow-postgres}"
COMPOSE_FILE="${CHRONOGRAPH_COMPOSE_FILE:-docker-compose.yml}"
BACKUP_DIR="${CHRONOGRAPH_BACKUP_DIR:-./backups}"
DB_NAME="${CHRONOGRAPH_AIRFLOW_BACKUP_DB:-}"
DB_USER="${CHRONOGRAPH_AIRFLOW_BACKUP_USER:-}"
GPG_RECIPIENT="${CHRONOGRAPH_GPG_RECIPIENT:-}"
AGE_RECIPIENT="${CHRONOGRAPH_AGE_RECIPIENT:-}"
GPG_ALLOW_UNTRUSTED="${CHRONOGRAPH_GPG_ALLOW_UNTRUSTED_KEY:-false}"
REMOVE_PLAINTEXT="${CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT:-false}"
RETENTION_DAYS="${CHRONOGRAPH_BACKUP_RETENTION_DAYS:-30}"
APPLY_RETENTION="${CHRONOGRAPH_APPLY_RETENTION_DELETE:-false}"

EXPECTED_PROJECT="chronograph"
EXPECTED_SERVICE="airflow-postgres"
EXPECTED_DATABASE="airflow"
EXPECTED_CONTAINER_NAME="chronograph-airflow-db"
ARTIFACT_REGEX='^chronograph-airflow-[0-9]{8}T[0-9]{6}Z\.dump(\.gpg|\.age)?(\.sha256|\.toc|\.manifest\.json)?$'

if ! [[ "$RETENTION_DAYS" =~ ^[0-9]+$ ]] || [ "$RETENTION_DAYS" -lt 1 ]; then
  echo "ERROR: CHRONOGRAPH_BACKUP_RETENTION_DAYS must be an integer >= 1." >&2
  exit 2
fi
case "$SERVICE" in
  postgres|chronograph-postgres|medicore-postgres|keycloak-postgres|chronograph-keycloak-db)
    echo "ERROR: Refusing forbidden Airflow backup target service '${SERVICE}'. Only '${EXPECTED_SERVICE}' is permitted." >&2
    exit 2
    ;;
esac
if [ "$SERVICE" != "$EXPECTED_SERVICE" ]; then
  echo "ERROR: Refusing Airflow backup target service '${SERVICE}'. Only '${EXPECTED_SERVICE}' is permitted." >&2
  exit 2
fi
if [ -n "$DB_NAME" ] && [ "$DB_NAME" != "$EXPECTED_DATABASE" ]; then
  echo "ERROR: Refusing Airflow database name '${DB_NAME}'. Only '${EXPECTED_DATABASE}' is permitted." >&2
  exit 2
fi
if [ -n "$GPG_RECIPIENT" ] && [ -n "$AGE_RECIPIENT" ]; then
  echo "ERROR: Set either CHRONOGRAPH_GPG_RECIPIENT or CHRONOGRAPH_AGE_RECIPIENT, not both." >&2
  exit 2
fi
if [ "$REMOVE_PLAINTEXT" = "true" ] && [ -z "$GPG_RECIPIENT" ] && [ -z "$AGE_RECIPIENT" ]; then
  echo "ERROR: CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT=true requires GPG or age encryption." >&2
  exit 2
fi
if [ -n "$GPG_RECIPIENT" ] && ! command -v gpg >/dev/null 2>&1; then
  echo "ERROR: gpg not installed; aborting before dump so no plaintext backup is created." >&2
  exit 2
fi
if [ -n "$AGE_RECIPIENT" ] && ! command -v age >/dev/null 2>&1; then
  echo "ERROR: age not installed; aborting before dump so no plaintext backup is created." >&2
  exit 2
fi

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
  echo "ERROR: python3/python (>=3) not installed; required to build Airflow backup manifest." >&2
  exit 2
fi
PYTHON_IS_WIN=false
if command -v cygpath >/dev/null 2>&1; then
  if [ "$("$PYTHON_BIN" -c 'import os; print(os.name)')" = "nt" ]; then
    PYTHON_IS_WIN=true
  fi
fi
to_python_path() {
  if [ "$PYTHON_IS_WIN" = "true" ]; then cygpath -w "$1"; else printf '%s' "$1"; fi
}
compute_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print tolower($1)}'
  else
    "$PYTHON_BIN" -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$(to_python_path "$1")"
  fi
}

CONTAINER_IDS_RAW="$(docker compose -f "$COMPOSE_FILE" --profile with-airflow ps -q "$EXPECTED_SERVICE" 2>/dev/null | sed '/^[[:space:]]*$/d')"
CONTAINER_COUNT="$(printf '%s\n' "$CONTAINER_IDS_RAW" | sed '/^[[:space:]]*$/d' | wc -l | tr -d '[:space:]')"
if [ "$CONTAINER_COUNT" -ne 1 ]; then
  echo "ERROR: Expected exactly 1 running container for '${EXPECTED_SERVICE}', found ${CONTAINER_COUNT}. Aborting fail-closed." >&2
  exit 1
fi
CONTAINER_ID="$(printf '%s\n' "$CONTAINER_IDS_RAW" | tr -d '[:space:]')"

if ! INSPECT_RAW="$(docker inspect --format '{{.Name}}|{{index .Config.Labels "com.docker.compose.project"}}|{{index .Config.Labels "com.docker.compose.service"}}' "$CONTAINER_ID")"; then
  echo "ERROR: Failed to inspect container metadata for '${CONTAINER_ID}'." >&2
  exit 1
fi
if [ -z "$INSPECT_RAW" ] || [[ "$INSPECT_RAW" != *"|"*"|"* ]]; then
  echo "ERROR: Unexpected container metadata format for '${CONTAINER_ID}'." >&2
  exit 2
fi
IFS='|' read -r RAW_NAME ACTUAL_PROJECT ACTUAL_SERVICE <<< "$INSPECT_RAW"
ACTUAL_CONTAINER_NAME="${RAW_NAME#/}"

shopt -s nocasematch
if [[ "$ACTUAL_CONTAINER_NAME" == *medicore* ]]; then
  shopt -u nocasematch
  echo "ERROR: Refusing forbidden container '${ACTUAL_CONTAINER_NAME}'." >&2
  exit 2
fi
shopt -u nocasematch

if [ "$ACTUAL_PROJECT" != "$EXPECTED_PROJECT" ]; then
  echo "ERROR: Refusing Compose project '${ACTUAL_PROJECT}'. Expected '${EXPECTED_PROJECT}'." >&2
  exit 2
fi
if [ "$ACTUAL_SERVICE" != "$EXPECTED_SERVICE" ]; then
  echo "ERROR: Refusing Compose service label '${ACTUAL_SERVICE}'. Expected '${EXPECTED_SERVICE}'." >&2
  exit 2
fi
if [ "$ACTUAL_CONTAINER_NAME" != "$EXPECTED_CONTAINER_NAME" ]; then
  echo "ERROR: Refusing container name '${ACTUAL_CONTAINER_NAME}'. Expected '${EXPECTED_CONTAINER_NAME}'." >&2
  exit 2
fi

if [ -z "$DB_USER" ]; then
  DB_USER="$(docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T "$EXPECTED_SERVICE" sh -c 'printf "%s" "${POSTGRES_USER:-airflow}"')"
fi
if [ -z "$DB_NAME" ]; then
  DB_NAME="$(docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T "$EXPECTED_SERVICE" sh -c 'printf "%s" "${POSTGRES_DB:-airflow}"')"
fi
if ! [[ "$DB_USER" =~ ^[A-Za-z0-9_.-]+$ ]] || ! [[ "$DB_NAME" =~ ^[A-Za-z0-9_.-]+$ ]]; then
  echo "ERROR: Invalid characters in Airflow DB user or DB name." >&2
  exit 2
fi
if [ "$DB_NAME" != "$EXPECTED_DATABASE" ]; then
  echo "ERROR: Refusing configured Airflow database '${DB_NAME}'. Only '${EXPECTED_DATABASE}' is permitted." >&2
  exit 2
fi

if ! PREFLIGHT_RAW="$(docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T \
  -e "AF_DB_USER=${DB_USER}" \
  -e "AF_DB_NAME=${DB_NAME}" \
  "$EXPECTED_SERVICE" sh -c 'PGPASSWORD="${POSTGRES_PASSWORD:-}" psql -v ON_ERROR_STOP=1 -AtF "|" -U "$AF_DB_USER" -d "$AF_DB_NAME" -c "SELECT current_database(), current_setting('\''server_version_num'\''), current_setting('\''server_version'\'');"')"; then
  echo "ERROR: Airflow PostgreSQL preflight verification failed." >&2
  exit 1
fi
if [ -z "$PREFLIGHT_RAW" ] || [[ "$PREFLIGHT_RAW" != *"|"*"|"* ]]; then
  echo "ERROR: Unexpected Airflow PostgreSQL preflight format." >&2
  exit 2
fi
IFS='|' read -r LIVE_DB_NAME SERVER_VERSION_NUM PG_VERSION <<< "$PREFLIGHT_RAW"

if [ "$LIVE_DB_NAME" != "$EXPECTED_DATABASE" ]; then
  echo "ERROR: Refusing live Airflow database '${LIVE_DB_NAME}'. Expected '${EXPECTED_DATABASE}'." >&2
  exit 2
fi
if ! [[ "$SERVER_VERSION_NUM" =~ ^[0-9]+$ ]] || [ "$SERVER_VERSION_NUM" -lt 150000 ] || [ "$SERVER_VERSION_NUM" -ge 160000 ] || ! [[ "$PG_VERSION" =~ ^15(\.|$) ]]; then
  echo "ERROR: Refusing PostgreSQL version '${PG_VERSION}' (server_version_num=${SERVER_VERSION_NUM}). Airflow metadata backup requires PostgreSQL major version 15." >&2
  exit 2
fi

CREATED_BACKUP_DIR=false
if [ ! -d "$BACKUP_DIR" ]; then
  mkdir -p "$BACKUP_DIR"
  CREATED_BACKUP_DIR=true
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
DUMP_PATH="${BACKUP_DIR}/chronograph-airflow-${STAMP}.dump"
TMP_DUMP="${DUMP_PATH}.partial"
SHA_PATH="${DUMP_PATH}.sha256"
TOC_PATH="${DUMP_PATH}.toc"
MANIFEST_PATH="${DUMP_PATH}.manifest.json"
MANIFEST_TMP="${MANIFEST_PATH}.partial"
ENC_FILE=""
ENC_SHA_PATH=""
ENC_SHA=""
ENC_BYTES=""
CONTAINER_TMP=""
VERIFY_TMP=""
BACKUP_SUCCEEDED=false
_CLEANUP_DONE=false

cleanup() {
  if [ "$_CLEANUP_DONE" = "true" ]; then return; fi
  _CLEANUP_DONE=true
  if [ -n "$VERIFY_TMP" ]; then
    docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T "$EXPECTED_SERVICE" rm -f "$VERIFY_TMP" >/dev/null 2>&1 || true
  fi
  if [ -n "$CONTAINER_TMP" ]; then
    docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T "$EXPECTED_SERVICE" rm -f "$CONTAINER_TMP" >/dev/null 2>&1 || true
  fi
  if [ "$BACKUP_SUCCEEDED" != "true" ]; then
    rm -f "$TMP_DUMP" "$MANIFEST_TMP" "$MANIFEST_PATH" "$SHA_PATH" "$TOC_PATH" "$DUMP_PATH"
    [ -n "$ENC_SHA_PATH" ] && rm -f "$ENC_SHA_PATH"
    [ -n "$ENC_FILE" ] && rm -f "$ENC_FILE"
    if [ "$CREATED_BACKUP_DIR" = "true" ] && [ -d "$BACKUP_DIR" ]; then
      rmdir "$BACKUP_DIR" >/dev/null 2>&1 || true
    fi
  fi
}
trap 'rc=$?; trap - EXIT INT TERM; cleanup; exit "$rc"' EXIT
trap 'trap - EXIT INT TERM; cleanup; exit 130' INT
trap 'trap - EXIT INT TERM; cleanup; exit 143' TERM

echo "Running non-destructive Airflow pg_dump for container='${ACTUAL_CONTAINER_NAME}' database='${LIVE_DB_NAME}' (PostgreSQL ${PG_VERSION})..."
CONTAINER_TMP="/tmp/cg-airflow-dump-${STAMP}.dump"
docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T \
  -e "AF_DB_USER=${DB_USER}" \
  -e "AF_DB_NAME=${DB_NAME}" \
  -e "AF_OUT=${CONTAINER_TMP}" \
  "$EXPECTED_SERVICE" sh -c '
    set -eu
    trap "rm -f \"$AF_OUT\"" EXIT
    PGPASSWORD="${POSTGRES_PASSWORD:-}" pg_dump --format=custom --compress=6 --no-owner --no-acl -U "$AF_DB_USER" -d "$AF_DB_NAME" -f "$AF_OUT"
    cat "$AF_OUT"
  ' > "$TMP_DUMP"
if [ ! -s "$TMP_DUMP" ]; then
  echo "ERROR: Airflow pg_dump produced an empty archive." >&2
  exit 1
fi
mv "$TMP_DUMP" "$DUMP_PATH"

PLAINTEXT_FILE="$(basename "$DUMP_PATH")"
PLAINTEXT_BYTES="$(wc -c < "$DUMP_PATH" | tr -d '[:space:]')"
SHA256="$(compute_sha256 "$DUMP_PATH")"
printf '%s  %s\n' "$SHA256" "$PLAINTEXT_FILE" > "$SHA_PATH"

VERIFY_TMP="/tmp/cg-airflow-toc-${STAMP}.dump"
HOST_DUMP_PATH="$DUMP_PATH"
if command -v cygpath >/dev/null 2>&1; then HOST_DUMP_PATH="$(cygpath -w "$DUMP_PATH")"; fi
docker cp "$HOST_DUMP_PATH" "${CONTAINER_ID}:${VERIFY_TMP}" >/dev/null
docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T "$EXPECTED_SERVICE" sh -c "trap 'rm -f \"$VERIFY_TMP\"' EXIT; pg_restore --list \"$VERIFY_TMP\"" > "$TOC_PATH"
if [ ! -s "$TOC_PATH" ]; then
  echo "ERROR: pg_restore --list produced an empty TOC for Airflow dump." >&2
  exit 1
fi

if ! TABLE_COUNT="$(docker compose -f "$COMPOSE_FILE" --profile with-airflow exec -T \
  -e "AF_DB_USER=${DB_USER}" \
  -e "AF_DB_NAME=${DB_NAME}" \
  "$EXPECTED_SERVICE" sh -c 'PGPASSWORD="${POSTGRES_PASSWORD:-}" psql -q -v ON_ERROR_STOP=1 -At -U "$AF_DB_USER" -d "$AF_DB_NAME" -c "SELECT count(*)::text FROM pg_tables WHERE schemaname = '\''public'\'';"')"; then
  echo "ERROR: Failed querying Airflow public table count." >&2
  exit 1
fi
if ! [[ "$TABLE_COUNT" =~ ^[0-9]+$ ]] || [ "$TABLE_COUNT" -le 0 ]; then
  echo "ERROR: Unexpected Airflow public table count '${TABLE_COUNT}'." >&2
  exit 1
fi

SURVIVING_FILE="$PLAINTEXT_FILE"
SURVIVING_BYTES="$PLAINTEXT_BYTES"
if [ -n "$GPG_RECIPIENT" ]; then
  ENC_FILE="${DUMP_PATH}.gpg"
  ENC_SHA_PATH="${ENC_FILE}.sha256"
  GPG_ARGS=(--batch --yes)
  [ "$GPG_ALLOW_UNTRUSTED" = "true" ] && GPG_ARGS+=(--trust-model always)
  GPG_ARGS+=(--output "$ENC_FILE" --encrypt --recipient "$GPG_RECIPIENT" "$DUMP_PATH")
  gpg "${GPG_ARGS[@]}"
  [ -s "$ENC_FILE" ] || { echo "ERROR: gpg produced empty encrypted Airflow archive." >&2; exit 1; }
  ENC_BYTES="$(wc -c < "$ENC_FILE" | tr -d '[:space:]')"
  ENC_SHA="$(compute_sha256 "$ENC_FILE")"
  ENC_BASENAME="$(basename "$ENC_FILE")"
  printf '%s  %s\n' "$ENC_SHA" "$ENC_BASENAME" > "$ENC_SHA_PATH"
  if [ "$REMOVE_PLAINTEXT" = "true" ]; then
    rm -f "$DUMP_PATH"
    SURVIVING_FILE="$ENC_BASENAME"
    SURVIVING_BYTES="$ENC_BYTES"
  fi
elif [ -n "$AGE_RECIPIENT" ]; then
  ENC_FILE="${DUMP_PATH}.age"
  ENC_SHA_PATH="${ENC_FILE}.sha256"
  age -r "$AGE_RECIPIENT" -o "$ENC_FILE" "$DUMP_PATH"
  [ -s "$ENC_FILE" ] || { echo "ERROR: age produced empty encrypted Airflow archive." >&2; exit 1; }
  ENC_BYTES="$(wc -c < "$ENC_FILE" | tr -d '[:space:]')"
  ENC_SHA="$(compute_sha256 "$ENC_FILE")"
  ENC_BASENAME="$(basename "$ENC_FILE")"
  printf '%s  %s\n' "$ENC_SHA" "$ENC_BASENAME" > "$ENC_SHA_PATH"
  if [ "$REMOVE_PLAINTEXT" = "true" ]; then
    rm -f "$DUMP_PATH"
    SURVIVING_FILE="$ENC_BASENAME"
    SURVIVING_BYTES="$ENC_BYTES"
  fi
fi

MANIFEST_PY_TMP="$(to_python_path "$MANIFEST_TMP")"
"$PYTHON_BIN" - "$MANIFEST_PY_TMP" "$EXPECTED_PROJECT" "$EXPECTED_SERVICE" "$ACTUAL_CONTAINER_NAME" "$EXPECTED_DATABASE" "$PG_VERSION" "$SURVIVING_FILE" "$SURVIVING_BYTES" "$PLAINTEXT_FILE" "$PLAINTEXT_BYTES" "$SHA256" "${ENC_FILE:+$(basename "$ENC_FILE")}" "$ENC_BYTES" "$ENC_SHA" "$TABLE_COUNT" <<'PY'
import json, sys
from datetime import datetime, timezone

(
    out_path, project, service, container_name, db_name, pg_ver,
    surviving_file, surviving_bytes, plaintext_file, plaintext_bytes,
    sha256, enc_file, enc_bytes, enc_sha, table_count,
) = sys.argv[1:16]

manifest = {
    "schema_version": 2,
    "created_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "project": project,
    "service": service,
    "container_name": container_name,
    "database_name": db_name,
    "postgres_version": pg_ver,
    "format": "pg_dump_custom",
    "backup_file": surviving_file,
    "backup_bytes": int(surviving_bytes),
    "plaintext_file": plaintext_file,
    "plaintext_bytes": int(plaintext_bytes),
    "plaintext_sha256": sha256,
    "sha256": sha256,
    "toc_verified": True,
    "encrypted_file": enc_file or None,
    "encrypted_bytes": int(enc_bytes) if enc_bytes else None,
    "encrypted_sha256": enc_sha or None,
    "public_table_count": int(table_count),
    "fernet_key_reminder": "Persist AIRFLOW_FERNET_KEY in a separate secret manager for decryption after restore.",
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, indent=2)
    fh.write("\n")
PY
mv "$MANIFEST_TMP" "$MANIFEST_PATH"
BACKUP_SUCCEEDED=true

while IFS= read -r old_file; do
  [ -z "$old_file" ] && continue
  base_name="$(basename "$old_file")"
  if ! [[ "$base_name" =~ $ARTIFACT_REGEX ]]; then continue; fi
  if [ "$APPLY_RETENTION" = "true" ]; then
    rm -f "$old_file"
    echo "Deleted expired Airflow backup artifact: ${base_name}"
  else
    echo "[DRY-RUN] Expired Airflow backup artifact eligible for retention removal: ${base_name}"
  fi
done < <(find "$BACKUP_DIR" -maxdepth 1 -type f -mtime "+${RETENTION_DAYS}" -name 'chronograph-airflow-*' || true)

echo "Airflow backup verified successfully: ${MANIFEST_PATH}"
