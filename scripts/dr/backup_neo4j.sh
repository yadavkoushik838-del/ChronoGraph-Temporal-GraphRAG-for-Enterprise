#!/usr/bin/env bash
set -euo pipefail

# ChronoGraph — Safe Neo4j 5 Offline Backup Wrapper (SHA-256 + optional age encryption)
# Targets ONLY the ChronoGraph Neo4j container (default: chronograph-neo4j).
# Never deletes Docker volumes or modifies unrelated containers.

CONTAINER_NAME="${NEO4J_CONTAINER_NAME:-chronograph-neo4j}"
BACKUP_DIR="${CHRONOGRAPH_BACKUP_DIR:-/var/backups/chronograph}"
AGE_RECIPIENT_FILE="${CHRONOGRAPH_AGE_RECIPIENT_FILE:-}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_BASE="chronograph-neo4j-${TS}.dump"

if [[ "${CONTAINER_NAME}" == *medicore* ]]; then
  echo "ERROR: Refusing to target unrelated container ${CONTAINER_NAME}." >&2
  exit 1
fi

mkdir -p "${BACKUP_DIR}"
TMP_DIR="$(mktemp -d "${BACKUP_DIR}/.neo4j-dump.XXXXXX")"
trap 'rm -rf "${TMP_DIR}"' EXIT

if ! docker ps --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
  echo "ERROR: Container ${CONTAINER_NAME} is not running." >&2
  exit 1
fi

VOLUME_SRC="$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}' "${CONTAINER_NAME}")"
if [[ -z "${VOLUME_SRC}" ]]; then
  echo "ERROR: Could not resolve /data volume for ${CONTAINER_NAME}." >&2
  exit 1
fi

echo "Stopping ${CONTAINER_NAME} gracefully to ensure clean logical log..."
docker stop -t 45 "${CONTAINER_NAME}" >/dev/null
trap 'docker start "${CONTAINER_NAME}" >/dev/null || true; rm -rf "${TMP_DIR}"' EXIT

docker run --rm --network none \
  -v "${VOLUME_SRC}:/data:ro" \
  -v "${TMP_DIR}:/backups" \
  neo4j:5 \
  neo4j-admin database dump neo4j --to-path=/backups

DUMP_SRC="${TMP_DIR}/neo4j.dump"
if [[ ! -s "${DUMP_SRC}" ]]; then
  echo "ERROR: Expected dump file ${DUMP_SRC} is missing or empty." >&2
  exit 1
fi

docker start "${CONTAINER_NAME}" >/dev/null
trap 'rm -rf "${TMP_DIR}"' EXIT

FINAL_FILE="${BACKUP_DIR}/${OUT_BASE}"
if [[ -n "${AGE_RECIPIENT_FILE}" ]]; then
  if ! command -v age >/dev/null 2>&1; then
    echo "ERROR: age binary required when CHRONOGRAPH_AGE_RECIPIENT_FILE is set." >&2
    exit 1
  fi
  FINAL_FILE="${FINAL_FILE}.age"
  age -R "${AGE_RECIPIENT_FILE}" -o "${FINAL_FILE}" "${DUMP_SRC}"
else
  mv "${DUMP_SRC}" "${FINAL_FILE}"
fi

sha256sum "${FINAL_FILE}" > "${FINAL_FILE}.sha256"
echo "Backup complete: ${FINAL_FILE}"
echo "Checksum written: ${FINAL_FILE}.sha256"
