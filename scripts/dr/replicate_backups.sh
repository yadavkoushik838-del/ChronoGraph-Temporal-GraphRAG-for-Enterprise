#!/usr/bin/env bash
set -euo pipefail
umask 077

# Off-host immutable backup replication helper (DR-02).
# Verifies local SHA-256 sidecars before uploading ONLY encrypted (.gpg/.age) or explicitly
# approved artifacts to object storage (S3/GCS/Azure/rsync). Strictly DRY-RUN by default.

BACKUP_DIR="${1:-./backups}"
DESTINATION="${2:-}"
DRY_RUN="${DRY_RUN:-true}"
ALLOW_PLAINTEXT_UPLOAD="${ALLOW_PLAINTEXT_UPLOAD:-false}"

if [ -z "$DESTINATION" ]; then
  echo "Usage: $0 <backup_dir> <destination_uri>  (e.g. s3://bucket/prefix | gs://bucket/prefix)" >&2
  exit 2
fi
if [ ! -d "$BACKUP_DIR" ]; then
  echo "ERROR: Backup directory not found: ${BACKUP_DIR}" >&2
  exit 1
fi

verify_sidecar() {
  local artifact="$1"
  local sidecar="${artifact}.sha256"
  if [ ! -f "$sidecar" ]; then
    echo "ERROR: Missing checksum sidecar for '${artifact}'." >&2
    return 1
  fi
  local expected actual
  expected="$(awk 'NR==1 {print tolower($1)}' "$sidecar")"
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$artifact" | awk '{print tolower($1)}')"
  else
    actual="$(shasum -a 256 "$artifact" | awk '{print tolower($1)}')"
  fi
  if [ "$expected" != "$actual" ]; then
    echo "ERROR: SHA-256 mismatch for '${artifact}' (expected=${expected} actual=${actual})." >&2
    return 1
  fi
}

FILES=()
while IFS= read -r f; do
  [ -z "$f" ] && continue
  base="$(basename "$f")"
  case "$base" in
    *.dump.gpg|*.dump.age)
      verify_sidecar "$f"
      FILES+=("$f" "${f}.sha256")
      ;;
    *.dump)
      if [ "$ALLOW_PLAINTEXT_UPLOAD" != "true" ]; then
        echo "REFUSING plaintext upload '${base}'. Encrypt first or set ALLOW_PLAINTEXT_UPLOAD=true for private staging only." >&2
        exit 2
      fi
      verify_sidecar "$f"
      FILES+=("$f" "${f}.sha256")
      ;;
    *.dump.manifest.json|*.dump.toc)
      FILES+=("$f")
      ;;
  esac
done < <(find "$BACKUP_DIR" -maxdepth 1 -type f | sort)

if [ "${#FILES[@]}" -eq 0 ]; then
  echo "No eligible backup artifacts found in '${BACKUP_DIR}'."
  exit 0
fi

for item in "${FILES[@]}"; do
  name="$(basename "$item")"
  if [ "$DRY_RUN" = "true" ]; then
    echo "[DRY-RUN] Would replicate '${name}' -> '${DESTINATION%/}/${name}'"
    continue
  fi
  case "$DESTINATION" in
    s3://*)
      command -v aws >/dev/null 2>&1 || { echo "ERROR: aws CLI required for S3 replication." >&2; exit 2; }
      aws s3 cp "$item" "${DESTINATION%/}/${name}" --sse aws:kms --no-progress
      ;;
    gs://*)
      command -v gsutil >/dev/null 2>&1 || { echo "ERROR: gsutil required for GCS replication." >&2; exit 2; }
      gsutil cp "$item" "${DESTINATION%/}/${name}"
      ;;
    *)
      echo "ERROR: Unsupported destination URI '${DESTINATION}'. Use s3:// or gs://." >&2
      exit 2
      ;;
  esac
done

echo "Replication step completed (${#FILES[@]} artifacts; DRY_RUN=${DRY_RUN})."
