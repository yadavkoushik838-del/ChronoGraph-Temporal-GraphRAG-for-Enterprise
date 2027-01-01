#!/usr/bin/env bash
set -euo pipefail

# ChronoGraph — Safe Production Deployment Script
# Validates .env prerequisites, Compose configs, starts services with TLS + observability,
# and verifies live health and metrics protection. Never deletes existing volumes.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

ENV_FILE="${REPO_ROOT}/.env"
if [[ ! -f "${ENV_FILE}" ]]; then
  echo "ERROR: ${ENV_FILE} not found. Copy .env.example and populate real secrets first." >&2
  exit 1
fi

if grep -qE 'CHANGE_ME|example\.com' "${ENV_FILE}"; then
  echo "ERROR: ${ENV_FILE} still contains placeholder values (CHANGE_ME or example.com)." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

for required in CHRONOGRAPH_DOMAIN CADDY_ACME_EMAIL CHRONOGRAPH_API_KEY POSTGRES_PASSWORD NEO4J_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  if [[ -z "${!required:-}" ]]; then
    echo "ERROR: Missing required variable in .env: ${required}" >&2
    exit 1
  fi
done

COMPOSE_ARGS=(
  -f docker-compose.yml
  -f docker-compose.tls.yml
  -f docker-compose.observability.yml
  --profile with-tls
  --profile with-observability
)

if [[ "${ENABLE_AIRFLOW:-false}" == "true" ]]; then
  COMPOSE_ARGS+=(--profile with-airflow)
fi

echo "[1/4] Validating Docker Compose configuration..."
docker compose "${COMPOSE_ARGS[@]}" config --quiet

echo "[2/4] Building and starting ChronoGraph services (preserving existing volumes)..."
docker compose "${COMPOSE_ARGS[@]}" up -d --build

echo "[3/4] Waiting for backend readiness..."
for i in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${BACKEND_PORT:-8000}/api/ready" >/dev/null 2>&1; then
    echo "Backend ready on attempt ${i}."
    break
  fi
  sleep 2
done

echo "[4/4] Verifying public HTTPS endpoints for ${CHRONOGRAPH_DOMAIN}..."
curl -fsS -o /dev/null -w "https_ready_status=%{http_code}\n" "https://${CHRONOGRAPH_DOMAIN}/api/ready"
METRICS_CODE="$(curl -sS -o /dev/null -w "%{http_code}" "https://${CHRONOGRAPH_DOMAIN}/api/metrics")"
echo "public_metrics_status=${METRICS_CODE} (expected 403)"
if [[ "${METRICS_CODE}" != "403" ]]; then
  echo "WARNING: Public /api/metrics returned ${METRICS_CODE}, expected 403." >&2
fi
