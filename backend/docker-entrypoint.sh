#!/bin/sh
set -eu

# Ensure shared state directory is writable by both backend and non-root Airflow workers
mkdir -p "${CHRONOGRAPH_STORAGE_DIR:-/app/state}"
chmod 1777 "${CHRONOGRAPH_STORAGE_DIR:-/app/state}" 2>/dev/null || true

# When running under Docker Compose with the `with-ollama` profile, `ollama`
# resolves on the Compose network. Automatically point OLLAMA_BASE_URL there
# and wait for the Ollama API before starting FastAPI.
if [ "${OLLAMA_WAIT_FOR_SERVICE:-auto}" != "false" ]; then
  if python -c "import socket; socket.gethostbyname('ollama')" >/dev/null 2>&1; then
    if [ "${DOCKER_OLLAMA_BASE_URL:-}" = "" ]; then
      export OLLAMA_BASE_URL="http://ollama:11434"
    fi
    echo "Detected containerized Ollama service; waiting for ${OLLAMA_BASE_URL}..."
    python - <<'PY'
import os, time, urllib.request

url = os.environ.get("OLLAMA_BASE_URL", "http://ollama:11434").rstrip("/") + "/api/tags"
deadline = time.time() + float(os.environ.get("OLLAMA_WAIT_TIMEOUT", "60"))
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=2) as resp:
            if resp.status == 200:
                print("Ollama service is ready.")
                raise SystemExit(0)
    except Exception:
        time.sleep(1.5)
print("Warning: timed out waiting for Ollama readiness; starting backend with fallback enabled.")
PY
  fi
fi

# Run Alembic migrations deterministically when PostgreSQL is configured
if [ "${ALEMBIC_RUN_ON_START:-auto}" != "false" ] && [ -f "/app/alembic.ini" ]; then
  if [ -n "${CHRONOGRAPH_POSTGRES_HOST:-}" ] || [ -n "${POSTGRES_HOST:-}" ]; then
    echo "Applying PostgreSQL control-plane Alembic migrations..."
    python -m alembic -c /app/alembic.ini upgrade head
  else
    case "${IDENTITY_DATABASE_URL:-}" in
      postgres://*|postgresql://*|postgresql+*)
        echo "Applying PostgreSQL control-plane Alembic migrations..."
        python -m alembic -c /app/alembic.ini upgrade head
        ;;
    esac
  fi
fi

exec "$@"
