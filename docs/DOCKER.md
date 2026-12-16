# ChronoGraph Docker Compose Deployment Guide

ChronoGraph packages its multi-service architecture in `docker-compose.yml` with optional profiles for containerized Ollama inference (`with-ollama`) and Apache Airflow scheduled orchestration (`with-airflow`).

> **Environment Note**: Live Docker image builds, multi-container Compose startup, persistent Neo4j 5 storage across container/engine restarts, host Ollama (`host.docker.internal:11434`) connectivity, frontend-to-backend browser integration, and the `with-airflow` Apache Airflow profile have been verified on Windows 11 (Docker Desktop 4.102.0 / WSL2). The optional `with-ollama` Compose override was statically validated via `docker compose -f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama config --quiet` when using host Ollama to avoid pulling a duplicate ~2 GB model volume.

---

## Services & Ports

| Service | Container Name | Port(s) | Profile | Purpose |
| --- | --- | --- | --- | --- |
| `neo4j` | `chronograph-neo4j` | `7474`, `7687` | default | Neo4j 5 temporal knowledge graph (`1280m` mem limit, `15s` `cypher-shell` healthcheck timeout) |
| `backend` | `chronograph-backend` | `8000` | default | FastAPI + LlamaIndex + GraphRAG API (`depends_on: neo4j: service_healthy`) |
| `frontend` | `chronograph-frontend` | `3000` | default | Next.js production UI (`depends_on: backend: service_healthy`) |
| `ollama` | `chronograph-ollama` | `11434` | `with-ollama` | Containerized Ollama inference runtime |
| `airflow-postgres` | `chronograph-airflow-db` | internal | `with-airflow` | Postgres 15 metadata database for Airflow |
| `airflow-init` | `chronograph-airflow-init` | — | `with-airflow` | Runs `airflow db migrate` & creates initial admin user |
| `airflow-webserver` | `chronograph-airflow-webserver` | `8080` | `with-airflow` | Apache Airflow 2.10 Web UI |
| `airflow-scheduler` | `chronograph-airflow-scheduler` | — | `with-airflow` | Executes `chronograph_temporal_graph_ingestion` DAG |

## Persistent Volumes

| Volume | Mounted In | Purpose |
| --- | --- | --- |
| `neo4j_data` | `neo4j:/data` | Preserves Neo4j nodes, temporal relationships, constraints, and ingestion runs across restarts |
| `backend_state` | `backend:/app/state`, `airflow-*:/opt/chronograph/state` | Persists conversation history, connector incremental cursors, and local demo graph fallback state |
| `ollama_data` | `ollama:/root/.ollama` | Stores pulled Ollama LLM weights (`llama3.2:3b`, etc.) |
| `airflow_db_data` | `airflow-postgres:/var/lib/postgresql/data` | Stores Airflow DAG runs, task states, and XCom metadata |
| `airflow_logs` | `airflow-webserver`, `airflow-scheduler` | Stores Apache Airflow scheduler and task execution logs |

---

## Startup Commands (Windows PowerShell)

### 1. Core Stack (Using Host Ollama)

```powershell
Copy-Item .env.example .env
docker compose up --build -d
```

When running Ollama on the host machine, `docker-compose.yml` injects `host.docker.internal:host-gateway` so the backend container reaches Ollama at `http://host.docker.internal:11434`.

### 2. Full Stack with Containerized Ollama (`with-ollama`)

```powershell
# Start Neo4j, Backend, Frontend, and Ollama container
docker compose -f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama up --build -d

# Pull the required local model once (persisted in ollama_data volume)
docker compose exec ollama ollama pull llama3.2:3b
docker compose exec ollama ollama list
```

`docker-compose.ollama.yml` enforces `depends_on: ollama: condition: service_healthy` and sets `OLLAMA_BASE_URL=http://ollama:11434`. Additionally, `backend/docker-entrypoint.sh` waits up to ~30 seconds for `http://ollama:11434/api/tags` when `ollama` resolves on the Docker network. Note that enabling `with-ollama` pulls `ollama/ollama:latest` and downloads ~2.0 GB model weights (`llama3.2:3b`) into `ollama_data`, so prefer the default host-Ollama path whenever Ollama Desktop is already installed on the host.

### 3. Full Stack Including Apache Airflow (`with-airflow`)

```powershell
docker compose --profile with-airflow up --build -d
```

Airflow Web UI is exposed at `http://localhost:8080` (default credentials configured via `.env`: `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`).

---

## Health Checks & Restart Persistence Verification

```powershell
# Inspect container health states
docker compose ps

# Probe backend health, strict readiness, and Neo4j connection state
Invoke-RestMethod -Uri "http://localhost:8000/api/health"
Invoke-RestMethod -Uri "http://localhost:8000/api/ready"

# Verify persistence across restarts
docker compose restart backend neo4j
Invoke-RestMethod -Uri "http://localhost:8000/api/analytics"
```

## Container Security & Windows Runtime Notes

- **Non-Root Container Users**: `backend/Dockerfile` (`chronograph` system user, UID `999`) and `frontend/Dockerfile` (`chronograph`, UID `100`) run application processes unprivileged, while preserving writable permissions (`1777`) on `/app/state` (`backend_state` volume). Apache Airflow containers (`airflow`, UID `50000`) and the Neo4j JVM (`neo4j` user) also run non-root. When upgrading an existing `chronograph_backend_state` volume previously created by a root container, run `docker run --rm --user root -v chronograph_backend_state:/state --entrypoint sh chronograph-backend -c "chown 999:999 /state/*.json && chmod 664 /state/conversations.json"` once without deleting the volume.
- **Shell Script Line Endings**: `.gitattributes` enforces LF (`*.sh text eol=lf`), and `backend/Dockerfile` strips any CRLF bytes from `/app/docker-entrypoint.sh` before `chmod +x` so Linux containers execute the entrypoint reliably even after Windows checkouts.
- **16 GB RAM Tuning**: Service `mem_limit` values (`1280m` for Neo4j, `1g` for Airflow init/webserver/scheduler, `512m` for Airflow Postgres) keep the full stack comfortably within a ~7.6 GiB WSL2 memory pool.

## Shutdown

```powershell
# Stop containers while preserving all persisted volumes (neo4j_data, ollama_data, backend_state, airflow_db_data)
docker compose --profile with-ollama --profile with-airflow down

# Destroy volumes as well (WARNING: erases persisted Neo4j graph and pulled models)
docker compose --profile with-ollama --profile with-airflow down -v
```
