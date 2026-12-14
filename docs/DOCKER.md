# ChronoGraph Docker Compose Deployment Guide

ChronoGraph packages its multi-service architecture in `docker-compose.yml` with optional profiles for containerized Ollama inference (`with-ollama`) and Apache Airflow scheduled orchestration (`with-airflow`).

> **Environment Note**: On workstations without Docker Desktop / Docker Engine installed, static validation (`backend/tests/test_docker_config.py`) verifies Compose YAML, Dockerfiles, healthchecks, and volume wiring, while live image builds and container startup remain `BLOCKED` until run on a host with Docker installed.

---

## Services & Ports

| Service | Container Name | Port(s) | Profile | Purpose |
| --- | --- | --- | --- | --- |
| `neo4j` | `chronograph-neo4j` | `7474`, `7687` | default | Neo4j 5 temporal knowledge graph with Cypher healthcheck |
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

`docker-compose.ollama.yml` enforces `depends_on: ollama: condition: service_healthy` and sets `OLLAMA_BASE_URL=http://ollama:11434`. Additionally, `backend/docker-entrypoint.sh` waits up to ~30 seconds for `http://ollama:11434/api/tags` when `ollama` resolves on the Docker network.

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

## Shutdown

```powershell
# Stop containers while preserving all persisted volumes (neo4j_data, ollama_data, backend_state, airflow_db_data)
docker compose --profile with-ollama --profile with-airflow down

# Destroy volumes as well (WARNING: erases persisted Neo4j graph and pulled models)
docker compose --profile with-ollama --profile with-airflow down -v
```
