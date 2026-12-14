# ChronoGraph — Temporal GraphRAG for Enterprise Forensics

Standard RAG (Retrieval-Augmented Generation) uses vector databases that are notoriously bad at answering relationship or timeline questions (e.g., "How did our cloud architecture evolve over the last year, and who drove the changes?"). Standard RAG retrieves fragmented paragraphs, losing the chronological and relational context.

ChronoGraph is an AI-powered Temporal GraphRAG platform that reconstructs why engineering decisions happened, who proposed or opposed changes, what concerns were raised before decisions, what changed after, and which Slack messages, GitHub commits/issues/PRs, and Jira records support each conclusion.

## Key Capabilities

- **Module 1 — Multi-Source Ingestion Pipeline**: Validates, normalizes UTC timestamps, deduplicates (ID + SHA-256 content hash), preserves source provenance (`source_name`, `original_ref`), and ingests both ChronoGraph JSON and native Slack/GitHub/Jira export schemas. Includes an Apache Airflow DAG (`airflow/dags/chronograph_ingestion_dag.py`) that schedules ingestion of the **synthetic JSON sample datasets** (live Slack/GitHub/Jira SaaS API connectors are not implemented).
- **Module 2 — LlamaIndex + Ollama Graph Extractor**: Extracts `Person`, `Team`, `Organization`, `Technology`, `Project`, `Decision`, `Event`, `Problem`, and `Date` entities plus typed temporal relationships (`WORKED_ON`, `PROPOSED`, `DECIDED`, `DEPENDS_ON`, `REPLACED`, `DISCUSSED`, `CAUSED`, `PARTICIPATED_IN`, `ADVOCATED_FOR`, `ARGUED_AGAINST`, `RAISED_CONCERN`, `COMMITTED_CODE`, `IMPLEMENTED`, `RESOLVED`, `EVALUATED`) using structured schemas, prompt-injection boundaries, and a deterministic fallback.
- **Module 3 — Neo4j 5 Temporal Knowledge Graph**: Parameterized Cypher storage with uniqueness constraints, allowlisted labels/relationship types, valid-time (`valid_from`) properties, `:Timestamp` links, and a synchronized NetworkX/JSON Demo Graph mirror (`demo_mode: true`) when Neo4j is offline.
- **Module 4 — Temporal GraphRAG Engine**: Parses entities, relationship intents, date bounds (`Q1 2023`, `between April and September 2023`, `August 2023`), relative before/after decision anchors, and multi-turn follow-up context; sorts retrieved evidence chronologically; synthesizes answers into **Confirmed Facts**, **Evidence-Supported Interpretations**, and **Unknown / Insufficient Information**; and scrubs fabricated `[source_id]` citations.
- **Modules 5–9 — Enterprise Intelligence UI**: Next.js + Tailwind CSS + React Flow dark-navy interface featuring **Dashboard**, **AI Chat** (streaming + conversation history + Open Original Record citation jump), **Knowledge Graph**, **Timeline Explorer**, **Source Explorer** (with JSON upload), **Analytics & Community Summarization**, and **Settings**.

## Architecture & Documentation

- [Implementation Status](IMPLEMENTATION_STATUS.md)
- [Architecture Overview](docs/ARCHITECTURE.md)
- [Neo4j Temporal Graph Schema](docs/SCHEMA.md)
- [REST API Reference](docs/API.md)
- [Sample Dataset Guide](docs/DATASET.md)

## Requirements

- **Python**: 3.11+ (verified on Python 3.12)
- **Node.js**: 20+ (verified on Node.js v22)
- **Ollama**: Local LLM server (verified with `llama3.2:3b` and `llama3:instruct`)
- **Neo4j 5 / Docker Desktop**: Required for live Neo4j persistence; otherwise runs in explicit Demo Graph Mode.

## Installation & Running on Windows PowerShell

### 1. Environment Configuration

```powershell
Copy-Item .env.example .env
```

Default `.env` values target `OLLAMA_MODEL=llama3.2:3b` and `NEO4J_URI=bolt://localhost:7687`.

### 2. Ollama Setup

Install Ollama and pull the default local model:

```powershell
ollama pull llama3.2:3b
ollama list
```

### 3. Neo4j Setup (Docker)

```powershell
docker compose up -d neo4j
```

If Neo4j is not running, ChronoGraph starts in Demo Graph Mode (`demo_mode: true`), clearly indicated in `/api/health` and the UI.

### 4. Backend Startup

```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

OpenAPI docs: `http://localhost:8000/docs`

### 5. Frontend Startup

In a second PowerShell terminal:

```powershell
cd frontend
npm install
npm run dev
```

Open `http://localhost:3000`.

### 6. Sample Ingestion & Example Queries

```powershell
# Ingest the 26 synthetic sample records (Slack, GitHub, Jira)
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/ingest/sample?extraction_mode=heuristic"

# Ask a temporal forensic question
$body = @{ question = "Why did the company migrate from AWS to GCP?" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/query" -ContentType "application/json" -Body $body
```

## Docker Compose Deployment

```powershell
docker compose up --build
```

- Frontend UI: `http://localhost:3000`
- Backend API: `http://localhost:8000/docs`
- Neo4j Browser: `http://localhost:7474`

### Running with Containerized Ollama (`with-ollama` profile)

Start the full stack including the `ollama` container:

```powershell
docker compose --profile with-ollama up --build -d
```

Or use the explicit override file (which enforces `depends_on: ollama: condition: service_healthy` at the Compose level):

```powershell
docker compose -f docker-compose.yml -f docker-compose.ollama.yml up --build -d
```

When the `ollama` service is active on the Compose network, `backend/docker-entrypoint.sh` automatically configures `OLLAMA_BASE_URL=http://ollama:11434` and waits for Ollama readiness before starting FastAPI.

Pull the required local model into the running `ollama` container (first run only, persisted in the `ollama_data` volume):

```powershell
docker compose exec ollama ollama pull llama3.2:3b
docker compose exec ollama ollama list
```

## Testing

```powershell
# Backend unit, security, Docker config, and API integration tests
cd backend
.\.venv\Scripts\python.exe -m pytest -v

# Frontend TypeScript check, Jest tests, and production build
cd ..\frontend
npm run typecheck
npm test
npm run build
```

## Known Limitations

- **Neo4j & Docker on Windows Host**: On hosts without Docker Desktop or a local Neo4j 5 service, live Neo4j persistence and container builds are unverified at runtime (`demo_mode: true` executes against the synchronized NetworkX/JSON store while Neo4j Cypher statements are verified via mock driver unit tests).
- **Windows Application Control**: Native Cython/N-API addons (`sqlalchemy 2.1.x` `_cache_key_cy` and `vitest`'s `rollup.win32-x64-msvc.node`) are blocked by Windows Application Control policies, so `backend/requirements.txt` pins pure-Python-compatible `sqlalchemy>=2.0.36,<2.1.0` (`--no-binary sqlalchemy`) and the frontend uses `jest` + `ts-jest`.
- **Airflow Orchestration**: `airflow/dags/chronograph_ingestion_dag.py` schedules **synthetic sample dataset** ingestion (`data/sample_records.json` and `data/samples/*.json`) with provenance preservation and incremental deduplication. Live Slack/GitHub/Jira API polling connectors are not implemented; full Airflow scheduler execution is intended for Linux/Docker environments.
