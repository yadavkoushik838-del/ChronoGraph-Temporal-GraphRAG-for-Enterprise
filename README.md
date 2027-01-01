# ChronoGraph — Temporal GraphRAG for Enterprise Forensics

ChronoGraph is an AI-powered **Temporal GraphRAG** platform that reconstructs *why* architectural and operational decisions occurred across enterprise systems. Unlike flat vector-RAG pipelines that split messages into timeless chunks, ChronoGraph extracts structured entities and timestamped relationships into a Neo4j knowledge graph, resolves temporal intervals and before/after anchors, synthesizes evidence-grounded explanations with a local LLM (Ollama), and enforces strict source-citation verification.

> **Project Status (2027-01-01):** Core platform milestones, Phase 3.6 hardening, and Phase 3.7A–D audits/documentation are complete. See [PROJECT_STATUS_2026-12-28.md](docs/PROJECT_STATUS_2026-12-28.md) and [PHASE3_7D_EXTERNAL_INTEGRATIONS_AND_RELEASE_SIGNOFF.md](docs/PHASE3_7D_EXTERNAL_INTEGRATIONS_AND_RELEASE_SIGNOFF.md) for current readiness details and remaining external prerequisites.

---

## Architecture Diagram

```
  [Slack Web API]   [GitHub REST API]   [Jira REST API]   [Synthetic JSON Corpus]
         \                  |                  /                     /
          +-----------------+-----------------+---------------------+
                                              │
                              [Apache Airflow DAG / FastAPI Ingest]
                                              │
                              [Module 1: Normalization & SHA-256 Dedup]
                                              │
                              [Module 2: LlamaIndex + Ollama Extractor]
                                 (JSON schema + injection guard + fallback)
                                              │
                              [Module 3: Neo4j 5 Temporal Knowledge Graph]
                                 (Valid-time, :Timestamp, Demo Graph fallback)
                                              │
                              [Module 4 & 9: Temporal GraphRAG Engine]
                                 (Query Planner -> Cypher -> Synthesis -> Verifier)
                                              │
                              [Next.js 16 + Tailwind CSS + React Flow UI]
```

## Technology Stack

- **Backend**: Python 3.11+ (verified on 3.12), FastAPI, Pydantic v2, LlamaIndex, LangChain Text Splitters, httpx
- **Local AI**: Ollama (`llama3.2:3b` default, `llama3:instruct` compatible)
- **Knowledge Graph**: Neo4j 5 (`neo4j` Python driver) + synchronized NetworkX/JSON Demo Graph fallback
- **Enterprise Connectors**: Modular REST adapters for Slack Web API, GitHub REST API, and Jira Cloud / Data Center
- **Orchestration**: Apache Airflow 2.10 (`LocalExecutor` + PostgreSQL metadata service in Docker Compose)
- **Frontend**: Next.js 16.5.3 (standalone), React 19, TypeScript, Tailwind CSS, React Flow (`@xyflow/react`), Lucide Icons
- **Infrastructure & Testing**: Docker, Docker Compose, Pytest, Jest, Testing Library

## Core Features

1. **Multi-Source Ingestion & Enterprise Connectors**: Normalized adapters for Slack, GitHub, Jira, and generic JSON payloads (`UTC` normalization, ID + SHA-256 deduplication, source provenance, incremental cursors).
2. **Temporal Entity & Relationship Extraction**: Extracts 9 entity types (`Person`, `Team`, `Organization`, `Technology`, `Project`, `Decision`, `Event`, `Problem`, `Date`) and typed relationships (`WORKED_ON`, `PROPOSED`, `DECIDED`, `DEPENDS_ON`, `REPLACED`, `DISCUSSED`, `CAUSED`, `PARTICIPATED_IN`, `ADVOCATED_FOR`, `ARGUED_AGAINST`, `RAISED_CONCERN`, `COMMITTED_CODE`, `IMPLEMENTED`, `RESOLVED`, `EVALUATED`).
3. **Neo4j 5 Temporal Knowledge Graph**: Parameterized `UNWIND` batched Cypher writes via `session.execute_write`, strict label/relationship allowlists, valid-time properties, stale-edge reconciliation on content updates, `:IngestionRun` & `:Investigation` persistence, plus explicit Demo Graph fallback when Neo4j is unreachable.
4. **Temporal GraphRAG Engine**: Query planning supporting date ranges, quarters, months, explicit `QueryRequest.as_of` point-in-time cutoffs, before/after decision anchors, and pronoun follow-ups; structures answers into *Confirmed Facts*, *Evidence-Supported Interpretations*, and *Unknown / Insufficient Information* with fabricated-citation scrubbing.
5. **7 Enterprise UI Views**: **Dashboard** (with explicit synthetic demo-data indicators), **AI Chat** (`AbortController` cancellation, `X-API-Key` SSE streaming, session history, citation drawer), **Knowledge Graph** (debounced search + React Flow exploration), **Timeline Explorer**, **Source Explorer**, **Analytics & Summarization**, and **Settings** (live service probes, optional session `X-API-Key`, SaaS connector test/sync controls honoring LLM extraction mode).
6. **API Security, Service DI, Observability & CI**: FastAPI `app.state.services` dependency injection (`ServiceContainer`), modular `api/` routers & `services/` layer, `APP_ENV=production` secret guard, optional `X-API-Key` / Bearer auth (`hmac.compare_digest`), sliding-window rate limiter, structured JSON logging with `X-Correlation-ID` propagation & secret redaction, separated `/api/live`, `/api/health`, and timeout-bounded `/api/ready` probes, protected `/api/metrics` (JSON & Prometheus), graceful shutdown draining, and `.github/workflows/ci.yml` CI verification.

---

## Project Structure

```
ChronoGraph/
├── .github/workflows/ci.yml          # GitHub Actions CI (backend, Neo4j service, frontend, Gitleaks)
├── airflow/
│   ├── Dockerfile                    # Apache Airflow 2.10 image with backend PYTHONPATH
│   ├── requirements-airflow.txt      # Backend dependencies installed into Airflow image
│   └── dags/chronograph_ingestion_dag.py
├── backend/
│   ├── Dockerfile
│   ├── docker-entrypoint.sh          # Waits for containerized Ollama when enabled
│   ├── pyproject.toml                # Ruff lint configuration
│   ├── requirements.txt
│   ├── app/
│   │   ├── config.py                 # Pydantic settings, thread-safe runtime updates & masking
│   │   ├── main.py                   # create_app(), correlation/observability middleware & lifespan
│   │   ├── models.py                 # Request/response schemas (including QueryRequest.as_of)
│   │   ├── observability.py          # Structured JSON logs, redaction, metrics, tasks, atomic IO
│   │   ├── security.py               # Production secret guard, X-API-Key & rate limiter
│   │   ├── api/                      # Modular FastAPI routers & dependency providers
│   │   ├── services/                 # ServiceContainer, unified ingestion & investigation services
│   │   ├── connectors/               # Slack, GitHub, Jira REST connectors & target cursor state
│   │   ├── conversations/            # Multi-turn session store
│   │   ├── extraction/               # LlamaIndex + Ollama extractor + deterministic fallback
│   │   ├── graph/                    # Neo4j 5 batched UNWIND driver store & demo fallback
│   │   ├── ingestion/                # Pipeline, adapters, UTC normalizer, synthetic loaders
│   │   ├── retrieval/                # Temporal query planner & graph retrieval
│   │   ├── summarization/            # Community & entity summarization
│   │   └── temporal_rag/             # Prompt framing, Ollama/heuristic synthesis, citation verifier
│   └── tests/                        # Unit, connector, mocked/live Neo4j, Docker & API E2E tests
├── data/
│   ├── sample_records.json           # Core 6 synthetic migration narrative records
│   └── samples/                      # Extended 20 synthetic Slack/GitHub/Jira forensic fixtures
├── docs/
│   ├── AIRFLOW.md                    # Airflow Compose & DAG guide
│   ├── API.md                        # Endpoint & auth reference
│   ├── ARCHITECTURE.md               # Pipeline diagram & security boundaries
│   ├── CONNECTORS.md                 # Slack, GitHub, Jira configuration & scopes
│   ├── DATASET.md                    # Synthetic sample corpus reference
│   ├── DOCKER.md                     # Container stack & persistence guide
│   ├── OPERATIONS_RUNBOOK.md         # Backup, recovery, rotation, health & troubleshooting guide
│   └── SCHEMA.md                     # Neo4j temporal graph schema
├── frontend/
│   ├── eslint.config.mjs             # ESLint 9 flat config (next/core-web-vitals + next/typescript)
│   ├── Dockerfile
│   ├── app/                          # Next.js entry page & layout
│   ├── components/                   # Dashboard, Chat, Graph, Timeline, Sources, Analytics, Settings
│   ├── lib/                          # API client, TypeScript DTOs, React Flow layout
│   └── __tests__/                    # Jest + React Testing Library suite
├── .env.example
├── docker-compose.yml                # Core + with-ollama + with-airflow Compose profiles
├── docker-compose.ollama.yml         # Containerized Ollama override
└── IMPLEMENTATION_STATUS.md
```

---

## Documentation Index

- [Implementation Status](IMPLEMENTATION_STATUS.md)
- [Architecture Overview](docs/ARCHITECTURE.md)
- [Neo4j Temporal Graph Schema](docs/SCHEMA.md)
- [REST API Reference](docs/API.md)
- [Enterprise SaaS Connectors Guide](docs/CONNECTORS.md)
- [Docker & Compose Deployment Guide](docs/DOCKER.md)
- [Operations, Backup & Recovery Runbook](docs/OPERATIONS_RUNBOOK.md)
- [Apache Airflow Orchestration Guide](docs/AIRFLOW.md)
- [Sample Dataset Guide](docs/DATASET.md)

---

## Prerequisites

- **Python**: 3.11+ (verified on Python 3.12)
- **Node.js**: 20+ (verified on Node.js v22)
- **Ollama**: Local LLM server (`llama3.2:3b` recommended)
- **Neo4j 5** or **Docker Desktop**: Required for live Neo4j persistence, Docker stack, and Airflow containers (optional for local Demo Graph Mode development)

---

## Installation & Environment Setup (Windows PowerShell)

### 1. Configure Environment Variables

```powershell
Copy-Item .env.example .env
```

Key variables in `.env`:
- `NEO4J_URI`, `NEO4J_USERNAME`, `NEO4J_PASSWORD`: Neo4j 5 connection settings
- `OLLAMA_BASE_URL`, `OLLAMA_MODEL=llama3.2:3b`, `OLLAMA_TIMEOUT_SECONDS=120`: Local Ollama configuration
- `CHRONOGRAPH_API_KEY`: Optional secret enabling `X-API-Key` auth on mutating/admin/metrics routes (leave blank for local unauthenticated dev)
- `RATE_LIMIT_REQUESTS_PER_MINUTE=120`: Request rate limit for query and sync endpoints
- `LOG_LEVEL=INFO`, `LOG_FORMAT=json`: Structured JSON application logging with automatic secret redaction
- `READINESS_PROBE_TIMEOUT_SECONDS=2.5`, `SHUTDOWN_TIMEOUT_SECONDS=5.0`: Bounded probe and graceful shutdown drain budgets
- `SLACK_BOT_TOKEN`, `GITHUB_TOKEN`, `JIRA_BASE_URL`, `JIRA_API_TOKEN`, etc.: Optional live SaaS connector credentials (see [docs/CONNECTORS.md](docs/CONNECTORS.md))

### 2. Ollama Setup

```powershell
ollama pull llama3.2:3b
ollama list
```

---

## Manual Startup (Windows PowerShell)

### Backend

```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
# Pure-Python sqlalchemy pin avoids native extension blocks under strict Windows App Control
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

Interactive OpenAPI docs: `http://localhost:8000/docs`

### Frontend

In a second PowerShell terminal:

```powershell
cd frontend
npm install
npm run dev
```

Application UI: `http://localhost:3000` (for production mode: `npm run build; npm run start`).

---

## Docker Compose Startup Commands

> **Windows Setup (When Docker / Neo4j 5 Are Not Installed Locally)**:
> 1. Install WSL 2 in an elevated PowerShell (`wsl --install`), then reboot.
> 2. Install **Docker Desktop for Windows** with the WSL 2 backend enabled (`winget install Docker.DockerDesktop` or from Docker's official installer).
> 3. Optionally, for standalone local Neo4j 5 without Docker, install Neo4j Desktop or Neo4j 5 Community Edition with Java 17+ and expose Bolt on `bolt://localhost:7687` matching `NEO4J_USERNAME` / `NEO4J_PASSWORD` in `.env`.
> 4. Pull the local Ollama model (`ollama pull llama3.2:3b`), then verify readiness via `GET http://localhost:8000/api/ready`.

Full details are documented in [docs/DOCKER.md](docs/DOCKER.md) and [docs/AIRFLOW.md](docs/AIRFLOW.md).

```powershell
# 1. Core stack (Neo4j 5 + Backend + Frontend using host Ollama)
docker compose up --build -d

# 2. Core stack + containerized Ollama
docker compose -f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama up --build -d
docker compose exec ollama ollama pull llama3.2:3b

# 3. Core stack + Apache Airflow (UI at http://localhost:8080)
docker compose --profile with-airflow up --build -d
```

---

## Sample Ingestion & Example Forensic Queries

All prepackaged records under `data/` are labeled **synthetic demonstration fixtures** (`synthetic: true`).

```powershell
# Ingest the 26 synthetic sample records (Slack, GitHub, Jira)
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/ingest/sample?extraction_mode=heuristic"

# Ask causal, entity, and temporal queries
$q1 = @{ question = "Why did the company migrate from AWS to GCP?" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/query" -ContentType "application/json" -Body $q1

$q2 = @{ question = "What concerns were raised before the decision?" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/query" -ContentType "application/json" -Body $q2

$q3 = @{ question = "What was the historical state of the project as of 2023-07-01?" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/query" -ContentType "application/json" -Body $q3

$q4 = @{ question = "What concerns were raised about AWS?"; as_of = "2023-07-01" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/query" -ContentType "application/json" -Body $q4
```

---

## Testing Instructions

```powershell
# Backend integrity, Ruff lint, compile check & unit tests (isolated mode when NEO4J_URI unset)
cd backend
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\ruff.exe check --config pyproject.toml app tests ..\airflow\dags
.\.venv\Scripts\python.exe -m compileall -q app tests ..\airflow\dags
.\.venv\Scripts\python.exe -m pytest -v

# Optional: Verify live Neo4j persistence test from host against Dockerized Neo4j (Bolt on localhost:7687)
# $env:NEO4J_URI = "bolt://localhost:7687"; .\.venv\Scripts\python.exe -m pytest tests/test_neo4j_live.py -v

# Optional: Enable live SaaS credential checks (only when real tokens are configured in environment)
# $env:RUN_LIVE_SAAS_TESTS = "1"; .\.venv\Scripts\python.exe -m pytest tests/test_connectors.py -v

# Frontend TypeScript check, ESLint check, Jest tests, and Next.js production build
cd ..\frontend
npm run typecheck
npm run lint
npm test -- --watchAll=false
npm run build
```

---

## Known Limitations & Execution Boundaries

### Components Running on Windows Without Docker vs. Requiring Docker / External Services

| Component / Capability | Runs Without Docker (Windows) | Requires Docker / External Runtime |
| --- | --- | --- |
| FastAPI Backend, API Auth, Rate Limiting, Security Headers | Yes (`uvicorn app.main:app`) | — |
| Next.js Frontend (7 UI Views + React Flow + Jest/Build) | Yes (`npm run dev` / `npm run start`) | — |
| Temporal GraphRAG Engine, Citation Verifier, Query Planner | Yes | — |
| Ollama Local Inference (`llama3.2:3b`) | Yes (Ollama Desktop/Windows service) | Optional via `with-ollama` Compose profile |
| Synced Demo Graph Fallback (`demo_mode: true`) | Yes (`graph_state.json`) | — |
| Live Neo4j 5 Persistence & Restart Checks (`test_neo4j_live.py`) | Yes **if** Neo4j 5 Community / Neo4j Desktop + Java 17+ are installed locally | Recommended via `neo4j:5` container in `docker-compose.yml` |
| Apache Airflow Webserver & Scheduler (`with-airflow` profile) | Python task unit tests only (`test_ingestion.py`) | **Yes** — requires Linux / Docker (`apache/airflow:2.10.4` + PostgreSQL 15) |
| Live Slack / GitHub / Jira Workspace Sync (`test_live_*`) | Mocked `httpx` tests run without creds | Real SaaS API tokens + network access + `RUN_LIVE_SAAS_TESTS=1` |

- **Windows Application Control Compatibility**: Native Cython/N-API addons (`sqlalchemy 2.1.x` `_cache_key_cy` and `vitest`'s `rollup.win32-x64-msvc.node`) are blocked under strict Windows Application Control policies; `backend/requirements.txt` pins `sqlalchemy>=2.0.36,<2.1.0` (`--no-binary sqlalchemy`), and the frontend runs tests via `jest` + `ts-jest`.
- **Dockerized Services Verified**: Live `docker compose --profile with-airflow up --build -d` verified non-root `chronograph-backend` (`chronograph` UID `999`), non-root `chronograph-frontend` (`chronograph` UID `100`), `chronograph-neo4j` (`neo4j:5`), `chronograph-airflow-db`, `chronograph-airflow-webserver`, and `chronograph-airflow-scheduler` with persistent Neo4j storage across restarts and host Ollama (`http://host.docker.internal:11434`, `llama3.2:3b`). The optional `with-ollama` Compose profile (`docker-compose.ollama.yml`) is validated via Compose configuration checks (`docker compose -f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama config --quiet`) when using host Ollama to avoid pulling duplicate `ollama/ollama` + `llama3.2:3b` model weights.
- **Frontend Security & Advisory Notes**: `frontend/package.json` uses the latest `15.x` release `next@15.5.31` (top-level `postcss@8.5.35` for Tailwind/Autoprefixer, resolving critical `CVE-2025-66478`, 40+ Next.js advisories, and `sharp` advisories while preserving React `19.0.0` compatibility and offline Windows Application Control `next build` execution; Next.js `16.x` Turbopack requires native SWC binaries blocked under Windows App Control). `npm audit --omit=dev` has `0` critical advisories and `2` remaining production findings (`1` high, `1` moderate) from `next@15.5.31`'s internal pinned `postcss@8.4.31` (`21` total including `19` dev-only Jest `glob` advisories), with low practical risk because ChronoGraph only runs PostCSS during static CSS builds rather than parsing untrusted runtime CSS strings.


## Project Purpose

ChronoGraph is an AI-powered enterprise investigation platform that transforms scattered organizational data into a connected, time-aware knowledge system.

It helps investigators understand:
- What happened and when it happened.
- Who was involved in important decisions.
- How people, projects, and events are connected.
- Why organizational decisions were made, supported by source evidence.

## Real-World Applications

- **IT Operations:** Investigate infrastructure changes and technical decisions.
- **Cybersecurity:** Connect events and evidence during security investigations.
- **Enterprise Auditing:** Trace decision history and organizational accountability.
- **Project Management:** Understand the history and relationships behind project decisions.

**Core objective:** Make enterprise investigations faster, more transparent, and evidence-driven using Temporal Knowledge Graphs and GraphRAG.
