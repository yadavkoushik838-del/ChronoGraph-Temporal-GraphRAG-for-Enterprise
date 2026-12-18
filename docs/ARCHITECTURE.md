# ChronoGraph Architecture

## End-to-End Temporal GraphRAG Pipeline

```
Live Enterprise SaaS Connectors (Slack / GitHub / Jira) + Synthetic Sample Datasets + Airflow DAG
        │
        ▼
[Module 1: Ingestion Pipeline & Enterprise Connectors]
  - Slack Web API (OAuth bot token, conversations.list/history/replies cursor pagination, ::before progressive backfill for limit truncation, Decimal ts bounds, users, permalinks, per-channel cursors)
  - GitHub REST API (PAT, issues/PRs updated-ASC with independent #issues watermarks, reverse-chronological commits with #commits & #commits_until backfill cursors, legacy repo key migration)
  - Jira REST API (Cloud Basic Auth / Data Center PAT, v3 nextPageToken & v2 startAt/total pagination regardless of missing isLast, duplicate/empty-page loop guards, UTC/offset/fractional-second JQL & comparison handling, ADF text, changelog transitions, per-project cursors)
  - Retry/429/5xx/transient-network backoff, UTC ISO-8601 Normalization, SHA-256 Content-Hash Upsert & Deduplication
  - Provenance Metadata (source_name, original_ref, original_timestamp, synthetic flag)
        │
        ▼
[Module 2: LlamaIndex + Ollama Graph Extractor]
  - Structured JSON extraction (llama3.2:3b / llama3:instruct)
  - LangChain RecursiveCharacterTextSplitter for long records
  - Entities: Person, Team, Organization, Technology, Project, Decision, Event, Problem, Date
  - Relationships: WORKED_ON, PROPOSED, DECIDED, DEPENDS_ON, REPLACED, DISCUSSED, CAUSED, PARTICIPATED_IN, etc.
  - Defensive partial-JSON recovery, prompt-injection delimiters, grounding validator & deterministic fallback
        │
        ▼
[Module 3: Neo4j 5 Temporal Knowledge Graph]
  - Parameterized Cypher with allowlisted Labels & Relationship Types
  - Failure-safe staged ingestion (:IngestionState pending -> processing -> completed / failed)
  - Single-transaction execute_write finalization of :Source metadata, entities, relationships, and completion state
  - Transactional batched `UNWIND` writes with stale-edge replacement on content updates & bounded crash recovery
  - Valid-time (`valid_from`), `first_seen`/`last_seen`, provenance & `:Timestamp` links
  - Thread-safe In-Memory / JSON Demo Graph fallback when Neo4j is offline (`demo_mode: true`; disk mirror skipped when Neo4j is active)
        │
        ▼
[Module 4 & 9: Temporal GraphRAG & Summarization Engine]
  - Query Planner (entities, relation intents, explicit `as_of`/date bounds with UTC offset/microsecond precision, `start <= end` validation, non-destructive `as_of` + `before`/`after` anchor precedence, follow-up coreference)
  - Chronological Graph Retrieval & Subgraph Filtering (UTC `datetime` window checks failing closed on missing/invalid timestamps, prunes future-only disconnected nodes while preserving supported isolated entities, optional bounded multi-hop BFS)
  - Backend Temporal Parity (consistent `datetime()` Cypher and Python `LocalGraphStore` filtering across query, graph view, neighborhood, timeline, and community/scope summarization)
  - Ollama Synthesis (Confirmed Facts / Evidence-Supported Interpretations / Unknown Information)
  - Strict Citation Verifier (normalizes `[source_id=...]` and strips fabricated IDs across hyphenated IDs & uppercase ticket prefixes)
  - SSE Token Streaming & Summarization (shared retrieval & post-filter citation safety with synchronous queries)
        │
        ▼
[FastAPI Application Services & Modular Routers]
  - `create_app()` + `lifespan()` DI via `app.state.services` (`ServiceContainer`, `MetricsRegistry`, `BackgroundTaskManager`)
  - Structured JSON logging (`LOG_FORMAT=json`), `X-Correlation-ID` propagation across HTTP/SSE/ingestion/connectors/background tasks, and recursive secret/token/credential redaction
  - Separated `/api/live`, `/api/health` (cached liveness + scalar totals), `/api/ready` (concurrent timeout-bounded readiness honoring heuristic Ollama optionality), and protected `/api/metrics` (JSON & Prometheus)
  - Graceful shutdown draining (`try_begin_operation`/`begin_shutdown`), 503 rejection of new requests during shutdown, Ollama warmup cancellation, and isolated idempotent teardown of drivers/tasks
  - Atomic JSON persistence (`write_json_atomic` with PID-scoped temp files + `fsync` + `os.replace`) and `RLock` synchronization across `LocalGraphStore`, `ConversationStore`, `ConnectorStateStore`, and `settings_lock`
  - Shared `ingestion_service` (per-source concurrency locking, failure-safe persistence, bounded crash recovery) & `investigation_service` powering REST routes & Airflow DAG tasks
  - `ConnectorManager` cursor safety (replaces `target_cursors` atomically via `ConnectorStateStore`, isolates fetch and ingestion failures per target/stream, preserves healthy target progress, holds failed and truncated backfill watermarks, exposes `target_errors`)
        │
        ▼
[Next.js + Tailwind + React Flow Enterprise UI]
  - Dashboard (with Synthetic Demo Dataset indicator) · AI Chat · Knowledge Graph
  - Timeline Explorer · Source Explorer · Analytics & Summarization · Settings (API Auth + SaaS Connectors)
  - `AbortController` request cancellation, debounced search filtering, and `X-API-Key` SSE headers
```

## Security & Trust Boundaries

1. **Untrusted Data Isolation & Delimiter Escaping**: Historical Slack/GitHub/Jira payloads are wrapped in `<UNTRUSTED_RECORD_CONTENT>` and `<HISTORICAL_EVIDENCE>` delimiters, and embedded closing tags inside record text are neutralized (`[delimiter-escaped]`) so untrusted records cannot break prompt boundaries.
2. **Cypher Injection Prevention**: Every Cypher query uses `$parameter` bindings. Node labels and relationship types are strictly validated against allowlists in `backend/app/graph/schema.py`.
3. **API Authentication, Production Startup Guard & Rate Limiting**: When `CHRONOGRAPH_API_KEY` is configured (or when `APP_ENV=production`, where authentication fails closed), all forensic read, query, streaming, summarization, conversation, source, graph, timeline, analytics, ingestion, settings, and connector endpoints enforce `X-API-Key` or `Authorization: Bearer` via constant-time `hmac.compare_digest` verification, while `/api/health` and `/api/ready` remain public readiness probes with sensitive URLs/connector targets redacted. `validate_runtime_security()` enforces strong non-default secrets and rejects wildcard `CORS_ORIGINS` (`*`) with credentials across `create_app()`, `lifespan()`, and dependency resolution, paired with `SlidingWindowRateLimiter` and defensive HTTP headers (`X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, and `Cache-Control: no-store` on `/api/`). Note: API-key protection provides instance-level access control; OIDC/RBAC and multi-tenant ACL isolation are scoped for Phase 3.
4. **Citation Grounding**: Every `[source_id]` emitted by the LLM is cross-checked against retrieved evidence IDs; unverified IDs are scrubbed before delivery, and UI external links allow only `http://` / `https://` URLs with `rel="noopener noreferrer"`.
5. **Credential Hygiene & CI Checks**: `.env` is excluded from Git via `.gitignore`; `GET /api/settings`, `GET /api/live`, `GET /api/health`, `GET /api/ready`, `GET /api/connectors`, structured JSON logs (`RedactingLogFilter`), `ConnectorError` messages, and `GraphStore.connection_error` redact tokens, passwords, and connection strings. `.github/workflows/ci.yml` validates dependency integrity, Ruff, TypeScript, ESLint, Jest, pytest + Neo4j 5 integration, Next.js build, and Gitleaks secret scanning without production credentials. Operational backup, restore, key rotation, and multi-worker coordination boundaries are documented in [docs/OPERATIONS_RUNBOOK.md](OPERATIONS_RUNBOOK.md).
