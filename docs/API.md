# ChronoGraph REST API Reference

Interactive OpenAPI documentation is available at `http://localhost:8000/docs` when running the backend.

> **Authentication, Correlation & Rate Limiting**: When `CHRONOGRAPH_API_KEY` is configured (required when `APP_ENV=production`), all forensic query, streaming, graph, timeline, source, analytics, conversation, ingestion, metrics, settings, and connector endpoints require an `X-API-Key` or `Authorization: Bearer <key>` header (failing closed in production if unconfigured). `GET /api/live`, `GET /api/health`, and `GET /api/ready` remain public liveness/readiness probes with sensitive URLs, raw exception messages, and connector metadata sanitized/redacted. Every response (including errors and SSE streams) returns an `X-Correlation-ID` header (echoing valid client `X-Correlation-ID`/`X-Request-ID` or generating a fresh ID) for log correlation. During graceful shutdown, operational endpoints fail fast with HTTP `503`. Query, summarize, ingestion, and sync routes enforce `RATE_LIMIT_REQUESTS_PER_MINUTE`.

## Health, Readiness, Metrics & Diagnostics
- `GET /api/live` — Public pure process liveness probe (`status: "ok"` or `"shutting_down"`, `probe_type: "liveness"`) with zero blocking dependency I/O or analytics overhead.
- `GET /api/health` — Public liveness + cached component telemetry (`backend`, `neo4j`, `demo_mode`/`storage_mode`, `ollama`, `connectors_configured`, and lightweight scalar `totals` without community/histogram analytics). Never blocks on Neo4j reconnects or exposes raw connection URIs/credentials/exception strings.
- `GET /api/ready` — Public readiness probe verifying live Neo4j connectivity (when configured) and Ollama availability (when `extraction_mode` or `synthesis_mode` is not `"heuristic"`), concurrently within bounded `READINESS_PROBE_TIMEOUT_SECONDS` and without running analytics. Returns HTTP `200` when ready (or when `?allow_demo=true` and not shutting down) and HTTP `503` with explicit `blockers` when dependencies fail, time out, or shutdown is active.
- `GET /api/metrics` — Protected (`X-API-Key` / `Bearer` when configured); returns low-cardinality HTTP, ingestion, connector sync, query, and background-task counters + latency histograms, live dependency gauges, and `recent_background_failures`. Supports `?format=json` (default) or `?format=prometheus` (`Accept: text/plain`).
- `GET /api/settings` — Protected when auth enabled; returns masked runtime configuration (`api_auth_enabled`, `connectors`, redacted credentials) and live service status.
- `PATCH /api/settings` — Updates runtime `ollama_model`, `extraction_mode`, or `synthesis_mode` (protected if API key enabled).
- `POST /api/settings/test-connection` — Probes Neo4j and Ollama connectivity live (protected if API key enabled).

## Enterprise SaaS Connectors
- `GET /api/connectors` — Lists Slack, GitHub, and Jira configuration status, configured targets, last sync time, summary `cursor`, isolated per-target/stream `target_cursors` (including independent GitHub `#issues` / `#commits` watermarks), and last error.
- `POST /api/connectors/{provider}/test` — Executes live auth validation (`auth.test`, `/user`, `/rest/api/3/myself`) for `slack`, `github`, or `jira`.
- `POST /api/connectors/{provider}/sync` — Performs incremental API synchronization (`ConnectorSyncRequest`: optional `since`, `targets`, `limit`, `use_llm_extraction`), validates & upserts records with content-hash change detection (`records_updated`, `records_duplicates`), extracts graph triples, replaces stale source edges on edits, persists provenance via Phase 2.1B staged `:IngestionState` transactions, isolates independent targets/streams so failures do not block healthy targets or advance failed/truncated cursors, and returns `target_cursors_after` and `target_errors`.

## Ingestion
- `POST /api/ingest/sample?include_all=true&extraction_mode=auto&force_reingest=false` — Loads and extracts synthetic sample enterprise records.
- `POST /api/ingest/records` — Validates, deduplicates, extracts, and stores a JSON `records` batch (returns `IngestResponse` including `records_valid`, `records_updated`, `records_duplicates`).
- `POST /api/ingest/upload?extraction_mode=auto` — Multipart `.json` file ingestion endpoint (5MB limit, respects `extraction_mode`: `auto` | `ollama` | `heuristic`).
- `GET /api/ingest/history` — Lists recent ingestion runs and extraction statistics.

## Temporal GraphRAG & Chat
- `POST /api/query` — Executes query planning (entities, relation intent, explicit `as_of` cutoff date/timestamp with UTC offset/fractional-second precision, `start_date`/`end_date`, or inferred ranges and relative `before`/`after` decision anchors), strict chronological graph/subgraph filtering (removing future-only disconnected nodes while preserving supported isolated entities), LLM/grounded synthesis, citation verification, and session logging. Combining `as_of` with `before`/`after` preserves relative anchor resolution strictly capped at `<= as_of`; contradictory bounds (`start_date > end_date`, `start_date > as_of`) return HTTP `400`, and unsupported or pre-anchor questions return `no_evidence` with zero citations.
- `POST /api/query/stream` — Server-Sent Events (`text/event-stream`) emitting `metadata`, incremental `token`, and `final` verified payloads using the identical retrieval, `as_of`/anchor precedence, and citation verification pipeline as `POST /api/query`; supports `X-API-Key` / `Authorization: Bearer` headers.
- `GET /api/conversations` / `POST /api/conversations` / `GET /api/conversations/{session_id}` / `DELETE /api/conversations/{session_id}` — Multi-turn forensic session management.

## Graph, Timeline, Sources & Summarization
- `GET /api/graph` — Returns filtered nodes & edges (`entity_types`, `relation_types`, `search`, `start_date`, `end_date`, `as_of`, `limit`) with community IDs; filters both nodes and edges consistently against time bounds (pruning future-only disconnected nodes while keeping in-window isolated entities) and returns HTTP `400` on invalid/contradictory dates.
- `GET /api/graph/node/{node_id}` — Returns `node`, filtered chronological `relationships`, adjacent `neighbors`, and `sources`; accepts optional `start_date`, `end_date`, `as_of`, and `hops` (`1..3`) for temporally bounded multi-hop expansion.
- `GET /api/timeline` — Chronological event stream filterable by `start_date`, `end_date`, `as_of`, `person`, `technology`, `event_type`, `source_type`, `search`.
- `GET /api/sources` & `GET /api/sources/{source_id}` — Browse and inspect original ingested records (with optional `start_date`, `end_date`, `as_of`).
- `GET /api/analytics` — Live computed totals (including `synthetic_records`), distributions, monthly histogram, communities, ingestion runs, and latest investigations.
- `POST /api/summarize` — Generates a citation-backed forensic summary for a `person`, `technology`, `project`, `period`, or `community` (`SummarizeRequest`, including optional `start_date`, `end_date`, and `as_of` cutoff enforced consistently across all target types).
