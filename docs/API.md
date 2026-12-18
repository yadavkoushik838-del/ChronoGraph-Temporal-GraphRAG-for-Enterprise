# ChronoGraph REST API Reference

Interactive OpenAPI documentation is available at `http://localhost:8000/docs` when running the backend.

> **Authentication & Rate Limiting**: When `CHRONOGRAPH_API_KEY` is configured (required when `APP_ENV=production`), all forensic query, streaming, graph, timeline, source, analytics, conversation, ingestion, settings, and connector endpoints require an `X-API-Key` or `Authorization: Bearer <key>` header (failing closed in production if unconfigured). `GET /api/health` and `GET /api/ready` remain public liveness/readiness probes with sensitive URLs and connector metadata redacted when API auth is enabled. Query, summarize, ingestion, and sync routes enforce `RATE_LIMIT_REQUESTS_PER_MINUTE`.

## Health & Diagnostics
- `GET /api/health` — Public liveness probe (`status: "ok"`) plus component telemetry (`backend`, `neo4j`, `demo_mode`/`storage_mode`, `ollama`, `connectors_configured`, and persisted `totals`). Redacts internal URIs, errors, and connector targets when API key auth is active.
- `GET /api/ready` — Public readiness probe verifying live Neo4j connectivity and an active pulled Ollama model. Returns HTTP `200` when fully ready (or when `?allow_demo=true` is passed) and HTTP `503` with explicit `blockers` when Neo4j or Ollama is unavailable.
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
- `POST /api/query` — Executes query planning (entities, relation intent, explicit `as_of` cutoff date/timestamp or inferred `as of`/range/before-after anchors), strict chronological graph/subgraph filtering (`<= as_of`), LLM/grounded synthesis, citation verification, and session logging. Returns `no_evidence` with zero citations for unsupported questions.
- `POST /api/query/stream` — Server-Sent Events (`text/event-stream`) emitting `metadata`, incremental `token`, and `final` verified payloads; supports optional `as_of` and `X-API-Key` / `Authorization: Bearer` headers.
- `GET /api/conversations` / `POST /api/conversations` / `GET /api/conversations/{session_id}` / `DELETE /api/conversations/{session_id}` — Multi-turn forensic session management.

## Graph, Timeline, Sources & Summarization
- `GET /api/graph` — Returns nodes & edges (`entity_types`, `relation_types`, `search`, `start_date`, `end_date`, `limit`) with community IDs.
- `GET /api/graph/node/{node_id}` — Returns entity profile, chronological `relationships`, adjacent `neighbors` (`id`, `label`, `type`, `degree`), `supporting_records`, and `graph_available`.
- `GET /api/timeline` — Chronological event stream filterable by `start_date`, `end_date`, `person`, `technology`, `event_type`, `source_type`, `search`.
- `GET /api/sources` & `GET /api/sources/{source_id}` — Browse and inspect original ingested records.
- `GET /api/analytics` — Live computed totals (including `synthetic_records`), distributions, monthly histogram, communities, ingestion runs, and latest investigations.
- `POST /api/summarize` — Generates a citation-backed forensic summary for a `person`, `technology`, `project`, `period`, or `community`.
