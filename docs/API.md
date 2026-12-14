# ChronoGraph REST API Reference

Interactive OpenAPI documentation is available at `http://localhost:8000/docs` when running the backend.

## Health & Diagnostics
- `GET /api/health` — Returns API, Neo4j, Ollama, and record totals telemetry.
- `GET /api/settings` — Returns masked runtime configuration and service status.
- `PATCH /api/settings` — Updates runtime `ollama_model`, `extraction_mode`, or `synthesis_mode`.
- `POST /api/settings/test-connection` — Probes Neo4j and Ollama connectivity live.

## Ingestion
- `POST /api/ingest/sample?include_all=true&extraction_mode=auto&force_reingest=false` — Loads and extracts sample enterprise records.
- `POST /api/ingest/records` — Validates, deduplicates, extracts, and stores a JSON `records` batch.
- `POST /api/ingest/upload` — Multipart `.json` file ingestion endpoint (5MB limit).
- `GET /api/ingest/history` — Lists recent ingestion runs and extraction statistics.

## Temporal GraphRAG & Chat
- `POST /api/query` — Executes query planning, temporal graph retrieval, LLM/grounded synthesis, citation verification, and session logging.
- `POST /api/query/stream` — Server-Sent Events (`text/event-stream`) emitting `metadata`, incremental `token`, and `final` verified payloads.
- `GET /api/conversations` / `POST /api/conversations` / `GET /api/conversations/{session_id}` / `DELETE /api/conversations/{session_id}` — Multi-turn forensic session management.

## Graph, Timeline, Sources & Summarization
- `GET /api/graph` — Returns nodes & edges (`entity_types`, `relation_types`, `search`, `start_date`, `end_date`, `limit`) with community IDs.
- `GET /api/graph/node/{node_id}` — Returns entity profile, chronological relationships, and supporting records.
- `GET /api/timeline` — Chronological event stream filterable by `start_date`, `end_date`, `person`, `technology`, `event_type`, `source_type`, `search`.
- `GET /api/sources` & `GET /api/sources/{source_id}` — Browse and inspect original ingested records.
- `GET /api/analytics` — Live computed totals, distributions, monthly histogram, communities, ingestion runs, and latest investigations.
- `POST /api/summarize` — Generates a citation-backed forensic summary for a `person`, `technology`, `project`, `period`, or `community`.
