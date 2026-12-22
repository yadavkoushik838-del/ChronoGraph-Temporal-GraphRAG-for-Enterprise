# ChronoGraph Phase 3.4 Architecture — Hybrid Bitemporal GraphRAG & Asynchronous Workers

- **Status:** Implemented (Phase 3.4)
- **Baseline:** `fdfd7bb` (`Phase 3.3A` security & persistence remediation)
- **Applies to:** `backend/app/`, `backend/alembic/`, `docker-compose.yml`, `.github/workflows/ci.yml`

---

## 1. Architectural Goals

Phase 3.4 upgrades ChronoGraph along three cohesive axes while preserving Phase 3.3A multi-tenant security boundaries, existing synchronous API routes, and single-service deployment simplicity:

1. **Bitemporal Knowledge Graph Versioning & Time Travel** — Separate *valid time* (`valid_from`, `valid_to`, when a claim or policy was true in the organization) from *transaction time* (`tx_from`, `tx_to`, when ChronoGraph recorded or retired a belief), enabling non-destructive amendments, retractions, and state transitions alongside full audit trails.
2. **Hybrid Graph + Vector + Conflict-Aware RAG** — Combine Neo4j / `LocalGraphStore` multi-hop temporal traversal and dynamic graph entity linking with bitemporally pre-filtered 256-dim dense semantic vector recall, fused via Reciprocal Rank Fusion (RRF), strict out-of-scope grounding, and explicit conflict/interpretation attribution.
3. **PostgreSQL-Backed Asynchronous Worker Queue** — Offload batch ingestion, upload processing, connector synchronization, bitemporal corrections, and vector reindexing to durable DB-backed workers (`FOR UPDATE SKIP LOCKED` on PostgreSQL, lease expiration recovery, exponential backoff, dead-letter queue, and graceful shutdown) without introducing unnecessary external broker infrastructure.

---

## 2. Bitemporal Data Architecture

### 2.1 Temporal Coordinate Axes

Every `:Source` record, extracted relationship, `:SourceVersion` snapshot, and `source_embeddings` row tracks half-open `[start, end)` UTC intervals along two orthogonal axes (`app.ingestion.normalizer.is_bitemporally_visible`):

- **Valid Time (`[valid_from, valid_to)`)**: Represents when an event, deployment, contract, or system configuration applied in reality. Defaults to source event `timestamp` when `valid_from` is omitted; `valid_to = NULL` means open-ended current validity.
- **Transaction Time (`[tx_from, tx_to)`)**: Represents when ChronoGraph ingested or corrected the record. Monotonic transaction timestamps (`next_transaction_timestamp()`) ensure deterministic causal ordering even during rapid successive corrections within the same second. `tx_to = NULL` denotes active system belief (`is_current = true`).

### 2.2 Non-Destructive Historical Versioning & Corrections

Instead of overwriting or deleting prior knowledge on factual errors or real-world state transitions (`POST /api/ingest/correction` and `execute_bitemporal_correction`):

1. **Original Node Snapshot (`:SourceVersion` & `HAS_VERSION`)**: Prior revisions are preserved in `:SourceVersion` nodes (in Neo4j, keyed uniquely per tenant as `scoped_version_id`) and in `source_versions` partitions in `LocalGraphStore`.
2. **Correction Linkage (`SUPERSEDED_BY`)**: A new superseding `:Source` node is ingested, extracted, indexed, and linked to the target `:Source` via `[:SUPERSEDED_BY]`.
3. **Three Correction Semantics**:
   - `amendment`: Closes `[tx_from, tx_to)` on the prior mistaken record (`tx_to = tx_now`, `is_current = false`) and inserts the corrected replacement active from `tx_now`. Querying `tx_as_of` prior to `tx_now` reconstructs the exact prior belief; default current queries return only the amended truth.
   - `retraction`: Closes transaction validity (`tx_to = tx_now`, `is_current = false`) and deactivates the prior record in vector search without promoting a false positive active claim.
   - `state_transition`: Closes `valid_to` on the earlier state (keeping it observable for `valid_at < valid_to` historical point-in-time queries without retiring it in transaction time) while activating the successor state from its `valid_from`.
4. **Version Audit Endpoint**: `GET /api/sources/{source_id}/history` returns the full chronological chain (`SourceHistoryResponse`).

### 2.3 Safe Schema Migrations

- **Control Plane (PostgreSQL / SQLite via Alembic `0004_phase34_hybrid_workers`)**:
  - Adds `background_jobs`, `background_job_attempts`, and `source_embeddings`, all foreign-keyed cleanly to `(workspaces.org_id, workspaces.workspace_id)` with reversible `downgrade()`.
- **Graph Store (`GraphStore.ensure_schema()` & `migrate_bitemporal_graph()`)**:
  - Adds tenant-scoped constraints and indexes (`source_version_scoped_id_unique`, `source_tenant_tx_idx`, `source_version_tenant_tx_idx`), plus optional Neo4j 5 Lucene `FULLTEXT` (`source_text_ft`, `entity_name_ft`) and 256-dim cosine `VECTOR` index (`source_embedding_idx`).
  - Backfills legacy `:Source` and `:Entity` relationships missing `valid_from`, `tx_from`, `version`, or `:SourceVersion` snapshots idempotently (`migrate_bitemporal_graph()`).

---

## 3. Hybrid GraphRAG Retrieval & Honest Synthesis

### 3.1 Query Planning & Dynamic Entity Linking

- `QueryRequest` extends cleanly with optional `valid_at`, `tx_as_of`, `include_history`, and `retrieval_mode` (`"hybrid" | "graph" | "vector"`).
- Before static pattern matching, `retrieve_temporal_context()` invokes `graph_store.resolve_entities(question, ...)` to match entity labels stored dynamically in the active tenant's graph (such as newly ingested services, teams, or projects) without relying on hardcoded global lists.

### 3.2 Combined Vector + Graph Retrieval & Pre-Assembly Filtering

1. **Pre-Assembly Temporal & Tenant Isolation**: Both `GraphStore`/`LocalGraphStore` traversal and `VectorIndexStore` (`source_embeddings`) filter strictly by `(org_id, workspace_id)` and bitemporal predicates (`start_date`, `end_date`, `as_of`, `valid_at`, `tx_as_of`, `include_history`) **before** RRF fusion and context assembly.
2. **Dense Vector Embeddings (`app.retrieval.embeddings`)**:
   - `SemanticVectorEmbedder` generates deterministic 256-dimensional unit-normalized representations incorporating token unigrams, character trigrams, entity tags, and forensic concept clusters; `OllamaClientManager.embed_texts()` adds optional neural embeddings via Ollama (`/api/embed` with `/api/embeddings` fallback).
3. **Reciprocal Rank Fusion (`rrf_fuse_and_rank`)**:
   - Fuses graph-traversal ranks (weight `1.25`) and vector similarity ranks (weight `0.95`, `k = 60`), deduplicates by `source_id`, preserves dual-channel provenance (`retrieval_channels: ["graph", "vector"]`), and emits a chronological sorted timeline capped cleanly at `limit`.
4. **Out-of-Scope Safety Gate**: `_evidence_supports_subject()` validates candidate results after fusion so unrelated queries (for instance unsupported future topics or out-of-corpus acquisitions) cannot surface fuzzy vector-only matches and return honest `no_evidence` with zero citations.

### 3.3 Conflict Detection & Epistemic Separation

- `detect_evidence_conflicts()` identifies two structured conflict families (`ConflictDetail` on `QueryResponse` & SSE metadata/final events):
  - **Temporal Corrections / Supersessions**: Explicit `[SUPERSEDED_BY]` or valid-window transitions present when querying with `include_history=true`.
  - **Opposing Technical Viewpoints**: Entity-scoped divergences pairing positive advocacy (`ADVOCATED_FOR`, `PROPOSED`, `DECIDED`, etc.) against concerns/opposition (`ARGUED_AGAINST`, `RAISED_CONCERN`, `CAUSED`) with resolution context.
- `synthesize_answer()` and `stream_synthesize_answer()` annotate uncertain/inferred edges (`[inferred_connection]`) and detected conflicts under `### Evidence-Supported Interpretations`, keeping `### Confirmed Facts` strictly grounded in cited source records and `### Unknown / Insufficient Information` explicit about gaps.

---

## 4. Asynchronous Worker Architecture

### 4.1 Persistence Model (`app.workers.store.BackgroundJobStore`)

- Uses PostgreSQL/SQLite tables `background_jobs` and `background_job_attempts` sharing `IdentityStore.engine`.
- **Idempotency**: Optional `idempotency_key` enforced at database level by `UNIQUE (org_id, workspace_id, job_type, idempotency_key)`.
- **Atomic Claiming & Crash Recovery**:
  - `claim_next_job()` uses `SELECT ... FOR UPDATE SKIP LOCKED` on PostgreSQL (and synchronized guarded SQL updates on SQLite) to claim either due `"queued"` jobs (`next_run_at <= now`) or lease-expired `"running"` jobs (`lease_expires_at <= now`) from crashed workers.
  - Leases cannot recycle infinitely: when `attempts >= max_attempts`, stale expired jobs transition safely to `"dead_letter"`.
- **Retries, Backoff & Dead-Letter Queue**:
  - Transient errors schedule exponential backoff retries (`next_run_at = now + backoff_base * 2^(attempts - 1)`); `ValueError`, authorization failures, and `PermanentJobError` move immediately to `"dead_letter"` without wasted retries.
  - Secrets are redacted via `redact_secrets()` before storing any `error_summary` or `attempt_history` error text.
  - `retry_job()` replays `"dead_letter"`, `"failed"`, or `"cancelled"` jobs cleanly.

### 4.2 Runner & Runtime Topologies (`WorkerRunner` & `app.workers.cli`)

- `WorkerRunner` supports `"ingest_records"`, `"connector_sync"`, `"reindex_embeddings"`, and `"bitemporal_correction"` with heartbeat progress updates, cancellation awareness, and `identity_store` active-tenant verification before dispatching every claimed job.
- On `SIGINT`/`SIGTERM` or FastAPI shutdown, `WorkerRunner.stop()` drains in-flight threads up to `shutdown_timeout_seconds` and calls `release_worker_jobs()` to return uncompleted claims to `"queued"`.
- Operates either **embedded** when `WORKER_EMBEDDED_ENABLED=true` or as a **standalone container/process** via `python -m app.workers.cli` (enabled in Docker Compose via `--profile with-worker` while keeping default backend deployments API-only).

### 4.3 Async & Job Control APIs

All new routes enforce RBAC permissions and Phase 3.2A's fail-closed default-workspace data-plane guard:

- `POST /api/ingest/sample?async_mode=true` (HTTP `202` `JobEnqueueResponse`)
- `POST /api/ingest/records?async_mode=true` (HTTP `202`)
- `POST /api/ingest/upload?async_mode=true` (HTTP `202`)
- `POST /api/ingest/correction` & `?async_mode=true` (HTTP `200` / `202`)
- `POST /api/connectors/{provider}/sync?async_mode=true` (HTTP `202`)
- `POST /api/jobs/ingest` & `POST /api/jobs/reindex-embeddings` (HTTP `202`)
- `GET /api/jobs`, `GET /api/jobs/{job_id}`, `POST /api/jobs/{job_id}/retry`, `POST /api/jobs/{job_id}/cancel`
- `GET /api/sources/{source_id}/history` & `valid_at` / `tx_as_of` / `include_history` query parameters on `/graph`, `/graph/node/{node_id}`, `/timeline`, `/sources` (plus `/api/workspaces/{workspace_id}/...` mirrored mounts)
