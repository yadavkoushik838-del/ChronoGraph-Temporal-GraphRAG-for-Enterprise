# ChronoGraph Phase 3.5 Architecture Specification

**Title:** Provider-Independent AI Gateway, Reproducible GraphRAG Evaluation Framework & Enterprise Investigation Workspace  
**Baseline:** `1c41e17` (Phase 3.4 Hybrid Bitemporal GraphRAG & Async Workers)  
**Database Revision:** Alembic `0005_phase35_gateway_evals_investigations`  

---

## 1. Architectural Objectives

Phase 3.5 upgrades ChronoGraph from an operational bitemporal GraphRAG engine into a governed, measurable, collaborative forensic platform:

1. **Provider-Independent AI Gateway (`backend/app/ai_gateway/`)**: Centralized routing, per-call timeouts, bounded retries with backoff, thread-safe per-provider circuit breaking, automatic multi-provider + deterministic fallback, sanitized errors, and tenant-scoped AI metering & hard/soft quotas.
2. **Reproducible GraphRAG Evaluation Framework (`backend/app/evaluation/`, `backend/evals/`)**: Golden bitemporal datasets, deterministic metric evaluators (precision, recall, MRR, temporal/bitemporal correctness, citation precision, answer faithfulness, out-of-scope hallucination resistance, latency percentiles), SQL persistence (`evaluation_runs`), async worker support (`run_evaluation`), and CLI execution.
3. **Enterprise Investigation Workspace (`backend/app/investigations/`, frontend views)**: Multi-tenant PostgreSQL/SQLite persistence (`investigations`, `investigation_notes`), optimistic concurrency control (`expected_version`), collaborative analyst notes (`finding`, `hypothesis`, `comment`, `handoff`) with source citations, temporal re-execution (`run-query`), and dedicated frontend views (`InvestigationsView`, `EvaluationsAIView`, plus one-click `"Save Case"` from `ChatView`).

---

## 2. AI Gateway & Tenant Quotas (`app.ai_gateway`)

### 2.1 Components
- **`AIGateway` (`backend/app/ai_gateway/gateway.py`)**: Single entry point for `chat_completion`, `stream_chat`, and `embed_texts`.
  - **Callers integrated**: `app/temporal_rag/answer.py`, `app/extraction/llm_extractor.py`, `app/summarization/summarizer.py`, and `app/retrieval/embeddings.py` (`SemanticVectorEmbedder`), preserving full backwards compatibility when callers supply legacy `OllamaClientManager` directly.
- **`AIProviderAdapter` implementations (`backend/app/ai_gateway/providers.py`)**:
  - `OllamaProviderAdapter`: Wraps `OllamaClientManager` (chat, streaming, embeddings, live model discovery) with normalized retryable/non-retryable `GatewayProviderError` classification.
  - `OpenAICompatibleProviderAdapter`: Extensible HTTP adapter (via `httpx`) supporting self-hosted or managed OpenAI-compatible inference servers (vLLM, LiteLLM, TGI, OpenAI-compatible endpoints) with zero SaaS credentials required for local development.
- **`CircuitBreaker` (`backend/app/ai_gateway/circuit_breaker.py`)**: Per-provider state machine (`closed` → `open` → `half_open` → `closed`) preventing cascading stalls across degraded endpoints.
- **`AIUsageMeterStore` (`backend/app/ai_gateway/metering.py`)**:
  - Stores per-request telemetry in `ai_usage_events` partitioned by `(org_id, workspace_id)` (`usage_day`, token counts, latency ms, cost estimate, status, fallback flag, correlation ID).
  - Enforces workspace quota policies in `workspace_ai_quotas` (`daily_request_limit`, `daily_token_limit`, `monthly_token_limit`, `allowed_providers`, `default_provider`, `default_model`, `enforce_hard_limit`).
  - Raises `QuotaExceededError` → HTTP `429 Too Many Requests` when `enforce_hard_limit=True` (including pre-stream checks in `/api/query/stream` prior to opening SSE streams).
- **Observability & Audit**:
  - `MetricsRegistry.record_ai_call()` exports `chronograph_ai_requests_total`, `chronograph_ai_latency_seconds`, `chronograph_ai_tokens_total`, `chronograph_ai_fallbacks_total`, and `chronograph_ai_quota_rejections_total`.
  - Quota updates, quota rejections, and fallback routing emit structured redacted audit events via `log_tenant_event`.

---

## 3. GraphRAG Evaluation Framework (`app.evaluation`)

### 3.1 Reproducible Datasets
- `chronograph_core_forensics_v1.json` (12 test cases covering causal reasoning, attribution, concerns, `before`/`after` decision windows, point-in-time `as_of`, hybrid semantic paraphrase recall, bitemporal `tx_as_of` pre-amendment history, bitemporal conflict exposure, out-of-scope traps, and pre-existence cutoffs).
- `sample_records_forensics_v1.json` (6 cases evaluated over the repository `sample_records` corpus including out-of-scope guard verification).

### 3.2 Metrics & Execution
- `evaluate_case_output()` & `aggregate_evaluation_metrics()` in `backend/app/evaluation/metrics.py` compute:
  - Retrieval relevance (`precision`, `recall`, `mean_mrr`, `forbidden_leaks`).
  - Temporal correctness (UTC chronology ordering, temporal focus alignment, `as_of`/`tx_as_of` leak checks).
  - Citation precision (`valid_citations / total_citations`, flagging dangling references — notably exposing and resolving pre-amendment `superseded_by` snapshot leakage in `app/retrieval/temporal.py`).
  - Faithfulness & Hallucination Resistance (`no_evidence` verification on OOS queries, grounded citation presence).
  - Latency statistics (`mean_latency_ms`, `p50_latency_ms`, `p95_latency_ms`).
- **Isolation & Worker Integration**: Standalone runs (`use_active_graph=False`) isolate records inside ephemeral `GraphStore` + SQLite `VectorIndexStore` sandboxes. `POST /api/evaluations/run` supports `async_mode=True` via `BackgroundJobStore` (`job_type="run_evaluation"`) and `WorkerRunner`.

---

## 4. Enterprise Investigation Workspace (`app.investigations`)

- **Relational Schema (`0005_phase35_gateway_evals_investigations`)**:
  - `investigations`: Partitioned by `(org_id, workspace_id)` FK to `workspaces`, storing question, temporal cutoffs (`as_of`, `valid_at`, `tx_as_of`), synthesized `answer_snapshot`, verified `citations_json`, `evidence_json`, `subgraph_json`, `conflicts_json`, `timeline_events_json`, workflow `status`/`severity`, ownership (`owner_user_id`), and `version`.
  - `investigation_notes`: Tenant-partitioned notes (`finding`, `hypothesis`, `comment`, `handoff`) with `cited_source_ids_json` FK-cascading from `investigations`.
- **RBAC & Tenant Boundaries**:
  - Read endpoints (`GET /api/investigations*`, `GET /api/ai/status`, `GET /api/ai/usage`, `GET /api/evaluations*`) enforce `PERM_WS_INVESTIGATION_READ_SHARED` / `PERM_WS_ANALYTICS_READ`.
  - Creation & collaboration (`POST /api/investigations`, `POST /api/investigations/{id}/notes`, `POST /api/evaluations/run`) require `PERM_WS_INVESTIGATION_CREATE` (denied to Viewers and stripped when workspace is `archived`).
  - Case modification & deletion (`PATCH` / `DELETE /api/investigations/{id}`) allow the owning Analyst (`PERM_WS_INVESTIGATION_CREATE`) or any `Workspace Administrator` (`PERM_WS_INVESTIGATION_MANAGE_ALL`). Updates enforce optimistic locking (`expected_version` → HTTP `409 Conflict` on mismatch).
  - Quota administration (`PUT /api/ai/quota`) requires `PERM_WS_SETTINGS_WRITE`.
  - Graph-backed actions (`auto_populate_from_query=True`, `/run-query`, `use_active_graph=True`) retain `enforce_default_workspace_data_plane()` fail-closed protection when multi-tenant data plane partitioning is disabled.
  - Cross-tenant resource lookups return HTTP `404` consistently without existence oracles.

---

## 5. API Surface & Frontend Views

All new routers mount on both `/api/*` and `/api/workspaces/{workspace_id}/*`:
- `routes_ai.py`: `GET /ai/status`, `GET /ai/usage`, `GET /ai/quota`, `PUT /ai/quota`.
- `routes_evaluations.py`: `GET /evaluations/datasets`, `GET /evaluations`, `GET /evaluations/{eval_run_id}`, `POST /evaluations/run`.
- `routes_investigations.py`: `GET /investigations`, `POST /investigations`, `GET /investigations/{id}`, `PATCH /investigations/{id}`, `DELETE /investigations/{id}`, `POST /investigations/{id}/notes`, `POST /investigations/{id}/run-query`.
- **Frontend (`frontend/`)**: Additive navigation tabs `"Investigations"` (`InvestigationsView.tsx`) and `"AI & Evals"` (`EvaluationsAIView.tsx`), plus `"Save Case"` workflow inside `ChatView.tsx`.
