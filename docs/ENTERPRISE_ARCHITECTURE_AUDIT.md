# ChronoGraph — Enterprise Architecture Audit (Phase 1 Baseline)

**Audit Date:** 2026-12-16  
**Audited Baseline:** Branch `main`, Commit `6e7549a` (`6e7549a25255a1329b328d2542f47dba71d4add1`)  
**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`  
**Audit Scope:** Full static code inspection across all backend, frontend, Neo4j, Ollama/AI, ingestion, connector, Airflow, Docker, test, and documentation files (`audit-only`, zero application code changes).

---

## 1. Executive Summary & Overall Readiness Assessment

ChronoGraph is currently a **functional, well-structured single-tenant prototype / MVP** (~60% ready for multi-team enterprise production, while ~96% complete relative to its original single-workspace project specification). Its core forensic loop — deterministic & Ollama-based structured extraction, parameterized Cypher writes to Neo4j 5, chronological evidence sorting, citation ID sanitization, synthetic-data tagging, non-root Docker runtime hardening, and a 7-panel React/Next.js investigation console — genuinely works end to end in a local Docker Desktop / host-Ollama deployment.

However, deep code inspection confirms that moving from a single-workspace forensic demo to an **enterprise-grade software product** exposes critical gaps in **security/auth**, **storage concurrency**, **incremental update reconciliation**, **bitemporal & semantic graph retrieval**, **CI/CD & observability**, and **scalable frontend UX**.

Every finding below is explicitly tagged with:
- **Classification:** `Verified issue` | `Potential risk` | `Recommendation` | `Not tested / requires credentials`
- **Priority:** `P0` (Blocker for enterprise pilot/production) | `P1` (High-value hardening & scale) | `P2` (Enterprise polish & optimization)

---

## 2. Current Architecture & Verified Strengths

### 2.1 Current Deployed Topology
- **Backend (`backend/app/main.py`):** Single FastAPI service (~688 lines) exposing 22 REST/SSE endpoints (`/api/health`, `/api/ready`, `/api/ingest/*`, `/api/query`, `/api/query/stream`, `/api/conversations*`, `/api/graph*`, `/api/timeline`, `/api/sources*`, `/api/analytics`, `/api/summarize`, `/api/settings*`, `/api/connectors*`).
- **Storage Layer:**
  - Neo4j 5 (`backend/app/graph/neo4j_store.py`) stores `:Source`, `:Entity` (+ allowlisted semantic label), `:Timestamp`, `:IngestionRun`, and `:Investigation` nodes with `MENTIONS`, `OCCURRED_AT`, and typed entity-to-entity edges (`valid_from`, `timestamp`, `source_id`).
  - Synchronized local fallback (`backend/app/graph/memory_store.py`) backed by JSON persistence (`graph_state.json`).
  - File-backed chat session history (`backend/app/conversations/store.py` -> `conversations.json`) and connector cursors (`backend/app/connectors/base.py` -> `connector_state.json`).
- **AI & Retrieval Layer:** LlamaIndex + Ollama (`OllamaClientManager`), `RecursiveCharacterTextSplitter`, heuristic regex fallback (`rule_extractor.py`), query planner (`query_planner.py`), temporal retrieval + subject constraint gate (`temporal.py`), and citation sanitizer (`answer.py`).
- **Ingestion & Orchestration:** Slack/GitHub/Jira REST adapters (`backend/app/connectors/*`), payload adapters (`backend/app/ingestion/adapters.py`), and Apache Airflow 2.10 (`airflow/dags/chronograph_ingestion_dag.py`) backed by PostgreSQL 15.
- **Frontend (`frontend/`):** Next.js `15.5.31` / React `19.0.0` / TypeScript / Tailwind CSS / React Flow (`@xyflow/react`) compiled into an interactive single-page SPA (`app/page.tsx`) switching across 7 views.

### 2.2 Existing Strengths Worth Preserving
1. **Strict Evidence Provenance & Anti-Fabrication Guards (`answer.py`, `temporal.py`, `llm_extractor.py`):**
   - Out-of-scope queries lacking subject/topic grounding cleanly fail closed to `synthesis_mode="no_evidence"` with zero citations (`_evidence_supports_subject`).
   - Bracketed citations emitted by the LLM are verified against retrieved `source_id` sets (`verify_and_sanitize_citations`).
   - Untrusted record text is wrapped in `<UNTRUSTED_RECORD_CONTENT>` and `<HISTORICAL_EVIDENCE>` tags with closing-tag escaping (`_escape_evidence_delimiter`).
2. **Allowlisted Cypher Schema Safety (`backend/app/graph/schema.py`):**
   - Dynamic node labels and relationship types are checked against `ALLOWED_ENTITY_LABELS` and `ALLOWED_RELATION_TYPES`; all values use `$param` bindings.
3. **Resilient Degradation & Synthetic Labeling (`main.py`, `loader.py`, `DashboardView.tsx`):**
   - `/api/ready` distinguishes full readiness (`200`) from degraded fallback (`503` unless `?allow_demo=true`), while `synthetic: true` metadata prevents sample fixtures from masquerading as live enterprise data.
4. **Non-Root Container Runtime & Localhost Bindings (`backend/Dockerfile`, `frontend/Dockerfile`, `airflow/Dockerfile`, `docker-compose.yml`):**
   - Backend (`uid=999`), frontend (`uid=100`), Airflow (`uid=50000`), and Neo4j JVM run unprivileged with ports bound to `127.0.0.1` by default.

---

## 3. Audit Findings by Engineering Area

### 3.1 Architecture & Code Coupling

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Monolithic `main.py` with import-time global singletons** | `Verified issue` | **P0** | `backend/app/main.py` (L45-48) instantiates `GraphStore()`, `ConversationStore()`, `OllamaClientManager()`, and `ConnectorManager()` at module import time and mixes HTTP routing, business workflows (`_ingest_raw_batch`, `_build_query_response`), and SSE streaming in 688 lines. Blocks clean FastAPI dependency injection, multi-worker scaling (`--workers > 1`), and test isolation without monkeypatching globals. |
| **Triplicated ingestion & persistence pipeline logic** | `Verified issue` | **P1** | The identical sequence (`get_seen_keys -> IngestionPipeline.process_batch -> write_source_metadata -> extract_structured_record -> write_extraction -> record_ingestion_run`) is copy-pasted across `main.py::_ingest_raw_batch` (L85-134), `connectors/manager.py::sync_connector` (L76-114), and `airflow/dags/chronograph_ingestion_dag.py::task_extract_and_load_graph` (L128-162). |
| **Divergent Neo4j vs. In-Memory retrieval implementations** | `Verified issue` | **P1** | `GraphStore` (`neo4j_store.py`, 1,103 lines) and `LocalGraphStore` (`memory_store.py`, 717 lines) re-implement ranking, filtering, and analytics separately. Confirmed behavioral drift: `GraphStore.get_node_neighborhood` returns `"neighbors": []` (L800) whereas `LocalGraphStore.get_node_neighborhood` returns populated neighbor objects (L385); `LocalGraphStore.get_graph_view` sorts by degree descending (`L306-310`) while `GraphStore.get_graph_view` runs an unsorted `LIMIT $limit` (`L657`). |
| **Eager dual-write to local JSON in production Neo4j mode** | `Verified issue` | **P0** | `GraphStore.write_extraction` (`neo4j_store.py` L245) calls `self.local_store.write_extraction(extraction)` unconditionally before checking `self.available`, rewriting the full `graph_state.json` on disk (`memory_store.py` L164) on every single ingested record even when Neo4j is primary storage. |
| **Recommendation** | `Recommendation` | **P0/P1** | Extract an explicit application service layer (`IngestionService`, `InvestigationService`, `GraphRepository` interface, `ConnectorSyncService`) wired via FastAPI `app.state` / `Depends()`, disable JSON state mirroring whenever Neo4j mode is active, and unify domain contracts. |

---

### 3.2 Backend API, Concurrency, State & Persistence

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Non-atomic, un-locked single-file JSON persistence for chats & cursors** | `Verified issue` | **P0** | `ConversationStore` (`conversations/store.py` L13-28, L103) reads and rewrites the entire `conversations.json` (already **5.82 MB** on a single developer machine!) synchronously using `Path.write_text` without file locking or atomic temp-file swap. Duplicate evidence/subgraph payloads inside every message balloon file size. Concurrent queries risk data corruption and O(N) tail latency; `ConnectorStateStore` (`connectors/base.py` L24-38) shares the same non-atomic pattern. |
| **Non-transactional, N+1 Cypher writes on extraction persistence** | `Verified issue` | **P0** | `GraphStore.write_extraction` (`neo4j_store.py` L250-346) executes one `session.run(...)` per entity and one `session.run(...)` per relationship without `session.execute_write` or `UNWIND` batching. A transient error mid-loop leaves a partial subgraph in Neo4j for that `source_id`. |
| **No database migration framework or constraint versioning** | `Verified issue` | **P1** | `SCHEMA_STATEMENTS` (`schema.py` L41-49) only executes `CREATE CONSTRAINT/INDEX IF NOT EXISTS` in `GraphStore.__init__`. Property renames, index rebuilds, or backfill migrations have no tracked migration version table. |
| **Ephemeral runtime settings mutation (`PATCH /api/settings`)** | `Verified issue` | **P1** | `main.py` (L627-636) mutates module-level `settings` and `ollama_manager.preferred_model` in RAM only. Changes vanish on container restart and desynchronize across multiple API workers or Airflow scheduler containers. |
| **Synchronous blocking HTTP ingestion & connector sync routes** | `Verified issue` | **P0** | `/api/ingest/records` (max `500` records), `/api/ingest/upload` (max `5 MB`), and `/api/connectors/{provider}/sync` run full normalization + multi-chunk LLM extraction inline before returning HTTP `200`, risking reverse-proxy/browser timeouts on non-trivial batches. |
| **`QueryRequest` silently drops explicit `as_of` field if sent** | `Verified issue` | **P1** | `models.py` (L47-55) defines `start_date` and `end_date` on `QueryRequest`, omitting an explicit `as_of` parameter. Point-in-time queries work only when the caller embeds date phrasing inside `question` text. |
| **Recommendation** | `Recommendation` | **P0/P1** | Move conversations, connector cursors, async job state, and runtime settings into PostgreSQL (reusing a dedicated Postgres database alongside Airflow metadata DB or managed Postgres); batch Neo4j writes inside single `execute_write` transactions with `UNWIND`; promote ingestion/sync to background jobs with `/api/jobs/{job_id}` polling. |

---

### 3.3 Temporal GraphRAG & Knowledge Modeling

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **O(N) full `:Source` scan using substring `CONTAINS` instead of Full-Text + Vector indexes** | `Verified issue` | **P0** | `GraphStore.query_temporal` (`neo4j_store.py` L448-487) matches all `:Source` records in date bounds and filters on `toLower(...) CONTAINS ...` (`search_blob`), bypassing Neo4j B-tree indexes. The same linear scan affects `search_sources` (L399) and `get_timeline` (L836). Will degrade severely at 10k-1M records. |
| **Zero vector / semantic similarity retrieval** | `Verified issue` | **P0** | `backend/requirements.txt` contains no embedding model or vector index client (`CREATE VECTOR INDEX`). Paraphrased forensic questions without exact keyword/entity token overlap cannot match relevant records. |
| **Missing bitemporal validity (`valid_to` / `invalidated_at`) & global single decision anchor** | `Verified issue` | **P1** | `write_extraction` (`neo4j_store.py` L326) sets `r.valid_from`, never `r.valid_to` or `SUPERSEDED_BY` links when state changes (e.g., `GCP REPLACED AWS`). Additionally, `retrieve_temporal_context` (`temporal.py` L120) uses `anchors[0]` (earliest global `DECIDED` edge across the entire org!), mis-scoping `"before/after the decision"` when multiple projects exist. |
| **Hardcoded sample-corpus entity lists in retrieval, follow-ups, canonicalizer, and extractor** | `Verified issue` | **P0** | `query_planner.py` (L48-56) hardcodes `_KNOWN_ENTITIES` (`Alice`, `Bob`, `Chen`, `Maya`, `Priya`, `Marcus`, `Elena`, `Payments API`, etc.); `answer.py` (L116-120) hardcodes AWS/GCP and those 7 names; `canonicalizer.py` (L8-56) uses a fixed 47-entry `_ALIAS_MAP` without cross-system identity resolution (`Slack UID` ↔ `GitHub handle` ↔ `email` ↔ `Jira displayName`); `rule_extractor.py` (L15-75) relies on domain-specific sample regexes. |
| **Coarse token grounding & substring topic matching risks** | `Verified issue` | **P1** | `llm_extractor.py::_is_grounded` (L93-98) accepts an entity if *any* token >=2 chars appears in text (`any(tok in lowered ...)`), and `temporal.py::_term_in_blob` (L35-47) matches short substrings (`low in blob`) without word boundaries. On the opposite side, `verify_and_sanitize_citations` (L55-72) verifies cited ID presence cleanly, but cannot detect unsupported claims attached to a *valid* citation ID. |
| **`get_graph_view` recomputes NetworkX communities per request** | `Verified issue` | **P1** | `neo4j_store.py` (L693-707 & L1079) builds a Python `nx.Graph` and computes `greedy_modularity_communities` live on every `/api/graph` and `/api/analytics` call on an arbitrary unordered `LIMIT` slice. |
| **Prompt truncation (`text[:180]`, 10 items, 8 edges) & lack of formal RAG eval suite** | `Verified issue` | **P1** | `answer.py` (L145-160) caps evidence to 10 items truncated at 180 chars to fit `context_window=2048` on local 3B models. Long Jira specs/PR reviews lose downstream facts, and no automated precision/recall/faithfulness eval suite exists. |

---

### 3.4 AI Infrastructure

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Tight coupling to `llama_index.llms.ollama.Ollama` & fixed 2048-token budget** | `Verified issue` | **P1** | `OllamaClientManager` (`ollama_client.py` L132-159) directly instantiates LlamaIndex `Ollama` with hardcoded `context_window=2048`, `num_predict=480`, `temperature=0.1`. No adapter exists for vLLM, OpenAI-compatible internal inference clusters, or pluggable embedding models. |
| **Double synchronous LLM call on structured output fallback & no backoff retries** | `Verified issue` | **P1** | `llm_extractor.py` (L169-182) wraps `structured_llm.chat(messages)` in a bare `except Exception:` that unconditionally calls `llm.chat(messages)` synchronously — on timeout or Ollama OOM, each chunk waits up to `2 × 120s = 240s`. Neither extraction nor synthesis implements jittered retry, circuit breaker, or concurrency semaphore control. |
| **Containerized `with-ollama` profile runtime unverified on live container weights** | `Not tested / requires credentials` | **P2** | Compose merge config (`docker-compose.ollama.yml`) and entrypoint DNS detection (`docker-entrypoint.sh` L11-33) are validated statically; pulling `ollama/ollama:latest` (~1-2 GB) + duplicate `llama3.2:3b` (~2.0 GB) was skipped to preserve disk/RAM alongside host Ollama. |
| **Missing AI evaluation harness (RAGAS / golden temporal benchmark)** | `Verified issue` | **P1** | No automated offline benchmark measures extraction F1, entity-linking accuracy, chronological ordering accuracy, out-of-scope refusal precision, or claim faithfulness across prompt/model upgrades. |

---

### 3.5 Data Ingestion & Enterprise SaaS Connectors

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Incremental connector sync silently drops updates to existing PRs, Jira issues & Slack threads** | `Verified issue` | **P0** | **Confirmed bug:** `GitHubConnector` uses ID `github-{repo_slug}-pr-{number}` (`github.py` L185) and `JiraConnector` uses `id = key` (`jira.py` L200). When a previously ingested PR receives a new review/comment or a Jira ticket transitions status (`updated` advances -> re-fetched), `ConnectorManager.sync_connector` (`manager.py` L77) initializes `IngestionPipeline(existing_ids=seen_ids, existing_hashes=seen_hashes)` with `allow_overwrite_ids=False`, which matches `record.id in seen_ids` (`pipeline.py` L49) and **drops the updated record as a duplicate**. |
| **Single global cursor across all channels / repos / projects causes data starvation** | `Verified issue` | **P0** | `ConnectorStateStore` persists one flat `cursor` string per provider (`manager.py` L120). When fetching across multiple Slack channels (`slack.py` L140-204) or GitHub repos (`github.py` L117-207) up to `limit`, advancing `max_ts` from Channel/Repo A skips older historical messages in Channel/Repo B on the next run. |
| **Hardcoded nested pagination caps & asymmetric commit/issue budgeting** | `Verified issue` | **P1** | `slack.py` stops channel discovery at `len < 20` (L107) and caps `conversations.replies` at `limit=25` without thread cursor loop (L178); `github.py` caps comments/reviews at `max_items=20` and halves budget `per_repo_budget` (L120, L154, L171); `jira.py` reads only inline first-page `fields=comment` (L135) without paginating `/comment` and formats JQL project filter `f'"{p}"'` directly (L114). |
| **Rate-limit backoff limited to `max_retries=2` & 10s cap** | `Verified issue` | **P1** | `BaseConnector._request_with_retry` (`base.py` L109-117) caps `Retry-After` at `10.0s` (`max_retries=2`), handles only `429` / `403(remaining=0)`, and does not retry transient `502`/`503`/`504` gateway errors or parse `X-RateLimit-Reset`. |
| **Live Slack, GitHub, and Jira API verification pending workspace credentials** | `Not tested / requires credentials` | **P0** | All 3 adapters pass mocked `httpx.MockTransport` tests (`test_connectors.py`, 4 passed), while live auth/pagination/rate-limit tests (`test_live_*`) remain `SKIPPED` (`NOT CONFIGURED`) until real tokens are provisioned. |
| **Airflow DAG couples backend source via `sys.path` & transfers full records via XCom** | `Verified issue` | **P1** | `airflow/dags/chronograph_ingestion_dag.py` inserts `_BACKEND_DIR` into `sys.path` (L23) and passes all `records` dictionaries via XCom between `t2` and `t3` (L111, L125), which fails PostgreSQL/Airflow XCom serialization limits on large enterprise backfills. |

---

### 3.6 Frontend & Investigation UX

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Single-page client state navigation instead of App Router routes / URL state** | `Verified issue` | **P1** | `frontend/app/page.tsx` (L76-348) switches views in React `useState`, preventing shareable deep links (`/chat/:sessionId`, `/sources/:id`, `/graph?entity=...`), browser Back/Forward history, and refresh persistence. |
| **Un-debounced filter fetches without cancellation & minor API client bugs** | `Verified issue` | **P1** | `GraphView.tsx` (L93-116), `TimelineView.tsx` (L39-71), and `SourcesView.tsx` (L53-77) trigger API calls on every search keystroke with no debounce or `AbortController`. In `SourcesView.tsx`, file upload (`L117`) ignores the `useLlm` checkbox. In `SettingsView.tsx`, `handleSyncConnector` hardcodes `use_llm_extraction: false` (`L159`), and line 381 displays `?? 60` instead of `120`. In `api.ts`, `streamQueryGraphRAG` omits `X-API-Key` header (`L144-148`). |
| **Interactive Graph layout & scalability limits** | `Verified issue` | **P1** | `frontend/lib/graphLayout.ts` (L4-59) uses fixed 5-column spacing (`285px x 98px`), maps only 7 of 9 types (leaving `Organization` and `Problem` in default column 2), and lacks collision avoidance, hierarchical/Dagre/ELK layout, or cluster collapse above ~50 nodes. `AnalyticsView` displays only raw `<pre>` summary text (`L246`). |
| **Accessibility gaps & unformatted Markdown chat output** | `Verified issue` | **P1** | Interactive cards in `ChatView.tsx` (L373, L594), `TimelineView.tsx` (L199), and `GraphView.tsx` (L440) use clickable `<div>`/`<article>` elements without keyboard handlers/`button` semantics; `renderAnswerWithCitations` renders raw Markdown `**` syntax literally and lacks scroll-to-citation when clicking inline `[source_id]` chips. |

---

### 3.7 Security, Compliance & Multi-Tenancy

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **No OIDC/SSO, RBAC, ACL filtering, or tenant isolation** | `Verified issue` | **P0** | Single shared `CHRONOGRAPH_API_KEY` (optional, fail-open when blank); `GET` endpoints unauthenticated; Neo4j `:Source`/`:Entity` carry no `tenant_id` or document ACL metadata (e.g., private Slack channels vs. public channels!). In an enterprise, any user could query restricted `#exec-confidential` or `#security-incidents` messages once ingested. |
| **Insecure default credentials allowed in non-dev environments** | `Verified issue` | **P0** | `config.py` (L49) defaults `neo4j_password = "chronograph_dev_password"`, `docker-compose.yml` defaults `airflow_dev_password` / `chronograph_dev_airflow_secret`, with no startup validation rejecting default secrets when `APP_ENV=production`. |
| **Audit logging & compliance trail absent** | `Potential risk` | **P0** | Only `Investigation` nodes log `(session_id, question, timestamp)`; there is no immutable actor-attributed security audit log recording who accessed which sources, triggered connector syncs, mutated settings, or deleted sessions. |
| **Per-process rate limiter & `sessionStorage` API key** | `Verified issue` | **P1** | `SlidingWindowRateLimiter` (`security.py` L33-58) leaks stale IP deque keys over time, ignores multi-instance coordination (needs Redis), and does not trust reverse-proxy forwarding headers securely. Storing secrets in `sessionStorage` exposes them to XSS; CSP is absent in `next.config.ts`. |
| **Remaining dependency CVEs (`npm audit`)** | `Verified issue` | **P2** | `npm audit --omit=dev`: `2` findings (`1` high, `1` moderate) from `next@15.5.31` pinned build-time `postcss@8.4.31` (requires `next@16.x`, blocked locally by Windows App Control SWC rules); `npm audit` full: `21` (`19` moderate in dev Jest/`glob`). Python runtime OSV scan (`docker-backend`): **`0` vulnerabilities** across `103` packages. |

---

### 3.8 DevOps, CI/CD & Observability

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Zero CI/CD workflows (`.github/workflows` absent)** | `Verified issue` | **P0** | No automated pipeline enforces `pytest`, `tsc --noEmit`, `jest`, `next build`, linting (`ruff`/`eslint`), SAST/secret scanning (`gitleaks`), or container vulnerability scans (`trivy`) before merge. |
| **Zero OpenTelemetry, Prometheus metrics, or structured JSON logging** | `Verified issue` | **P1** | Only basic `logging.basicConfig(level=logging.INFO)` (`main.py` L42). No request ID propagation across API → Neo4j → Ollama, no p50/p95/p99 latency histograms, no token-per-second or queue depth metrics. |
| **No automated backup/restore, DR runbooks, or staging/prod Compose separation** | `Potential risk` | **P1** | Volumes `neo4j_data`, `backend_state`, and `airflow_db_data` lack automated snapshot/dump jobs and verified restore drills; `docker-compose.yml` hardcodes `mem_limit` laptop tuning alongside dev `env_file: .env`. |
| **Airflow XCom/dependency image bloat (`2.37 GB`) & Windows CRLF / volume UID edge case** | `Verified issue` | **P2** | Rebuilt Airflow images weigh `2.37 GB`; migrating older root-owned `backend_state` volumes requires manual `chown` when upgrading to UID `999`. |

---

### 3.9 Testing & Performance

| Finding | Tag | Priority | Evidence / Root Cause |
| --- | --- | --- | --- |
| **Minimal automated E2E, concurrency, load, and RAG evaluation coverage** | `Verified issue` | **P1** | Backend tests rely heavily on mocked Neo4j sessions (`_FakeDriver`) and synthetic 26-record fixtures; only 1 live Neo4j test (`test_neo4j_live.py`) and 1 Jest test suite (`2` tests in `chronograph.test.tsx`) exist. Zero k6/Locust load tests, zero Playwright live-stack E2E suite, zero multi-threaded file-lock stress tests, and zero precision/recall RAG eval benchmarks. |
| **Performance baseline & hardware context** | `Verified issue` | **P1** | Host laptop hardware (16 GB RAM, Docker Desktop/WSL2 + host Ollama `llama3.2:3b`) achieves smooth interactive query latency at 26 records, but lacks benchmark telemetry at 5k-100k nodes where full `CONTAINS` Neo4j scans and synchronous file rewrites will become bottlenecks. |
