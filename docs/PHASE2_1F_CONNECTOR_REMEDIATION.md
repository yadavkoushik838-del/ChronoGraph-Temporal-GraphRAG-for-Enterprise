# ChronoGraph Phase 2.1F — Connector Concurrency & Jira Pagination Remediation

## 1. Scope & Baseline
- **Baseline Commit**: `fdc9c0fcd167d5611e3f031362c11e49414edac2` (`main`)
- **Audit Reference**: [PHASE2_1_INDEPENDENT_ENTERPRISE_AUDIT.md](PHASE2_1_INDEPENDENT_ENTERPRISE_AUDIT.md)
- **Findings Addressed**:
  1. `AUD-ING-01`: Shared stateful connector singletons and concurrent sync race conditions.
  2. `AUD-ING-02`: Jira Cloud `GET /rest/api/3/search/jql` initial `startAt=0` query parameter defect.
- **Explicit Out-of-Scope Boundaries**: No multi-tenancy, RBAC, distributed locking, or SaaS live credential runs were introduced in this phase.

---

## 2. Root Causes

### `AUD-ING-01` — Shared Mutable Connector Metadata & Unsynchronized Target Cursor Updates
1. `ConnectorManager` instantiates long-lived connector singletons (`SlackConnector`, `GitHubConnector`, `JiraConnector`) registered in application services.
2. Previously, `fetch_records()` wrote `self.last_target_cursors`, `self.last_failed_targets`, and `self.last_truncated_targets` onto `self` (`slack.py`, `github.py`, `jira.py`), and `JiraConnector.test_connection()` assigned `self.jql_timezone` without synchronization.
3. `ConnectorManager.sync_connector()` read `saved_target_cursors` before fetching, inspected `conn.last_*` after fetching/ingesting, and persisted `replace_target_cursors=True` with no synchronization across overlapping sync calls for the same provider.
4. Concurrent `sync_connector` or `fetch_records` invocations on the same provider could overwrite each other's `last_failed_targets` / `last_truncated_targets` / `last_target_cursors` or clobber unrelated targets' cursors during `state_store.update(..., replace_target_cursors=True)`.

### `AUD-ING-02` — Jira `/rest/api/3/search/jql` Unconditional `startAt=0` Parameter
1. `JiraConnector` unconditionally set `params["startAt"] = start_at` on page 1 (`start_at == 0`) whenever `next_page_token` was empty, including initial calls to `GET /rest/api/3/search/jql`.
2. Jira Cloud's `/rest/api/3/search/jql` endpoint uses cursor-based `nextPageToken` pagination and rejects `startAt` with HTTP `400`, whereas `/rest/api/2/search` uses `startAt`/`maxResults`.
3. Additionally, when overlapping paginated responses reused a previously emitted issue key alongside new keys, `seen_issue_keys` prevented infinite loops across completely duplicate pages but did not skip individual already-seen keys within a partially overlapping page.

---

## 3. Implementation Details

### 3.1 Invocation-Scoped Result Metadata (`base.py`, `slack.py`, `github.py`, `jira.py`)
- Added frozen dataclass `ConnectorFetchResult` in `backend/app/connectors/base.py`:
  - `records`, `summary_cursor`, `target_cursors`, `warnings`, `failed_targets`, `truncated_targets` (`frozenset[str]`).
- Refactored `SlackConnector`, `GitHubConnector`, and `JiraConnector` internal fetch logic into `_fetch_sync_result_impl(...) -> ConnectorFetchResult` using strictly local variables with zero mutation of `self` during fetch.
- Exposed `fetch_sync_result(...) -> ConnectorFetchResult` on `BaseConnector` (default adapter for custom/test stubs) and all three provider connectors.
- Preserved legacy `fetch_records(...)` and `fetch_with_target_cursors(...)` signatures and return shapes, populating `last_*` metadata via a dedicated `_legacy_meta_lock` for external legacy callers.
- Protected `JiraConnector.jql_timezone` reads and updates in `test_connection()` and `_format_jql_since()` with `self._tz_lock` (`threading.Lock`).

### 3.2 Target-Scoped Concurrency & Atomic State Merge (`base.py`, `manager.py`)
- Added `ConnectorStateStore.apply_update(provider, updater)` executing read-modify-write atomically inside `self._lock`.
- Added `_TargetSyncCoordinator` in `backend/app/connectors/manager.py`:
  - Tracks active targets per provider under a short-lived `threading.Condition`.
  - Unrelated providers (e.g., `slack` vs `github`) run concurrently without blocking.
  - Disjoint explicit target sets on the same provider (e.g., `targets=["acme/alpha"]` and `targets=["acme/beta"]`) run concurrently without serializing.
  - Overlapping explicit targets or wildcard syncs (`targets=None` / empty) on the same provider serialize until conflicting runs exit.
  - Acquisition uses `contextmanager` with `try ... finally`, guaranteeing release on `ConnectorError`, runtime exceptions, and cancellations.
- Updated `ConnectorManager.sync_connector()` to call `conn.fetch_sync_result(...)` (with clean fallback to `fetch_with_target_cursors()` for simple test stubs), restrict cursor mutation strictly to targets in the invocation's scope, and apply the merge against the **latest** persisted `ConnectorStateStore` entry via `apply_update()` using semantic timestamp comparison (`_later_cursor`, preserving Slack epoch string formatting verbatim).

### 3.3 Jira `/rest/api/3/search/jql` Pagination Fixes (`jira.py`)
- Removed unconditional `params["startAt"] = 0` on `/rest/api/3/search/jql`.
- Initial `/rest/api/3/search/jql` requests send only `jql`, `maxResults`, `expand`, and `fields`.
- `nextPageToken` pagination sends `nextPageToken` only (no `startAt`).
- Upon HTTP `404`/`410` fallback to `/rest/api/2/search` (or when an explicit offset response on v2/mock servers supplies offset continuation metadata `total` / `isLast=False` / `startAt` with `next_start > 0`), offset pagination engages `startAt` cleanly.
- When `/rest/api/3/search/jql` omits `isLast`, `nextPageToken`, `total`, and `startAt` on a single page, pagination stops cleanly after page 1.
- Individual already-seen issue keys encountered on partially overlapping subsequent pages are skipped via `seen_issue_keys` before comment fetching and record emission.

---

## 4. Verification & Regression Tests
Added deterministic regression tests in `backend/tests/test_connectors.py` (synchronized with `threading.Barrier`, `threading.Condition`, and `threading.Event` without arbitrary `time.sleep` delays):
- `test_connector_fetch_sync_result_concurrency_isolation` (GitHub concurrent `fetch_sync_result` calls isolating failures, truncations, and per-repo cursors)
- `test_slack_and_jira_concurrent_fetch_sync_result_isolation` (Slack & Jira concurrent `fetch_sync_result` isolation)
- `test_connector_manager_concurrent_disjoint_syncs_and_failure_isolation` (Same-provider disjoint syncs running simultaneously via `Barrier(2)` with beta committing before alpha fails, proving zero lost cursors and zero error contamination)
- `test_connector_manager_serializes_overlapping_targets_allows_providers_and_releases_on_error` (Deterministic proof of overlapping target serialization, exception lock release, and cross-provider concurrency)
- `test_jira_cloud_search_jql_initial_request_omits_start_at_and_paginates_by_token` (Server enforcing HTTP `400` if `startAt` appears on `/rest/api/3/search/jql`, multi-page `nextPageToken`, and overlap deduplication)
- `test_jira_search_jql_edge_cases_and_v2_fallback` (Omitted `isLast`, empty first page, HTTP `404` v2 offset fallback, and page-2 failure cursor hold)

### Local Verification Summary
| Check | Command | Outcome |
| --- | --- | --- |
| Backend Ruff Lint | `ruff check --config pyproject.toml app tests ../airflow/dags` | **Passed** (`All checks passed!`) |
| Backend Compile Check | `python -m compileall -q app tests ../airflow/dags` | **Passed** |
| Backend Dependency Integrity | `python -m pip check` | **Passed** (`No broken requirements found.`) |
| Backend Pytest Suite | `python -m pytest -v` | **61 passed, 6 skipped** *(3 credentialed live SaaS skips + 3 local Neo4j skips)* |
| Frontend TypeScript Check | `npm run typecheck` | **Passed** (`tsc --noEmit`) |
| Frontend ESLint Check | `npm run lint` | **Passed** (`No ESLint warnings or errors`) |
| Frontend Jest Tests | `npm test -- --watchAll=false` | **Passed** (`6 passed, 6 total`) |
| Frontend Production Build | `npm run build` (`NEXT_PUBLIC_API_URL=http://localhost:8000`) | **Passed** |
| Docker Compose Configs | `docker compose config --quiet`, `--profile with-airflow`, `-f docker-compose.yml -f docker-compose.ollama.yml --profile with-ollama` | **Passed** (`COMPOSE_PROFILES_OK`) |

---

## 5. Remaining Limitations
1. **Single-Process Boundary**: `_TargetSyncCoordinator` and `ConnectorStateStore` coordinate threads within one backend worker process (`--workers 1`); horizontal multi-replica scaling remains scoped to Phase 3 (`AUD-OPS-01`).
2. **Live External SaaS Workspaces**: Live credentialed sync runs (`test_live_github_connector_auth`, `test_live_slack_connector_auth`, `test_live_jira_connector_auth`) remain skipped locally pending external workspace tokens; all HTTP protocol behavior above is verified via deterministic `httpx.MockTransport` suites.
3. **Local Live Neo4j Suite**: `tests/test_neo4j_live.py` (3 tests) is skipped locally when Docker/Neo4j is not running and executes in GitHub Actions `neo4j-integration-ci` (`neo4j:5`).
