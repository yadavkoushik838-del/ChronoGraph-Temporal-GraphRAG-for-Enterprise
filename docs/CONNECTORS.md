# ChronoGraph Enterprise SaaS Connectors Guide

ChronoGraph supports incremental live ingestion from **Slack**, **GitHub**, and **Jira** via modular REST API adapters in `backend/app/connectors/`.

> **Credential Safety**: Tokens are read strictly from environment variables (or `.env`) on the backend. Never enter API tokens in client-side source files, never commit `.env`, and note that unconfigured connectors never fabricate sample records.

---

## 1. Slack Connector (`SlackConnector`)

- **Class**: `backend/app/connectors/slack.py`
- **Authentication**: Bot User OAuth Token (`SLACK_BOT_TOKEN=xoxb-...`)
- **Recommended Bot Token Scopes**:
  - `channels:read`, `groups:read` (channel discovery when `SLACK_CHANNEL_IDS` is blank)
  - `channels:history`, `groups:history` (incremental `conversations.history` + `conversations.replies`)
  - `users:read` (resolve Slack user IDs via `users.info`)
- **Environment Variables**:
  ```ini
  SLACK_BOT_TOKEN=xoxb-your-token
  SLACK_WORKSPACE_NAME=acme-eng
  SLACK_CHANNEL_IDS=C0123456789,C0987654321
  ```
- **Extracted Forensics**: Channel messages, thread replies formatted as `"<Author> replied: ..."`, Slack permalinks (`original_ref`), reactions metadata, and incremental `oldest` epoch cursors.

---

## 2. GitHub Connector (`GitHubConnector`)

- **Class**: `backend/app/connectors/github.py`
- **Authentication**: Fine-grained or Classic Personal Access Token (`GITHUB_TOKEN`) with `repo` (or read-only Issues / Pull requests / Contents) scope.
- **Environment Variables**:
  ```ini
  GITHUB_TOKEN=github_pat_...
  GITHUB_REPOS=org/platform-infra,org/payments-api
  GITHUB_API_URL=https://api.github.com
  ```
  (Set `GITHUB_API_URL` for GitHub Enterprise Server if applicable, e.g. `https://github.acme.internal/api/v3`.)
- **Extracted Forensics**:
  - Issues & Pull Requests via `Link: rel="next"` pagination (`since` incremental ISO timestamp)
  - Issue / PR discussion comments (`<author> commented: ...`)
  - Pull Request reviews (`CHANGES_REQUESTED`, `APPROVED`, review comments)
  - Commit history (`sha`, commit message, author, timestamp, `html_url`)

---

## 3. Jira Connector (`JiraConnector`)

- **Class**: `backend/app/connectors/jira.py`
- **Authentication Modes**:
  - **Jira Cloud**: Basic Auth using `JIRA_EMAIL` + `JIRA_API_TOKEN` (Atlassian API token)
  - **Jira Data Center / Server**: Bearer PAT by setting `JIRA_API_TOKEN` and leaving `JIRA_EMAIL` empty
- **Environment Variables**:
  ```ini
  JIRA_BASE_URL=https://your-org.atlassian.net
  JIRA_EMAIL=forensics-bot@your-org.com
  JIRA_API_TOKEN=your-atlassian-token
  JIRA_PROJECT_KEYS=ARCH,OPS,SEC
  ```
- **Extracted Forensics**:
  - JQL search (`/rest/api/3/search/jql` with automatic fallback to `/rest/api/2/search` on HTTP 404/410)
  - Atlassian Document Format (ADF) plain-text extraction for descriptions and comments
  - Issue `changelog` status transitions (`<User> transitioned status from In Review to Approved`)
  - Reporter, assignee, issue type, priority, labels, and browse URL (`original_ref`)

---

## 4. Incremental State, Rate Limiting & API Usage

- **Cursors**: `ConnectorStateStore` persists each provider's `cursor`, `last_sync_at`, and `last_error` in `<CHRONOGRAPH_STORAGE_DIR>/connector_state.json` (zero credentials stored).
- **Rate Limits & Retries**: HTTP `429` and GitHub secondary/primary `403` (`X-RateLimit-Remaining: 0`) honor `Retry-After` headers automatically. Invalid/expired tokens (`401`, `invalid_auth`, `token_revoked`) surface `ConnectorAuthError` (HTTP `401` on `/api/connectors/{provider}/sync`).
- **API Endpoints** (protected by `X-API-Key` when `CHRONOGRAPH_API_KEY` is configured):
  - `GET /api/connectors` — Masked configuration and cursor status for Slack, GitHub, Jira.
  - `POST /api/connectors/{provider}/test` — Live credential check (`auth.test`, `/user`, `/rest/api/3/myself`).
  - `POST /api/connectors/{provider}/sync` — Incremental fetch -> `IngestionPipeline` -> `extract_structured_record` -> `GraphStore` provenance persistence.

## 5. Testing Connectors

```powershell
# Run mocked HTTP transport + incremental deduplication unit tests (no credentials needed)
cd backend
.\.venv\Scripts\python.exe -m pytest tests/test_connectors.py -v

# Run optional live SaaS credential tests (requires explicit opt-in & configured tokens)
$env:RUN_LIVE_SAAS_TESTS = "1"
.\.venv\Scripts\python.exe -m pytest tests/test_connectors.py -v
```
