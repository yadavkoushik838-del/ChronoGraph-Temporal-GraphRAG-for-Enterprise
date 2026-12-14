# ChronoGraph Architecture

## End-to-End Temporal GraphRAG Pipeline

```
Live Enterprise SaaS Connectors (Slack / GitHub / Jira) + Synthetic Sample Datasets + Airflow DAG
        │
        ▼
[Module 1: Ingestion Pipeline & Enterprise Connectors]
  - Slack Web API (OAuth bot token, channels, threads, users, permalinks, oldest cursor)
  - GitHub REST API (PAT, issues, PRs, reviews, comments, commits, Link pagination, since cursor)
  - Jira REST API (Cloud Basic Auth / Data Center PAT, JQL, ADF text, changelog transitions)
  - Retry/429 backoff, UTC ISO-8601 Normalization, SHA-256 Content-Hash Deduplication
  - Provenance Metadata (source_name, original_ref, synthetic flag)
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
  - Valid-time (`valid_from`), `first_seen`/`last_seen`, provenance & `:Timestamp` links
  - Synchronized In-Memory / JSON Demo Graph mirror when Neo4j is offline (`demo_mode: true`)
        │
        ▼
[Module 4 & 9: Temporal GraphRAG & Summarization Engine]
  - Query Planner (entities, relation intents, point-in-time/quarter/month/between bounds, before/after anchors, follow-up coreference)
  - Chronological Graph Retrieval + Subgraph Path Extraction
  - Ollama Synthesis (Confirmed Facts / Evidence-Supported Interpretations / Unknown Information)
  - Strict Citation Verifier (normalizes `[source_id=...]` and strips fabricated IDs)
  - SSE Token Streaming & Community Summarization
        │
        ▼
[Next.js + Tailwind + React Flow Enterprise UI]
  - Dashboard (with Synthetic Demo Dataset indicator) · AI Chat · Knowledge Graph
  - Timeline Explorer · Source Explorer · Analytics & Summarization · Settings (API Auth + SaaS Connectors)
```

## Security & Trust Boundaries

1. **Untrusted Data Isolation & Delimiter Escaping**: Historical Slack/GitHub/Jira payloads are wrapped in `<UNTRUSTED_RECORD_CONTENT>` and `<HISTORICAL_EVIDENCE>` delimiters, and embedded closing tags inside record text are neutralized (`[delimiter-escaped]`) so untrusted records cannot break prompt boundaries.
2. **Cypher Injection Prevention**: Every Cypher query uses `$parameter` bindings. Node labels and relationship types are strictly validated against allowlists in `backend/app/graph/schema.py`.
3. **API Authentication, Security Headers & Rate Limiting**: When `CHRONOGRAPH_API_KEY` is configured, mutating/admin routes (`POST`/`PATCH`/`DELETE` ingestion, connectors, settings, conversations) require `X-API-Key` or `Authorization: Bearer` (constant-time `hmac.compare_digest` check), paired with a thread-safe `SlidingWindowRateLimiter` and defensive HTTP headers (`X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, and `Cache-Control: no-store` on `/api/`).
4. **Citation Grounding**: Every `[source_id]` emitted by the LLM is cross-checked against retrieved evidence IDs; unverified IDs are scrubbed before delivery, and UI external links allow only `http://` / `https://` URLs with `rel="noopener noreferrer"`.
5. **Credential Hygiene**: `.env` is excluded from Git via `.gitignore`; `GET /api/settings`, `GET /api/health`, `GET /api/connectors`, `ConnectorError` messages, and `GraphStore.connection_error` redact tokens and passwords.
