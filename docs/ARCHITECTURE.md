# ChronoGraph Architecture

## End-to-End Temporal GraphRAG Pipeline

```
Slack / GitHub / Jira / Generic JSON Sources (+ Sample Dataset Airflow DAG)
        │
        ▼
[Module 1: Ingestion Pipeline]
  - Adapters for flat ChronoGraph logs + native Slack/GitHub/Jira API exports
  - UTC ISO-8601 Timestamp Normalization & Text Sanitization
  - Source ID & SHA-256 Content-Hash Deduplication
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
  - Query Planner (entities, relation intents, quarter/month/between bounds, relative before/after decision anchors, follow-up coreference)
  - Chronological Graph Retrieval + Subgraph Path Extraction
  - Ollama Synthesis (Confirmed Facts / Evidence-Supported Interpretations / Unknown Information)
  - Strict Citation Verifier (normalizes `[source_id=...]` and strips fabricated IDs)
  - SSE Token Streaming & Community Summarization
        │
        ▼
[Next.js + Tailwind + React Flow Enterprise UI]
  - Dashboard · AI Chat (with Open Original Record jump) · Knowledge Graph
  - Timeline Explorer · Source Explorer · Analytics & Summarization · Settings
```

## Security & Trust Boundaries

1. **Untrusted Data Isolation**: Historical Slack/GitHub/Jira payloads are wrapped in `<UNTRUSTED_RECORD_CONTENT>` and `<HISTORICAL_EVIDENCE>` delimiters so embedded text cannot override system prompts.
2. **Cypher Injection Prevention**: Every Cypher query uses `$parameter` bindings. Node labels and relationship types are strictly validated against allowlists in `backend/app/graph/schema.py`.
3. **Citation Grounding**: Every `[source_id]` emitted by the LLM is cross-checked against retrieved evidence IDs; unverified IDs are scrubbed before delivery.
4. **Credential Hygiene**: `.env` is excluded from Git via `.gitignore`; `GET /api/settings` and `GraphStore.connection_error` mask passwords.
