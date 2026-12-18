# Neo4j Temporal Knowledge Graph Schema

## Node Labels

- `:Source` — Original ingested record (`id`, `type`, `source_name`, `original_ref`, `synthetic`, `timestamp`, `timestamp_str`, `text`, `author`, `team`, `title`, `content_hash`, `ingestion_status`, `ingested_at`, `metadata_json`)
- `:IngestionState` — Durable per-record ingestion lifecycle checkpoint (`source_id`, `content_hash`, `status`, `run_id`, `dataset_name`, `runtime_id`, `attempt_count`, `last_error`, `payload_json`, `updated_at`, `started_at`, `completed_at`)
- `:Timestamp` — Calendar date bucket (`iso_date` e.g. `2023-01-12`)
- `:IngestionRun` — Ingestion audit trail (`run_id`, `dataset_name`, `records_valid`, `records_duplicates`, `records_failed`, `entities_extracted`, `relationships_extracted`, `extraction_mode`, `completed_at`)
- `:Entity` — Base label on all extracted entities (`canonical_key`, `name`, `entity_type`, `first_seen`, `last_seen`, `confidence`) combined with one allowlisted semantic label:
  - `:Person`
  - `:Team`
  - `:Organization`
  - `:Technology`
  - `:Project`
  - `:Decision`
  - `:Event`
  - `:Problem`
  - `:Date`

## Constraints & Indexes

```cypher
CREATE CONSTRAINT source_id_unique IF NOT EXISTS FOR (s:Source) REQUIRE s.id IS UNIQUE;
CREATE CONSTRAINT entity_key_unique IF NOT EXISTS FOR (e:Entity) REQUIRE e.canonical_key IS UNIQUE;
CREATE CONSTRAINT timestamp_iso_unique IF NOT EXISTS FOR (t:Timestamp) REQUIRE t.iso_date IS UNIQUE;
CREATE CONSTRAINT ingestion_state_id_unique IF NOT EXISTS FOR (st:IngestionState) REQUIRE st.source_id IS UNIQUE;
CREATE INDEX entity_name_idx IF NOT EXISTS FOR (e:Entity) ON (e.name);
CREATE INDEX entity_type_idx IF NOT EXISTS FOR (e:Entity) ON (e.entity_type);
CREATE INDEX source_timestamp_idx IF NOT EXISTS FOR (s:Source) ON (s.timestamp);
CREATE INDEX source_type_idx IF NOT EXISTS FOR (s:Source) ON (s.type);
CREATE INDEX ingestion_state_status_idx IF NOT EXISTS FOR (st:IngestionState) ON (st.status);
```

## Relationship Types

Every relationship between `:Entity` nodes stores temporal & provenance properties:
`{source_id, provenance, source_type, timestamp, timestamp_str, valid_from, evidence, confidence, uncertain}`.

- `ADVOCATED_FOR`
- `PROPOSED`
- `ARGUED_AGAINST`
- `RAISED_CONCERN`
- `WORKED_ON`
- `COMMITTED_CODE`
- `IMPLEMENTED`
- `DECIDED`
- `DEPENDS_ON`
- `REPLACED`
- `CAUSED`
- `PARTICIPATED_IN`
- `DISCUSSED`
- `EVALUATED`
- `RESOLVED`
- `AUTHORED`
- `BELONGS_TO`
- `OCCURRED_AT` (`:Source` or `:Event` -> `:Timestamp` / `:Date`)
- `MENTIONS` (`:Source` -> `:Entity`)

## Transactional Persistence & Storage Semantics

- **Batched `execute_write` Writes**: When Neo4j 5 is connected (`GraphStore.available == True`), ingestion writes `:Source`, `:Timestamp`, `:Entity` (grouped by allowlisted label), relationships (grouped by `(relation_type, from_label, to_label)`), and `:IngestionState` completion together inside a single managed write transaction (`session.execute_write`) via parameterized `UNWIND $rows AS row` queries.
- **Failure-Safe Staged Ingestion Lifecycle**: Before LLM/heuristic extraction runs, candidates are staged on `:IngestionState` (`pending` -> `processing`) without mutating `:Source`. Only after extraction succeeds does the write transaction persist `:Source` (`ingestion_status = 'completed'`, `content_hash`) alongside graph nodes/edges and clear `payload_json`. Failures transition `:IngestionState` to `'failed'` with the normalized payload retained for bounded retry, and deduplication checks (`get_seen_id_hashes`) consider only completed sources (`coalesce(s.ingestion_status, 'completed') = 'completed'`).
- **Content-Hash Upserts & Edge Replacement**: During connector or update-aware re-ingestion (`replace_source_edges=True`), existing relationships tagged with an updated `source_id` are removed transactionally before inserting the newly extracted relationships. Failed content updates leave previously committed `:Source` hashes and graph edges intact.
- **Connector Cursor Persistence (`connector_state.json`) & Migration**: `ConnectorStateStore` atomically tracks `cursor` and isolated `target_cursors` per provider without storing secrets:
  - **Slack**: Per-channel high watermarks (`{channel_id}`) and transient reverse-chronological backfill checkpoints (`{channel_id}::before`, `{channel_id}::pending_max`) cleared automatically once historical pages drain.
  - **GitHub**: Stream-separated per-repo watermarks (`{repo}#issues` for `updated ASC` issues/PRs and `{repo}#commits` plus transient `{repo}#commits_until` / `{repo}#commits_pending_max` for reverse-chronological commits) plus a conservative legacy summary key (`{repo}`). On first run from pre-Phase-2.1C state containing only `{repo}`, both streams initialize safely from `{repo}`; once `#issues` or `#commits` is persisted, streams never cross-contaminate.
  - **Jira**: Per-project UTC ISO-8601 high watermarks (`{project_key}`) preserving fractional seconds and raw offset provenance in `metadata.original_timestamp`.
  - **Known Limitations**: External SaaS connectors are verified via mocked HTTP transports unless live tokens are configured; JQL evaluates `updated >= "YYYY-MM-DD HH:mm"` at minute granularity so `JiraConnector` floors the converted JQL timestamp to the minute boundary and enforces exact UTC microsecond filtering client-side.
- **No Eager Disk Mirroring in Neo4j Mode**: `graph_state.json` writes are bypassed while Neo4j is active, avoiding split-brain analytics and unnecessary disk churn while preserving thread-safe JSON/NetworkX fallback storage (`threading.RLock`, snapshot rollback on error, atomic temp-file replacement) when Neo4j is offline.
- **Neighbor Hydration**: `get_node_neighborhood` executes parameterized neighbor queries with optional `start_date`, `end_date`, `as_of`, and `hops` (`1..3`) BFS expansion constrained to edges inside the active temporal window.
- **Temporal Query & Precedence Semantics**:
  - **UTC Normalization & Precision**: `parse_utc_datetime` and `normalize_bound_timestamp` normalize ISO-8601 timestamps (with positive/negative timezone offsets and fractional microseconds), Slack/Unix numeric epochs, and legacy timestamps to timezone-aware UTC values without fixed string slicing or lexicographic string comparison. Missing or unparseable timestamps fail closed whenever a time window is active (`start_date`/`end_date`/`as_of`) rather than inventing epoch dates.
  - **Point-in-Time (`as_of`) vs Relative Anchors (`before`/`after`)**: Explicit `start_date` and `end_date` override inferred dates, and `as_of` caps upper visibility (`end_date = min(end_date, as_of)`). Combining `as_of` with an unresolved relative anchor question (`"before the decision"`, `"after the decision"`) preserves the relative `temporal_focus`, resolves anchors strictly from decisions observable at `<= as_of`, and returns `no_evidence` when no anchor exists at or before `as_of`. Contradictory ranges (`start_date > end_date` or `start_date > as_of`) raise `ValueError` (HTTP `400`).
  - **Subgraph & Valid-Time Filtering**: Relationship filtering checks `coalesce(valid_from, timestamp)` and optional `valid_to` consistently across Neo4j and `LocalGraphStore`. Nodes stranded solely by removed future edges are pruned, whereas valid isolated entities supported by surviving in-window `:Source` records are preserved.
  - **Known Limitations**: Live Neo4j parity tests run in CI when a Neo4j 5 instance is available and skip locally if Docker Desktop / Neo4j is stopped; `before`/`after` anchor queries currently bind to `DECIDED` / `:Decision` graph anchors rather than arbitrary non-decision event labels.
