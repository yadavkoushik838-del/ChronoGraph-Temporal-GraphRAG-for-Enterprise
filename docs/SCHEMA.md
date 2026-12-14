# Neo4j Temporal Knowledge Graph Schema

## Node Labels

- `:Source` — Original ingested record (`id`, `type`, `source_name`, `original_ref`, `synthetic`, `timestamp`, `timestamp_str`, `text`, `author`, `team`, `title`, `content_hash`, `ingested_at`, `metadata_json`)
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
CREATE INDEX entity_name_idx IF NOT EXISTS FOR (e:Entity) ON (e.name);
CREATE INDEX entity_type_idx IF NOT EXISTS FOR (e:Entity) ON (e.entity_type);
CREATE INDEX source_timestamp_idx IF NOT EXISTS FOR (s:Source) ON (s.timestamp);
CREATE INDEX source_type_idx IF NOT EXISTS FOR (s:Source) ON (s.type);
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
