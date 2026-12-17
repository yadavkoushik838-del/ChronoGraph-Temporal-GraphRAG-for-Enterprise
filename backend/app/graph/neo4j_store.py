from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import networkx as nx
from neo4j import GraphDatabase

from app.config import NEO4J_PASSWORD, NEO4J_URI, NEO4J_USERNAME, settings
from app.extraction.models import ExtractionResult
from app.graph.memory_store import LocalGraphStore
from app.graph.schema import (
    SCHEMA_STATEMENTS,
    make_canonical_key,
    validate_entity_label,
    validate_relation_type,
)

logger = logging.getLogger(__name__)


class GraphStore:
    """Temporal Knowledge Graph persistence and retrieval backed by Neo4j 5 with Demo Graph fallback."""

    def __init__(
        self,
        uri: str | None = None,
        username: str | None = None,
        password: str | None = None,
        storage_dir: str | None = None,
        driver: Any | None = None,
    ):
        self.uri = uri or NEO4J_URI
        self.username = username or NEO4J_USERNAME
        self.password = password or NEO4J_PASSWORD
        state_root = Path(storage_dir or settings.storage_dir)
        self.local_store = LocalGraphStore(state_file=state_root / "graph_state.json")
        self.driver = driver
        self._injected_driver = driver is not None
        self._last_connect_attempt = 0.0
        self.connection_error: str | None = None

        if self.driver is None:
            self._connect()
        else:
            try:
                self.ensure_schema()
            except Exception as exc:
                logger.warning("Failed ensuring Neo4j schema on injected driver: %s", exc)

    def _connect(self) -> None:
        self._last_connect_attempt = time.monotonic()
        try:
            drv = GraphDatabase.driver(
                self.uri,
                auth=(self.username, self.password),
                connection_timeout=1.2,
            )
            drv.verify_connectivity()
            self.driver = drv
            self.connection_error = None
            self.ensure_schema()
        except Exception as exc:
            self.driver = None
            msg = str(exc)
            if self.password:
                msg = msg.replace(self.password, "***")
            self.connection_error = msg

    def check_health(
        self,
        *,
        attempt_reconnect: bool = False,
        min_retry_interval: float = 10.0,
    ) -> dict[str, Any]:
        """Verify live Neo4j Bolt connectivity without returning stale status or breaking mocks."""
        if self.driver is not None and not self._injected_driver:
            verify_fn = getattr(self.driver, "verify_connectivity", None)
            if callable(verify_fn):
                try:
                    verify_fn()
                    self.connection_error = None
                except Exception as exc:
                    msg = str(exc)
                    if self.password:
                        msg = msg.replace(self.password, "***")
                    self.close()
                    self.connection_error = msg

        if (
            self.driver is None
            and attempt_reconnect
            and not self._injected_driver
            and (min_retry_interval <= 0 or (time.monotonic() - self._last_connect_attempt) >= min_retry_interval)
        ):
            self._connect()

        ok = self.available
        return {
            "available": ok,
            "uri": self.uri,
            "mode": "neo4j" if ok else "demo_in_memory",
            "error": None if ok else self.connection_error,
        }

    def reconnect(self) -> bool:
        self.close()
        self._connect()
        return self.available

    @property
    def available(self) -> bool:
        return self.driver is not None

    def close(self) -> None:
        if self.driver:
            try:
                self.driver.close()
            except Exception:
                pass
            self.driver = None

    @staticmethod
    def _execute_write(session: Any, work_fn: Any, *args: Any, **kwargs: Any) -> Any:
        exec_fn = getattr(session, "execute_write", None)
        if callable(exec_fn):
            return exec_fn(work_fn, *args, **kwargs)
        return work_fn(session, *args, **kwargs)

    def ensure_schema(self) -> None:
        if not self.available:
            return
        with self.driver.session() as session:
            for stmt in SCHEMA_STATEMENTS:
                session.run(stmt)

    def get_seen_id_hashes(self) -> dict[str, str]:
        if not self.available:
            return {
                sid: str(s.get("content_hash") or "")
                for sid, s in self.local_store.sources.items()
                if sid
            }
        query = "MATCH (s:Source) RETURN s.id AS id, coalesce(s.content_hash, '') AS content_hash"
        with self.driver.session() as session:
            rows = list(session.run(query))
        return {
            str(r["id"]): str(r.get("content_hash") or "")
            for r in rows
            if r.get("id")
        }

    def get_seen_keys(self) -> tuple[set[str], set[str]]:
        id_hashes = self.get_seen_id_hashes()
        return set(id_hashes.keys()), {h for h in id_hashes.values() if h}

    def record_ingestion_run(self, run_summary: dict[str, Any]) -> None:
        if not self.available:
            self.local_store.record_ingestion_run(run_summary)
            return
        with self.driver.session() as session:
            self._execute_write(
                session,
                lambda tx: tx.run(
                    """
                    MERGE (r:IngestionRun {run_id: $run_id})
                    SET r.dataset_name = $dataset_name,
                        r.records_valid = $records_valid,
                        r.records_updated = $records_updated,
                        r.records_duplicates = $records_duplicates,
                        r.records_failed = $records_failed,
                        r.entities_extracted = $entities_extracted,
                        r.relationships_extracted = $relationships_extracted,
                        r.extraction_mode = $extraction_mode,
                        r.completed_at = $completed_at
                    """,
                    run_id=run_summary["run_id"],
                    dataset_name=run_summary.get("dataset_name", ""),
                    records_valid=run_summary.get("records_valid", 0),
                    records_updated=run_summary.get("records_updated", 0),
                    records_duplicates=run_summary.get("records_duplicates", 0),
                    records_failed=run_summary.get("records_failed", 0),
                    entities_extracted=run_summary.get("entities_extracted", 0),
                    relationships_extracted=run_summary.get("relationships_extracted", 0),
                    extraction_mode=run_summary.get("extraction_mode", ""),
                    completed_at=run_summary.get("completed_at", ""),
                ),
            )

    def record_investigation(self, entry: dict[str, Any]) -> None:
        if not self.available:
            self.local_store.record_investigation(entry)
            return
        with self.driver.session() as session:
            self._execute_write(
                session,
                lambda tx: tx.run(
                    """
                    CREATE (i:Investigation {
                        session_id: $session_id,
                        question: $question,
                        evidence_count: $evidence_count,
                        synthesis_mode: $synthesis_mode,
                        graph_available: $graph_available,
                        timestamp: $timestamp
                    })
                    """,
                    session_id=entry.get("session_id", ""),
                    question=entry.get("question", ""),
                    evidence_count=entry.get("evidence_count", 0),
                    synthesis_mode=entry.get("synthesis_mode", ""),
                    graph_available=bool(entry.get("graph_available", True)),
                    timestamp=entry.get("timestamp", ""),
                ),
            )

    def write_source_metadata(self, record: dict[str, Any]) -> None:
        if not self.available:
            self.local_store.write_source_metadata(record)
            return
        ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        query = """
        MERGE (s:Source {id: $id})
        SET s.type = $source,
            s.source_name = $source_name,
            s.original_ref = $original_ref,
            s.synthetic = $synthetic,
            s.timestamp = datetime($timestamp),
            s.timestamp_str = $timestamp,
            s.text = $text,
            s.author = $author,
            s.team = $team,
            s.title = $title,
            s.content_hash = $content_hash,
            s.ingested_at = $ingested_at,
            s.metadata_json = $metadata_json
        MERGE (t:Timestamp {iso_date: substring($timestamp, 0, 10)})
        MERGE (s)-[:OCCURRED_AT]->(t)
        """
        params = {
            "id": record["id"],
            "source": record.get("source", "document"),
            "source_name": record.get("source_name", str(record.get("source", "document")).upper()),
            "original_ref": record.get("original_ref", record["id"]),
            "synthetic": bool(record.get("synthetic", False)),
            "timestamp": record.get("timestamp", "1970-01-01T00:00:00Z"),
            "text": record.get("text", ""),
            "author": record.get("author"),
            "team": record.get("team"),
            "title": record.get("title"),
            "content_hash": record.get("content_hash", ""),
            "ingested_at": ingested_at,
            "metadata_json": json.dumps(record.get("metadata", {})),
        }
        with self.driver.session() as session:
            self._execute_write(session, lambda tx: tx.run(query, **params))

    @staticmethod
    def _tx_write_extraction(
        tx: Any,
        extraction: ExtractionResult,
        ingested_at: str,
        replace_source_edges: bool,
    ) -> None:
        tx.run(
            """
            MERGE (s:Source {id: $source_id})
            SET s.type = $source_type,
                s.source_name = coalesce(s.source_name, $source_type),
                s.original_ref = coalesce(s.original_ref, $source_id),
                s.timestamp = datetime($timestamp),
                s.timestamp_str = $timestamp,
                s.text = $text,
                s.summary = $summary,
                s.extraction_mode = $extraction_mode,
                s.model_used = $model_used,
                s.ingested_at = coalesce(s.ingested_at, $ingested_at)
            MERGE (ts:Timestamp {iso_date: $iso_date})
            MERGE (s)-[:OCCURRED_AT]->(ts)
            """,
            source_id=extraction.source_id,
            source_type=extraction.source_type,
            timestamp=extraction.timestamp,
            iso_date=extraction.timestamp[:10] if extraction.timestamp else "1970-01-01",
            text=extraction.text,
            summary=extraction.summary,
            extraction_mode=extraction.extraction_mode,
            model_used=extraction.model_used,
            ingested_at=ingested_at,
        )

        if replace_source_edges:
            tx.run(
                """
                MATCH (s:Source {id: $source_id})-[m:MENTIONS]->(:Entity)
                DELETE m
                """,
                source_id=extraction.source_id,
            )
            tx.run(
                """
                MATCH (:Entity)-[r {source_id: $source_id}]->(:Entity)
                DELETE r
                """,
                source_id=extraction.source_id,
            )

        entities_by_label: dict[str, list[dict[str, Any]]] = {}
        for ent in extraction.entities:
            label = validate_entity_label(ent.type)
            entities_by_label.setdefault(label, []).append(
                {
                    "canonical_key": make_canonical_key(ent.type, ent.canonical_name),
                    "name": ent.canonical_name,
                    "entity_type": ent.type,
                    "confidence": ent.confidence,
                }
            )

        for label, rows in entities_by_label.items():
            tx.run(
                f"""
                UNWIND $rows AS row
                MERGE (e:Entity {{canonical_key: row.canonical_key}})
                SET e:{label},
                    e.name = row.name,
                    e.entity_type = row.entity_type,
                    e.first_seen = CASE
                        WHEN e.first_seen IS NULL OR $timestamp < e.first_seen THEN $timestamp
                        ELSE e.first_seen
                    END,
                    e.last_seen = CASE
                        WHEN e.last_seen IS NULL OR $timestamp > e.last_seen THEN $timestamp
                        ELSE e.last_seen
                    END,
                    e.confidence = CASE
                        WHEN e.confidence IS NULL OR e.confidence < row.confidence THEN row.confidence
                        ELSE e.confidence
                    END
                WITH e
                MATCH (s:Source {{id: $source_id}})
                MERGE (s)-[:MENTIONS {{timestamp: datetime($timestamp)}}]->(e)
                """,
                rows=rows,
                source_id=extraction.source_id,
                timestamp=extraction.timestamp,
            )

        rels_by_signature: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for rel in extraction.relationships:
            sig = (
                validate_entity_label(rel.source_type),
                validate_relation_type(rel.relation),
                validate_entity_label(rel.target_type),
            )
            rels_by_signature.setdefault(sig, []).append(
                {
                    "src_key": make_canonical_key(rel.source_type, rel.source),
                    "src_name": rel.source,
                    "src_type": rel.source_type,
                    "tgt_key": make_canonical_key(rel.target_type, rel.target),
                    "tgt_name": rel.target,
                    "tgt_type": rel.target_type,
                    "source_id": rel.source_id,
                    "timestamp": rel.timestamp,
                    "evidence": rel.evidence,
                    "confidence": rel.confidence,
                    "uncertain": rel.uncertain,
                }
            )

        for (src_label, rel_type, tgt_label), rows in rels_by_signature.items():
            tx.run(
                f"""
                UNWIND $rows AS row
                MERGE (a:Entity {{canonical_key: row.src_key}})
                SET a:{src_label}, a.name = row.src_name, a.entity_type = row.src_type
                MERGE (b:Entity {{canonical_key: row.tgt_key}})
                SET b:{tgt_label}, b.name = row.tgt_name, b.entity_type = row.tgt_type
                MERGE (a)-[r:{rel_type} {{source_id: row.source_id}}]->(b)
                SET r.timestamp = datetime($timestamp),
                    r.timestamp_str = row.timestamp,
                    r.valid_from = datetime($timestamp),
                    r.provenance = row.source_id,
                    r.source_type = $source_type,
                    r.evidence = row.evidence,
                    r.confidence = row.confidence,
                    r.uncertain = row.uncertain
                """,
                rows=rows,
                source_id=extraction.source_id,
                source_type=extraction.source_type,
                timestamp=extraction.timestamp,
            )

    def write_extraction(
        self,
        extraction: ExtractionResult,
        *,
        replace_source_edges: bool = False,
    ) -> bool:
        if not self.available:
            self.local_store.write_extraction(
                extraction,
                replace_source_edges=replace_source_edges,
            )
            return False

        ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.driver.session() as session:
            self._execute_write(
                session,
                self._tx_write_extraction,
                extraction,
                ingested_at,
                replace_source_edges,
            )
        return True

    def write_fact(self, fact: dict[str, Any]) -> bool:
        if "structured" in fact:
            extraction = ExtractionResult.model_validate(fact["structured"])
            return self.write_extraction(extraction)

        if not self.available:
            self.local_store.write_legacy_fact(fact)
            return False

        query = """
        MERGE (s:Source {id: $source_id})
        SET s.type = $source_type,
            s.timestamp = datetime($timestamp),
            s.timestamp_str = $timestamp,
            s.text = $text
        WITH s
        UNWIND $entities AS entity_name
        MERGE (e:Entity {canonical_key: 'Technology:' + toLower(entity_name)})
        SET e.name = entity_name, e.entity_type = coalesce(e.entity_type, 'Technology')
        MERGE (s)-[:MENTIONS]->(e)
        """
        with self.driver.session() as session:
            self._execute_write(session, lambda tx: tx.run(query, **fact))
        return True

    def get_decision_anchors(self) -> list[dict[str, str]]:
        if not self.available:
            return self.local_store.get_decision_anchors()
        with self.driver.session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (a:Entity)-[r:DECIDED]->(b:Entity)
                    RETURN b.name AS label,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id
                    ORDER BY r.timestamp ASC
                    """
                )
            ]
        return rows

    def search_sources(self, terms: list[str], limit: int = 10) -> list[dict[str, Any]]:
        if not self.available:
            res = self.local_store.search_temporal(terms=terms, limit=limit)
            return res["evidence"]

        query = """
        MATCH (s:Source)
        WHERE size($terms) = 0
           OR any(term IN $terms WHERE toLower(coalesce(s.text, '')) CONTAINS toLower(term))
        OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
        WHERE e.entity_type <> 'Date'
        RETURN s.id AS source_id,
               s.type AS source_type,
               coalesce(s.source_name, s.type) AS source_name,
               coalesce(s.original_ref, s.id) AS original_ref,
               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
               s.text AS text,
               s.author AS author,
               s.team AS team,
               collect(DISTINCT e.name) AS entities
        ORDER BY s.timestamp ASC
        LIMIT $limit
        """
        with self.driver.session() as session:
            return [dict(row) for row in session.run(query, terms=terms, limit=limit)]

    def query_temporal(
        self,
        entities: list[str] | None = None,
        relation_types: list[str] | None = None,
        terms: list[str] | None = None,
        topic_terms: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        source_types: list[str] | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.search_temporal(
                entities=entities,
                relation_types=relation_types,
                terms=terms,
                topic_terms=topic_terms,
                start_date=start_date,
                end_date=end_date,
                source_types=source_types,
                limit=limit,
            )

        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        ent_terms = [e.lower() for e in (entities or []) if e]
        kw_terms = [t.lower() for t in (terms or []) if t]
        topic_low = [t.lower() for t in (topic_terms or []) if t]
        active_terms = topic_low if topic_terms is not None else kw_terms
        src_types = [s.lower() for s in (source_types or []) if s]

        cypher = """
        MATCH (s:Source)
        WHERE ($start_date IS NULL OR s.timestamp >= datetime($start_date))
          AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
          AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
        OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
        WITH s, collect(DISTINCT e) AS mentioned
        OPTIONAL MATCH (:Entity)-[rel]->(:Entity)
        WHERE rel.source_id = s.id AND size($valid_rels) > 0 AND type(rel) IN $valid_rels
        WITH s, mentioned, count(DISTINCT rel) AS rel_hits,
             toLower(coalesce(s.id, '') + ' ' + coalesce(s.type, '') + ' ' + coalesce(s.source_name, '') + ' ' + coalesce(s.original_ref, '') + ' ' + coalesce(s.text, '') + ' ' + coalesce(s.metadata_json, '')) AS search_blob
        WITH s, mentioned, rel_hits,
             size([m IN mentioned WHERE any(et IN $ent_terms WHERE toLower(coalesce(m.name, '')) CONTAINS et)]) AS ent_hits,
             size([tt IN $topic_terms WHERE search_blob CONTAINS tt]) AS topic_hits,
             size([kt IN $kw_terms WHERE search_blob CONTAINS kt]) AS kw_hits
        WHERE (size($ent_terms) = 0 AND size($active_terms) = 0)
           OR ent_hits > 0
           OR topic_hits > 0
           OR kw_hits > 0
           OR rel_hits > 0
        WITH s, mentioned, ent_hits, topic_hits, (ent_hits * 5 + topic_hits * 4 + rel_hits * 2 + kw_hits) AS score
        ORDER BY score DESC, s.timestamp ASC
        LIMIT $limit
        WITH collect({s: s, mentioned: mentioned, score: score, ent_hits: ent_hits, topic_hits: topic_hits}) AS top_rows
        UNWIND top_rows AS row
        WITH row.s AS s, row.mentioned AS mentioned, row.score AS score, row.ent_hits AS ent_hits, row.topic_hits AS topic_hits
        ORDER BY s.timestamp ASC
        RETURN s.id AS source_id,
               s.type AS source_type,
               coalesce(s.source_name, s.type) AS source_name,
               coalesce(s.original_ref, s.id) AS original_ref,
               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
               s.text AS text,
               s.author AS author,
               s.team AS team,
               s.metadata_json AS metadata_json,
               [m IN mentioned WHERE m.entity_type <> 'Date' | m.name] AS entities,
               ent_hits AS ent_hits,
               topic_hits AS topic_hits,
               score AS score
        """
        with self.driver.session() as session:
            src_rows = [
                dict(r)
                for r in session.run(
                    cypher,
                    start_date=start_date,
                    end_date=end_date,
                    src_types=src_types,
                    valid_rels=valid_rels,
                    ent_terms=ent_terms,
                    topic_terms=topic_low,
                    active_terms=active_terms,
                    kw_terms=kw_terms,
                    limit=limit,
                )
            ]
            if (ent_terms or topic_low) and not any(
                (r.get("ent_hits", 0) > 0 or r.get("topic_hits", 0) > 0) for r in src_rows
            ):
                src_rows = []
            source_ids = [r["source_id"] for r in src_rows]
            rel_rows: list[dict[str, Any]] = []
            if source_ids:
                rel_query = """
                MATCH (a:Entity)-[r]->(b:Entity)
                WHERE r.source_id IN $source_ids
                  AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                  AND (size($valid_rels) = 0 OR type(r) IN $valid_rels)
                RETURN a.canonical_key AS source_key,
                       a.name AS source,
                       a.entity_type AS source_type,
                       type(r) AS relation,
                       b.canonical_key AS target_key,
                       b.name AS target,
                       b.entity_type AS target_type,
                       coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                       r.source_id AS source_id,
                       coalesce(r.evidence, '') AS evidence,
                       coalesce(r.confidence, 0.8) AS confidence,
                       coalesce(r.uncertain, false) AS uncertain
                ORDER BY r.timestamp ASC
                """
                rel_rows = [
                    dict(r)
                    for r in session.run(rel_query, source_ids=source_ids, valid_rels=valid_rels)
                ]

        rels_by_sid: dict[str, list[dict[str, Any]]] = {}
        nodes_map: dict[str, dict[str, Any]] = {}
        edges_list: list[dict[str, Any]] = []

        for rel in rel_rows:
            sid = rel["source_id"]
            rels_by_sid.setdefault(sid, []).append(
                {
                    "source": rel["source"],
                    "source_type": rel["source_type"],
                    "relation": rel["relation"],
                    "target": rel["target"],
                    "target_type": rel["target_type"],
                    "timestamp": rel["timestamp"],
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                }
            )
            nodes_map.setdefault(
                rel["source_key"],
                {"id": rel["source_key"], "label": rel["source"], "type": rel["source_type"], "highlighted": True},
            )
            nodes_map.setdefault(
                rel["target_key"],
                {"id": rel["target_key"], "label": rel["target"], "type": rel["target_type"], "highlighted": True},
            )
            edge_id = f"{rel['source_key']}|{rel['relation']}|{rel['target_key']}|{sid}"
            edges_list.append(
                {
                    "id": edge_id,
                    "source": rel["source_key"],
                    "target": rel["target_key"],
                    "relation": rel["relation"],
                    "timestamp": rel["timestamp"],
                    "valid_from": rel["timestamp"],
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                    "highlighted": True,
                }
            )

        evidence_rows = []
        for row in src_rows:
            meta = {}
            if row.get("metadata_json"):
                try:
                    meta = json.loads(row["metadata_json"])
                except Exception:
                    meta = {}
            evidence_rows.append(
                {
                    "source_id": row["source_id"],
                    "source_type": row["source_type"],
                    "source_name": row.get("source_name") or row["source_type"],
                    "original_ref": row.get("original_ref") or row["source_id"],
                    "timestamp": row["timestamp"],
                    "text": row["text"],
                    "author": row.get("author"),
                    "team": row.get("team"),
                    "entities": row.get("entities") or [],
                    "relationships": rels_by_sid.get(row["source_id"], []),
                    "relevance_reason": "Neo4j temporal graph & entity traversal",
                    "metadata": meta,
                }
            )

        return {
            "evidence": evidence_rows,
            "subgraph": {
                "nodes": list(nodes_map.values()),
                "edges": edges_list,
                "highlighted_node_ids": list(nodes_map.keys()),
                "highlighted_edge_ids": [e["id"] for e in edges_list],
            },
        }

    def get_graph_view(
        self,
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        search: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 120,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.get_graph_view(
                entity_types=entity_types,
                relation_types=relation_types,
                search=search,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )

        valid_types = [validate_entity_label(t) for t in (entity_types or []) if t]
        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        search_str = search.strip().lower() if search else None

        with self.driver.session() as session:
            node_rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (e:Entity)
                    WHERE ((size($valid_types) = 0 AND e.entity_type <> 'Date') OR e.entity_type IN $valid_types)
                      AND ($search IS NULL OR toLower(coalesce(e.name, '')) CONTAINS $search)
                    OPTIONAL MATCH (s:Source)-[:MENTIONS]->(e)
                    WITH e, count(DISTINCT s) AS src_cnt,
                         min(coalesce(s.timestamp_str, toString(s.timestamp))) AS first_seen,
                         max(coalesce(s.timestamp_str, toString(s.timestamp))) AS last_seen
                    RETURN e.canonical_key AS id,
                           e.name AS label,
                           e.entity_type AS type,
                           coalesce(e.confidence, 0.85) AS confidence,
                           src_cnt AS source_count,
                           first_seen AS first_seen,
                           last_seen AS last_seen
                    LIMIT $limit
                    """,
                    valid_types=valid_types,
                    search=search_str,
                    limit=limit,
                )
            ]
            node_ids = [r["id"] for r in node_rows]
            edge_rows = []
            if node_ids:
                edge_rows = [
                    dict(r)
                    for r in session.run(
                        """
                        MATCH (a:Entity)-[r]->(b:Entity)
                        WHERE a.canonical_key IN $node_ids AND b.canonical_key IN $node_ids
                          AND (size($valid_rels) = 0 OR type(r) IN $valid_rels)
                          AND ($start_date IS NULL OR r.timestamp >= datetime($start_date))
                          AND ($end_date IS NULL OR r.timestamp <= datetime($end_date))
                        RETURN a.canonical_key AS source,
                               b.canonical_key AS target,
                               type(r) AS relation,
                               coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                               r.source_id AS source_id,
                               r.evidence AS evidence,
                               coalesce(r.confidence, 0.8) AS confidence,
                               coalesce(r.uncertain, false) AS uncertain
                        ORDER BY r.timestamp ASC
                        """,
                        node_ids=node_ids,
                        valid_rels=valid_rels,
                        start_date=start_date,
                        end_date=end_date,
                    )
                ]

        g = nx.Graph()
        for n in node_rows:
            g.add_node(n["id"])
        for e in edge_rows:
            if e["source"] != e["target"]:
                g.add_edge(e["source"], e["target"])
        communities: dict[str, int] = {}
        if g.number_of_nodes() > 0:
            try:
                comms = list(nx.community.greedy_modularity_communities(g))
            except Exception:
                comms = list(nx.connected_components(g))
            for idx, comp in enumerate(comms):
                for nid in comp:
                    communities[nid] = idx

        nodes = [
            {
                "id": n["id"],
                "label": n["label"],
                "type": n["type"],
                "properties": {
                    "confidence": n["confidence"],
                    "source_count": n["source_count"],
                    "first_seen": n["first_seen"],
                    "last_seen": n["last_seen"],
                },
                "community": communities.get(n["id"], 0),
                "degree": g.degree(n["id"]) if n["id"] in g else 0,
            }
            for n in node_rows
        ]
        edges = [
            {
                "id": f"{e['source']}|{e['relation']}|{e['target']}|{e['source_id']}",
                "source": e["source"],
                "target": e["target"],
                "relation": e["relation"],
                "timestamp": e["timestamp"],
                "valid_from": e["timestamp"],
                "source_id": e["source_id"],
                "evidence": e["evidence"],
                "confidence": e["confidence"],
                "uncertain": e["uncertain"],
            }
            for e in edge_rows
        ]
        return {"nodes": nodes, "edges": edges}

    def get_node_neighborhood(self, node_id: str, limit: int = 40) -> dict[str, Any] | None:
        if not self.available:
            return self.local_store.get_node_neighborhood(node_id=node_id, limit=limit)

        with self.driver.session() as session:
            node_rec = session.run(
                """
                MATCH (e:Entity)
                WHERE e.canonical_key = $node_id OR toLower(coalesce(e.name, '')) = toLower($node_id)
                RETURN e.canonical_key AS id, e.name AS name, e.entity_type AS type,
                       coalesce(e.confidence, 0.85) AS confidence,
                       e.first_seen AS first_seen, e.last_seen AS last_seen
                LIMIT 1
                """,
                node_id=node_id,
            ).single()
            if not node_rec:
                return None
            node_dict = dict(node_rec)
            resolved_id = node_dict["id"]
            rels = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (a:Entity)-[r]->(b:Entity)
                    WHERE (a.canonical_key = $id OR b.canonical_key = $id)
                      AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                    RETURN a.canonical_key AS source, a.name AS source_name, a.entity_type AS source_type,
                           type(r) AS relation,
                           b.canonical_key AS target, b.name AS target_name, b.entity_type AS target_type,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id, r.evidence AS evidence,
                           coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                    ORDER BY r.timestamp ASC
                    LIMIT $limit
                    """,
                    id=resolved_id,
                    limit=limit,
                )
            ]
            sources = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)-[:MENTIONS]->(e:Entity {canonical_key: $id})
                    RETURN s.id AS source_id, s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           s.text AS text, s.author AS author, s.team AS team
                    ORDER BY s.timestamp ASC
                    """,
                    id=resolved_id,
                )
            ]
            neighbor_ids = sorted(
                {
                    nid
                    for rel in rels
                    for nid in (rel.get("source"), rel.get("target"))
                    if nid
                }
            )
            if resolved_id not in neighbor_ids:
                neighbor_ids.insert(0, resolved_id)
            neighbors = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (e:Entity)
                    WHERE e.canonical_key IN $neighbor_ids AND e.entity_type <> 'Date'
                    RETURN e.canonical_key AS id,
                           e.name AS name,
                           e.entity_type AS type,
                           coalesce(e.confidence, 0.85) AS confidence,
                           e.first_seen AS first_seen,
                           e.last_seen AS last_seen
                    ORDER BY e.name ASC
                    """,
                    neighbor_ids=neighbor_ids,
                )
            ]
        return {
            "node": node_dict,
            "relationships": rels,
            "neighbors": neighbors,
            "sources": sources,
        }

    def get_timeline(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        person: str | None = None,
        technology: str | None = None,
        event_type: str | None = None,
        source_type: str | None = None,
        search: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self.available:
            return self.local_store.get_timeline(
                start_date=start_date,
                end_date=end_date,
                person=person,
                technology=technology,
                event_type=event_type,
                source_type=source_type,
                search=search,
                limit=limit,
            )

        with self.driver.session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WHERE ($start_date IS NULL OR s.timestamp >= datetime($start_date))
                      AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
                      AND ($source_type IS NULL OR toLower(coalesce(s.type, '')) = toLower($source_type))
                      AND ($search IS NULL OR toLower(coalesce(s.text, '')) CONTAINS toLower($search) OR toLower(coalesce(s.id, '')) CONTAINS toLower($search))
                    OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                    WHERE e.entity_type <> 'Date'
                    WITH s, collect(DISTINCT {name: e.name, type: e.entity_type}) AS entities
                    RETURN s.id AS source_id, s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.synthetic, false) AS synthetic,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           s.title AS title, s.text AS text, s.author AS author, s.team AS team,
                           s.metadata_json AS metadata_json, entities AS entities
                    ORDER BY s.timestamp ASC
                    LIMIT $limit
                    """,
                    start_date=start_date,
                    end_date=end_date,
                    source_type=source_type,
                    search=search,
                    limit=limit * 2,
                )
            ]
            sids = [r["source_id"] for r in rows]
            rel_map: dict[str, list[dict[str, Any]]] = {}
            if sids:
                for rr in session.run(
                    """
                    MATCH (a:Entity)-[r]->(b:Entity)
                    WHERE r.source_id IN $sids AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                    RETURN a.name AS source_name, a.entity_type AS source_type, type(r) AS relation,
                           b.name AS target_name, b.entity_type AS target_type,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id, r.evidence AS evidence,
                           coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                    """,
                    sids=sids,
                ):
                    d = dict(rr)
                    rel_map.setdefault(d["source_id"], []).append(d)

        timeline = []
        for row in rows:
            ent_objs = row.get("entities") or []
            people = sorted(
                {e["name"] for e in ent_objs if e.get("type") == "Person" and e.get("name")}
                | ({row["author"]} if row.get("author") else set())
            )
            techs = sorted({e["name"] for e in ent_objs if e.get("type") == "Technology" and e.get("name")})
            decisions = sorted({e["name"] for e in ent_objs if e.get("type") == "Decision" and e.get("name")})
            events = sorted({e["name"] for e in ent_objs if e.get("type") == "Event" and e.get("name")})
            all_ents = [e["name"] for e in ent_objs if e.get("name")]
            rels = rel_map.get(row["source_id"], [])
            ev_type = rels[0]["relation"] if rels else ("DECISION" if decisions else "DISCUSSION")

            if person and not any(person.lower() in p.lower() for p in people):
                continue
            if technology and not any(technology.lower() in t.lower() for t in techs + all_ents):
                continue
            if event_type and event_type.lower() not in ev_type.lower() and not any(
                event_type.lower() in ev.lower() for ev in events
            ):
                continue

            timeline.append(
                {
                    "source_id": row["source_id"],
                    "source_type": row["source_type"],
                    "source_name": row.get("source_name") or row["source_type"],
                    "original_ref": row.get("original_ref") or row["source_id"],
                    "synthetic": bool(row.get("synthetic", False)),
                    "timestamp": row["timestamp"],
                    "title": row.get("title") or f"{row['source_type'].upper()} · {row['source_id']}",
                    "text": row["text"],
                    "author": row.get("author"),
                    "team": row.get("team"),
                    "event_type": ev_type,
                    "people": people,
                    "technologies": techs,
                    "decisions": decisions,
                    "events": events,
                    "entities": all_ents,
                    "relationships": rels,
                    "metadata": json.loads(row["metadata_json"]) if row.get("metadata_json") else {},
                }
            )
        return timeline[:limit]

    def get_sources(
        self,
        source_type: str | None = None,
        search: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        return self.get_timeline(
            start_date=start_date,
            end_date=end_date,
            source_type=source_type,
            search=search,
            limit=limit,
        )

    def get_source_by_id(self, source_id: str) -> dict[str, Any] | None:
        if not self.available:
            items = self.local_store.get_timeline(limit=500)
            return next((item for item in items if item["source_id"] == source_id), None)

        with self.driver.session() as session:
            row = session.run(
                """
                MATCH (s:Source {id: $source_id})
                OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                WHERE e.entity_type <> 'Date'
                RETURN s.id AS source_id, s.type AS source_type,
                       coalesce(s.source_name, s.type) AS source_name,
                       coalesce(s.original_ref, s.id) AS original_ref,
                       coalesce(s.synthetic, false) AS synthetic,
                       coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                       s.title AS title, s.text AS text, s.author AS author, s.team AS team,
                       s.metadata_json AS metadata_json,
                       collect(DISTINCT {name: e.name, type: e.entity_type}) AS entities
                LIMIT 1
                """,
                source_id=source_id,
            ).single()
            if not row:
                return None
            d = dict(row)
            rels = [
                dict(rr)
                for rr in session.run(
                    """
                    MATCH (a:Entity)-[r]->(b:Entity)
                    WHERE r.source_id = $source_id AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                    RETURN a.name AS source_name, a.entity_type AS source_type, type(r) AS relation,
                           b.name AS target_name, b.entity_type AS target_type,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id, r.evidence AS evidence,
                           coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                    """,
                    source_id=source_id,
                )
            ]

        ent_objs = d.get("entities") or []
        return {
            "source_id": d["source_id"],
            "source_type": d["source_type"],
            "source_name": d.get("source_name") or d["source_type"],
            "original_ref": d.get("original_ref") or d["source_id"],
            "synthetic": bool(d.get("synthetic", False)),
            "timestamp": d["timestamp"],
            "title": d.get("title") or f"{d['source_type'].upper()} · {d['source_id']}",
            "text": d["text"],
            "author": d.get("author"),
            "team": d.get("team"),
            "event_type": rels[0]["relation"] if rels else "RECORD",
            "people": sorted({e["name"] for e in ent_objs if e.get("type") == "Person" and e.get("name")}),
            "technologies": sorted({e["name"] for e in ent_objs if e.get("type") == "Technology" and e.get("name")}),
            "decisions": sorted({e["name"] for e in ent_objs if e.get("type") == "Decision" and e.get("name")}),
            "events": sorted({e["name"] for e in ent_objs if e.get("type") == "Event" and e.get("name")}),
            "entities": [e["name"] for e in ent_objs if e.get("name")],
            "relationships": rels,
            "metadata": json.loads(d["metadata_json"]) if d.get("metadata_json") else {},
        }

    def get_analytics(self) -> dict[str, Any]:
        if not self.available:
            return self.local_store.get_analytics()

        with self.driver.session() as session:
            src_cnt = session.run("MATCH (s:Source) RETURN count(s) AS c").single()["c"]
            ent_cnt = session.run("MATCH (e:Entity) RETURN count(e) AS c").single()["c"]
            rel_cnt = session.run("MATCH (:Entity)-[r]->(:Entity) RETURN count(r) AS c").single()["c"]
            evt_cnt = session.run(
                "MATCH (e:Entity) WHERE e.entity_type IN ['Event', 'Decision'] RETURN count(e) AS c"
            ).single()["c"]
            syn_cnt = session.run(
                "MATCH (s:Source) WHERE coalesce(s.synthetic, false) = true RETURN count(s) AS c"
            ).single()["c"]

            ent_types = {
                r["t"]: r["c"]
                for r in session.run("MATCH (e:Entity) RETURN e.entity_type AS t, count(e) AS c")
                if r["t"]
            }
            rel_types = {
                r["t"]: r["c"]
                for r in session.run("MATCH (:Entity)-[r]->(:Entity) RETURN type(r) AS t, count(r) AS c")
                if r["t"]
            }
            src_types = {
                r["t"]: r["c"]
                for r in session.run("MATCH (s:Source) RETURN s.type AS t, count(s) AS c")
                if r["t"]
            }
            months = [
                {"month": r["m"], "count": r["c"]}
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WITH substring(coalesce(s.timestamp_str, toString(s.timestamp)), 0, 7) AS m
                    RETURN m, count(*) AS c ORDER BY m ASC
                    """
                )
                if r["m"]
            ]
            neo4j_runs = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (r:IngestionRun)
                    RETURN r.run_id AS run_id,
                           r.dataset_name AS dataset_name,
                           r.records_valid AS records_valid,
                           r.records_duplicates AS records_duplicates,
                           r.records_failed AS records_failed,
                           r.entities_extracted AS entities_extracted,
                           r.relationships_extracted AS relationships_extracted,
                           r.extraction_mode AS extraction_mode,
                           r.completed_at AS completed_at
                    ORDER BY r.completed_at DESC
                    LIMIT 10
                    """
                )
            ]
            neo4j_invs = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (i:Investigation)
                    RETURN i.session_id AS session_id,
                           i.question AS question,
                           i.evidence_count AS evidence_count,
                           i.synthesis_mode AS synthesis_mode,
                           i.graph_available AS graph_available,
                           i.timestamp AS timestamp
                    ORDER BY i.timestamp DESC
                    LIMIT 10
                    """
                )
            ]

        graph_view = self.get_graph_view(limit=150)
        comm_groups: dict[int, list[str]] = {}
        for node in graph_view["nodes"]:
            comm_groups.setdefault(node.get("community", 0), []).append(node["label"])

        return {
            "totals": {
                "source_records": src_cnt,
                "synthetic_records": syn_cnt,
                "extracted_entities": ent_cnt,
                "graph_relationships": rel_cnt,
                "historical_events": evt_cnt or src_cnt,
                "communities": len(comm_groups),
            },
            "entities_by_type": ent_types,
            "relationships_by_type": rel_types,
            "sources_by_type": src_types,
            "monthly_activity": months,
            "communities": [
                {"community_id": cid, "size": len(members), "members": sorted(members)[:10]}
                for cid, members in sorted(comm_groups.items(), key=lambda x: len(x[1]), reverse=True)
            ],
            "recent_ingestions": neo4j_runs,
            "latest_investigations": neo4j_invs,
        }
