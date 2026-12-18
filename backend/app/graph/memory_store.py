from __future__ import annotations

import copy
import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import networkx as nx

from app.extraction.models import ExtractionResult
from app.graph.schema import make_canonical_key


class LocalGraphStore:
    """In-memory & JSON-persisted NetworkX temporal graph mirror for Neo4j-offline demo mode."""

    def __init__(self, state_file: Path | None = None):
        self.state_file = state_file
        self._lock = threading.RLock()
        self.sources: dict[str, dict[str, Any]] = {}
        self.entities: dict[str, dict[str, Any]] = {}
        self.relationships: dict[str, dict[str, Any]] = {}
        self.ingestion_runs: list[dict[str, Any]] = []
        self.recent_investigations: list[dict[str, Any]] = []
        self.ingestion_states: dict[str, dict[str, Any]] = {}
        self._load_state()

    def _load_state(self) -> None:
        if not self.state_file or not self.state_file.exists():
            return
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            self.sources = data.get("sources", {})
            self.entities = data.get("entities", {})
            self.relationships = data.get("relationships", {})
            self.ingestion_runs = data.get("ingestion_runs", [])
            self.recent_investigations = data.get("recent_investigations", [])
            self.ingestion_states = data.get("ingestion_states", {})
        except Exception:
            pass

    def save_state(self) -> None:
        if not self.state_file:
            return
        with self._lock:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "sources": self.sources,
                "entities": self.entities,
                "relationships": self.relationships,
                "ingestion_runs": self.ingestion_runs[-50:],
                "recent_investigations": self.recent_investigations[-50:],
                "ingestion_states": self.ingestion_states,
            }
            tmp_path = self.state_file.with_name(f"{self.state_file.name}.tmp")
            tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            tmp_path.replace(self.state_file)

    def clear(self) -> None:
        with self._lock:
            self.sources.clear()
            self.entities.clear()
            self.relationships.clear()
            self.ingestion_runs.clear()
            self.recent_investigations.clear()
            self.ingestion_states.clear()
            self.save_state()

    def get_seen_id_hashes(self) -> dict[str, str]:
        with self._lock:
            return {
                sid: str(src.get("content_hash") or "")
                for sid, src in self.sources.items()
                if sid and str(src.get("ingestion_status") or "completed") == "completed"
            }

    def get_ingestion_state(self, source_id: str) -> dict[str, Any] | None:
        with self._lock:
            entry = self.ingestion_states.get(source_id)
            return copy.deepcopy(entry) if entry is not None else None

    def stage_pending_records(
        self,
        records: list[dict[str, Any]],
        *,
        run_id: str,
        dataset_name: str,
        runtime_id: str = "",
        allow_overwrite: bool = False,
    ) -> None:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            changed = False
            for rec in records:
                sid = str(rec["id"])
                rec_hash = str(rec.get("content_hash") or "")
                existing_src = self.sources.get(sid)
                src_completed = bool(
                    existing_src
                    and str(existing_src.get("ingestion_status") or "completed") == "completed"
                )
                if (
                    src_completed
                    and str(existing_src.get("content_hash") or "") == rec_hash
                    and not allow_overwrite
                ):
                    continue
                prev = self.ingestion_states.get(sid, {})
                if (
                    prev.get("status") == "processing"
                    and str(prev.get("content_hash") or "") == rec_hash
                    and str(prev.get("runtime_id") or "") == runtime_id
                ):
                    continue
                self.ingestion_states[sid] = {
                    "source_id": sid,
                    "content_hash": rec_hash,
                    "status": "pending",
                    "run_id": run_id,
                    "dataset_name": dataset_name,
                    "runtime_id": runtime_id,
                    "attempt_count": int(prev.get("attempt_count", 0)),
                    "last_error": prev.get("last_error"),
                    "payload": copy.deepcopy(rec),
                    "updated_at": now,
                    "started_at": prev.get("started_at"),
                    "completed_at": prev.get("completed_at"),
                }
                changed = True
            if changed:
                self.save_state()

    def begin_record_ingestion(
        self,
        record: dict[str, Any],
        *,
        run_id: str,
        dataset_name: str,
        runtime_id: str = "",
        allow_overwrite: bool = False,
        allow_content_updates: bool = False,
    ) -> tuple[bool, bool, dict[str, Any] | None]:
        sid = str(record["id"])
        rec_hash = str(record.get("content_hash") or "")
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            existing_src = self.sources.get(sid)
            src_completed = bool(
                existing_src
                and str(existing_src.get("ingestion_status") or "completed") == "completed"
            )
            if src_completed and not allow_overwrite:
                prev_hash = str(existing_src.get("content_hash") or "")
                if prev_hash == rec_hash:
                    return False, False, copy.deepcopy(self.ingestion_states.get(sid))
                if not allow_content_updates:
                    return False, False, copy.deepcopy(self.ingestion_states.get(sid))

            prev_state = self.ingestion_states.get(sid, {})
            new_state = {
                "source_id": sid,
                "content_hash": rec_hash,
                "status": "processing",
                "run_id": run_id,
                "dataset_name": dataset_name,
                "runtime_id": runtime_id,
                "attempt_count": int(prev_state.get("attempt_count", 0)) + 1,
                "last_error": None,
                "payload": copy.deepcopy(record),
                "updated_at": now,
                "started_at": now,
                "completed_at": prev_state.get("completed_at"),
            }
            self.ingestion_states[sid] = new_state
            self.save_state()
            return True, bool(src_completed), copy.deepcopy(new_state)

    def mark_record_failed(
        self,
        source_id: str,
        *,
        content_hash: str,
        run_id: str,
        dataset_name: str,
        error: str,
        payload: dict[str, Any] | None = None,
        runtime_id: str = "",
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            prev_state = self.ingestion_states.get(source_id, {})
            state = {
                "source_id": source_id,
                "content_hash": content_hash or prev_state.get("content_hash", ""),
                "status": "failed",
                "run_id": run_id,
                "dataset_name": dataset_name or prev_state.get("dataset_name", ""),
                "runtime_id": runtime_id,
                "attempt_count": max(1, int(prev_state.get("attempt_count", 0))),
                "last_error": error[:1000],
                "payload": copy.deepcopy(payload) if payload is not None else prev_state.get("payload"),
                "updated_at": now,
                "started_at": prev_state.get("started_at") or now,
                "completed_at": prev_state.get("completed_at"),
            }
            self.ingestion_states[source_id] = state
            self.save_state()
            return copy.deepcopy(state)

    def list_incomplete_ingestion_states(
        self,
        *,
        exclude_runtime_id: str | None = None,
        include_failed: bool = True,
        max_attempts: int = 3,
    ) -> list[dict[str, Any]]:
        with self._lock:
            results: list[dict[str, Any]] = []
            for st in self.ingestion_states.values():
                status = st.get("status")
                if status == "completed" or not st.get("payload"):
                    continue
                if status == "failed" and not include_failed:
                    continue
                if status == "processing" and exclude_runtime_id and st.get("runtime_id") == exclude_runtime_id:
                    continue
                if int(st.get("attempt_count", 0)) >= max_attempts:
                    continue
                results.append(copy.deepcopy(st))
            results.sort(key=lambda item: item.get("updated_at") or "")
            return results

    def record_ingestion_run(self, run_summary: dict[str, Any]) -> None:
        with self._lock:
            self.ingestion_runs.append(run_summary)
            self.ingestion_runs = self.ingestion_runs[-50:]
            self.save_state()

    def record_investigation(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self.recent_investigations.append(entry)
            self.recent_investigations = self.recent_investigations[-50:]
            self.save_state()

    def write_source_metadata(self, record: dict[str, Any]) -> None:
        with self._lock:
            sid = str(record["id"])
            existing = self.sources.get(sid, {})
            existing.update(
                {
                    "source_id": sid,
                    "source_type": record.get("source", "document"),
                    "source_name": record.get("source_name", str(record.get("source", "document")).upper()),
                    "original_ref": record.get("original_ref", sid),
                    "timestamp": record.get("timestamp", ""),
                    "text": record.get("text", ""),
                    "author": record.get("author"),
                    "team": record.get("team"),
                    "title": record.get("title"),
                    "synthetic": bool(record.get("synthetic", False)),
                    "references": record.get("references", []),
                    "metadata": record.get("metadata", {}),
                    "content_hash": record.get("content_hash", ""),
                    "ingestion_status": record.get("ingestion_status", "completed"),
                    "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
            )
            self.sources[sid] = existing

    def write_extraction(
        self,
        extraction: ExtractionResult,
        *,
        source_record: dict[str, Any] | None = None,
        replace_source_edges: bool = False,
        mark_completed: bool = True,
    ) -> bool:
        sid = extraction.source_id
        with self._lock:
            # Snapshot prior structures so partial failures roll back cleanly in memory
            prev_sources = copy.deepcopy(self.sources)
            prev_entities = copy.deepcopy(self.entities)
            prev_rels = copy.deepcopy(self.relationships)
            prev_states = copy.deepcopy(self.ingestion_states)
            try:
                if replace_source_edges:
                    stale_ids = [
                        rel_id
                        for rel_id, rel in self.relationships.items()
                        if rel.get("source_id") == sid
                    ]
                    for rel_id in stale_ids:
                        del self.relationships[rel_id]
                    for ent in self.entities.values():
                        sids = ent.get("source_ids") or []
                        if sid in sids:
                            ent["source_ids"] = [s for s in sids if s != sid]

                src_entry = dict(self.sources.get(sid, {}))
                if source_record is not None:
                    src_entry.update(
                        {
                            "source_id": sid,
                            "source_type": source_record.get("source", extraction.source_type),
                            "source_name": source_record.get(
                                "source_name",
                                str(source_record.get("source", extraction.source_type)).upper(),
                            ),
                            "original_ref": source_record.get("original_ref", sid),
                            "timestamp": source_record.get("timestamp", extraction.timestamp),
                            "text": source_record.get("text", extraction.text),
                            "author": source_record.get("author"),
                            "team": source_record.get("team"),
                            "title": source_record.get("title"),
                            "synthetic": bool(source_record.get("synthetic", False)),
                            "references": source_record.get("references", []),
                            "metadata": source_record.get("metadata", {}),
                            "content_hash": source_record.get("content_hash", ""),
                            "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        }
                    )
                src_entry.update(
                    {
                        "source_id": sid,
                        "source_type": extraction.source_type,
                        "source_name": src_entry.get("source_name") or extraction.source_type.upper(),
                        "original_ref": src_entry.get("original_ref") or sid,
                        "timestamp": extraction.timestamp,
                        "text": extraction.text,
                        "entities": [e.canonical_name for e in extraction.entities if e.type != "Date"],
                        "events": extraction.events,
                        "decisions": extraction.decisions,
                        "summary": extraction.summary,
                        "extraction_mode": extraction.extraction_mode,
                        "model_used": extraction.model_used,
                        "ingestion_status": "completed" if mark_completed else src_entry.get("ingestion_status", "completed"),
                    }
                )
                self.sources[sid] = src_entry

                for ent in extraction.entities:
                    key = make_canonical_key(ent.type, ent.canonical_name)
                    existing = self.entities.get(key)
                    if existing:
                        aliases = set(existing.get("aliases", []))
                        aliases.update(ent.aliases)
                        source_ids = set(existing.get("source_ids", []))
                        source_ids.add(sid)
                        existing["aliases"] = sorted(aliases)
                        existing["source_ids"] = sorted(source_ids)
                        existing["confidence"] = max(existing.get("confidence", 0.0), ent.confidence)
                    else:
                        self.entities[key] = {
                            "id": key,
                            "name": ent.canonical_name,
                            "type": ent.type,
                            "aliases": sorted(set(ent.aliases)),
                            "confidence": ent.confidence,
                            "source_ids": [sid],
                            "first_seen": extraction.timestamp,
                            "last_seen": extraction.timestamp,
                        }
                    if extraction.timestamp:
                        cur = self.entities[key]
                        if not cur.get("first_seen") or extraction.timestamp < cur["first_seen"]:
                            cur["first_seen"] = extraction.timestamp
                        if not cur.get("last_seen") or extraction.timestamp > cur["last_seen"]:
                            cur["last_seen"] = extraction.timestamp

                for rel in extraction.relationships:
                    src_key = make_canonical_key(rel.source_type, rel.source)
                    tgt_key = make_canonical_key(rel.target_type, rel.target)
                    rel_id = f"{src_key}|{rel.relation}|{tgt_key}|{rel.source_id}"
                    self.relationships[rel_id] = {
                        "id": rel_id,
                        "source": src_key,
                        "source_name": rel.source,
                        "source_type": rel.source_type,
                        "relation": rel.relation,
                        "target": tgt_key,
                        "target_name": rel.target,
                        "target_type": rel.target_type,
                        "timestamp": rel.timestamp,
                        "valid_from": rel.timestamp,
                        "source_id": rel.source_id,
                        "evidence": rel.evidence,
                        "confidence": rel.confidence,
                        "uncertain": rel.uncertain,
                    }

                if mark_completed:
                    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    prev_st = self.ingestion_states.get(sid, {})
                    self.ingestion_states[sid] = {
                        "source_id": sid,
                        "content_hash": src_entry.get("content_hash") or prev_st.get("content_hash", ""),
                        "status": "completed",
                        "run_id": prev_st.get("run_id", ""),
                        "dataset_name": prev_st.get("dataset_name", ""),
                        "runtime_id": prev_st.get("runtime_id", ""),
                        "attempt_count": max(1, int(prev_st.get("attempt_count", 0))),
                        "last_error": None,
                        "payload": None,
                        "updated_at": now,
                        "started_at": prev_st.get("started_at") or now,
                        "completed_at": now,
                    }

                self.save_state()
                return True
            except Exception:
                self.sources = prev_sources
                self.entities = prev_entities
                self.relationships = prev_rels
                self.ingestion_states = prev_states
                raise

    def write_legacy_fact(self, fact: dict[str, Any]) -> bool:
        if "structured" in fact:
            extraction = ExtractionResult.model_validate(fact["structured"])
            return self.write_extraction(extraction)
        sid = fact["source_id"]
        self.sources[sid] = {
            "source_id": sid,
            "source_type": fact["source_type"],
            "source_name": fact.get("source_name", fact["source_type"].upper()),
            "original_ref": fact.get("original_ref", sid),
            "timestamp": fact["timestamp"],
            "text": fact["text"],
            "entities": fact.get("entities", []),
        }
        for name in fact.get("entities", []):
            key = make_canonical_key("Technology", name)
            self.entities.setdefault(
                key,
                {
                    "id": key,
                    "name": name,
                    "type": "Technology",
                    "aliases": [],
                    "confidence": 0.8,
                    "source_ids": [sid],
                    "first_seen": fact["timestamp"],
                    "last_seen": fact["timestamp"],
                },
            )
        self.save_state()
        return True

    def get_decision_anchors(self) -> list[dict[str, str]]:
        anchors: list[dict[str, str]] = []
        for rel in self.relationships.values():
            if rel["relation"] == "DECIDED" and rel.get("timestamp"):
                anchors.append(
                    {
                        "label": rel["target_name"],
                        "timestamp": rel["timestamp"],
                        "source_id": rel["source_id"],
                    }
                )
        if not anchors:
            for ent in self.entities.values():
                if ent["type"] == "Decision" and ent.get("first_seen"):
                    anchors.append(
                        {
                            "label": ent["name"],
                            "timestamp": ent["first_seen"],
                            "source_id": (ent.get("source_ids") or [""])[0],
                        }
                    )
        anchors.sort(key=lambda item: item["timestamp"])
        return anchors

    def build_networkx_graph(
        self,
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        search: str | None = None,
    ) -> nx.MultiDiGraph:
        graph = nx.MultiDiGraph()
        allowed_types = set(entity_types) if entity_types else None
        allowed_rels = set(relation_types) if relation_types else None
        search_low = search.lower().strip() if search else None

        for key, ent in self.entities.items():
            if ent["type"] == "Date" and (not allowed_types or "Date" not in allowed_types):
                continue
            if allowed_types and ent["type"] not in allowed_types:
                continue
            graph.add_node(key, **ent)

        for rel_id, rel in self.relationships.items():
            if allowed_rels and rel["relation"] not in allowed_rels:
                continue
            ts = rel.get("timestamp") or ""
            if start_date and ts and ts < start_date:
                continue
            if end_date and ts and ts > end_date:
                continue
            if rel["source"] not in graph or rel["target"] not in graph:
                continue
            if search_low:
                haystack = f"{rel['source_name']} {rel['relation']} {rel['target_name']} {rel['evidence']}".lower()
                if search_low not in haystack and search_low not in rel["source_name"].lower() and search_low not in rel["target_name"].lower():
                    continue
            graph.add_edge(rel["source"], rel["target"], key=rel_id, **rel)

        if search_low:
            to_keep = set()
            for u, v in graph.edges():
                to_keep.add(u)
                to_keep.add(v)
            for key, data in list(graph.nodes(data=True)):
                if search_low in data.get("name", "").lower():
                    to_keep.add(key)
            graph = graph.subgraph(to_keep).copy()

        if (start_date or end_date or allowed_rels) and graph.number_of_edges() > 0:
            connected = {n for n, deg in graph.degree() if deg > 0}
            graph = graph.subgraph(connected).copy()

        return graph

    def compute_communities(self, graph: nx.MultiDiGraph) -> dict[str, int]:
        if graph.number_of_nodes() == 0:
            return {}
        undirected = nx.Graph()
        for n in graph.nodes():
            undirected.add_node(n)
        for u, v in graph.edges():
            if u != v:
                undirected.add_edge(u, v)
        communities: dict[str, int] = {}
        try:
            comms = list(nx.community.greedy_modularity_communities(undirected))
        except Exception:
            comms = list(nx.connected_components(undirected))
        for idx, comp in enumerate(comms):
            for node_id in comp:
                communities[node_id] = idx
        return communities

    def get_graph_view(
        self,
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        search: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 120,
    ) -> dict[str, Any]:
        graph = self.build_networkx_graph(entity_types, relation_types, start_date, end_date, search)
        communities = self.compute_communities(graph)

        sorted_nodes = sorted(
            graph.nodes(data=True),
            key=lambda item: graph.degree(item[0]),
            reverse=True,
        )[:limit]
        kept_ids = {node_id for node_id, _ in sorted_nodes}

        nodes = []
        for node_id, data in sorted_nodes:
            nodes.append(
                {
                    "id": node_id,
                    "label": data["name"],
                    "type": data["type"],
                    "properties": {
                        "aliases": data.get("aliases", []),
                        "confidence": data.get("confidence", 0.85),
                        "source_count": len(data.get("source_ids", [])),
                        "first_seen": data.get("first_seen"),
                        "last_seen": data.get("last_seen"),
                    },
                    "community": communities.get(node_id, 0),
                    "degree": graph.degree(node_id),
                }
            )

        edges = []
        for u, v, _, data in graph.edges(keys=True, data=True):
            if u in kept_ids and v in kept_ids:
                edges.append(
                    {
                        "id": data["id"],
                        "source": u,
                        "target": v,
                        "relation": data["relation"],
                        "timestamp": data.get("timestamp"),
                        "valid_from": data.get("valid_from") or data.get("timestamp"),
                        "source_id": data.get("source_id"),
                        "evidence": data.get("evidence"),
                        "confidence": data.get("confidence", 0.8),
                        "uncertain": data.get("uncertain", False),
                    }
                )

        edges.sort(key=lambda e: e.get("timestamp") or "")
        return {"nodes": nodes, "edges": edges}

    def get_node_neighborhood(self, node_id: str, limit: int = 40) -> dict[str, Any] | None:
        ent = self.entities.get(node_id)
        if not ent:
            for key, candidate in self.entities.items():
                if candidate["name"].lower() == node_id.lower():
                    node_id = key
                    ent = candidate
                    break
        if not ent:
            return None

        connected_rels = [
            rel
            for rel in self.relationships.values()
            if rel["source"] == node_id or rel["target"] == node_id
        ]
        connected_rels.sort(key=lambda r: r.get("timestamp") or "")
        connected_rels = connected_rels[:limit]

        source_ids = set(ent.get("source_ids", []))
        for rel in connected_rels:
            if rel.get("source_id"):
                source_ids.add(rel["source_id"])

        sources = [self.sources[sid] for sid in source_ids if sid in self.sources]
        sources.sort(key=lambda s: s.get("timestamp") or "")

        neighbor_ids = {node_id}
        for rel in connected_rels:
            neighbor_ids.add(rel["source"])
            neighbor_ids.add(rel["target"])

        neighbors = [self.entities[nid] for nid in neighbor_ids if nid in self.entities]
        return {
            "node": ent,
            "relationships": connected_rels,
            "neighbors": neighbors,
            "sources": sources,
        }

    def search_temporal(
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
        ent_low = [e.lower() for e in (entities or []) if e]
        rel_set = set(relation_types or [])
        term_low = [t.lower() for t in (terms or []) if t]
        topic_low = [t.lower() for t in (topic_terms or []) if t]
        has_subject_terms = bool(ent_low or (topic_low if topic_terms is not None else term_low))
        src_type_set = {s.lower() for s in (source_types or []) if s}

        matched_source_scores: dict[str, tuple[int, list[str]]] = {}
        subject_hit_sids: set[str] = set()

        for rel in self.relationships.values():
            ts = rel.get("timestamp") or ""
            if start_date and ts and ts < start_date:
                continue
            if end_date and ts and ts > end_date:
                continue
            sid = rel.get("source_id")
            src_record = self.sources.get(sid or "", {})
            if src_type_set and str(src_record.get("source_type", "")).lower() not in src_type_set:
                continue

            src_name = rel["source_name"].lower()
            tgt_name = rel["target_name"].lower()
            score = 0
            reasons = []

            if ent_low and any(e in src_name or e in tgt_name or src_name in e or tgt_name in e for e in ent_low):
                score += 5
                reasons.append(f"Graph match: {rel['source_name']} -[{rel['relation']}]-> {rel['target_name']}")
                if sid:
                    subject_hit_sids.add(sid)
            if rel_set and rel["relation"] in rel_set:
                score += 2
                reasons.append(f"Relation intent: {rel['relation']}")

            # If query has NO explicit entities/subject terms (e.g. pure date-range or point-in-time query), match within window
            if not has_subject_terms and (start_date or end_date or rel_set):
                if not rel_set or rel["relation"] in rel_set:
                    score += 2
                    reasons.append(f"Temporal match: {rel['relation']} @ {ts[:10]}")

            if score > 0 and sid:
                prev_score, prev_reasons = matched_source_scores.get(sid, (0, []))
                matched_source_scores[sid] = (prev_score + score, prev_reasons + reasons)

        for sid, src in self.sources.items():
            ts = src.get("timestamp") or ""
            if start_date and ts and ts < start_date:
                continue
            if end_date and ts and ts > end_date:
                continue
            if src_type_set and str(src.get("source_type", "")).lower() not in src_type_set:
                continue

            text_low = " ".join(
                [
                    str(src.get("source_id") or ""),
                    str(src.get("source_type") or ""),
                    str(src.get("source_name") or ""),
                    str(src.get("original_ref") or ""),
                    str(src.get("text") or ""),
                ]
            ).lower()
            meta_str = json.dumps(src.get("metadata", {})).lower()
            ent_names = [e.lower() for e in src.get("entities", [])]
            score = 0
            reasons: list[str] = []

            for e in ent_low:
                if e in ent_names or e in text_low:
                    score += 3
                    reasons.append(f"Entity match: {e}")
                    subject_hit_sids.add(sid)

            for tt in topic_low:
                if tt in text_low or tt in meta_str or any(tt in en for en in ent_names):
                    score += 4
                    reasons.append(f"Topic match: {tt}")
                    subject_hit_sids.add(sid)

            for t in term_low:
                if t in text_low or t in meta_str or any(t in en for en in ent_names):
                    score += 1
                    reasons.append(f"Keyword match: {t}")

            if not has_subject_terms and (start_date or end_date) and not rel_set:
                score += 1
                reasons.append(f"Time-window record ({ts[:10]})")

            if score > 0:
                prev_score, prev_reasons = matched_source_scores.get(sid, (0, []))
                matched_source_scores[sid] = (prev_score + score, list(dict.fromkeys(prev_reasons + reasons)))

        if (ent_low or topic_low) and not subject_hit_sids:
            matched_source_scores.clear()

        ranked_sids = sorted(
            matched_source_scores.keys(),
            key=lambda sid: (-matched_source_scores[sid][0], self.sources[sid].get("timestamp", "")),
        )[:limit]

        evidence_rows = []
        kept_sid_set = set(ranked_sids)
        for sid in ranked_sids:
            src = self.sources[sid]
            rels_for_sid = [
                r for r in self.relationships.values() if r.get("source_id") == sid and r["target_type"] != "Date"
            ]
            _, reasons = matched_source_scores[sid]
            evidence_rows.append(
                {
                    "source_id": sid,
                    "source_type": src.get("source_type", "document"),
                    "source_name": src.get("source_name") or str(src.get("source_type", "document")).upper(),
                    "original_ref": src.get("original_ref") or sid,
                    "timestamp": src.get("timestamp", ""),
                    "text": src.get("text", ""),
                    "author": src.get("author"),
                    "team": src.get("team"),
                    "entities": src.get("entities", []),
                    "relationships": rels_for_sid,
                    "relevance_reason": "; ".join(dict.fromkeys(reasons[:3])),
                    "metadata": src.get("metadata", {}),
                }
            )

        evidence_rows.sort(key=lambda item: item.get("timestamp") or "")

        sub_edges = [
            r
            for r in self.relationships.values()
            if r.get("source_id") in kept_sid_set and r["target_type"] != "Date"
        ]
        sub_node_ids: set[str] = set()
        for r in sub_edges:
            sub_node_ids.add(r["source"])
            sub_node_ids.add(r["target"])

        sub_nodes = [
            {
                "id": nid,
                "label": self.entities[nid]["name"],
                "type": self.entities[nid]["type"],
                "properties": {"source_count": len(self.entities[nid].get("source_ids", []))},
                "highlighted": True,
            }
            for nid in sub_node_ids
            if nid in self.entities
        ]
        formatted_edges = [
            {
                "id": r["id"],
                "source": r["source"],
                "target": r["target"],
                "relation": r["relation"],
                "timestamp": r.get("timestamp"),
                "valid_from": r.get("valid_from") or r.get("timestamp"),
                "source_id": r.get("source_id"),
                "evidence": r.get("evidence"),
                "confidence": r.get("confidence", 0.8),
                "uncertain": r.get("uncertain", False),
                "highlighted": True,
            }
            for r in sub_edges
        ]
        return {
            "evidence": evidence_rows,
            "subgraph": {
                "nodes": sub_nodes,
                "edges": formatted_edges,
                "highlighted_node_ids": [n["id"] for n in sub_nodes],
                "highlighted_edge_ids": [e["id"] for e in formatted_edges],
            },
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
        items: list[dict[str, Any]] = []
        person_low = person.lower().strip() if person else None
        tech_low = technology.lower().strip() if technology else None
        event_low = event_type.lower().strip() if event_type else None
        src_low = source_type.lower().strip() if source_type else None
        search_low = search.lower().strip() if search else None

        rels_by_source: dict[str, list[dict[str, Any]]] = {}
        for rel in self.relationships.values():
            rels_by_source.setdefault(rel["source_id"], []).append(rel)

        for sid, src in self.sources.items():
            ts = src.get("timestamp") or ""
            if start_date and ts and ts < start_date:
                continue
            if end_date and ts and ts > end_date:
                continue
            if src_low and str(src.get("source_type", "")).lower() != src_low:
                continue

            src_rels = [r for r in rels_by_source.get(sid, []) if r["target_type"] != "Date"]
            ent_names = src.get("entities", [])
            people_involved = sorted(
                {r["source_name"] for r in src_rels if r["source_type"] == "Person"}
                | ({src["author"]} if src.get("author") else set())
            )
            techs_involved = sorted(
                {r["target_name"] for r in src_rels if r["target_type"] == "Technology"}
                | {r["source_name"] for r in src_rels if r["source_type"] == "Technology"}
            )
            decisions_involved = src.get("decisions", [])
            events_involved = src.get("events", [])
            inferred_event_type = (
                src_rels[0]["relation"] if src_rels else ("DECISION" if decisions_involved else "DISCUSSION")
            )

            if person_low and not any(person_low in p.lower() for p in people_involved):
                continue
            if tech_low and not any(tech_low in t.lower() for t in techs_involved + ent_names):
                continue
            if event_low and event_low not in inferred_event_type.lower() and not any(
                event_low in ev.lower() for ev in events_involved
            ):
                continue
            if search_low:
                blob = f"{src.get('text', '')} {' '.join(ent_names)} {sid} {src.get('original_ref', '')}".lower()
                if search_low not in blob:
                    continue

            items.append(
                {
                    "source_id": sid,
                    "source_type": src.get("source_type", "document"),
                    "source_name": src.get("source_name") or str(src.get("source_type", "document")).upper(),
                    "original_ref": src.get("original_ref") or sid,
                    "synthetic": bool(src.get("synthetic", False)),
                    "timestamp": ts,
                    "title": src.get("title") or f"{src.get('source_type', '').upper()} · {sid}",
                    "text": src.get("text", ""),
                    "author": src.get("author"),
                    "team": src.get("team"),
                    "event_type": inferred_event_type,
                    "people": people_involved,
                    "technologies": techs_involved,
                    "decisions": decisions_involved,
                    "events": events_involved,
                    "entities": ent_names,
                    "relationships": src_rels,
                    "metadata": src.get("metadata", {}),
                }
            )

        items.sort(key=lambda item: item.get("timestamp") or "")
        return items[:limit]

    def get_analytics(self) -> dict[str, Any]:
        entity_by_type: dict[str, int] = {}
        for ent in self.entities.values():
            t = ent["type"]
            entity_by_type[t] = entity_by_type.get(t, 0) + 1

        rel_by_type: dict[str, int] = {}
        for rel in self.relationships.values():
            rt = rel["relation"]
            rel_by_type[rt] = rel_by_type.get(rt, 0) + 1

        source_by_type: dict[str, int] = {}
        monthly_counts: dict[str, int] = {}
        event_count = entity_by_type.get("Event", 0) + entity_by_type.get("Decision", 0)

        for src in self.sources.values():
            st = src.get("source_type", "document")
            source_by_type[st] = source_by_type.get(st, 0) + 1
            ts = src.get("timestamp") or ""
            if len(ts) >= 7:
                month = ts[:7]
                monthly_counts[month] = monthly_counts.get(month, 0) + 1

        graph = self.build_networkx_graph()
        communities = self.compute_communities(graph)
        community_groups: dict[int, list[str]] = {}
        for nid, cid in communities.items():
            if nid in self.entities:
                community_groups.setdefault(cid, []).append(self.entities[nid]["name"])

        synthetic_count = sum(1 for src in self.sources.values() if src.get("synthetic"))
        return {
            "totals": {
                "source_records": len(self.sources),
                "synthetic_records": synthetic_count,
                "extracted_entities": len(self.entities),
                "graph_relationships": len(self.relationships),
                "historical_events": event_count or len(self.sources),
                "communities": len(community_groups),
            },
            "entities_by_type": entity_by_type,
            "relationships_by_type": rel_by_type,
            "sources_by_type": source_by_type,
            "monthly_activity": [
                {"month": m, "count": monthly_counts[m]} for m in sorted(monthly_counts.keys())
            ],
            "communities": [
                {"community_id": cid, "size": len(members), "members": sorted(members)[:10]}
                for cid, members in sorted(community_groups.items(), key=lambda x: len(x[1]), reverse=True)
            ],
            "recent_ingestions": list(reversed(self.ingestion_runs[-10:])),
            "latest_investigations": list(reversed(self.recent_investigations[-10:])),
        }
