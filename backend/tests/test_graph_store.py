from __future__ import annotations

import pytest

from app.extraction.extractor import extract_structured_record
from app.graph.neo4j_store import GraphStore
from app.graph.schema import validate_entity_label, validate_relation_type


class _FakeResult:
    def __init__(self, rows=None):
        self._rows = rows or []

    def __iter__(self):
        return iter(self._rows)

    def single(self):
        return self._rows[0] if self._rows else None


class _FakeSession:
    def __init__(self, calls_log):
        self.calls_log = calls_log

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def run(self, query, **params):
        self.calls_log.append((query, params))
        if "RETURN count(" in query:
            return _FakeResult([{"c": 3}])
        if "RETURN s.id AS id" in query:
            return _FakeResult([])
        return _FakeResult([])


class _FakeDriver:
    def __init__(self):
        self.calls = []
        self.closed = False

    def session(self):
        return _FakeSession(self.calls)

    def close(self):
        self.closed = True


def test_schema_allowlist_blocks_cypher_injection():
    assert validate_entity_label("Person") == "Person"
    assert validate_relation_type("ADVOCATED_FOR") == "ADVOCATED_FOR"
    with pytest.raises(ValueError):
        validate_entity_label("Person) DETACH DELETE (n")
    with pytest.raises(ValueError):
        validate_relation_type("HACKED]->(x) DETACH DELETE (x")


def test_graph_store_parameterized_neo4j_writes(tmp_path):
    fake_driver = _FakeDriver()
    store = GraphStore(storage_dir=str(tmp_path), driver=fake_driver)
    assert store.available is True
    # Schema creation ran
    assert any("CREATE CONSTRAINT" in q for q, _ in fake_driver.calls)

    extraction = extract_structured_record(
        {
            "id": "slack-002",
            "source": "slack",
            "timestamp": "2023-03-04T09:30:00Z",
            "author": "Bob",
            "text": "Bob proposed evaluating GCP as an alternative to AWS.",
        },
        mode="heuristic",
    )
    ok = store.write_extraction(extraction)
    assert ok is True
    # Check parameterized writes used $source_id and MERGE
    write_queries = [q for q, p in fake_driver.calls if "MERGE" in q]
    assert len(write_queries) >= 3
    assert any(p.get("source_id") == "slack-002" for _, p in fake_driver.calls)
    assert any("r.valid_from = datetime($timestamp)" in q for q, _ in fake_driver.calls)

    # Idempotent re-write still runs parameterized MERGE
    assert store.write_extraction(extraction) is True

    # Test decision anchor & investigation Neo4j persistence Cypher execution
    anchors = store.get_decision_anchors()
    assert isinstance(anchors, list)
    assert any("MATCH (a:Entity)-[r:DECIDED]->(b:Entity)" in q for q, _ in fake_driver.calls)

    store.record_investigation(
        {
            "session_id": "chat-1",
            "question": "Why GCP?",
            "evidence_count": 3,
            "synthesis_mode": "ollama",
            "graph_available": True,
            "timestamp": "2024-01-01T00:00:00Z",
        }
    )
    assert any("CREATE (i:Investigation" in q for q, _ in fake_driver.calls)
    _ = store.get_analytics()
    assert any("MATCH (r:IngestionRun)" in q for q, _ in fake_driver.calls)
    assert any("MATCH (i:Investigation)" in q for q, _ in fake_driver.calls)

    store.close()
    assert fake_driver.closed is True


def test_local_demo_graph_store_filters_and_analytics(tmp_path):
    # Force offline Neo4j via unreachable port/invalid URI
    store = GraphStore(uri="bolt://127.0.0.1:59999", storage_dir=str(tmp_path))
    assert store.available is False
    assert store.connection_error is not None
    # Secret must never appear in connection_error
    assert "chronograph_dev_password" not in store.connection_error

    rec1 = extract_structured_record(
        {
            "id": "slack-001",
            "source": "slack",
            "timestamp": "2023-01-12T10:00:00Z",
            "author": "Alice",
            "text": "Alice raised concerns about rising AWS infrastructure costs.",
        },
        mode="heuristic",
    )
    rec2 = extract_structured_record(
        {
            "id": "github-pr-031",
            "source": "github",
            "timestamp": "2023-09-10T12:20:00Z",
            "author": "Chen",
            "text": "Chen implemented the first GCP deployment changes and merged the PR.",
        },
        mode="heuristic",
    )
    store.write_extraction(rec1)
    store.write_extraction(rec2)

    timeline_jan = store.get_timeline(start_date="2023-01-01T00:00:00Z", end_date="2023-02-01T00:00:00Z")
    assert len(timeline_jan) == 1
    assert timeline_jan[0]["source_id"] == "slack-001"

    graph_view = store.get_graph_view(search="GCP")
    assert any(n["label"] == "GCP" for n in graph_view["nodes"])

    analytics = store.get_analytics()
    assert analytics["totals"]["source_records"] == 2
    assert analytics["totals"]["extracted_entities"] >= 3


def test_neo4j_query_temporal_rejects_relation_only_hits_when_topic_absent(tmp_path):
    class _OutOfScopeSession(_FakeSession):
        def run(self, query, **params):
            self.calls_log.append((query, params))
            if "RETURN s.id AS source_id" in query:
                # Simulate Neo4j returning a DECIDED-only row where ent_hits=0 and topic_hits=0
                return _FakeResult(
                    [
                        {
                            "source_id": "jira-270",
                            "source_type": "jira",
                            "source_name": "Jira",
                            "original_ref": "DEC-2023-08",
                            "timestamp": "2023-08-28T09:00:00Z",
                            "text": "Architecture Review Board decided to migrate Payments API from AWS to GCP.",
                            "author": "Maya",
                            "team": "Architecture Review Board",
                            "metadata_json": "{}",
                            "entities": ["AWS", "GCP"],
                            "ent_hits": 0,
                            "topic_hits": 0,
                            "score": 2,
                        }
                    ]
                )
            return super().run(query, **params)

    class _OutOfScopeDriver(_FakeDriver):
        def session(self):
            return _OutOfScopeSession(self.calls)

    driver = _OutOfScopeDriver()
    store = GraphStore(storage_dir=str(tmp_path), driver=driver)
    res = store.query_temporal(
        entities=[],
        relation_types=["DECIDED"],
        terms=["approved", "quantum", "computing", "budget"],
        topic_terms=["quantum", "computing", "budget"],
    )
    assert res["evidence"] == []
    assert res["subgraph"]["nodes"] == []
    assert res["subgraph"]["edges"] == []
    store.close()


def test_neo4j_transactional_unwind_writes_skip_local_mirror_and_handle_failure(tmp_path):
    class _TxSession(_FakeSession):
        def __init__(self, calls_log, exec_calls, fail=False):
            super().__init__(calls_log)
            self.exec_calls = exec_calls
            self.fail = fail

        def execute_write(self, fn, *args, **kwargs):
            self.exec_calls.append(fn.__name__)
            if self.fail:
                raise RuntimeError("simulated Neo4j write transaction failure")
            return fn(self, *args, **kwargs)

    class _TxDriver(_FakeDriver):
        def __init__(self):
            super().__init__()
            self.exec_calls = []
            self.fail_next = False

        def session(self):
            return _TxSession(self.calls, self.exec_calls, fail=self.fail_next)

    driver = _TxDriver()
    store = GraphStore(storage_dir=str(tmp_path), driver=driver)

    extraction = extract_structured_record(
        {
            "id": "slack-tx-1",
            "source": "slack",
            "timestamp": "2023-03-04T09:30:00Z",
            "author": "Bob",
            "text": "Bob proposed evaluating GCP and Kubernetes instead of AWS.",
        },
        mode="heuristic",
    )
    assert store.write_extraction(extraction) is True
    assert "_tx_write_extraction" in driver.exec_calls
    unwind_queries = [(q, p) for q, p in driver.calls if "UNWIND $rows AS row" in q]
    assert len(unwind_queries) >= 2
    assert any(len(p["rows"]) >= 2 for _, p in unwind_queries)
    # Neo4j active backend must NOT eagerly mirror state to local JSON file
    assert not (tmp_path / "graph_state.json").exists()

    # Upsert with replace_source_edges=True cleans old source edges inside the transaction
    driver.calls.clear()
    assert store.write_extraction(extraction, replace_source_edges=True) is True
    assert any("DELETE r" in q and p.get("source_id") == "slack-tx-1" for q, p in driver.calls)

    # Transaction failure propagates cleanly without falling back to local_store write
    driver.fail_next = True
    with pytest.raises(RuntimeError, match="write transaction failure"):
        store.write_extraction(extraction)
    assert not (tmp_path / "graph_state.json").exists()
    store.close()


def test_neo4j_get_node_neighborhood_returns_neighbors(tmp_path):
    class _NeighborhoodSession(_FakeSession):
        def run(self, query, **params):
            self.calls_log.append((query, params))
            if "RETURN e.canonical_key AS id, e.name AS name" in query:
                return _FakeResult(
                    [{"id": "Technology:gcp", "name": "GCP", "type": "Technology", "confidence": 0.9, "first_seen": "2023-03-04T09:30:00Z", "last_seen": "2023-08-28T09:00:00Z"}]
                )
            if "MATCH (a:Entity)-[r]->(b:Entity)" in query:
                return _FakeResult(
                    [
                        {
                            "source": "Person:bob",
                            "source_name": "Bob",
                            "source_type": "Person",
                            "relation": "PROPOSED",
                            "target": "Technology:gcp",
                            "target_name": "GCP",
                            "target_type": "Technology",
                            "timestamp": "2023-03-04T09:30:00Z",
                            "source_id": "slack-002",
                            "evidence": "Bob proposed evaluating GCP.",
                            "confidence": 0.9,
                            "uncertain": False,
                        }
                    ]
                )
            if "MATCH (s:Source)-[:MENTIONS]->(e:Entity" in query:
                return _FakeResult([{"source_id": "slack-002", "source_type": "slack", "source_name": "Slack", "original_ref": "slack-002", "timestamp": "2023-03-04T09:30:00Z", "text": "Bob proposed evaluating GCP.", "author": "Bob", "team": None}])
            if "WHERE e.canonical_key IN $neighbor_ids" in query or "e.canonical_key IN $neighbor_ids" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                assert "Person:bob" in params["neighbor_ids"]
                return _FakeResult(
                    [
                        {"id": "Person:bob", "name": "Bob", "type": "Person", "confidence": 0.9, "first_seen": "2023-03-04T09:30:00Z", "last_seen": "2023-03-04T09:30:00Z"},
                        {"id": "Technology:gcp", "name": "GCP", "type": "Technology", "confidence": 0.9, "first_seen": "2023-03-04T09:30:00Z", "last_seen": "2023-08-28T09:00:00Z"},
                    ]
                )
            return _FakeResult([])

    class _NeighborhoodDriver(_FakeDriver):
        def session(self):
            return _NeighborhoodSession(self.calls)

    store = GraphStore(storage_dir=str(tmp_path), driver=_NeighborhoodDriver())
    detail = store.get_node_neighborhood("Technology:gcp")
    assert detail is not None
    assert len(detail["neighbors"]) == 2
    assert {n["id"] for n in detail["neighbors"]} == {"Person:bob", "Technology:gcp"}
    store.close()


def test_neo4j_staged_lifecycle_single_tx_and_completed_filter(tmp_path):
    class _LifecycleSession(_FakeSession):
        def __init__(self, calls_log, exec_calls, state_store, fail_write=False):
            super().__init__(calls_log)
            self.exec_calls = exec_calls
            self.state_store = state_store
            self.fail_write = fail_write

        def execute_write(self, fn, *args, **kwargs):
            self.exec_calls.append(fn.__name__)
            if self.fail_write:
                raise RuntimeError("simulated Neo4j tx failure")
            return fn(self, *args, **kwargs)

        def run(self, query, **params):
            self.calls_log.append((query, params))
            if "coalesce(s.ingestion_status, 'completed') = 'completed'" in query and "RETURN s.id AS id" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                return _FakeResult(
                    [
                        {"id": sid, "content_hash": s.get("content_hash", "")}
                        for sid, s in self.state_store["sources"].items()
                        if s.get("ingestion_status", "completed") == "completed"
                    ]
                )
            if "OPTIONAL MATCH (s:Source {scoped_id: $scoped_source_id})" in query and "st.status AS st_status" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                sid = params["source_id"]
                src = self.state_store["sources"].get(sid)
                st = self.state_store["states"].get(sid)
                return _FakeResult(
                    [
                        {
                            "src_completed": src is not None and src.get("ingestion_status", "completed") == "completed",
                            "prev_hash": (src or {}).get("content_hash", ""),
                            "st_status": (st or {}).get("status"),
                            "st_hash": (st or {}).get("content_hash", ""),
                            "attempt_count": (st or {}).get("attempt_count", 0),
                            "st_run_id": (st or {}).get("run_id", ""),
                            "st_dataset_name": (st or {}).get("dataset_name", ""),
                            "st_runtime_id": (st or {}).get("runtime_id", ""),
                            "started_at": (st or {}).get("started_at"),
                            "completed_at": (st or {}).get("completed_at"),
                        }
                    ]
                )
            if "MERGE (st:IngestionState {scoped_source_id: row.scoped_source_id})" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                for row in params["rows"]:
                    sid = row["source_id"]
                    prev = self.state_store["states"].get(sid, {})
                    self.state_store["states"][sid] = {
                        "source_id": sid,
                        "org_id": params["org_id"],
                        "workspace_id": params["workspace_id"],
                        "content_hash": row["content_hash"],
                        "status": "pending",
                        "attempt_count": prev.get("attempt_count", 0),
                        "payload_json": row["payload_json"],
                    }
                return _FakeResult([])
            if "MERGE (st:IngestionState {scoped_source_id: $scoped_source_id})" in query and "st.status = 'processing'" in query:
                sid = params["source_id"]
                self.state_store["states"][sid] = {
                    "source_id": sid,
                    "org_id": params["org_id"],
                    "workspace_id": params["workspace_id"],
                    "content_hash": params["content_hash"],
                    "status": "processing",
                    "attempt_count": params["attempt_count"],
                    "payload_json": params["payload_json"],
                    "runtime_id": params["runtime_id"],
                }
                return _FakeResult([])
            if "SET st.source_id = $source_id" in query and "st.status = 'failed'" in query:
                sid = params["source_id"]
                prev = self.state_store["states"].get(sid, {})
                failed_state = {
                    "source_id": sid,
                    "org_id": params["org_id"],
                    "workspace_id": params["workspace_id"],
                    "content_hash": params["content_hash"],
                    "status": "failed",
                    "run_id": params["run_id"],
                    "dataset_name": params["dataset_name"],
                    "runtime_id": params["runtime_id"],
                    "attempt_count": max(1, prev.get("attempt_count", 0)),
                    "last_error": params["error"],
                    "payload_json": params["payload_json"] or prev.get("payload_json"),
                    "updated_at": params["now"],
                    "started_at": prev.get("started_at") or params["now"],
                    "completed_at": None,
                }
                self.state_store["states"][sid] = failed_state
                return _FakeResult([failed_state])
            if "MERGE (s:Source {scoped_id: $scoped_source_id})" in query:
                sid = params["source_id"]
                self.state_store["sources"][sid] = {
                    "id": sid,
                    "org_id": params["org_id"],
                    "workspace_id": params["workspace_id"],
                    "content_hash": params["content_hash"],
                    "ingestion_status": "completed" if params["mark_completed"] else "pending",
                }
                return _FakeResult([])
            if "OPTIONAL MATCH (st:IngestionState {scoped_source_id: $scoped_source_id})" in query and "SET st.status = 'completed'" in query:
                sid = params["source_id"]
                if sid in self.state_store["states"]:
                    self.state_store["states"][sid]["status"] = "completed"
                    self.state_store["states"][sid]["payload_json"] = None
                return _FakeResult([])
            return _FakeResult([])

    class _LifecycleDriver(_FakeDriver):
        def __init__(self):
            super().__init__()
            self.exec_calls = []
            self.fail_next = False
            self.state_store = {"sources": {}, "states": {}}

        def session(self):
            return _LifecycleSession(
                self.calls,
                self.exec_calls,
                self.state_store,
                fail_write=self.fail_next,
            )

    driver = _LifecycleDriver()
    store = GraphStore(storage_dir=str(tmp_path), driver=driver)
    rec = {
        "id": "neo4j-stage-1",
        "source": "slack",
        "source_name": "Slack",
        "original_ref": "neo4j-stage-1",
        "synthetic": False,
        "timestamp": "2023-05-01T10:00:00Z",
        "text": "Alice proposed adopting GCP Kubernetes.",
        "author": "Alice",
        "team": "Platform",
        "content_hash": "hash-neo4j-1",
        "metadata": {},
    }

    store.stage_pending_records([rec], run_id="run-n1", dataset_name="neo4j_test", runtime_id="rt-1")
    should, is_upd, st = store.begin_record_ingestion(
        rec, run_id="run-n1", dataset_name="neo4j_test", runtime_id="rt-1"
    )
    assert should is True
    assert is_upd is False
    assert st["status"] == "processing"
    # Before commit, get_seen_id_hashes() does not include neo4j-stage-1
    assert "neo4j-stage-1" not in store.get_seen_id_hashes()

    # Simulate failure before write_extraction -> mark_record_failed does NOT create :Source
    failed = store.mark_record_failed(
        "neo4j-stage-1",
        content_hash="hash-neo4j-1",
        run_id="run-n1",
        dataset_name="neo4j_test",
        error="extract failure",
        payload=rec,
        runtime_id="rt-1",
    )
    assert failed["status"] == "failed"
    assert "neo4j-stage-1" not in driver.state_store["sources"]

    # Retry succeeds and commits :Source + completion state atomically inside _tx_write_extraction
    should2, _, _ = store.begin_record_ingestion(
        rec, run_id="run-n2", dataset_name="neo4j_test", runtime_id="rt-1"
    )
    assert should2 is True
    extraction = extract_structured_record(rec, mode="heuristic")
    assert store.write_extraction(extraction, source_record=rec, mark_completed=True) is True
    assert store.get_seen_id_hashes() == {"neo4j-stage-1": "hash-neo4j-1"}
    assert driver.state_store["states"]["neo4j-stage-1"]["status"] == "completed"
    assert driver.state_store["states"]["neo4j-stage-1"]["payload_json"] is None
    store.close()


def test_neo4j_temporal_queries_node_pruning_and_multihop_params(tmp_path):
    class _TemporalParitySession(_FakeSession):
        def run(self, query, **params):
            self.calls_log.append((query, params))
            if "RETURN b.name AS label" in query and "DECIDED" in query:
                # Simulate as_of filtering in Cypher on DECIDED anchors
                cutoff = params.get("as_of")
                all_anchors = [
                    {"label": "Adopt GCP", "timestamp": "2023-08-28T09:00:00Z", "source_id": "jira-270"}
                ]
                if cutoff:
                    all_anchors = [a for a in all_anchors if a["timestamp"] <= cutoff]
                return _FakeResult(all_anchors)
            if "MATCH (s:Source)-[:MENTIONS]->(e:Entity {scoped_canonical_key: $scoped_id})" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                return _FakeResult([{"source_id": "src-hist", "source_type": "slack", "source_name": "Slack", "original_ref": "src-hist", "timestamp": "2023-03-01T10:00:00Z", "text": "Alice discussed Kubernetes.", "author": "Alice", "team": None}])
            if "RETURN s.id AS source_id" in query:
                return _FakeResult(
                    [
                        {
                            "source_id": "src-hist",
                            "source_type": "slack",
                            "source_name": "Slack",
                            "original_ref": "src-hist",
                            "timestamp": "2023-03-01T10:00:00Z",
                            "text": "Alice discussed SoloTech.",
                            "author": "Alice",
                            "team": None,
                            "metadata_json": "{}",
                            "entities": ["Alice", "SoloTech"],
                            "mentioned_nodes": [
                                {"id": "Person:alice", "label": "Alice", "type": "Person", "first_seen": "2023-03-01T10:00:00Z", "last_seen": "2023-03-01T10:00:00Z"},
                                {"id": "Technology:solotech", "label": "SoloTech", "type": "Technology", "first_seen": "2023-03-01T10:00:00Z", "last_seen": "2023-03-01T10:00:00Z"},
                                {"id": "Technology:futuretech", "label": "FutureTech", "type": "Technology", "first_seen": "2024-02-01T10:00:00Z", "last_seen": "2024-02-01T10:00:00Z"},
                            ],
                            "ent_hits": 1,
                            "topic_hits": 0,
                            "score": 5,
                        }
                    ]
                )
            if "MATCH (a:Entity)-[r]->(b:Entity)" in query and "r.source_id IN $source_ids" in query:
                return _FakeResult([])
            if "MATCH (e:Entity)" in query and "e.canonical_key = $node_id" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                return _FakeResult([{"id": "Person:alice", "name": "Alice", "type": "Person", "confidence": 0.9, "first_seen": "2023-03-01T10:00:00Z", "last_seen": "2023-03-01T10:00:00Z"}])
            if "MATCH (a:Entity)-[r]->(b:Entity)" in query and "a.canonical_key IN $frontier" in query:
                frontier = params.get("frontier") or []
                if "Person:alice" in frontier:
                    return _FakeResult(
                        [
                            {
                                "source": "Person:alice",
                                "source_name": "Alice",
                                "source_type": "Person",
                                "relation": "PROPOSED",
                                "target": "Technology:kubernetes",
                                "target_name": "Kubernetes",
                                "target_type": "Technology",
                                "timestamp": "2023-03-01T10:00:00Z",
                                "source_id": "src-1",
                                "evidence": "proposed",
                                "confidence": 0.9,
                                "uncertain": False,
                            }
                        ]
                    )
                if "Technology:kubernetes" in frontier:
                    return _FakeResult(
                        [
                            {
                                "source": "Technology:kubernetes",
                                "source_name": "Kubernetes",
                                "source_type": "Technology",
                                "relation": "DEPENDS_ON",
                                "target": "Technology:prometheus",
                                "target_name": "Prometheus",
                                "target_type": "Technology",
                                "timestamp": "2023-04-01T10:00:00Z",
                                "source_id": "src-2",
                                "evidence": "depends on",
                                "confidence": 0.9,
                                "uncertain": False,
                            }
                        ]
                    )
                return _FakeResult([])
            if "e.canonical_key IN $neighbor_ids" in query:
                assert params.get("org_id") == "default-org"
                assert params.get("workspace_id") == "default-workspace"
                return _FakeResult(
                    [
                        {"id": nid, "name": nid.split(":", 1)[-1].title(), "type": "Entity", "confidence": 0.9, "first_seen": "2023-03-01T10:00:00Z", "last_seen": "2023-04-01T10:00:00Z"}
                        for nid in params["neighbor_ids"]
                    ]
                )
            return _FakeResult([])

    class _TemporalParityDriver(_FakeDriver):
        def session(self):
            return _TemporalParitySession(self.calls)

    driver = _TemporalParityDriver()
    store = GraphStore(storage_dir=str(tmp_path), driver=driver)

    # 1. Decision anchors respect as_of
    assert store.get_decision_anchors(as_of="2023-06-01") == []
    assert len(store.get_decision_anchors(as_of="2023-09-01")) == 1

    # 2. Isolated historical SoloTech preserved while future-first-seen FutureTech pruned cleanly
    qt = store.query_temporal(entities=["Alice"], end_date="2023-07-01")
    node_ids = {n["id"] for n in qt["subgraph"]["nodes"]}
    assert {"Person:alice", "Technology:solotech"}.issubset(node_ids)
    assert "Technology:futuretech" not in node_ids

    # 3. Bounded multi-hop neighborhood enforces as_of across hops
    nh = store.get_node_neighborhood("Person:alice", as_of="2023-07-01", hops=2)
    assert nh is not None
    assert {n["id"] for n in nh["neighbors"]} == {"Person:alice", "Technology:kubernetes", "Technology:prometheus"}
    assert any(p.get("end_date") == "2023-07-01T23:59:59Z" for _, p in driver.calls if p)

    # 4. Contradictory range raises ValueError cleanly before querying
    with pytest.raises(ValueError, match="Contradictory temporal"):
        store.query_temporal(start_date="2023-09-01", end_date="2023-01-01")
    store.close()


def test_neo4j_driver_pool_limits_query_timeout_and_error_redaction(tmp_path, monkeypatch):
    from unittest.mock import MagicMock
    from neo4j import Query
    from app.graph import neo4j_store as neo_mod

    captured: dict[str, object] = {}
    mock_driver = MagicMock()
    mock_driver.verify_connectivity.return_value = None
    mock_session = MagicMock()
    mock_session.__enter__.return_value = mock_session
    mock_session.__exit__.return_value = False
    mock_session.run.return_value.single.return_value = None
    mock_driver.session.return_value = mock_session

    def _fake_driver(uri: str, *, auth=None, **kwargs):
        captured["uri"] = uri
        captured["auth"] = auth
        captured["kwargs"] = kwargs
        return mock_driver

    monkeypatch.setattr(neo_mod.GraphDatabase, "driver", _fake_driver)

    store = GraphStore(
        uri="bolt://neo4j.internal:7687",
        username="neo4j",
        password="secret_neo_pw_val",
        storage_dir=str(tmp_path),
        max_connection_pool_size=24,
        connection_timeout=2.5,
        connection_acquisition_timeout=4.5,
        max_connection_lifetime=900,
        max_transaction_retry_time=12.0,
        query_timeout_seconds=7.5,
        enforce_query_timeouts=True,
    )
    try:
        assert captured["uri"] == "bolt://neo4j.internal:7687"
        assert captured["kwargs"]["max_connection_pool_size"] == 24
        assert captured["kwargs"]["connection_timeout"] == 2.5
        assert captured["kwargs"]["connection_acquisition_timeout"] == 4.5
        assert captured["kwargs"]["max_connection_lifetime"] == 900
        assert captured["kwargs"]["max_transaction_retry_time"] == 12.0

        # Timed session wraps read Cypher strings in Query(..., timeout=7.5)
        mock_session.run.reset_mock()
        with store._open_session() as sess:
            sess.run("MATCH (n:Source) RETURN count(n) AS c", org_id="org-1")
            called_stmt = mock_session.run.call_args.args[0]
            assert isinstance(called_stmt, Query)
            assert called_stmt.timeout == 7.5

            # Managed write transaction wraps callback with unit_of_work timeout=7.5
            mock_session.execute_write.reset_mock()

            def _tx_work(tx):
                return 1

            store._execute_write(sess, _tx_work)
            wrapped_fn = mock_session.execute_write.call_args.args[0]
            assert getattr(wrapped_fn, "timeout", None) == 7.5
    finally:
        store.close()

    # Password is always redacted on connection error
    def _failing_driver(*_args, **_kwargs):
        raise RuntimeError("Auth failed for secret_neo_pw_val")

    monkeypatch.setattr(neo_mod.GraphDatabase, "driver", _failing_driver)
    bad_store = GraphStore(
        uri="bolt://neo4j.internal:7687",
        username="neo4j",
        password="secret_neo_pw_val",
        storage_dir=str(tmp_path),
    )
    assert bad_store.available is False
    assert "secret_neo_pw_val" not in (bad_store.connection_error or "")
