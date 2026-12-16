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
