from __future__ import annotations

from app.temporal_rag.answer import build_citations


def test_build_citations_handles_missing_and_alternate_relationship_keys():
    evidence = [
        {
            "source_id": "slack-001",
            "source_type": "slack",
            "timestamp": "2023-01-12T10:00:00Z",
            "text": "Discussed migrating from PostgreSQL to MongoDB.",
            "relationships": [
                {"source_name": "Alice", "type": "PROPOSED", "target_name": "MongoDB"},
                {"relation": "DECIDED"},  # missing source/target must not raise KeyError
            ],
        },
        {
            "source_id": "jira-188",
            "source_type": "jira",
            "timestamp": "2023-04-03T11:25:00Z",
            "text": "Migration rollout ticket.",
            "relevance_reason": "Matched migration topic",
            "relationships": [
                {"partial": True},
            ],
        },
    ]
    citations = build_citations(evidence)
    assert len(citations) == 2
    assert citations[0].connection == "Alice PROPOSED MongoDB"
    assert citations[1].connection == "Matched migration topic"
