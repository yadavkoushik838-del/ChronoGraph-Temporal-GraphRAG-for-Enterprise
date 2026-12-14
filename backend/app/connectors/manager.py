from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorError, ConnectorStateStore
from app.connectors.github import GitHubConnector
from app.connectors.jira import JiraConnector
from app.connectors.slack import SlackConnector
from app.extraction.extractor import extract_structured_record
from app.extraction.ollama_client import OllamaClientManager
from app.ingestion.pipeline import IngestionPipeline


class ConnectorManager:
    """Registry and sync orchestrator for live Slack, GitHub, and Jira enterprise connectors."""

    def __init__(
        self,
        storage_dir: str | None = None,
        connectors: dict[str, BaseConnector] | None = None,
    ):
        self.state_store = ConnectorStateStore(storage_dir or settings.storage_dir)
        self.connectors: dict[str, BaseConnector] = connectors or {
            "slack": SlackConnector(),
            "github": GitHubConnector(),
            "jira": JiraConnector(),
        }

    def get_connector(self, provider: str) -> BaseConnector:
        key = provider.lower().strip()
        if key not in self.connectors:
            raise ValueError(f"Unsupported connector provider: {provider!r}")
        return self.connectors[key]

    def list_statuses(self) -> list[dict[str, Any]]:
        statuses = []
        for name, conn in self.connectors.items():
            statuses.append(conn.get_status(self.state_store.get(name)))
        return statuses

    def test_connector(self, provider: str) -> dict[str, Any]:
        conn = self.get_connector(provider)
        return conn.test_connection()

    def sync_connector(
        self,
        provider: str,
        *,
        graph_store: Any,
        ollama_manager: OllamaClientManager | None = None,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        extraction_mode: str | None = None,
    ) -> dict[str, Any]:
        conn = self.get_connector(provider)
        saved_state = self.state_store.get(provider)
        effective_since = since or saved_state.get("cursor")
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        try:
            raw_records, next_cursor, warnings = conn.fetch_records(
                since=effective_since,
                targets=targets,
                limit=limit,
            )
        except ConnectorError as exc:
            self.state_store.update(
                provider,
                {"last_error": str(exc), "last_attempt_at": now_utc},
            )
            raise

        seen_ids, seen_hashes = graph_store.get_seen_keys()
        pipeline = IngestionPipeline(existing_ids=seen_ids, existing_hashes=seen_hashes)
        batch = pipeline.process_batch(raw_records, dataset_name=f"connector_{provider}")

        stored_neo4j = 0
        entities_count = 0
        relationships_count = 0
        modes_used: set[str] = set()

        for record in batch.normalized_records:
            rec_dict = record.model_dump()
            graph_store.write_source_metadata(rec_dict)
            extraction = extract_structured_record(
                rec_dict,
                mode=extraction_mode,
                ollama_manager=ollama_manager,
            )
            modes_used.add(extraction.extraction_mode)
            entities_count += len(extraction.entities)
            relationships_count += len(extraction.relationships)
            if graph_store.write_extraction(extraction):
                stored_neo4j += 1

        resolved_mode = ", ".join(sorted(modes_used)) if modes_used else (extraction_mode or settings.extraction_mode)
        run_summary = {
            "run_id": batch.run_id,
            "dataset_name": f"connector_{provider}",
            "records_received": batch.records_received,
            "records_valid": batch.records_valid,
            "records_duplicates": batch.records_duplicates,
            "records_failed": batch.records_failed,
            "entities_extracted": entities_count,
            "relationships_extracted": relationships_count,
            "extraction_mode": resolved_mode,
            "started_at": batch.started_at,
            "completed_at": batch.completed_at,
            "neo4j_persisted": graph_store.available,
        }
        graph_store.record_ingestion_run(run_summary)

        self.state_store.update(
            provider,
            {
                "last_sync_at": now_utc,
                "cursor": next_cursor or effective_since,
                "last_error": None,
                "last_records_valid": batch.records_valid,
            },
        )

        return {
            "provider": provider,
            "run_id": batch.run_id,
            "records_fetched": len(raw_records),
            "records_valid": batch.records_valid,
            "records_duplicates": batch.records_duplicates,
            "records_failed": batch.records_failed,
            "records_stored_in_neo4j": stored_neo4j,
            "entities_extracted": entities_count,
            "relationships_extracted": relationships_count,
            "cursor_before": effective_since,
            "cursor_after": next_cursor or effective_since,
            "demo_mode": not graph_store.available,
            "warnings": warnings,
            "errors": [e.model_dump() for e in batch.errors],
        }
