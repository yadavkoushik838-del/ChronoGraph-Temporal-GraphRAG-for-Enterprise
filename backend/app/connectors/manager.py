from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorError, ConnectorStateStore
from app.connectors.github import GitHubConnector
from app.connectors.jira import JiraConnector
from app.connectors.slack import SlackConnector
from app.extraction.ollama_client import OllamaClientManager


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
        saved_target_cursors: dict[str, str] = dict(saved_state.get("target_cursors") or {})
        legacy_cursor = saved_state.get("cursor") if not saved_target_cursors else None
        effective_since = since if since is not None else legacy_cursor
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        try:
            raw_records, next_cursor, next_target_cursors, warnings = conn.fetch_with_target_cursors(
                since=effective_since,
                targets=targets,
                limit=limit,
                target_cursors=None if since is not None else saved_target_cursors,
            )
        except ConnectorError as exc:
            self.state_store.update(
                provider,
                {"last_error": str(exc), "last_attempt_at": now_utc},
            )
            raise

        from app.services.ingestion_service import ingest_records_batch

        res = ingest_records_batch(
            raw_records,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            dataset_name=f"connector_{provider}",
            extraction_mode=extraction_mode,
            allow_content_updates=True,
        )

        merged_cursors = {**saved_target_cursors, **next_target_cursors}
        summary_cursor = (
            next_cursor
            or (max(merged_cursors.values()) if merged_cursors else None)
            or saved_state.get("cursor")
        )
        self.state_store.update(
            provider,
            {
                "last_sync_at": now_utc,
                "cursor": summary_cursor,
                "target_cursors": merged_cursors,
                "last_error": None,
                "last_records_valid": res["records_valid"],
                "last_records_updated": res["records_updated"],
            },
        )

        return {
            "provider": provider,
            "run_id": res["run_id"],
            "records_fetched": len(raw_records),
            "records_valid": res["records_valid"],
            "records_updated": res["records_updated"],
            "records_duplicates": res["records_duplicates"],
            "records_failed": res["records_failed"],
            "records_stored_in_neo4j": res["records_stored_in_neo4j"],
            "entities_extracted": res["entities_extracted"],
            "relationships_extracted": res["relationships_extracted"],
            "cursor_before": effective_since,
            "cursor_after": summary_cursor,
            "target_cursors_after": merged_cursors,
            "demo_mode": not graph_store.available,
            "warnings": warnings,
            "errors": res["errors"],
        }
