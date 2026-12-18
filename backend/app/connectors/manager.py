from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorError, ConnectorStateStore
from app.connectors.github import GitHubConnector
from app.connectors.jira import JiraConnector
from app.connectors.slack import SlackConnector
from app.extraction.ollama_client import OllamaClientManager


def _resolve_record_target(
    provider: str,
    failed_entry: dict[str, Any],
    raw_records: list[dict[str, Any]],
) -> str | None:
    """Resolve the incremental target cursor key associated with a failed record."""
    idx = failed_entry.get("index")
    raw = (
        raw_records[idx]
        if isinstance(idx, int) and 0 <= idx < len(raw_records) and isinstance(raw_records[idx], dict)
        else {}
    )
    rec = failed_entry.get("record") if isinstance(failed_entry.get("record"), dict) else {}
    meta = rec.get("metadata") if isinstance(rec.get("metadata"), dict) else {}

    if rec.get("target"):
        return str(rec["target"])
    if raw.get("target"):
        return str(raw["target"])

    rid = str(failed_entry.get("record_id") or rec.get("id") or raw.get("id") or "")

    if provider == "github":
        repo = raw.get("repository") or rec.get("repository") or meta.get("repository")
        if repo:
            return str(repo)
    elif provider == "jira":
        issue_key = raw.get("issue_key") or rec.get("issue_key") or meta.get("issue_key")
        if isinstance(issue_key, str) and "-" in issue_key:
            return issue_key.split("-", 1)[0]
    elif provider == "slack":
        ch_id = raw.get("channel_id") or rec.get("channel_id") or meta.get("channel_id")
        if ch_id:
            return str(ch_id)
        if rid.startswith("slack-") and "-" in rid[6:]:
            return rid[6:].rsplit("-", 1)[0]

    return None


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

        failed_entries = list(res.get("failed_records") or [])
        failed_targets: set[str] = set()
        unresolved_failure = False
        for entry in failed_entries:
            target_key = _resolve_record_target(provider, entry, raw_records)
            if target_key:
                failed_targets.add(target_key)
            else:
                unresolved_failure = True

        has_failures = bool(res.get("records_failed", 0) > 0 or failed_entries)
        if unresolved_failure or (has_failures and not failed_targets and len(next_target_cursors) > 1):
            # Cannot safely narrow which target failed, so keep all target cursors unchanged.
            merged_cursors = dict(saved_target_cursors)
        elif has_failures and not failed_targets and len(next_target_cursors) == 1:
            merged_cursors = dict(saved_target_cursors)
        else:
            merged_cursors = dict(saved_target_cursors)
            for target_key, cursor_val in next_target_cursors.items():
                if target_key in failed_targets:
                    continue
                merged_cursors[target_key] = cursor_val

        if has_failures:
            summary_cursor = saved_state.get("cursor")
            last_error: str | None = (
                f"{len(failed_entries) or res['records_failed']} record(s) failed ingestion; "
                "cursor held for failed target(s)."
            )
        else:
            summary_cursor = (
                next_cursor
                or (max(merged_cursors.values()) if merged_cursors else None)
                or saved_state.get("cursor")
            )
            last_error = None

        self.state_store.update(
            provider,
            {
                "last_sync_at": now_utc,
                "cursor": summary_cursor,
                "target_cursors": merged_cursors,
                "last_error": last_error,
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
