from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any

from app.config import settings
from app.connectors.base import BaseConnector, ConnectorError, ConnectorStateStore
from app.connectors.github import GitHubConnector
from app.connectors.jira import JiraConnector
from app.connectors.slack import SlackConnector
from app.extraction.ollama_client import OllamaClientManager
from app.observability import MetricsRegistry, redact_secrets

logger = logging.getLogger("chronograph.connectors")


def _resolve_record_targets(
    provider: str,
    failed_entry: dict[str, Any],
    raw_records: list[dict[str, Any]],
) -> list[str]:
    """Resolve cursor keys impacted by a failed record (including stream keys for GitHub)."""
    idx = failed_entry.get("index")
    raw = (
        raw_records[idx]
        if isinstance(idx, int) and 0 <= idx < len(raw_records) and isinstance(raw_records[idx], dict)
        else {}
    )
    rec = failed_entry.get("record") if isinstance(failed_entry.get("record"), dict) else {}
    meta = rec.get("metadata") if isinstance(rec.get("metadata"), dict) else {}

    keys: list[str] = []
    if rec.get("target"):
        keys.append(str(rec["target"]))
    if raw.get("target"):
        keys.append(str(raw["target"]))

    rid = str(failed_entry.get("record_id") or rec.get("id") or raw.get("id") or "")

    if provider == "github":
        repo = raw.get("repository") or rec.get("repository") or meta.get("repo") or meta.get("repository")
        kind = str(raw.get("kind") or rec.get("kind") or meta.get("kind") or "")
        if repo:
            repo_str = str(repo)
            if kind == "commit" or "-commit-" in rid:
                keys.append(f"{repo_str}#commits")
            elif kind in {"issue", "pull_request"} or "-pr-" in rid or "-issue-" in rid:
                keys.append(f"{repo_str}#issues")
            else:
                keys.append(f"{repo_str}#issues")
                keys.append(f"{repo_str}#commits")
            keys.append(repo_str)
    elif provider == "jira":
        issue_key = raw.get("issue_key") or rec.get("issue_key") or meta.get("issue_key")
        if isinstance(issue_key, str) and "-" in issue_key:
            keys.append(issue_key.split("-", 1)[0])
    elif provider == "slack":
        ch_id = raw.get("channel_id") or rec.get("channel_id") or meta.get("channel_id")
        if ch_id:
            keys.append(str(ch_id))
        elif rid.startswith("slack-") and "-" in rid[6:]:
            ch_parsed = rid[6:].rsplit("-", 1)[0]
            keys.append(ch_parsed)

    # Deduplicate while preserving order
    return list(dict.fromkeys(k for k in keys if k))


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
        metrics: MetricsRegistry | None = None,
    ) -> dict[str, Any]:
        started_perf = time.monotonic()
        conn = self.get_connector(provider)
        saved_state = self.state_store.get(provider)
        saved_target_cursors: dict[str, str] = dict(saved_state.get("target_cursors") or {})
        legacy_cursor = saved_state.get("cursor") if not saved_target_cursors else None
        effective_since = since if since is not None else legacy_cursor
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        logger.info(
            "Starting connector sync provider=%s targets_count=%d limit=%d",
            provider,
            len(targets or []),
            limit,
            extra={
                "event": "connector.sync.started",
                "context": {"provider": provider, "targets_count": len(targets or []), "limit": limit},
            },
        )

        try:
            raw_records, next_cursor, next_target_cursors, warnings = conn.fetch_with_target_cursors(
                since=effective_since,
                targets=targets,
                limit=limit,
                target_cursors=None if since is not None else saved_target_cursors,
            )
        except ConnectorError as exc:
            duration_sec = time.monotonic() - started_perf
            safe_err = redact_secrets(str(exc))
            self.state_store.update(
                provider,
                {"last_error": safe_err, "last_attempt_at": now_utc},
            )
            if metrics:
                metrics.record_connector_sync(
                    provider=provider,
                    outcome="error",
                    duration_seconds=duration_sec,
                    failed_targets=1,
                )
            logger.warning(
                "Connector sync failed provider=%s duration_ms=%.1f error=%s",
                provider,
                duration_sec * 1000.0,
                safe_err,
                extra={
                    "event": "connector.sync.failed",
                    "context": {
                        "provider": provider,
                        "duration_ms": round(duration_sec * 1000.0, 2),
                        "error_type": type(exc).__name__,
                    },
                },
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
            metrics=metrics,
        )

        failed_entries = list(res.get("failed_records") or [])
        fetch_failed_targets = dict(getattr(conn, "last_failed_targets", None) or {})
        truncated_targets = set(getattr(conn, "last_truncated_targets", None) or ())

        failed_target_keys: set[str] = set(fetch_failed_targets.keys())
        for ft_key in list(fetch_failed_targets.keys()):
            if "#" in ft_key:
                failed_target_keys.add(ft_key.split("#", 1)[0])

        unresolved_failure = False
        for entry in failed_entries:
            target_keys = _resolve_record_targets(provider, entry, raw_records)
            if target_keys:
                failed_target_keys.update(target_keys)
            else:
                unresolved_failure = True

        # Do not hold unrelated backfill state when one channel fails; protect failed targets' transient keys too
        protected_prefixes = tuple(
            f"{k}::" for k in failed_target_keys
        ) + tuple(f"{k}#" for k in failed_target_keys if "#" not in k)

        has_ingest_failures = bool(res.get("records_failed", 0) > 0 or failed_entries)
        has_any_failures = has_ingest_failures or bool(fetch_failed_targets)

        if unresolved_failure or (
            has_ingest_failures
            and not failed_target_keys
            and len(next_target_cursors) > 1
        ):
            merged_cursors = dict(saved_target_cursors)
        elif has_ingest_failures and not failed_target_keys and len(next_target_cursors) == 1:
            merged_cursors = dict(saved_target_cursors)
        else:
            merged_cursors = dict(saved_target_cursors)
            # Remove transient backfill keys that the connector explicitly finished/popped
            for prev_key in list(saved_target_cursors.keys()):
                if ("::" in prev_key or "#commits_until" in prev_key or "#commits_pending_max" in prev_key) and prev_key not in next_target_cursors:
                    is_protected = prev_key in failed_target_keys or prev_key.startswith(protected_prefixes)
                    if not is_protected:
                        merged_cursors.pop(prev_key, None)

            for target_key, cursor_val in next_target_cursors.items():
                is_failed_key = target_key in failed_target_keys or (
                    provider == "slack"
                    and "::" in target_key
                    and target_key.split("::", 1)[0] in failed_target_keys
                ) or (
                    provider == "github"
                    and "#" in target_key
                    and (
                        target_key in failed_target_keys
                        or target_key.rsplit("#", 1)[0] in failed_target_keys
                        and target_key.endswith(("_until", "_pending_max"))
                    )
                )
                if is_failed_key:
                    continue
                # For GitHub legacy repo key: protect when either stream failed for that repo
                if provider == "github" and "#" not in target_key and target_key in failed_target_keys:
                    continue
                merged_cursors[target_key] = cursor_val

        # Exclude transient backfill helper keys from max summary cursor calculation
        committed_watermarks = [
            v
            for k, v in merged_cursors.items()
            if "::" not in k and not k.endswith(("_until", "_pending_max"))
        ]
        if has_any_failures or truncated_targets:
            summary_cursor = saved_state.get("cursor")
            err_parts: list[str] = []
            if fetch_failed_targets:
                err_parts.append(
                    "; ".join(f"{k}: {v}" for k, v in fetch_failed_targets.items())
                )
            if has_ingest_failures:
                err_parts.append(
                    f"{len(failed_entries) or res['records_failed']} record(s) failed ingestion"
                )
            last_error: str | None = (
                " | ".join(err_parts) + "; cursor held for failed target(s)."
                if err_parts
                else None
            )
        else:
            summary_cursor = (
                next_cursor
                or (max(committed_watermarks) if committed_watermarks else None)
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
            replace_target_cursors=True,
        )

        target_errors = dict(fetch_failed_targets)
        for entry in failed_entries:
            t_keys = _resolve_record_targets(provider, entry, raw_records)
            label = t_keys[0] if t_keys else "__global__"
            target_errors.setdefault(label, redact_secrets(str(entry.get("reason") or "ingestion failure")))

        duration_sec = time.monotonic() - started_perf
        outcome = "partial_failure" if (has_any_failures or target_errors) else "success"
        if metrics:
            metrics.record_connector_sync(
                provider=provider,
                outcome=outcome,
                duration_seconds=duration_sec,
                failed_targets=len(target_errors),
            )
        logger.info(
            "Connector sync completed provider=%s outcome=%s fetched=%d valid=%d failed=%d duration_ms=%.1f",
            provider,
            outcome,
            len(raw_records),
            res["records_valid"],
            res["records_failed"],
            duration_sec * 1000.0,
            extra={
                "event": "connector.sync.completed",
                "context": {
                    "provider": provider,
                    "run_id": res["run_id"],
                    "outcome": outcome,
                    "records_fetched": len(raw_records),
                    "records_valid": res["records_valid"],
                    "records_failed": res["records_failed"],
                    "duration_ms": round(duration_sec * 1000.0, 2),
                },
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
            "target_errors": target_errors,
            "demo_mode": not graph_store.available,
            "warnings": warnings,
            "errors": res["errors"],
        }
