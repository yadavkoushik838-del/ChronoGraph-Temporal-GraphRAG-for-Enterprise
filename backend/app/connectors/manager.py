from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import reduce
from typing import Any, Iterator

from app.auth import (
    TenantContext,
    enforce_default_workspace_data_plane,
    get_current_tenant_context,
    resolve_tenant_scope,
    tenant_context_scope,
)
from app.config import settings
from app.connectors.base import (
    BaseConnector,
    ConnectorAuthError,
    ConnectorError,
    ConnectorFetchResult,
    ConnectorStateStore,
    parse_utc_datetime,
)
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


def _later_cursor(current: str | None, candidate: str | None) -> str | None:
    """Compare two cursors semantically while preserving the winning cursor string verbatim."""
    if not candidate:
        return current
    if not current:
        return candidate
    try:
        return candidate if parse_utc_datetime(candidate) > parse_utc_datetime(current) else current
    except ValueError:
        return candidate if candidate > current else current


def _target_key_belongs_to_scope(
    provider: str,
    cursor_key: str,
    scoped_targets: frozenset[str] | None,
) -> bool:
    """Return True if a stored target_cursors key belongs to the requested target scope."""
    if scoped_targets is None:
        return True
    if cursor_key in scoped_targets:
        return True
    if provider == "slack" and "::" in cursor_key:
        return cursor_key.split("::", 1)[0] in scoped_targets
    if provider == "github" and "#" in cursor_key:
        return cursor_key.split("#", 1)[0] in scoped_targets
    return False


class _TargetSyncCoordinator:
    """Per-provider, per-target synchronization gate.

    Scope & lifecycle:
    - Holds a single short-lived Condition protecting reference counts of active targets.
    - Disjoint explicit target lists on the same provider (and different providers) proceed
      concurrently without blocking.
    - Overlapping explicit targets or wildcard (`targets=None` / empty) syncs on the same
      provider wait until conflicting active syncs complete.
    - Locks are always released in a `finally` block (including on exceptions/cancellation).
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._active_all: dict[str, int] = {}
        self._active_targets: dict[str, dict[str, int]] = {}

    def _has_conflict(
        self,
        provider: str,
        normalized: frozenset[str],
        is_wildcard: bool,
    ) -> bool:
        if self._active_all.get(provider, 0) > 0:
            return True
        active_bucket = self._active_targets.get(provider)
        if not active_bucket:
            return False
        if is_wildcard:
            return True
        return any(t in active_bucket for t in normalized)

    @contextmanager
    def acquire(self, provider: str, targets: list[str] | None) -> Iterator[frozenset[str] | None]:
        normalized = frozenset(str(t).strip() for t in (targets or []) if str(t).strip())
        is_wildcard = not normalized
        acquired = False
        with self._cond:
            while self._has_conflict(provider, normalized, is_wildcard):
                self._cond.wait()
            if is_wildcard:
                self._active_all[provider] = self._active_all.get(provider, 0) + 1
            else:
                bucket = self._active_targets.setdefault(provider, {})
                for t in normalized:
                    bucket[t] = bucket.get(t, 0) + 1
            acquired = True
        try:
            yield None if is_wildcard else normalized
        finally:
            if acquired:
                with self._cond:
                    if is_wildcard:
                        cur = self._active_all.get(provider, 0)
                        if cur <= 1:
                            self._active_all.pop(provider, None)
                        else:
                            self._active_all[provider] = cur - 1
                    else:
                        bucket = self._active_targets.get(provider, {})
                        for t in normalized:
                            if bucket.get(t, 0) <= 1:
                                bucket.pop(t, None)
                            else:
                                bucket[t] = bucket[t] - 1
                        if not bucket:
                            self._active_targets.pop(provider, None)
                    self._cond.notify_all()


class ConnectorManager:
    """Registry and sync orchestrator for live Slack, GitHub, and Jira enterprise connectors."""

    def __init__(
        self,
        storage_dir: str | None = None,
        connectors: dict[str, BaseConnector] | None = None,
        *,
        state_store: ConnectorStateStore | None = None,
        state_engine: Any = None,
    ):
        self.state_store = state_store or ConnectorStateStore(
            storage_dir or settings.storage_dir,
            engine=state_engine,
            default_org_id=settings.default_org_id,
            default_workspace_id=settings.default_workspace_id,
        )
        self._has_custom_connectors = connectors is not None
        self.connectors: dict[str, BaseConnector] = connectors or {
            "slack": SlackConnector(),
            "github": GitHubConnector(),
            "jira": JiraConnector(),
        }
        self._sync_coordinator = _TargetSyncCoordinator()

    def close(self) -> None:
        self.state_store.close()

    def _ensure_workspace_credentials_allowed(self, provider_key: str, eff_ws: str) -> None:
        """Prevent non-default tenants from reading or invoking global default .env SaaS credentials."""
        if self._has_custom_connectors:
            return
        if eff_ws != (settings.default_workspace_id or "default-workspace").strip():
            raise ConnectorAuthError(
                f"{provider_key} connector credentials are not configured for workspace {eff_ws!r}."
            )

    def get_connector(self, provider: str) -> BaseConnector:
        key = provider.lower().strip()
        if key not in self.connectors:
            raise ValueError(f"Unsupported connector provider: {provider!r}")
        return self.connectors[key]

    def list_statuses(self, *, tenant_context: TenantContext | None = None) -> list[dict[str, Any]]:
        ctx = tenant_context or get_current_tenant_context()
        eff_org, eff_ws = resolve_tenant_scope(
            tenant_context=ctx,
            default_org_id=settings.default_org_id,
            default_workspace_id=settings.default_workspace_id,
        )
        default_ws = (settings.default_workspace_id or "default-workspace").strip()
        statuses = []
        for name, conn in self.connectors.items():
            saved = self.state_store.get(
                name,
                org_id=eff_org,
                workspace_id=eff_ws,
                tenant_context=ctx,
            )
            status = conn.get_status(saved)
            if not self._has_custom_connectors and eff_ws != default_ws:
                status = {
                    **status,
                    "configured": False,
                    "targets": [],
                    "credential_scope": "workspace_unconfigured",
                }
            statuses.append(status)
        return statuses

    def test_connector(
        self,
        provider: str,
        *,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        ctx = tenant_context or get_current_tenant_context()
        _, eff_ws = resolve_tenant_scope(
            tenant_context=ctx,
            default_org_id=settings.default_org_id,
            default_workspace_id=settings.default_workspace_id,
        )
        provider_key = provider.lower().strip()
        conn = self.get_connector(provider_key)
        self._ensure_workspace_credentials_allowed(provider_key, eff_ws)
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
        model_name: str | None = None,
        ai_gateway: Any | None = None,
        metrics: MetricsRegistry | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        started_perf = time.monotonic()
        provider_key = provider.lower().strip()
        conn = self.get_connector(provider_key)
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        ctx = tenant_context or get_current_tenant_context()
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        eff_org, eff_ws = resolve_tenant_scope(
            tenant_context=ctx,
            default_org_id=settings.default_org_id,
            default_workspace_id=settings.default_workspace_id,
        )
        self._ensure_workspace_credentials_allowed(provider_key, eff_ws)
        coord_key = f"{eff_org}::{eff_ws}::{provider_key}"

        with tenant_context_scope(ctx), self._sync_coordinator.acquire(coord_key, targets) as scoped_targets:
            saved_state = self.state_store.get(
                provider_key,
                org_id=eff_org,
                workspace_id=eff_ws,
                tenant_context=ctx,
            )
            saved_target_cursors: dict[str, str] = dict(saved_state.get("target_cursors") or {})
            scoped_input_cursors = {
                k: v
                for k, v in saved_target_cursors.items()
                if _target_key_belongs_to_scope(provider_key, k, scoped_targets)
            }
            legacy_cursor = saved_state.get("cursor") if not saved_target_cursors else None
            effective_since = since if since is not None else legacy_cursor

            logger.info(
                "Starting connector sync provider=%s targets_count=%d limit=%d",
                provider_key,
                len(targets or []),
                limit,
                extra={
                    "event": "connector.sync.started",
                    "context": {
                        "provider": provider_key,
                        "targets_count": len(targets or []),
                        "limit": limit,
                    },
                },
            )

            try:
                fetch_sync_result_fn = getattr(conn, "fetch_sync_result", None)
                if callable(fetch_sync_result_fn):
                    fetch_res: ConnectorFetchResult = fetch_sync_result_fn(
                        since=effective_since,
                        targets=targets,
                        limit=limit,
                        target_cursors=None if since is not None else scoped_input_cursors,
                    )
                    raw_records = list(fetch_res.records)
                    next_cursor = fetch_res.summary_cursor
                    next_target_cursors = dict(fetch_res.target_cursors)
                    warnings = list(fetch_res.warnings)
                    fetch_failed_targets = dict(fetch_res.failed_targets)
                    truncated_targets = set(fetch_res.truncated_targets)
                else:
                    raw_records, next_cursor, next_target_cursors, warnings = conn.fetch_with_target_cursors(
                        since=effective_since,
                        targets=targets,
                        limit=limit,
                        target_cursors=None if since is not None else scoped_input_cursors,
                    )
                    fetch_failed_targets = dict(getattr(conn, "last_failed_targets", None) or {})
                    truncated_targets = set(getattr(conn, "last_truncated_targets", None) or ())
            except ConnectorError as exc:
                duration_sec = time.monotonic() - started_perf
                safe_err = redact_secrets(str(exc))
                self.state_store.update(
                    provider_key,
                    {"last_error": safe_err, "last_attempt_at": now_utc},
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    tenant_context=ctx,
                )
                if metrics:
                    metrics.record_connector_sync(
                        provider=provider_key,
                        outcome="error",
                        duration_seconds=duration_sec,
                        failed_targets=1,
                    )
                logger.warning(
                    "Connector sync failed provider=%s duration_ms=%.1f error=%s",
                    provider_key,
                    duration_sec * 1000.0,
                    safe_err,
                    extra={
                        "event": "connector.sync.failed",
                        "context": {
                            "provider": provider_key,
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
                dataset_name=f"connector_{provider_key}",
                extraction_mode=extraction_mode,
                model_name=model_name,
                ai_gateway=ai_gateway,
                allow_content_updates=True,
                metrics=metrics,
                tenant_context=ctx,
            )

            failed_entries = list(res.get("failed_records") or [])
            failed_target_keys: set[str] = set(fetch_failed_targets.keys())
            for ft_key in list(fetch_failed_targets.keys()):
                if "#" in ft_key:
                    failed_target_keys.add(ft_key.split("#", 1)[0])

            unresolved_failure = False
            for entry in failed_entries:
                target_keys = _resolve_record_targets(provider_key, entry, raw_records)
                if target_keys:
                    failed_target_keys.update(target_keys)
                else:
                    unresolved_failure = True

            protected_prefixes = tuple(
                f"{k}::" for k in failed_target_keys
            ) + tuple(f"{k}#" for k in failed_target_keys if "#" not in k)

            has_ingest_failures = bool(res.get("records_failed", 0) > 0 or failed_entries)
            has_any_failures = has_ingest_failures or bool(fetch_failed_targets)

            err_parts: list[str] = []
            if fetch_failed_targets:
                err_parts.append(
                    "; ".join(f"{k}: {v}" for k, v in fetch_failed_targets.items())
                )
            if has_ingest_failures:
                err_parts.append(
                    f"{len(failed_entries) or res['records_failed']} record(s) failed ingestion"
                )
            failure_last_error: str | None = (
                " | ".join(err_parts) + "; cursor held for failed target(s)."
                if err_parts
                else None
            )

            def _apply_cursor_merge(latest_state: dict[str, Any]) -> tuple[dict[str, Any], bool]:
                latest_target_cursors = dict(latest_state.get("target_cursors") or {})
                merged = dict(latest_target_cursors)

                hold_all_scoped = (
                    unresolved_failure
                    or (has_ingest_failures and not failed_target_keys)
                )
                if not hold_all_scoped:
                    for prev_key in list(latest_target_cursors.keys()):
                        if not _target_key_belongs_to_scope(provider_key, prev_key, scoped_targets):
                            continue
                        if (
                            ("::" in prev_key or "#commits_until" in prev_key or "#commits_pending_max" in prev_key)
                            and prev_key not in next_target_cursors
                        ):
                            is_protected = prev_key in failed_target_keys or prev_key.startswith(protected_prefixes)
                            if not is_protected:
                                merged.pop(prev_key, None)

                    for target_key, cursor_val in next_target_cursors.items():
                        if not _target_key_belongs_to_scope(provider_key, target_key, scoped_targets):
                            continue
                        is_failed_key = (
                            target_key in failed_target_keys
                            or (
                                provider_key == "slack"
                                and "::" in target_key
                                and target_key.split("::", 1)[0] in failed_target_keys
                            )
                            or (
                                provider_key == "github"
                                and "#" in target_key
                                and (
                                    target_key in failed_target_keys
                                    or target_key.rsplit("#", 1)[0] in failed_target_keys
                                    and target_key.endswith(("_until", "_pending_max"))
                                )
                            )
                        )
                        if is_failed_key:
                            continue
                        if provider_key == "github" and "#" not in target_key and target_key in failed_target_keys:
                            continue
                        merged[target_key] = cursor_val

                committed_watermarks = [
                    v
                    for k, v in merged.items()
                    if "::" not in k and not k.endswith(("_until", "_pending_max"))
                ]
                max_committed = reduce(_later_cursor, committed_watermarks, None)
                if has_any_failures or truncated_targets:
                    summary_cur = latest_state.get("cursor")
                    last_err = failure_last_error
                else:
                    candidate_cur = _later_cursor(next_cursor, max_committed)
                    if since is None:
                        summary_cur = _later_cursor(latest_state.get("cursor"), candidate_cur)
                    else:
                        summary_cur = candidate_cur or latest_state.get("cursor")
                    last_err = None

                return (
                    {
                        "last_sync_at": now_utc,
                        "cursor": summary_cur,
                        "target_cursors": merged,
                        "last_error": last_err,
                        "last_records_valid": res["records_valid"],
                        "last_records_updated": res["records_updated"],
                    },
                    True,
                )

            persisted_state = self.state_store.apply_update(
                provider_key,
                _apply_cursor_merge,
                org_id=eff_org,
                workspace_id=eff_ws,
                tenant_context=ctx,
            )
            merged_cursors = dict(persisted_state.get("target_cursors") or {})
            summary_cursor = persisted_state.get("cursor")

            target_errors = dict(fetch_failed_targets)
            for entry in failed_entries:
                t_keys = _resolve_record_targets(provider_key, entry, raw_records)
                label = t_keys[0] if t_keys else "__global__"
                target_errors.setdefault(label, redact_secrets(str(entry.get("reason") or "ingestion failure")))

            duration_sec = time.monotonic() - started_perf
            outcome = "partial_failure" if (has_any_failures or target_errors) else "success"
            if metrics:
                metrics.record_connector_sync(
                    provider=provider_key,
                    outcome=outcome,
                    duration_seconds=duration_sec,
                    failed_targets=len(target_errors),
                )
            logger.info(
                "Connector sync completed provider=%s outcome=%s fetched=%d valid=%d failed=%d duration_ms=%.1f",
                provider_key,
                outcome,
                len(raw_records),
                res["records_valid"],
                res["records_failed"],
                duration_sec * 1000.0,
                extra={
                    "event": "connector.sync.completed",
                    "context": {
                        "provider": provider_key,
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
                "provider": provider_key,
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
