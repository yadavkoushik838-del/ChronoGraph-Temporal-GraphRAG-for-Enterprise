from __future__ import annotations

import json
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import httpx

from app.ingestion.normalizer import format_utc_timestamp as format_utc_cursor
from app.ingestion.normalizer import parse_utc_datetime
from app.observability import redact_secrets, write_json_atomic


def max_utc_cursor(current: str | None, candidate: str | None) -> str | None:
    """Return the later of two timestamps using parsed UTC datetime comparison."""
    if not candidate:
        return current
    cand_dt = parse_utc_datetime(candidate)
    if not current:
        return format_utc_cursor(cand_dt)
    cur_dt = parse_utc_datetime(current)
    return format_utc_cursor(cand_dt) if cand_dt > cur_dt else format_utc_cursor(cur_dt)


@dataclass(frozen=True)
class ConnectorFetchResult:
    """Immutable invocation-scoped result returned by connector incremental fetches."""

    records: list[dict[str, Any]]
    summary_cursor: str | None
    target_cursors: dict[str, str]
    warnings: list[str] = field(default_factory=list)
    failed_targets: dict[str, str] = field(default_factory=dict)
    truncated_targets: frozenset[str] = field(default_factory=frozenset)


class ConnectorError(RuntimeError):
    """Raised when an enterprise SaaS connector encounters an API or configuration failure."""


class ConnectorAuthError(ConnectorError):
    """Raised when credentials are missing, expired, or lack required permissions."""


class ConnectorStateStore:
    """Thread-safe atomic JSON persistence for connector incremental cursors (never stores secrets)."""

    def __init__(self, storage_dir: str | Path):
        self.file_path = Path(storage_dir) / "connector_state.json"
        self._lock = threading.Lock()
        self.state: dict[str, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        with self._lock:
            if not self.file_path.exists():
                return
            try:
                loaded = json.loads(self.file_path.read_text(encoding="utf-8"))
                self.state = loaded if isinstance(loaded, dict) else {}
            except Exception:
                self.state = {}

    def _save(self) -> None:
        write_json_atomic(self.file_path, self.state, indent=2)

    def get(self, provider: str) -> dict[str, Any]:
        with self._lock:
            entry = dict(self.state.get(provider, {}))
            if "target_cursors" in entry and isinstance(entry["target_cursors"], dict):
                entry["target_cursors"] = dict(entry["target_cursors"])
            return entry

    def update(
        self,
        provider: str,
        patch: dict[str, Any],
        *,
        replace_target_cursors: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            cur = dict(self.state.get(provider, {}))
            if "target_cursors" in patch and isinstance(patch["target_cursors"], dict):
                if replace_target_cursors:
                    merged = dict(patch["target_cursors"])
                else:
                    merged = dict(cur.get("target_cursors") or {})
                    merged.update(patch["target_cursors"])
                patch = {**patch, "target_cursors": merged}
            cur.update(patch)
            self.state[provider] = cur
            self._save()
            result = dict(cur)
            if "target_cursors" in result and isinstance(result["target_cursors"], dict):
                result["target_cursors"] = dict(result["target_cursors"])
            return result

    def apply_update(
        self,
        provider: str,
        updater: Callable[[dict[str, Any]], tuple[dict[str, Any], bool]],
    ) -> dict[str, Any]:
        """Atomically read, compute a patch via `updater`, and persist under the store lock."""
        with self._lock:
            cur = dict(self.state.get(provider, {}))
            if "target_cursors" in cur and isinstance(cur["target_cursors"], dict):
                cur["target_cursors"] = dict(cur["target_cursors"])
            patch, replace_target_cursors = updater(cur)
            if "target_cursors" in patch and isinstance(patch["target_cursors"], dict):
                if replace_target_cursors:
                    merged = dict(patch["target_cursors"])
                else:
                    merged = dict(cur.get("target_cursors") or {})
                    merged.update(patch["target_cursors"])
                patch = {**patch, "target_cursors": merged}
            cur.update(patch)
            self.state[provider] = cur
            self._save()
            result = dict(cur)
            if "target_cursors" in result and isinstance(result["target_cursors"], dict):
                result["target_cursors"] = dict(result["target_cursors"])
            return result


class BaseConnector(ABC):
    provider: str

    def __init__(
        self,
        timeout: float = 20.0,
        max_retries: int = 2,
        sleep_fn: Callable[[float], None] = time.sleep,
        transport: httpx.BaseTransport | None = None,
    ):
        self.timeout = timeout
        self.max_retries = max_retries
        self.sleep_fn = sleep_fn
        self.transport = transport
        self._legacy_meta_lock = threading.Lock()
        self.last_target_cursors: dict[str, str] = {}
        self.last_failed_targets: dict[str, str] = {}
        self.last_truncated_targets: set[str] = set()

    def _update_legacy_metadata(
        self,
        *,
        target_cursors: dict[str, str],
        failed_targets: dict[str, str],
        truncated_targets: set[str] | frozenset[str],
    ) -> None:
        """Update legacy instance attributes strictly for direct fetch_records/fetch_with_target_cursors callers."""
        lock = getattr(self, "_legacy_meta_lock", None)
        if lock is not None:
            with lock:
                self.last_target_cursors = dict(target_cursors)
                self.last_failed_targets = dict(failed_targets)
                self.last_truncated_targets = set(truncated_targets)
        else:
            self.last_target_cursors = dict(target_cursors)
            self.last_failed_targets = dict(failed_targets)
            self.last_truncated_targets = set(truncated_targets)

    def _build_client(self, headers: dict[str, str] | None = None, auth: Any = None) -> httpx.Client:
        return httpx.Client(
            timeout=self.timeout,
            headers=headers or {},
            auth=auth,
            transport=self.transport,
        )

    def _request_with_retry(
        self,
        client: httpx.Client,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        secrets_to_redact: tuple[str, ...] = (),
    ) -> httpx.Response:
        attempt = 0
        while True:
            try:
                resp = client.request(method, url, params=params, json=json_body)
            except (httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                if attempt < self.max_retries:
                    self.sleep_fn(1.0 * (2**attempt))
                    attempt += 1
                    continue
                msg = redact_secrets(str(exc), secrets_to_redact)
                raise ConnectorError(f"{self.provider} network error: {msg}") from exc
            except httpx.HTTPError as exc:
                msg = redact_secrets(str(exc), secrets_to_redact)
                raise ConnectorError(f"{self.provider} network error: {msg}") from exc

            if resp.status_code == 401:
                raise ConnectorAuthError(
                    f"{self.provider} authentication failed (HTTP 401): token is invalid or expired."
                )

            if resp.status_code == 403:
                remaining = resp.headers.get("X-RateLimit-Remaining")
                if remaining == "0":
                    pass  # treat as rate-limit retry below
                else:
                    raise ConnectorAuthError(
                        f"{self.provider} authorization denied (HTTP 403): check token scopes or workspace access."
                    )

            if resp.status_code in {429, 403, 502, 503, 504} and attempt < self.max_retries:
                retry_after_raw = resp.headers.get("Retry-After")
                try:
                    wait_seconds = min(float(retry_after_raw), 10.0) if retry_after_raw else (1.0 * (2**attempt))
                except ValueError:
                    wait_seconds = 1.0 * (2**attempt)
                self.sleep_fn(max(0.0, wait_seconds))
                attempt += 1
                continue

            if resp.status_code >= 400:
                detail = redact_secrets(resp.text[:250], secrets_to_redact)
                raise ConnectorError(
                    f"{self.provider} API returned HTTP {resp.status_code}: {detail}"
                )

            return resp

    @abstractmethod
    def is_configured(self) -> bool:
        """Return True if non-empty credentials/targets are configured."""

    @abstractmethod
    def get_status(self, state: dict[str, Any] | None = None) -> dict[str, Any]:
        """Return safe masked configuration status."""

    @abstractmethod
    def test_connection(self) -> dict[str, Any]:
        """Verify live credentials against the external API."""

    @abstractmethod
    def fetch_records(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
    ) -> tuple[list[dict[str, Any]], str | None, list[str]]:
        """Fetch records incrementally. Returns (raw_records, next_cursor, warnings)."""

    def fetch_with_target_cursors(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, dict[str, str], list[str]]:
        """Fetch records returning (raw_records, summary_cursor, per_target_cursors, warnings)."""
        records, next_cursor, warnings = self.fetch_records(
            since=since,
            targets=targets,
            limit=limit,
        )
        lock = getattr(self, "_legacy_meta_lock", None)
        if lock is not None:
            with lock:
                per_target = dict(getattr(self, "last_target_cursors", {}) or {})
        else:
            per_target = dict(getattr(self, "last_target_cursors", {}) or {})
        return records, next_cursor, per_target, warnings

    def fetch_sync_result(
        self,
        *,
        since: str | None = None,
        targets: list[str] | None = None,
        limit: int = 100,
        target_cursors: dict[str, str] | None = None,
    ) -> ConnectorFetchResult:
        """Fetch records returning an immutable, invocation-scoped ConnectorFetchResult."""
        records, next_cursor, per_target, warnings = self.fetch_with_target_cursors(
            since=since,
            targets=targets,
            limit=limit,
            target_cursors=target_cursors,
        )
        lock = getattr(self, "_legacy_meta_lock", None)
        if lock is not None:
            with lock:
                failed = dict(getattr(self, "last_failed_targets", None) or {})
                truncated = frozenset(getattr(self, "last_truncated_targets", None) or ())
        else:
            failed = dict(getattr(self, "last_failed_targets", None) or {})
            truncated = frozenset(getattr(self, "last_truncated_targets", None) or ())
        return ConnectorFetchResult(
            records=records,
            summary_cursor=next_cursor,
            target_cursors=dict(per_target),
            warnings=list(warnings),
            failed_targets=failed,
            truncated_targets=truncated,
        )
