from __future__ import annotations

import json
import re
import threading
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable

import httpx
from dateutil import parser as dateutil_parser


_NUMERIC_EPOCH_RE = re.compile(r"^\d+(?:\.\d+)?$")


def parse_utc_datetime(raw_timestamp: Any) -> datetime:
    """Parse ISO-8601 (with offsets & fractional seconds), Slack/Unix epochs, or legacy dates to UTC."""
    if isinstance(raw_timestamp, datetime):
        dt = raw_timestamp
    elif isinstance(raw_timestamp, (int, float)):
        epoch = Decimal(str(raw_timestamp))
        if epoch > Decimal("1e12"):
            epoch /= Decimal("1000")
        secs = int(epoch)
        usec = int(((epoch - secs) * Decimal("1000000")).quantize(Decimal("1")))
        return datetime.fromtimestamp(secs, tz=timezone.utc).replace(microsecond=max(0, min(999999, usec)))
    elif isinstance(raw_timestamp, str):
        candidate = raw_timestamp.strip()
        if not candidate:
            raise ValueError("Timestamp cannot be empty.")
        if _NUMERIC_EPOCH_RE.fullmatch(candidate):
            try:
                epoch = Decimal(candidate)
            except InvalidOperation as exc:
                raise ValueError(f"Unparseable numeric timestamp: {raw_timestamp!r}") from exc
            if epoch > Decimal("1e12"):
                epoch /= Decimal("1000")
            secs = int(epoch)
            usec = int(((epoch - secs) * Decimal("1000000")).quantize(Decimal("1")))
            return datetime.fromtimestamp(secs, tz=timezone.utc).replace(
                microsecond=max(0, min(999999, usec))
            )
        try:
            dt = dateutil_parser.parse(candidate)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError(f"Unparseable timestamp: {raw_timestamp!r}") from exc
    else:
        raise ValueError(f"Unsupported timestamp type: {type(raw_timestamp).__name__}")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_utc_cursor(dt: datetime) -> str:
    """Format a UTC datetime preserving seconds and microsecond precision when present."""
    utc_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    if utc_dt.microsecond:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def max_utc_cursor(current: str | None, candidate: str | None) -> str | None:
    """Return the later of two timestamps using parsed UTC datetime comparison."""
    if not candidate:
        return current
    cand_dt = parse_utc_datetime(candidate)
    if not current:
        return format_utc_cursor(cand_dt)
    cur_dt = parse_utc_datetime(current)
    return format_utc_cursor(cand_dt) if cand_dt > cur_dt else format_utc_cursor(cur_dt)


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
        if not self.file_path.exists():
            return
        try:
            self.state = json.loads(self.file_path.read_text(encoding="utf-8"))
        except Exception:
            self.state = {}

    def _save(self) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.file_path.with_name(f"{self.file_path.name}.tmp")
        tmp_path.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        tmp_path.replace(self.file_path)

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
            return dict(cur)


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
        self.last_target_cursors: dict[str, str] = {}
        self.last_failed_targets: dict[str, str] = {}
        self.last_truncated_targets: set[str] = set()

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
                msg = str(exc)
                for sec in secrets_to_redact:
                    if sec:
                        msg = msg.replace(sec, "***")
                raise ConnectorError(f"{self.provider} network error: {msg}") from exc
            except httpx.HTTPError as exc:
                msg = str(exc)
                for sec in secrets_to_redact:
                    if sec:
                        msg = msg.replace(sec, "***")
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
                detail = resp.text[:250]
                for sec in secrets_to_redact:
                    if sec:
                        detail = detail.replace(sec, "***")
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
        per_target = dict(getattr(self, "last_target_cursors", {}) or {})
        return records, next_cursor, per_target, warnings
