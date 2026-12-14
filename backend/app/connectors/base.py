from __future__ import annotations

import json
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Callable

import httpx


class ConnectorError(RuntimeError):
    """Raised when an enterprise SaaS connector encounters an API or configuration failure."""


class ConnectorAuthError(ConnectorError):
    """Raised when credentials are missing, expired, or lack required permissions."""


class ConnectorStateStore:
    """Persists incremental sync cursors and last-run metadata (never stores credentials)."""

    def __init__(self, storage_dir: str | Path):
        self.file_path = Path(storage_dir) / "connector_state.json"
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
        self.file_path.write_text(json.dumps(self.state, indent=2), encoding="utf-8")

    def get(self, provider: str) -> dict[str, Any]:
        return dict(self.state.get(provider, {}))

    def update(self, provider: str, patch: dict[str, Any]) -> dict[str, Any]:
        cur = self.state.get(provider, {})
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

            if resp.status_code in {429, 403} and attempt < self.max_retries:
                retry_after_raw = resp.headers.get("Retry-After")
                try:
                    wait_seconds = min(float(retry_after_raw), 10.0) if retry_after_raw else (1.0 * (attempt + 1))
                except ValueError:
                    wait_seconds = 1.0 * (attempt + 1)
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
