from __future__ import annotations

import json
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
from sqlalchemy import and_, select, update
from sqlalchemy.engine import Connection, Engine

from app.auth.context import TenantContext, resolve_tenant_scope
from app.config import settings
from app.db.database import (
    SQLITE_ALLOWED_ENVS,
    create_control_plane_engine,
    ensure_default_workspace_rows,
    resolve_control_plane_database_url,
    run_db_write_tx,
    sqlite_lock_scope,
)
from app.db.schema import build_control_plane_metadata
from app.ingestion.normalizer import format_utc_timestamp as format_utc_cursor
from app.ingestion.normalizer import parse_utc_datetime
from app.observability import redact_secrets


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
    """Thread-safe SQL-backed repository for connector incremental watermarks (never stores secrets)."""

    def __init__(
        self,
        storage_dir: str | Path,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
        app_env: str | None = None,
        auto_migrate: bool = True,
    ):
        self.file_path = Path(storage_dir) / "connector_state.json"
        self._lock = threading.Lock()
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self._owns_engine = engine is None
        if engine is not None:
            self.engine = engine
            self.database_url = str(engine.url)
        else:
            url = resolve_control_plane_database_url(
                database_url=database_url,
                storage_dir=storage_dir,
                app_env=app_env,
            )
            self.database_url = url
            self.engine = create_control_plane_engine(url)
        self.metadata, self.tables = build_control_plane_metadata()
        env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
        if self._owns_engine and env in SQLITE_ALLOWED_ENVS:
            self.metadata.create_all(self.engine)
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )
        if auto_migrate:
            self.migrate_legacy_json()

    def close(self) -> None:
        if self._owns_engine:
            self.engine.dispose()

    def migrate_legacy_json(self) -> int:
        """Idempotently migrate legacy connector_state.json entries into the default workspace."""
        if not self.file_path.exists():
            return 0
        try:
            loaded = json.loads(self.file_path.read_text(encoding="utf-8"))
        except Exception:
            return 0
        if not isinstance(loaded, dict) or not loaded:
            return 0

        tbl = self.tables["connector_watermarks"]

        def _tx(conn: Connection) -> int:
            count = 0
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for provider, entry in loaded.items():
                if not isinstance(provider, str) or not isinstance(entry, dict):
                    continue
                prov = provider.strip().lower()
                if not prov:
                    continue
                exists = conn.execute(
                    select(tbl.c.provider).where(
                        and_(
                            tbl.c.org_id == self.default_org_id,
                            tbl.c.workspace_id == self.default_workspace_id,
                            tbl.c.provider == prov,
                        )
                    )
                ).first()
                if exists is not None:
                    continue
                target_cursors = entry.get("target_cursors")
                conn.execute(
                    tbl.insert().values(
                        org_id=self.default_org_id,
                        workspace_id=self.default_workspace_id,
                        provider=prov,
                        cursor=entry.get("cursor"),
                        target_cursors_json=json.dumps(
                            target_cursors if isinstance(target_cursors, dict) else {}
                        ),
                        last_sync_at=entry.get("last_sync_at"),
                        last_attempt_at=entry.get("last_attempt_at"),
                        last_error=entry.get("last_error"),
                        last_records_valid=int(entry.get("last_records_valid") or 0),
                        last_records_updated=int(entry.get("last_records_updated") or 0),
                        updated_at=str(entry.get("last_sync_at") or now),
                    )
                )
                count += 1
            return count

        with sqlite_lock_scope(self._lock, self.engine):
            return run_db_write_tx(self.engine, _tx)

    @staticmethod
    def _row_to_dict(row: Any) -> dict[str, Any]:
        if row is None:
            return {}
        d = dict(row._mapping)
        try:
            cursors = json.loads(d.get("target_cursors_json") or "{}")
        except Exception:
            cursors = {}
        entry: dict[str, Any] = {
            "org_id": d["org_id"],
            "workspace_id": d["workspace_id"],
            "provider": d["provider"],
            "cursor": d.get("cursor"),
            "target_cursors": dict(cursors) if isinstance(cursors, dict) else {},
            "last_sync_at": d.get("last_sync_at"),
            "last_attempt_at": d.get("last_attempt_at"),
            "last_error": d.get("last_error"),
            "last_records_valid": int(d.get("last_records_valid") or 0),
            "last_records_updated": int(d.get("last_records_updated") or 0),
        }
        return entry

    def get(
        self,
        provider: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["connector_watermarks"]
        with sqlite_lock_scope(self._lock, self.engine), self.engine.connect() as conn:
            row = conn.execute(
                select(tbl).where(
                    and_(
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                        tbl.c.provider == provider.strip().lower(),
                    )
                )
            ).first()
            return self._row_to_dict(row)

    def _upsert_in_tx(
        self,
        conn: Connection,
        *,
        org_id: str,
        workspace_id: str,
        provider: str,
        merged_state: dict[str, Any],
    ) -> dict[str, Any]:
        tbl = self.tables["connector_watermarks"]
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target_cursors = merged_state.get("target_cursors")
        payload = {
            "cursor": merged_state.get("cursor"),
            "target_cursors_json": json.dumps(
                dict(target_cursors) if isinstance(target_cursors, dict) else {}
            ),
            "last_sync_at": merged_state.get("last_sync_at"),
            "last_attempt_at": merged_state.get("last_attempt_at"),
            "last_error": merged_state.get("last_error"),
            "last_records_valid": int(merged_state.get("last_records_valid") or 0),
            "last_records_updated": int(merged_state.get("last_records_updated") or 0),
            "updated_at": now,
        }
        existing = conn.execute(
            select(tbl.c.provider).where(
                and_(
                    tbl.c.org_id == org_id,
                    tbl.c.workspace_id == workspace_id,
                    tbl.c.provider == provider,
                )
            )
        ).first()
        if existing is None:
            conn.execute(
                tbl.insert().values(
                    org_id=org_id,
                    workspace_id=workspace_id,
                    provider=provider,
                    **payload,
                )
            )
        else:
            conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.org_id == org_id,
                        tbl.c.workspace_id == workspace_id,
                        tbl.c.provider == provider,
                    )
                )
                .values(**payload)
            )
        saved = conn.execute(
            select(tbl).where(
                and_(
                    tbl.c.org_id == org_id,
                    tbl.c.workspace_id == workspace_id,
                    tbl.c.provider == provider,
                )
            )
        ).first()
        return self._row_to_dict(saved)

    def update(
        self,
        provider: str,
        patch: dict[str, Any],
        *,
        replace_target_cursors: bool = False,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        return self.apply_update(
            provider,
            lambda _cur: (patch, replace_target_cursors),
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )

    def apply_update(
        self,
        provider: str,
        updater: Callable[[dict[str, Any]], tuple[dict[str, Any], bool]],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        """Atomically read, compute a patch via `updater`, and persist within one transaction."""
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        prov = provider.strip().lower()
        tbl = self.tables["connector_watermarks"]

        def _tx(conn: Connection) -> dict[str, Any]:
            stmt = select(tbl).where(
                and_(
                    tbl.c.org_id == eff_org,
                    tbl.c.workspace_id == eff_ws,
                    tbl.c.provider == prov,
                )
            )
            if getattr(conn.dialect, "name", "") == "postgresql":
                stmt = stmt.with_for_update()
            cur_row = conn.execute(stmt).first()
            cur = self._row_to_dict(cur_row)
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
            return self._upsert_in_tx(
                conn,
                org_id=eff_org,
                workspace_id=eff_ws,
                provider=prov,
                merged_state=cur,
            )

        with sqlite_lock_scope(self._lock, self.engine):
            return run_db_write_tx(self.engine, _tx)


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
