from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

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
)
from app.db.schema import build_control_plane_metadata
from app.observability import get_correlation_id, redact_secrets

logger = logging.getLogger(__name__)

_VALID_MODES = frozenset({"auto", "ollama", "heuristic"})


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class WorkspaceSettingsStore:
    """Tenant-partitioned persistence for per-workspace AI extraction/synthesis settings."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
        app_env: str | None = None,
    ) -> None:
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

    def close(self) -> None:
        if self._owns_engine:
            self.engine.dispose()

    def get(
        self,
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
        tbl = self.tables["workspace_settings"]
        with self.engine.connect() as conn:
            row = conn.execute(
                select(tbl).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
            ).first()
        base = {
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "ollama_model": settings.ollama_model,
            "extraction_mode": settings.extraction_mode,
            "synthesis_mode": settings.synthesis_mode,
            "updated_by_user_id": None,
            "updated_at": None,
        }
        if row is not None:
            mapping = dict(row._mapping)
            if mapping.get("ollama_model"):
                base["ollama_model"] = str(mapping["ollama_model"])
            if mapping.get("extraction_mode"):
                base["extraction_mode"] = str(mapping["extraction_mode"])
            if mapping.get("synthesis_mode"):
                base["synthesis_mode"] = str(mapping["synthesis_mode"])
            base["updated_by_user_id"] = mapping.get("updated_by_user_id")
            base["updated_at"] = mapping.get("updated_at")
        return base

    def update(
        self,
        *,
        ollama_model: str | None = None,
        extraction_mode: Literal["auto", "ollama", "heuristic"] | None = None,
        synthesis_mode: Literal["auto", "ollama", "heuristic"] | None = None,
        updated_by_user_id: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        if extraction_mode is not None and extraction_mode not in _VALID_MODES:
            raise ValueError(f"Unsupported extraction_mode: {extraction_mode!r}")
        if synthesis_mode is not None and synthesis_mode not in _VALID_MODES:
            raise ValueError(f"Unsupported synthesis_mode: {synthesis_mode!r}")

        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["workspace_settings"]
        now = _now_iso()
        clean_model = (ollama_model or "").strip() or None if ollama_model is not None else None
        if clean_model is not None and len(clean_model) > 128:
            raise ValueError("ollama_model exceeds maximum length of 128 characters.")
        actor = updated_by_user_id
        if actor is None and tenant_context is not None:
            actor = tenant_context.principal_id

        def _tx(conn: Connection) -> None:
            existing = conn.execute(
                select(tbl).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
            ).first()
            if existing is None:
                conn.execute(
                    tbl.insert().values(
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        ollama_model=clean_model,
                        extraction_mode=extraction_mode,
                        synthesis_mode=synthesis_mode,
                        updated_by_user_id=actor,
                        updated_at=now,
                    )
                )
            else:
                cur = dict(existing._mapping)
                conn.execute(
                    update(tbl)
                    .where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
                    .values(
                        ollama_model=clean_model if clean_model is not None else cur.get("ollama_model"),
                        extraction_mode=extraction_mode if extraction_mode is not None else cur.get("extraction_mode"),
                        synthesis_mode=synthesis_mode if synthesis_mode is not None else cur.get("synthesis_mode"),
                        updated_by_user_id=actor if actor is not None else cur.get("updated_by_user_id"),
                        updated_at=now,
                    )
                )

        run_db_write_tx(self.engine, _tx)
        return self.get(org_id=eff_org, workspace_id=eff_ws, tenant_context=tenant_context)


class AuditLogStore:
    """Durable relational audit-event store partitioned by organization and workspace."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
        app_env: str | None = None,
    ) -> None:
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self._owns_engine = engine is None
        if engine is not None:
            self.engine = engine
        else:
            url = resolve_control_plane_database_url(
                database_url=database_url,
                storage_dir=storage_dir,
                app_env=app_env,
            )
            self.engine = create_control_plane_engine(url)
        self.metadata, self.tables = build_control_plane_metadata()
        env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
        if self._owns_engine and env in SQLITE_ALLOWED_ENVS:
            self.metadata.create_all(self.engine)

    def close(self) -> None:
        if self._owns_engine:
            self.engine.dispose()

    def record_event(
        self,
        *,
        action: str,
        outcome: str,
        actor_principal_id: str,
        actor_type: str = "user",
        org_id: str | None = None,
        workspace_id: str | None = None,
        resource_type: str = "authz",
        resource_id: str = "",
        correlation_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        aid = f"aud-{uuid.uuid4().hex[:16]}"
        now = _now_iso()
        cid = correlation_id or get_correlation_id() or ""
        safe_meta_raw = json.dumps(metadata or {}, ensure_ascii=False, default=str)
        safe_meta = redact_secrets(safe_meta_raw)
        tbl = self.tables["audit_events"]

        def _clip(val: str | None, max_len: int) -> str | None:
            if val is None:
                return None
            return str(val)[:max_len]

        row = {
            "audit_id": aid,
            "org_id": _clip(org_id, 64),
            "workspace_id": _clip(workspace_id, 64),
            "actor_principal_id": _clip(actor_principal_id or "", 128) or "",
            "actor_type": _clip(actor_type or "user", 32) or "user",
            "action": _clip(action or "", 128) or "",
            "resource_type": _clip(resource_type or "authz", 64) or "authz",
            "resource_id": _clip(resource_id or "", 128) or "",
            "outcome": _clip(outcome or "", 32) or "",
            "correlation_id": _clip(cid, 64) or None,
            "metadata_json": safe_meta,
            "created_at": now,
        }

        def _tx(conn: Connection) -> None:
            conn.execute(tbl.insert().values(**row))

        run_db_write_tx(self.engine, _tx)
        return row

    def list_events(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        tbl = self.tables["audit_events"]
        conds = []
        if org_id is not None:
            conds.append(tbl.c.org_id == org_id)
        if workspace_id is not None:
            conds.append(tbl.c.workspace_id == workspace_id)
        stmt = select(tbl)
        if conds:
            stmt = stmt.where(and_(*conds))
        stmt = stmt.order_by(tbl.c.created_at.desc()).limit(max(1, min(500, limit)))
        with self.engine.connect() as conn:
            rows = conn.execute(stmt).all()
        results: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r._mapping)
            try:
                d["metadata"] = json.loads(d.pop("metadata_json") or "{}")
            except Exception:
                d["metadata"] = {}
            results.append(d)
        return results
