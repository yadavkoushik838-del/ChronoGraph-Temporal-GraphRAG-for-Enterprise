from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import and_, select
from sqlalchemy.engine import Engine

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
from app.observability import get_correlation_id


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class EvaluationStore:
    """Tenant-scoped SQL persistence for reproducible GraphRAG evaluation runs."""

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
        self._lock = threading.RLock()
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

    def _row_to_dto(self, row: Any, *, include_results: bool = True) -> dict[str, Any]:
        try:
            metrics = json.loads(row["metrics_json"] or "{}")
        except json.JSONDecodeError:
            metrics = {}
        results: list[dict[str, Any]] = []
        if include_results:
            try:
                results = json.loads(row["results_json"] or "[]")
            except json.JSONDecodeError:
                results = []
        dto: dict[str, Any] = {
            "eval_run_id": row["eval_run_id"],
            "org_id": row["org_id"],
            "workspace_id": row["workspace_id"],
            "dataset_name": row["dataset_name"],
            "dataset_version": row["dataset_version"],
            "retrieval_mode": row["retrieval_mode"],
            "synthesis_mode": row["synthesis_mode"],
            "provider": row["provider"],
            "model": row["model"],
            "case_count": int(row["case_count"] or 0),
            "passed_count": int(row["passed_count"] or 0),
            "metrics": metrics,
            "triggered_by_user_id": row.get("triggered_by_user_id"),
            "correlation_id": row.get("correlation_id"),
            "duration_ms": round(float(row["duration_ms"] or 0.0), 2),
            "created_at": row["created_at"],
        }
        if include_results:
            dto["results"] = results
        return dto

    def save_run(
        self,
        report: dict[str, Any],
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
        run_id = str(report.get("eval_run_id") or f"eval-{uuid.uuid4().hex[:12]}")
        actor = tenant_context.principal_id if tenant_context else None
        cid = (tenant_context.correlation_id if tenant_context and tenant_context.correlation_id else None) or get_correlation_id()
        now = str(report.get("created_at") or _now_iso())
        metrics = report.get("metrics") or {}
        results = report.get("results") or []
        values = {
            "eval_run_id": run_id,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "dataset_name": str(report.get("dataset_name") or "unknown")[:128],
            "dataset_version": str(report.get("dataset_version") or "1.0.0")[:32],
            "retrieval_mode": str(report.get("retrieval_mode") or "hybrid")[:32],
            "synthesis_mode": str(report.get("synthesis_mode") or "heuristic")[:32],
            "provider": str(report.get("provider"))[:48] if report.get("provider") else None,
            "model": str(report.get("model"))[:128] if report.get("model") else None,
            "case_count": int(metrics.get("case_count", len(results))),
            "passed_count": int(metrics.get("passed_count", 0)),
            "metrics_json": json.dumps(metrics, ensure_ascii=True),
            "results_json": json.dumps(results, ensure_ascii=True),
            "triggered_by_user_id": actor[:64] if actor else None,
            "correlation_id": cid[:64] if cid else None,
            "duration_ms": float(report.get("duration_ms") or 0.0),
            "created_at": now,
        }
        tbl = self.tables["evaluation_runs"]
        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )
            run_db_write_tx(self.engine, lambda conn: conn.execute(tbl.insert().values(**values)))
        return self.get_run(run_id, org_id=eff_org, workspace_id=eff_ws) or {**report, "eval_run_id": run_id}

    def list_runs(
        self,
        *,
        dataset_name: str | None = None,
        limit: int = 20,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["evaluation_runs"]
        stmt = select(tbl).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
        if dataset_name and dataset_name.strip():
            stmt = stmt.where(tbl.c.dataset_name == dataset_name.strip())
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = (
                    conn.execute(
                        stmt.order_by(tbl.c.created_at.desc()).limit(max(1, min(100, int(limit))))
                    )
                    .mappings()
                    .all()
                )
        return [self._row_to_dto(r, include_results=False) for r in rows]

    def get_run(
        self,
        eval_run_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["evaluation_runs"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                row = (
                    conn.execute(
                        select(tbl).where(
                            and_(
                                tbl.c.eval_run_id == eval_run_id,
                                tbl.c.org_id == eff_org,
                                tbl.c.workspace_id == eff_ws,
                            )
                        )
                    )
                    .mappings()
                    .first()
                )
        if row is None:
            return None
        return self._row_to_dto(row, include_results=True)
