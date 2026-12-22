from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import and_, delete, func, select, update
from sqlalchemy.engine import Engine

from app.auth.context import TenantContext, resolve_tenant_scope
from app.auth.rbac import PERM_WS_INVESTIGATION_CREATE, PERM_WS_INVESTIGATION_MANAGE_ALL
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


class InvestigationConflictError(RuntimeError):
    """Raised when optimistic concurrency version check fails on an investigation."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_json(raw: Any, fallback: Any) -> Any:
    if isinstance(raw, type(fallback)):
        return raw
    if not raw or not isinstance(raw, str):
        return fallback
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, type(fallback)):
            return parsed
    except Exception:
        pass
    return fallback


def can_modify_investigation(investigation: dict[str, Any], ctx: TenantContext) -> bool:
    """Return True if principal can manage all investigations or owns this investigation with create permission."""
    if ctx.has_permission(PERM_WS_INVESTIGATION_MANAGE_ALL):
        return True
    if ctx.has_permission(PERM_WS_INVESTIGATION_CREATE):
        owner = str(investigation.get("owner_user_id") or "").strip()
        return bool(owner and owner == ctx.principal_id)
    return False


class InvestigationWorkspaceStore:
    """Tenant-partitioned relational persistence for collaborative forensic investigations and notes."""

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

    def _scope(self, tenant_context: TenantContext | None) -> tuple[str, str]:
        return resolve_tenant_scope(
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )

    @staticmethod
    def _row_to_summary(row: dict[str, Any], *, note_count: int = 0) -> dict[str, Any]:
        citations = _parse_json(row.get("citations_json"), [])
        evidence = _parse_json(row.get("evidence_json"), [])
        conflicts = _parse_json(row.get("conflicts_json"), [])
        return {
            "investigation_id": row["investigation_id"],
            "org_id": row["org_id"],
            "workspace_id": row["workspace_id"],
            "title": row["title"],
            "description": row.get("description") or "",
            "question": row.get("question") or "",
            "status": row["status"],
            "severity": row["severity"],
            "owner_user_id": row.get("owner_user_id"),
            "assigned_to_user_id": row.get("assigned_to_user_id"),
            "session_id": row.get("session_id"),
            "as_of": row.get("as_of"),
            "valid_at": row.get("valid_at"),
            "tx_as_of": row.get("tx_as_of"),
            "synthesis_mode": row.get("synthesis_mode") or "",
            "tags": _parse_json(row.get("tags_json"), []),
            "citation_count": len(citations),
            "evidence_count": len(evidence),
            "conflict_count": len(conflicts),
            "note_count": int(note_count),
            "version": int(row.get("version") or 1),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _row_to_detail(row: dict[str, Any], notes: list[dict[str, Any]]) -> dict[str, Any]:
        summary = InvestigationWorkspaceStore._row_to_summary(row, note_count=len(notes))
        summary.update(
            {
                "answer_snapshot": row.get("answer_snapshot") or "",
                "citations": _parse_json(row.get("citations_json"), []),
                "evidence": _parse_json(row.get("evidence_json"), []),
                "subgraph": _parse_json(row.get("subgraph_json"), {}),
                "conflicts": _parse_json(row.get("conflicts_json"), []),
                "timeline_events": _parse_json(row.get("timeline_events_json"), []),
                "notes": notes,
            }
        )
        return summary

    @staticmethod
    def _note_row_to_dict(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "note_id": row["note_id"],
            "investigation_id": row["investigation_id"],
            "org_id": row["org_id"],
            "workspace_id": row["workspace_id"],
            "author_user_id": row.get("author_user_id"),
            "author_type": row.get("author_type") or "user",
            "note_type": row.get("note_type") or "finding",
            "body": row.get("body") or "",
            "cited_source_ids": _parse_json(row.get("cited_source_ids_json"), []),
            "created_at": row["created_at"],
        }

    def list_investigations(
        self,
        *,
        status: str | None = None,
        severity: str | None = None,
        limit: int = 50,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        eff_org, eff_ws = self._scope(tenant_context)
        tbl = self.tables["investigations"]
        ntbl = self.tables["investigation_notes"]
        bounded = max(1, min(200, int(limit)))
        with self.engine.connect() as conn:
            stmt = select(tbl).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
            if status:
                stmt = stmt.where(tbl.c.status == status.strip().lower())
            if severity:
                stmt = stmt.where(tbl.c.severity == severity.strip().lower())
            rows = conn.execute(
                stmt.order_by(tbl.c.updated_at.desc(), tbl.c.created_at.desc()).limit(bounded)
            ).all()
            inv_ids = [r._mapping["investigation_id"] for r in rows]
            note_counts: dict[str, int] = {}
            if inv_ids:
                counts_rows = conn.execute(
                    select(ntbl.c.investigation_id, func.count().label("cnt"))
                    .where(
                        and_(
                            ntbl.c.org_id == eff_org,
                            ntbl.c.workspace_id == eff_ws,
                            ntbl.c.investigation_id.in_(inv_ids),
                        )
                    )
                    .group_by(ntbl.c.investigation_id)
                ).all()
                for cr in counts_rows:
                    note_counts[str(cr._mapping["investigation_id"])] = int(cr._mapping["cnt"] or 0)
        return [
            self._row_to_summary(
                dict(r._mapping),
                note_count=note_counts.get(str(r._mapping["investigation_id"]), 0),
            )
            for r in rows
        ]

    def get_investigation(
        self,
        investigation_id: str,
        *,
        include_notes: bool = True,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = self._scope(tenant_context)
        inv_tbl = self.tables["investigations"]
        note_tbl = self.tables["investigation_notes"]
        with self.engine.connect() as conn:
            row = conn.execute(
                select(inv_tbl).where(
                    and_(
                        inv_tbl.c.investigation_id == investigation_id,
                        inv_tbl.c.org_id == eff_org,
                        inv_tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if row is None:
                return None
            notes: list[dict[str, Any]] = []
            if include_notes:
                n_rows = conn.execute(
                    select(note_tbl)
                    .where(
                        and_(
                            note_tbl.c.investigation_id == investigation_id,
                            note_tbl.c.org_id == eff_org,
                            note_tbl.c.workspace_id == eff_ws,
                        )
                    )
                    .order_by(note_tbl.c.created_at.asc(), note_tbl.c.note_id.asc())
                ).all()
                notes = [self._note_row_to_dict(dict(nr._mapping)) for nr in n_rows]
        return self._row_to_detail(dict(row._mapping), notes)

    def create_investigation(
        self,
        *,
        title: str,
        description: str = "",
        question: str = "",
        status: str = "open",
        severity: str = "medium",
        assigned_to_user_id: str | None = None,
        session_id: str | None = None,
        as_of: str | None = None,
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        answer_snapshot: str = "",
        synthesis_mode: str = "",
        tags: list[str] | None = None,
        citations: list[dict[str, Any]] | None = None,
        evidence: list[dict[str, Any]] | None = None,
        subgraph: dict[str, Any] | None = None,
        conflicts: list[dict[str, Any]] | None = None,
        timeline_events: list[dict[str, Any]] | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        eff_org, eff_ws = self._scope(tenant_context)
        inv_id = f"inv-{uuid.uuid4().hex[:14]}"
        now = _now_iso()
        owner_id = tenant_context.principal_id if tenant_context is not None else "anonymous"
        clean_tags = [str(t).strip()[:48] for t in (tags or []) if str(t).strip()][:20]

        payload = {
            "investigation_id": inv_id,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "title": str(title).strip()[:200],
            "description": str(description or "")[:4000],
            "question": str(question or "")[:1500],
            "status": str(status or "open").strip().lower()[:32],
            "severity": str(severity or "medium").strip().lower()[:24],
            "owner_user_id": owner_id[:64] if owner_id else None,
            "assigned_to_user_id": (assigned_to_user_id or "").strip()[:64] or None,
            "session_id": (session_id or "").strip()[:64] or None,
            "as_of": (as_of or "").strip()[:40] or None,
            "valid_at": (valid_at or "").strip()[:40] or None,
            "tx_as_of": (tx_as_of or "").strip()[:40] or None,
            "answer_snapshot": str(answer_snapshot or "")[:32000],
            "synthesis_mode": str(synthesis_mode or "")[:48],
            "tags_json": json.dumps(clean_tags, ensure_ascii=False),
            "citations_json": json.dumps(citations or [], ensure_ascii=False, default=str),
            "evidence_json": json.dumps(evidence or [], ensure_ascii=False, default=str),
            "subgraph_json": json.dumps(subgraph or {}, ensure_ascii=False, default=str),
            "conflicts_json": json.dumps(conflicts or [], ensure_ascii=False, default=str),
            "timeline_events_json": json.dumps(timeline_events or [], ensure_ascii=False, default=str),
            "version": 1,
            "created_at": now,
            "updated_at": now,
        }
        tbl = self.tables["investigations"]
        with self._lock:
            with sqlite_lock_scope(self._lock, self.engine):
                ensure_default_workspace_rows(
                    self.engine,
                    default_org_id=eff_org,
                    default_workspace_id=eff_ws,
                )
                run_db_write_tx(self.engine, lambda conn: conn.execute(tbl.insert().values(payload)))
        return self._row_to_detail(payload, [])

    def update_investigation(
        self,
        investigation_id: str,
        *,
        title: str | None = None,
        description: str | None = None,
        status: str | None = None,
        severity: str | None = None,
        assigned_to_user_id: str | None = None,
        tags: list[str] | None = None,
        expected_version: int | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = self._scope(tenant_context)
        tbl = self.tables["investigations"]
        now = _now_iso()

        def _tx(conn: Any) -> bool:
            existing = conn.execute(
                select(tbl).where(
                    and_(
                        tbl.c.investigation_id == investigation_id,
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if existing is None:
                return False
            cur = dict(existing._mapping)
            cur_ver = int(cur.get("version") or 1)
            if expected_version is not None and cur_ver != int(expected_version):
                raise InvestigationConflictError(
                    f"Version conflict: expected {expected_version}, current {cur_ver}."
                )
            updates: dict[str, Any] = {
                "version": cur_ver + 1,
                "updated_at": now,
            }
            if title is not None:
                updates["title"] = str(title).strip()[:200]
            if description is not None:
                updates["description"] = str(description)[:4000]
            if status is not None:
                updates["status"] = str(status).strip().lower()[:32]
            if severity is not None:
                updates["severity"] = str(severity).strip().lower()[:24]
            if assigned_to_user_id is not None:
                updates["assigned_to_user_id"] = assigned_to_user_id.strip()[:64] or None
            if tags is not None:
                clean_tags = [str(t).strip()[:48] for t in tags if str(t).strip()][:20]
                updates["tags_json"] = json.dumps(clean_tags, ensure_ascii=False)
            conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.investigation_id == investigation_id,
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                    )
                )
                .values(**updates)
            )
            return True

        with self._lock:
            with sqlite_lock_scope(self._lock, self.engine):
                found = run_db_write_tx(self.engine, _tx)
        if not found:
            return None
        return self.get_investigation(investigation_id, include_notes=True, tenant_context=tenant_context)

    def save_query_snapshot(
        self,
        investigation_id: str,
        *,
        question: str,
        as_of: str | None = None,
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        answer_snapshot: str = "",
        synthesis_mode: str = "",
        citations: list[dict[str, Any]] | None = None,
        evidence: list[dict[str, Any]] | None = None,
        subgraph: dict[str, Any] | None = None,
        conflicts: list[dict[str, Any]] | None = None,
        timeline_events: list[dict[str, Any]] | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = self._scope(tenant_context)
        tbl = self.tables["investigations"]
        now = _now_iso()

        def _tx(conn: Any) -> bool:
            existing = conn.execute(
                select(tbl.c.version).where(
                    and_(
                        tbl.c.investigation_id == investigation_id,
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if existing is None:
                return False
            cur_ver = int(existing._mapping["version"] or 1)
            conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.investigation_id == investigation_id,
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                    )
                )
                .values(
                    question=str(question or "")[:1500],
                    as_of=(as_of or "").strip()[:40] or None,
                    valid_at=(valid_at or "").strip()[:40] or None,
                    tx_as_of=(tx_as_of or "").strip()[:40] or None,
                    answer_snapshot=str(answer_snapshot or "")[:32000],
                    synthesis_mode=str(synthesis_mode or "")[:48],
                    citations_json=json.dumps(citations or [], ensure_ascii=False, default=str),
                    evidence_json=json.dumps(evidence or [], ensure_ascii=False, default=str),
                    subgraph_json=json.dumps(subgraph or {}, ensure_ascii=False, default=str),
                    conflicts_json=json.dumps(conflicts or [], ensure_ascii=False, default=str),
                    timeline_events_json=json.dumps(timeline_events or [], ensure_ascii=False, default=str),
                    version=cur_ver + 1,
                    updated_at=now,
                )
            )
            return True

        with self._lock:
            with sqlite_lock_scope(self._lock, self.engine):
                found = run_db_write_tx(self.engine, _tx)
        if not found:
            return None
        return self.get_investigation(investigation_id, include_notes=True, tenant_context=tenant_context)

    def delete_investigation(
        self,
        investigation_id: str,
        *,
        tenant_context: TenantContext | None = None,
    ) -> bool:
        eff_org, eff_ws = self._scope(tenant_context)
        tbl = self.tables["investigations"]
        ntbl = self.tables["investigation_notes"]

        def _tx(conn: Any) -> bool:
            conn.execute(
                delete(ntbl).where(
                    and_(
                        ntbl.c.investigation_id == investigation_id,
                        ntbl.c.org_id == eff_org,
                        ntbl.c.workspace_id == eff_ws,
                    )
                )
            )
            res = conn.execute(
                delete(tbl).where(
                    and_(
                        tbl.c.investigation_id == investigation_id,
                        tbl.c.org_id == eff_org,
                        tbl.c.workspace_id == eff_ws,
                    )
                )
            )
            return bool(res.rowcount and int(res.rowcount) > 0)

        with self._lock:
            with sqlite_lock_scope(self._lock, self.engine):
                return bool(run_db_write_tx(self.engine, _tx))

    def add_note(
        self,
        investigation_id: str,
        *,
        note_type: str = "finding",
        body: str,
        cited_source_ids: list[str] | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = self._scope(tenant_context)
        inv_tbl = self.tables["investigations"]
        note_tbl = self.tables["investigation_notes"]
        now = _now_iso()
        author_id = tenant_context.principal_id if tenant_context is not None else "anonymous"
        author_type = tenant_context.principal_type if tenant_context is not None else "user"
        clean_cites = [str(s).strip()[:128] for s in (cited_source_ids or []) if str(s).strip()][:50]

        note_row = {
            "note_id": f"note-{uuid.uuid4().hex[:14]}",
            "investigation_id": investigation_id,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "author_user_id": author_id[:64] if author_id else None,
            "author_type": str(author_type)[:32],
            "note_type": str(note_type or "finding").strip().lower()[:32],
            "body": str(body).strip()[:6000],
            "cited_source_ids_json": json.dumps(clean_cites, ensure_ascii=False),
            "created_at": now,
        }

        def _tx(conn: Any) -> bool:
            existing = conn.execute(
                select(inv_tbl.c.investigation_id).where(
                    and_(
                        inv_tbl.c.investigation_id == investigation_id,
                        inv_tbl.c.org_id == eff_org,
                        inv_tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if existing is None:
                return False
            conn.execute(note_tbl.insert().values(note_row))
            conn.execute(
                update(inv_tbl)
                .where(
                    and_(
                        inv_tbl.c.investigation_id == investigation_id,
                        inv_tbl.c.org_id == eff_org,
                        inv_tbl.c.workspace_id == eff_ws,
                    )
                )
                .values(updated_at=now)
            )
            return True

        with self._lock:
            with sqlite_lock_scope(self._lock, self.engine):
                found = run_db_write_tx(self.engine, _tx)
        if not found:
            return None
        return self._note_row_to_dict(note_row)
