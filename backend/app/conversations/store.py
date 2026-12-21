from __future__ import annotations

import copy
import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import and_, delete, func, select, update
from sqlalchemy.engine import Connection, Engine

from app.auth.context import TenantContext, resolve_tenant_scope
from app.auth.rbac import PERM_WS_INVESTIGATION_MANAGE_ALL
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


def _for_update(stmt: Any, conn: Connection) -> Any:
    if getattr(conn.dialect, "name", "") == "postgresql":
        return stmt.with_for_update()
    return stmt


class ConversationStore:
    """Tenant-partitioned SQL repository for multi-turn forensic investigation chat sessions."""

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
        self.file_path = Path(storage_dir) / "conversations.json"
        self._lock = threading.RLock()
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
        """Idempotently backfill pre-Phase 3.3 conversations.json records into the default workspace."""
        if not self.file_path.exists():
            return 0
        try:
            loaded = json.loads(self.file_path.read_text(encoding="utf-8"))
        except Exception:
            return 0
        if not isinstance(loaded, dict) or not loaded:
            return 0

        conv_tbl = self.tables["conversations"]
        msg_tbl = self.tables["conversation_messages"]
        imported = 0

        def _tx(conn: Connection) -> int:
            count = 0
            for raw_sid, sess in loaded.items():
                if not isinstance(sess, dict):
                    continue
                sid = str(sess.get("session_id") or raw_sid).strip()
                if not sid:
                    continue
                existing = conn.execute(
                    select(conv_tbl.c.session_id).where(
                        and_(
                            conv_tbl.c.org_id == self.default_org_id,
                            conv_tbl.c.workspace_id == self.default_workspace_id,
                            conv_tbl.c.session_id == sid,
                        )
                    )
                ).first()
                if existing is not None:
                    continue
                now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                created_at = str(sess.get("created_at") or now)
                updated_at = str(sess.get("updated_at") or created_at)
                title = str(sess.get("title") or "Migrated Investigation")[:250]
                conn.execute(
                    conv_tbl.insert().values(
                        session_id=sid,
                        org_id=self.default_org_id,
                        workspace_id=self.default_workspace_id,
                        created_by_user_id=None,
                        visibility="workspace",
                        title=title,
                        created_at=created_at,
                        updated_at=updated_at,
                    )
                )
                for idx, msg in enumerate(sess.get("messages") or []):
                    if not isinstance(msg, dict):
                        continue
                    mid = str(msg.get("id") or f"msg-{uuid.uuid4().hex[:12]}")[:64]
                    if conn.execute(select(msg_tbl.c.message_id).where(msg_tbl.c.message_id == mid)).first() is not None:
                        mid = f"msg-{uuid.uuid4().hex[:12]}"
                    meta_obj = msg.get("metadata")
                    conn.execute(
                        msg_tbl.insert().values(
                            message_id=mid,
                            session_id=sid,
                            org_id=self.default_org_id,
                            workspace_id=self.default_workspace_id,
                            seq_index=idx,
                            role=str(msg.get("role") or "user")[:32],
                            content=str(msg.get("content") or ""),
                            timestamp=str(msg.get("timestamp") or updated_at),
                            metadata_json=json.dumps(meta_obj if isinstance(meta_obj, dict) else {}),
                        )
                    )
                count += 1
            return count

        with sqlite_lock_scope(self._lock, self.engine):
            imported = run_db_write_tx(self.engine, _tx)
        return imported

    @staticmethod
    def _can_view_session(row: dict[str, Any], ctx: TenantContext | None) -> bool:
        visibility = str(row.get("visibility") or "workspace")
        if visibility != "private" or ctx is None:
            return True
        if ctx.has_permission(PERM_WS_INVESTIGATION_MANAGE_ALL):
            return True
        owner = row.get("created_by_user_id")
        return owner is None or owner == ctx.principal_id

    @staticmethod
    def _message_to_dict(row_map: dict[str, Any]) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "id": row_map["message_id"],
            "role": row_map["role"],
            "content": row_map["content"],
            "timestamp": row_map["timestamp"],
        }
        if row_map["role"] == "assistant":
            try:
                meta = json.loads(row_map.get("metadata_json") or "{}")
            except Exception:
                meta = {}
            payload["metadata"] = meta if isinstance(meta, dict) else {}
        return payload

    @property
    def sessions(self) -> dict[str, dict[str, Any]]:
        """Compatibility view returning sessions scoped to the active tenant context."""
        listed = self.list_sessions()
        result: dict[str, dict[str, Any]] = {}
        for item in listed:
            full = self.get_session(item["session_id"])
            if full is not None:
                result[item["session_id"]] = full
        return result

    def list_sessions(
        self,
        *,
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
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()

        conv_tbl = self.tables["conversations"]
        msg_tbl = self.tables["conversation_messages"]
        with sqlite_lock_scope(self._lock, self.engine), self.engine.connect() as conn:
            sess_rows = conn.execute(
                select(conv_tbl)
                .where(and_(conv_tbl.c.org_id == eff_org, conv_tbl.c.workspace_id == eff_ws))
                .order_by(conv_tbl.c.updated_at.desc())
            ).all()
            count_rows = conn.execute(
                select(msg_tbl.c.session_id, func.count(msg_tbl.c.message_id))
                .where(and_(msg_tbl.c.org_id == eff_org, msg_tbl.c.workspace_id == eff_ws))
                .group_by(msg_tbl.c.session_id)
            ).all()
        counts = {str(mr[0]): int(mr[1]) for mr in count_rows}

        items: list[dict[str, Any]] = []
        for row in sess_rows:
            d = dict(row._mapping)
            if not self._can_view_session(d, ctx):
                continue
            items.append(
                {
                    "session_id": d["session_id"],
                    "org_id": d["org_id"],
                    "workspace_id": d["workspace_id"],
                    "created_by_user_id": d.get("created_by_user_id"),
                    "visibility": d.get("visibility", "workspace"),
                    "title": d["title"],
                    "created_at": d["created_at"],
                    "updated_at": d["updated_at"],
                    "message_count": counts.get(d["session_id"], 0),
                }
            )
        return items

    def create_session(
        self,
        title: str = "New Investigation",
        *,
        session_id: str | None = None,
        visibility: Literal["workspace", "private"] = "workspace",
        created_by_user_id: str | None = None,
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
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()
        owner_id = created_by_user_id if created_by_user_id is not None else (ctx.principal_id if ctx else None)
        eff_vis = visibility if visibility in {"workspace", "private"} else "workspace"
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        custom_sid = (session_id or "").strip()
        if custom_sid and len(custom_sid) > 64:
            raise ValueError("session_id exceeds maximum length of 64 characters.")
        sid = custom_sid or f"chat-{uuid.uuid4().hex[:10]}"
        conv_tbl = self.tables["conversations"]

        def _tx(conn: Connection) -> None:
            conn.execute(
                conv_tbl.insert().values(
                    session_id=sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    created_by_user_id=owner_id,
                    visibility=eff_vis,
                    title=(title or "New Investigation")[:250],
                    created_at=now,
                    updated_at=now,
                )
            )

        with sqlite_lock_scope(self._lock, self.engine):
            run_db_write_tx(self.engine, _tx)

        return {
            "session_id": sid,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "created_by_user_id": owner_id,
            "visibility": eff_vis,
            "title": (title or "New Investigation")[:250],
            "created_at": now,
            "updated_at": now,
            "messages": [],
        }

    def get_session(
        self,
        session_id: str,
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
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()

        conv_tbl = self.tables["conversations"]
        msg_tbl = self.tables["conversation_messages"]
        with sqlite_lock_scope(self._lock, self.engine), self.engine.connect() as conn:
            row = conn.execute(
                select(conv_tbl).where(
                    and_(
                        conv_tbl.c.session_id == session_id,
                        conv_tbl.c.org_id == eff_org,
                        conv_tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if row is None:
                return None
            sess = dict(row._mapping)
            if not self._can_view_session(sess, ctx):
                return None
            msgs = conn.execute(
                select(msg_tbl)
                .where(
                    and_(
                        msg_tbl.c.session_id == session_id,
                        msg_tbl.c.org_id == eff_org,
                        msg_tbl.c.workspace_id == eff_ws,
                    )
                )
                .order_by(msg_tbl.c.seq_index.asc())
            ).all()

        return {
            "session_id": sess["session_id"],
            "org_id": sess["org_id"],
            "workspace_id": sess["workspace_id"],
            "created_by_user_id": sess.get("created_by_user_id"),
            "visibility": sess.get("visibility", "workspace"),
            "title": sess["title"],
            "created_at": sess["created_at"],
            "updated_at": sess["updated_at"],
            "messages": [self._message_to_dict(dict(m._mapping)) for m in msgs],
        }

    def validate_session_access(
        self,
        session_id: str | None,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        """Verify tenant-scoped session access before generating or streaming responses.

        Lookups are strictly bounded to `(org_id, workspace_id)` to avoid cross-tenant
        session existence oracles, while failing closed on unauthorized private sessions
        inside the caller's own workspace before any LLM output or SSE chunks are emitted.
        """
        target_sid = (session_id or "").strip()
        if not target_sid:
            return None
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()

        conv_tbl = self.tables["conversations"]
        with sqlite_lock_scope(self._lock, self.engine), self.engine.connect() as conn:
            row = conn.execute(
                select(conv_tbl).where(
                    and_(
                        conv_tbl.c.org_id == eff_org,
                        conv_tbl.c.workspace_id == eff_ws,
                        conv_tbl.c.session_id == target_sid,
                    )
                )
            ).first()
        if row is None:
            return None
        sess = dict(row._mapping)
        if not self._can_view_session(sess, ctx):
            raise PermissionError(
                "Principal lacks access to append to this private conversation."
            )
        return sess

    def append_turn(
        self,
        session_id: str | None,
        question: str,
        response_payload: dict[str, Any],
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
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()

        conv_tbl = self.tables["conversations"]
        msg_tbl = self.tables["conversation_messages"]
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        owner_id = ctx.principal_id if ctx else None
        title_snippet = (question[:56] + ("..." if len(question) > 56 else ""))[:250]

        def _tx(conn: Connection) -> str:
            target_sid = (session_id or "").strip() or None
            existing_row = None
            if target_sid:
                # Strictly tenant-scoped lookup + row lock to serialize concurrent turns
                # and prevent cross-tenant existence oracles.
                scoped_row = conn.execute(
                    _for_update(
                        select(conv_tbl).where(
                            and_(
                                conv_tbl.c.org_id == eff_org,
                                conv_tbl.c.workspace_id == eff_ws,
                                conv_tbl.c.session_id == target_sid,
                            )
                        ),
                        conn,
                    )
                ).first()
                if scoped_row is not None:
                    scoped_dict = dict(scoped_row._mapping)
                    if not self._can_view_session(scoped_dict, ctx):
                        raise PermissionError(
                            "Principal lacks access to append to this private conversation."
                        )
                    existing_row = scoped_dict

            if existing_row is None:
                target_sid = f"chat-{uuid.uuid4().hex[:10]}"
                conn.execute(
                    conv_tbl.insert().values(
                        session_id=target_sid,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        created_by_user_id=owner_id,
                        visibility="workspace",
                        title=title_snippet,
                        created_at=now,
                        updated_at=now,
                    )
                )
                next_seq = 0
            else:
                max_seq = conn.execute(
                    select(func.max(msg_tbl.c.seq_index)).where(
                        and_(
                            msg_tbl.c.org_id == eff_org,
                            msg_tbl.c.workspace_id == eff_ws,
                            msg_tbl.c.session_id == target_sid,
                        )
                    )
                ).scalar()
                next_seq = (int(max_seq) + 1) if max_seq is not None else 0
                update_vals: dict[str, Any] = {"updated_at": now}
                if max_seq is None:
                    update_vals["title"] = title_snippet
                conn.execute(
                    update(conv_tbl)
                    .where(
                        and_(
                            conv_tbl.c.org_id == eff_org,
                            conv_tbl.c.workspace_id == eff_ws,
                            conv_tbl.c.session_id == target_sid,
                        )
                    )
                    .values(**update_vals)
                )

            assistant_meta = {
                "citations": response_payload.get("citations", []),
                "evidence": response_payload.get("evidence", []),
                "subgraph": response_payload.get("subgraph", {}),
                "follow_up_questions": response_payload.get("follow_up_questions", []),
                "synthesis_mode": response_payload.get("synthesis_mode", ""),
                "query_plan": response_payload.get("query_plan"),
                "sections": response_payload.get("sections"),
            }
            conn.execute(
                msg_tbl.insert().values(
                    message_id=f"msg-{uuid.uuid4().hex[:10]}",
                    session_id=target_sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    seq_index=next_seq,
                    role="user",
                    content=question,
                    timestamp=now,
                    metadata_json="{}",
                )
            )
            conn.execute(
                msg_tbl.insert().values(
                    message_id=f"msg-{uuid.uuid4().hex[:10]}",
                    session_id=target_sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    seq_index=next_seq + 1,
                    role="assistant",
                    content=str(response_payload.get("answer", "")),
                    timestamp=now,
                    metadata_json=json.dumps(copy.deepcopy(assistant_meta), ensure_ascii=False, default=str),
                )
            )
            return target_sid

        with sqlite_lock_scope(self._lock, self.engine):
            resolved_sid = run_db_write_tx(self.engine, _tx)

        session = self.get_session(
            resolved_sid,
            org_id=eff_org,
            workspace_id=eff_ws,
            tenant_context=tenant_context,
        )
        assert session is not None
        return session

    def delete_session(
        self,
        session_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> bool:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        ctx = tenant_context
        if ctx is None:
            from app.auth.context import get_current_tenant_context

            ctx = get_current_tenant_context()
        conv_tbl = self.tables["conversations"]
        msg_tbl = self.tables["conversation_messages"]

        def _tx(conn: Connection) -> bool:
            existing = conn.execute(
                select(conv_tbl).where(
                    and_(
                        conv_tbl.c.session_id == session_id,
                        conv_tbl.c.org_id == eff_org,
                        conv_tbl.c.workspace_id == eff_ws,
                    )
                )
            ).first()
            if existing is None:
                return False
            sess = dict(existing._mapping)
            if not self._can_view_session(sess, ctx):
                return False
            if ctx is not None and not ctx.has_permission(PERM_WS_INVESTIGATION_MANAGE_ALL):
                owner = sess.get("created_by_user_id")
                if owner is not None and owner != ctx.principal_id:
                    raise PermissionError("Cannot delete another principal's conversation without manage_all.")
            conn.execute(
                delete(msg_tbl).where(
                    and_(
                        msg_tbl.c.session_id == session_id,
                        msg_tbl.c.org_id == eff_org,
                        msg_tbl.c.workspace_id == eff_ws,
                    )
                )
            )
            res = conn.execute(
                delete(conv_tbl).where(
                    and_(
                        conv_tbl.c.session_id == session_id,
                        conv_tbl.c.org_id == eff_org,
                        conv_tbl.c.workspace_id == eff_ws,
                    )
                )
            )
            return bool(res.rowcount and res.rowcount > 0)

        with sqlite_lock_scope(self._lock, self.engine):
            return run_db_write_tx(self.engine, _tx)
