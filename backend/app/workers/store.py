from __future__ import annotations

import json
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError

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
from app.observability import get_correlation_id, redact_secrets

VALID_JOB_TYPES = frozenset(
    {"ingest_records", "connector_sync", "reindex_embeddings", "bitemporal_correction", "run_evaluation"}
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class BackgroundJobStore:
    """Tenant-scoped persistent PostgreSQL/SQLite job queue with leases, backoff retries, and DLQ."""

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

    def _row_to_dto(
        self,
        row: Any,
        *,
        attempts: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        try:
            result = json.loads(row["result_json"]) if row["result_json"] else None
        except json.JSONDecodeError:
            result = None
        return {
            "job_id": row["job_id"],
            "org_id": row["org_id"],
            "workspace_id": row["workspace_id"],
            "job_type": row["job_type"],
            "status": row["status"],
            "stage": row["stage"],
            "idempotency_key": row["idempotency_key"],
            "correlation_id": row["correlation_id"],
            "progress_current": int(row["progress_current"] or 0),
            "progress_total": int(row["progress_total"] or 0),
            "attempts": int(row["attempts"] or 0),
            "max_attempts": int(row["max_attempts"] or 3),
            "next_run_at": row["next_run_at"],
            "worker_id": row["worker_id"],
            "error_summary": row["error_summary"],
            "result": result,
            "started_at": row["started_at"],
            "completed_at": row["completed_at"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "attempt_history": attempts or [],
        }

    def _load_attempts_conn(self, conn: Connection, job_id: str) -> list[dict[str, Any]]:
        att = self.tables["background_job_attempts"]
        rows = (
            conn.execute(
                select(att).where(att.c.job_id == job_id).order_by(att.c.attempt_number.asc())
            )
            .mappings()
            .all()
        )
        return [
            {
                "attempt_id": r["attempt_id"],
                "attempt_number": int(r["attempt_number"]),
                "worker_id": r["worker_id"],
                "outcome": r["outcome"],
                "stage": r["stage"],
                "error": r["error"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
            }
            for r in rows
        ]

    def enqueue_job(
        self,
        *,
        job_type: str,
        payload: dict[str, Any],
        idempotency_key: str | None = None,
        max_attempts: int | None = None,
        progress_total: int = 0,
        correlation_id: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> tuple[dict[str, Any], bool]:
        if job_type not in VALID_JOB_TYPES:
            raise ValueError(f"Unsupported background job_type '{job_type}'.")
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        clean_idem = str(idempotency_key).strip()[:128] if idempotency_key else None
        if clean_idem == "":
            clean_idem = None
        eff_max_attempts = max(1, min(10, int(max_attempts or settings.worker_default_max_attempts or 3)))
        created_by_user_id = tenant_context.principal_id[:64] if tenant_context and tenant_context.principal_id else None
        created_by_type = tenant_context.principal_type[:32] if tenant_context and tenant_context.principal_type else "system"
        cid = (correlation_id or (tenant_context.correlation_id if tenant_context else None) or get_correlation_id() or "")[:64] or None
        payload_text = json.dumps(payload, ensure_ascii=True, separators=(",", ":"))
        now_ts = time.time()
        now_iso = _now_iso()
        job_id = f"job-{uuid.uuid4().hex[:16]}"
        tbl = self.tables["background_jobs"]

        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )
            if clean_idem:
                with self.engine.connect() as conn:
                    existing = (
                        conn.execute(
                            select(tbl).where(
                                and_(
                                    tbl.c.org_id == eff_org,
                                    tbl.c.workspace_id == eff_ws,
                                    tbl.c.job_type == job_type,
                                    tbl.c.idempotency_key == clean_idem,
                                )
                            )
                        )
                        .mappings()
                        .first()
                    )
                    if existing is not None:
                        attempts = self._load_attempts_conn(conn, existing["job_id"])
                        return self._row_to_dto(existing, attempts=attempts), True

            def _insert(conn: Connection) -> dict[str, Any]:
                conn.execute(
                    tbl.insert().values(
                        job_id=job_id,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        job_type=job_type,
                        status="queued",
                        stage="queued",
                        idempotency_key=clean_idem,
                        created_by_user_id=created_by_user_id,
                        created_by_type=created_by_type,
                        correlation_id=cid,
                        payload_json=payload_text,
                        result_json=None,
                        error_summary=None,
                        progress_current=0,
                        progress_total=max(0, int(progress_total or 0)),
                        attempts=0,
                        max_attempts=eff_max_attempts,
                        next_run_at=now_ts,
                        worker_id=None,
                        lease_expires_at=None,
                        started_at=None,
                        completed_at=None,
                        created_at=now_iso,
                        updated_at=now_iso,
                    )
                )
                row = conn.execute(select(tbl).where(tbl.c.job_id == job_id)).mappings().one()
                return self._row_to_dto(row, attempts=[])

            try:
                return run_db_write_tx(self.engine, _insert), False
            except IntegrityError:
                if not clean_idem:
                    raise
                with self.engine.connect() as conn:
                    existing = (
                        conn.execute(
                            select(tbl).where(
                                and_(
                                    tbl.c.org_id == eff_org,
                                    tbl.c.workspace_id == eff_ws,
                                    tbl.c.job_type == job_type,
                                    tbl.c.idempotency_key == clean_idem,
                                )
                            )
                        )
                        .mappings()
                        .one()
                    )
                    attempts = self._load_attempts_conn(conn, existing["job_id"])
                    return self._row_to_dto(existing, attempts=attempts), True

    def claim_next_job(
        self,
        *,
        worker_id: str,
        lease_seconds: int = 120,
    ) -> dict[str, Any] | None:
        """Atomically claim the next ready or lease-expired job using SKIP LOCKED on PostgreSQL."""
        tbl = self.tables["background_jobs"]
        att = self.tables["background_job_attempts"]

        with sqlite_lock_scope(self._lock, self.engine):
            def _claim(conn: Connection) -> dict[str, Any] | None:
                now_ts = time.time()
                now_iso = _now_iso()
                claimable = or_(
                    and_(tbl.c.status == "queued", tbl.c.next_run_at <= now_ts),
                    and_(tbl.c.status == "running", tbl.c.lease_expires_at <= now_ts),
                )
                stmt = select(tbl).where(claimable).order_by(tbl.c.next_run_at.asc(), tbl.c.created_at.asc()).limit(1)
                if conn.dialect.name == "postgresql":
                    stmt = stmt.with_for_update(skip_locked=True)
                row = conn.execute(stmt).mappings().first()
                if row is None:
                    return None

                prev_attempts = int(row["attempts"] or 0)
                max_attempts = int(row["max_attempts"] or 3)
                if prev_attempts >= max_attempts:
                    conn.execute(
                        update(tbl)
                        .where(tbl.c.job_id == row["job_id"])
                        .values(
                            status="dead_letter",
                            stage="dead_letter",
                            worker_id=None,
                            lease_expires_at=None,
                            error_summary=row["error_summary"] or "Lease expired after max attempts.",
                            completed_at=now_iso,
                            updated_at=now_iso,
                        )
                    )
                    return None

                new_attempt = prev_attempts + 1
                lease_until = now_ts + max(10, int(lease_seconds))
                res = conn.execute(
                    update(tbl)
                    .where(
                        and_(
                            tbl.c.job_id == row["job_id"],
                            tbl.c.attempts == prev_attempts,
                            tbl.c.status.in_(["queued", "running"]),
                        )
                    )
                    .values(
                        status="running",
                        stage="claimed",
                        attempts=new_attempt,
                        worker_id=worker_id[:64],
                        lease_expires_at=lease_until,
                        started_at=row["started_at"] or now_iso,
                        updated_at=now_iso,
                    )
                )
                if res.rowcount == 0:
                    return None

                conn.execute(
                    att.insert().values(
                        attempt_id=f"att-{uuid.uuid4().hex[:16]}",
                        job_id=row["job_id"],
                        org_id=row["org_id"],
                        workspace_id=row["workspace_id"],
                        attempt_number=new_attempt,
                        worker_id=worker_id[:64],
                        outcome="running",
                        stage="claimed",
                        error=None,
                        started_at=now_iso,
                        finished_at=None,
                    )
                )
                try:
                    payload = json.loads(row["payload_json"] or "{}")
                except json.JSONDecodeError:
                    payload = {}

                return {
                    "job_id": row["job_id"],
                    "org_id": row["org_id"],
                    "workspace_id": row["workspace_id"],
                    "job_type": row["job_type"],
                    "attempt_number": new_attempt,
                    "max_attempts": max_attempts,
                    "created_by_user_id": row["created_by_user_id"],
                    "created_by_type": row["created_by_type"],
                    "correlation_id": row["correlation_id"],
                    "payload": payload,
                }

            return run_db_write_tx(self.engine, _claim)

    def heartbeat_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt_number: int,
        stage: str | None = None,
        progress_current: int | None = None,
        progress_total: int | None = None,
        lease_seconds: int = 120,
    ) -> bool:
        tbl = self.tables["background_jobs"]
        att = self.tables["background_job_attempts"]
        now_ts = time.time()
        now_iso = _now_iso()
        values: dict[str, Any] = {
            "lease_expires_at": now_ts + max(10, int(lease_seconds)),
            "updated_at": now_iso,
        }
        if stage:
            values["stage"] = stage[:48]
        if progress_current is not None:
            values["progress_current"] = max(0, int(progress_current))
        if progress_total is not None:
            values["progress_total"] = max(0, int(progress_total))

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> bool:
                res = conn.execute(
                    update(tbl)
                    .where(
                        and_(
                            tbl.c.job_id == job_id,
                            tbl.c.status == "running",
                            tbl.c.worker_id == worker_id[:64],
                        )
                    )
                    .values(**values)
                )
                if res.rowcount == 0:
                    return False
                if stage:
                    conn.execute(
                        update(att)
                        .where(and_(att.c.job_id == job_id, att.c.attempt_number == attempt_number))
                        .values(stage=stage[:48])
                    )
                return True

            return run_db_write_tx(self.engine, _tx)

    def complete_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt_number: int,
        result: dict[str, Any],
        progress_current: int | None = None,
        progress_total: int | None = None,
    ) -> dict[str, Any] | None:
        tbl = self.tables["background_jobs"]
        att = self.tables["background_job_attempts"]
        now_iso = _now_iso()
        res_json = json.dumps(result, ensure_ascii=True, separators=(",", ":"))

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                upd: dict[str, Any] = {
                    "status": "completed",
                    "stage": "completed",
                    "result_json": res_json,
                    "error_summary": None,
                    "worker_id": None,
                    "lease_expires_at": None,
                    "completed_at": now_iso,
                    "updated_at": now_iso,
                }
                if progress_current is not None:
                    upd["progress_current"] = max(0, int(progress_current))
                if progress_total is not None:
                    upd["progress_total"] = max(0, int(progress_total))
                r = conn.execute(
                    update(tbl)
                    .where(
                        and_(
                            tbl.c.job_id == job_id,
                            tbl.c.status == "running",
                            tbl.c.worker_id == worker_id[:64],
                        )
                    )
                    .values(**upd)
                )
                if r.rowcount == 0:
                    return None
                conn.execute(
                    update(att)
                    .where(and_(att.c.job_id == job_id, att.c.attempt_number == attempt_number))
                    .values(outcome="completed", stage="completed", finished_at=now_iso)
                )
                row = conn.execute(select(tbl).where(tbl.c.job_id == job_id)).mappings().one()
                return self._row_to_dto(row, attempts=self._load_attempts_conn(conn, job_id))

            return run_db_write_tx(self.engine, _tx)

    def fail_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt_number: int,
        stage: str,
        error: str,
        backoff_base_seconds: float = 2.0,
        permanent: bool = False,
    ) -> dict[str, Any] | None:
        tbl = self.tables["background_jobs"]
        att = self.tables["background_job_attempts"]
        now_ts = time.time()
        now_iso = _now_iso()
        safe_err = redact_secrets(str(error))[:2000]

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                cur = conn.execute(
                    select(tbl).where(
                        and_(
                            tbl.c.job_id == job_id,
                            tbl.c.status == "running",
                            tbl.c.worker_id == worker_id[:64],
                        )
                    )
                ).mappings().first()
                if cur is None:
                    return None

                cur_attempts = int(cur["attempts"] or attempt_number)
                max_attempts = int(cur["max_attempts"] or 3)
                is_dead_letter = bool(permanent or cur_attempts >= max_attempts)
                if is_dead_letter:
                    next_status = "dead_letter"
                    next_stage = "dead_letter"
                    outcome = "dead_letter"
                    next_run_at = now_ts
                    completed_at = now_iso
                else:
                    delay = float(backoff_base_seconds) * (2 ** max(0, cur_attempts - 1))
                    next_status = "queued"
                    next_stage = "retry_wait"
                    outcome = "retry_scheduled"
                    next_run_at = now_ts + delay
                    completed_at = None

                conn.execute(
                    update(tbl)
                    .where(tbl.c.job_id == job_id)
                    .values(
                        status=next_status,
                        stage=next_stage,
                        error_summary=safe_err,
                        worker_id=None,
                        lease_expires_at=None,
                        next_run_at=next_run_at,
                        completed_at=completed_at,
                        updated_at=now_iso,
                    )
                )
                conn.execute(
                    update(att)
                    .where(and_(att.c.job_id == job_id, att.c.attempt_number == attempt_number))
                    .values(
                        outcome=outcome,
                        stage=stage[:48],
                        error=safe_err,
                        finished_at=now_iso,
                    )
                )
                row = conn.execute(select(tbl).where(tbl.c.job_id == job_id)).mappings().one()
                return self._row_to_dto(row, attempts=self._load_attempts_conn(conn, job_id))

            return run_db_write_tx(self.engine, _tx)

    def release_worker_jobs(self, worker_id: str) -> int:
        """Gracefully return in-flight jobs held by this worker back to queued on shutdown."""
        tbl = self.tables["background_jobs"]
        att = self.tables["background_job_attempts"]
        now_ts = time.time()
        now_iso = _now_iso()

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> int:
                rows = (
                    conn.execute(
                        select(tbl.c.job_id, tbl.c.attempts).where(
                            and_(tbl.c.status == "running", tbl.c.worker_id == worker_id[:64])
                        )
                    )
                    .mappings()
                    .all()
                )
                if not rows:
                    return 0
                jids = [r["job_id"] for r in rows]
                conn.execute(
                    update(tbl)
                    .where(tbl.c.job_id.in_(jids))
                    .values(
                        status="queued",
                        stage="shutdown_released",
                        worker_id=None,
                        lease_expires_at=None,
                        next_run_at=now_ts,
                        updated_at=now_iso,
                    )
                )
                conn.execute(
                    update(att)
                    .where(and_(att.c.job_id.in_(jids), att.c.outcome == "running"))
                    .values(
                        outcome="released",
                        stage="shutdown_released",
                        finished_at=now_iso,
                    )
                )
                return len(jids)

            return run_db_write_tx(self.engine, _tx)

    def get_job(
        self,
        job_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
        include_attempts: bool = True,
    ) -> dict[str, Any] | None:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["background_jobs"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                row = (
                    conn.execute(
                        select(tbl).where(
                            and_(
                                tbl.c.job_id == job_id,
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
                attempts = self._load_attempts_conn(conn, job_id) if include_attempts else []
                return self._row_to_dto(row, attempts=attempts)

    def list_jobs(
        self,
        *,
        status: str | None = None,
        job_type: str | None = None,
        limit: int = 50,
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
        tbl = self.tables["background_jobs"]
        clauses = [tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws]
        if status:
            clauses.append(tbl.c.status == status.strip().lower())
        if job_type:
            clauses.append(tbl.c.job_type == job_type.strip())
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = (
                    conn.execute(
                        select(tbl)
                        .where(and_(*clauses))
                        .order_by(tbl.c.created_at.desc())
                        .limit(max(1, min(200, int(limit))))
                    )
                    .mappings()
                    .all()
                )
                return [self._row_to_dto(r) for r in rows]

    def retry_job(
        self,
        job_id: str,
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
        tbl = self.tables["background_jobs"]
        now_ts = time.time()
        now_iso = _now_iso()

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                row = (
                    conn.execute(
                        select(tbl).where(
                            and_(
                                tbl.c.job_id == job_id,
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
                if row["status"] not in {"dead_letter", "failed", "cancelled"}:
                    raise ValueError(f"Only failed, dead_letter, or cancelled jobs can be retried (current={row['status']}).")
                conn.execute(
                    update(tbl)
                    .where(tbl.c.job_id == job_id)
                    .values(
                        status="queued",
                        stage="requeued",
                        attempts=0,
                        error_summary=None,
                        worker_id=None,
                        lease_expires_at=None,
                        completed_at=None,
                        next_run_at=now_ts,
                        updated_at=now_iso,
                    )
                )
                updated = conn.execute(select(tbl).where(tbl.c.job_id == job_id)).mappings().one()
                return self._row_to_dto(updated, attempts=self._load_attempts_conn(conn, job_id))

            return run_db_write_tx(self.engine, _tx)

    def cancel_job(
        self,
        job_id: str,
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
        tbl = self.tables["background_jobs"]
        now_iso = _now_iso()

        with sqlite_lock_scope(self._lock, self.engine):
            def _tx(conn: Connection) -> dict[str, Any] | None:
                row = (
                    conn.execute(
                        select(tbl).where(
                            and_(
                                tbl.c.job_id == job_id,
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
                if row["status"] in {"completed", "dead_letter", "cancelled"}:
                    raise ValueError(f"Cannot cancel job in terminal status '{row['status']}'.")
                conn.execute(
                    update(tbl)
                    .where(tbl.c.job_id == job_id)
                    .values(
                        status="cancelled",
                        stage="cancelled",
                        worker_id=None,
                        lease_expires_at=None,
                        completed_at=now_iso,
                        updated_at=now_iso,
                    )
                )
                updated = conn.execute(select(tbl).where(tbl.c.job_id == job_id)).mappings().one()
                return self._row_to_dto(updated, attempts=self._load_attempts_conn(conn, job_id))

            return run_db_write_tx(self.engine, _tx)

    def get_queue_stats(self) -> dict[str, int]:
        tbl = self.tables["background_jobs"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = conn.execute(
                    select(tbl.c.status, func.count(tbl.c.job_id)).group_by(tbl.c.status)
                ).all()
                counts = {str(status): int(cnt) for status, cnt in rows}
                return {
                    "queued": counts.get("queued", 0),
                    "running": counts.get("running", 0),
                    "completed": counts.get("completed", 0),
                    "dead_letter": counts.get("dead_letter", 0),
                    "cancelled": counts.get("cancelled", 0),
                }
