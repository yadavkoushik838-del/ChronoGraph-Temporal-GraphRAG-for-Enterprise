from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import and_, func, select
from sqlalchemy.engine import Connection, Engine

from app.ai_gateway.models import QuotaExceededError
from app.auth.context import TenantContext, resolve_tenant_scope
from app.auth.rbac import log_tenant_event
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
from app.observability import MetricsRegistry, get_correlation_id


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _today_day() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _month_prefix() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


def estimate_cost_usd(provider: str, prompt_tokens: int, completion_tokens: int) -> float:
    prov = (provider or "").strip().lower()
    if prov in {"ollama", "heuristic", "local_embed", "no_evidence"}:
        return 0.0
    # Conservative reference estimation for hosted OpenAI-compatible tiers
    return round((prompt_tokens * 0.00015 + completion_tokens * 0.00060) / 1000.0, 6)


class AIUsageMeterStore:
    """Tenant-scoped SQLAlchemy store for AI usage metering events and per-workspace AI quotas."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
        app_env: str | None = None,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self._metrics = metrics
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

    def _default_quota_dto(self, org_id: str, workspace_id: str) -> dict[str, Any]:
        return {
            "org_id": org_id,
            "workspace_id": workspace_id,
            "daily_request_limit": int(settings.ai_default_daily_request_limit),
            "daily_token_limit": int(settings.ai_default_daily_token_limit),
            "monthly_token_limit": int(settings.ai_default_monthly_token_limit),
            "allowed_providers": ["ollama", "openai_compatible", "local_embed", "heuristic"],
            "default_provider": str(settings.ai_default_provider or "ollama"),
            "default_model": None,
            "enforce_hard_limit": True,
            "updated_by_user_id": None,
            "updated_at": None,
        }

    def get_quota(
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
        tbl = self.tables["workspace_ai_quotas"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                row = (
                    conn.execute(
                        select(tbl).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
                    )
                    .mappings()
                    .first()
                )
        if row is None:
            return self._default_quota_dto(eff_org, eff_ws)
        try:
            allowed = json.loads(row["allowed_providers_json"] or "[]")
        except json.JSONDecodeError:
            allowed = ["ollama", "openai_compatible", "local_embed", "heuristic"]
        return {
            "org_id": row["org_id"],
            "workspace_id": row["workspace_id"],
            "daily_request_limit": int(row["daily_request_limit"]),
            "daily_token_limit": int(row["daily_token_limit"]),
            "monthly_token_limit": int(row["monthly_token_limit"]),
            "allowed_providers": [str(x) for x in allowed if x],
            "default_provider": str(row["default_provider"] or "ollama"),
            "default_model": row.get("default_model"),
            "enforce_hard_limit": bool(row["enforce_hard_limit"]),
            "updated_by_user_id": row.get("updated_by_user_id"),
            "updated_at": row.get("updated_at"),
        }

    def update_quota(
        self,
        *,
        daily_request_limit: int | None = None,
        daily_token_limit: int | None = None,
        monthly_token_limit: int | None = None,
        allowed_providers: list[str] | None = None,
        default_provider: str | None = None,
        default_model: str | None = None,
        enforce_hard_limit: bool | None = None,
        updated_by_user_id: str | None = None,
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
        cur = self.get_quota(org_id=eff_org, workspace_id=eff_ws)
        new_req = max(1, int(daily_request_limit)) if daily_request_limit is not None else cur["daily_request_limit"]
        new_dtok = max(1, int(daily_token_limit)) if daily_token_limit is not None else cur["daily_token_limit"]
        new_mtok = max(1, int(monthly_token_limit)) if monthly_token_limit is not None else cur["monthly_token_limit"]
        new_allowed = (
            [str(p).strip().lower() for p in allowed_providers if str(p).strip()]
            if allowed_providers is not None
            else cur["allowed_providers"]
        )
        new_def_prov = (default_provider or cur["default_provider"]).strip().lower()
        new_def_model = (default_model.strip()[:128] or None) if default_model is not None else cur["default_model"]
        new_enforce = int(bool(enforce_hard_limit)) if enforce_hard_limit is not None else int(cur["enforce_hard_limit"])
        actor = updated_by_user_id or (tenant_context.principal_id if tenant_context else None)
        now = _now_iso()

        tbl = self.tables["workspace_ai_quotas"]
        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )

            def _tx(conn: Connection) -> None:
                existing = conn.execute(
                    select(tbl.c.workspace_id).where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
                ).first()
                values = {
                    "daily_request_limit": new_req,
                    "daily_token_limit": new_dtok,
                    "monthly_token_limit": new_mtok,
                    "allowed_providers_json": json.dumps(new_allowed),
                    "default_provider": new_def_prov,
                    "default_model": new_def_model,
                    "enforce_hard_limit": new_enforce,
                    "updated_by_user_id": actor,
                    "updated_at": now,
                }
                if existing is None:
                    conn.execute(tbl.insert().values(org_id=eff_org, workspace_id=eff_ws, **values))
                else:
                    conn.execute(
                        tbl.update()
                        .where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
                        .values(**values)
                    )

            run_db_write_tx(self.engine, _tx)

        log_tenant_event(
            action="ai.quota.updated",
            decision="allow",
            tenant_context=tenant_context,
            org_id=eff_org,
            workspace_id=eff_ws,
            reason="Workspace AI quota updated",
        )
        return self.get_quota(org_id=eff_org, workspace_id=eff_ws)

    def _current_usage_totals(self, org_id: str, workspace_id: str) -> tuple[int, int, int]:
        tbl = self.tables["ai_usage_events"]
        day_str = _today_day()
        month_prefix = f"{_month_prefix()}%"
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                day_row = conn.execute(
                    select(
                        func.count(tbl.c.event_id),
                        func.coalesce(func.sum(tbl.c.total_tokens), 0),
                    ).where(
                        and_(
                            tbl.c.org_id == org_id,
                            tbl.c.workspace_id == workspace_id,
                            tbl.c.usage_day == day_str,
                            tbl.c.status != "quota_exceeded",
                        )
                    )
                ).one()
                month_tokens = conn.execute(
                    select(func.coalesce(func.sum(tbl.c.total_tokens), 0)).where(
                        and_(
                            tbl.c.org_id == org_id,
                            tbl.c.workspace_id == workspace_id,
                            tbl.c.usage_day.like(month_prefix),
                            tbl.c.status != "quota_exceeded",
                        )
                    )
                ).scalar_one()
        return int(day_row[0] or 0), int(day_row[1] or 0), int(month_tokens or 0)

    def check_quota(
        self,
        *,
        operation: str,
        provider: str,
        estimated_tokens: int = 0,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        eff_org, eff_ws = resolve_tenant_scope(
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        quota = self.get_quota(org_id=eff_org, workspace_id=eff_ws)
        if not quota["enforce_hard_limit"]:
            return quota

        prov_low = (provider or "").strip().lower()
        allowed = {p.lower() for p in quota["allowed_providers"]}
        if prov_low and allowed and prov_low not in allowed:
            self.record_usage(
                operation=operation,
                provider=prov_low,
                model="",
                status="quota_exceeded",
                error_type="ProviderNotAllowed",
                tenant_context=tenant_context,
            )
            log_tenant_event(
                action="ai.quota.exceeded",
                decision="deny",
                tenant_context=tenant_context,
                org_id=eff_org,
                workspace_id=eff_ws,
                reason=f"Provider {prov_low!r} not in workspace allowed_providers",
            )
            raise QuotaExceededError(
                f"AI provider {prov_low!r} is disabled by workspace policy.",
                quota_kind="provider_policy",
            )

        day_reqs, day_tokens, month_tokens = self._current_usage_totals(eff_org, eff_ws)
        if day_reqs >= quota["daily_request_limit"]:
            self.record_usage(
                operation=operation,
                provider=prov_low or "gateway",
                model="",
                status="quota_exceeded",
                error_type="DailyRequestLimitExceeded",
                tenant_context=tenant_context,
            )
            log_tenant_event(
                action="ai.quota.exceeded",
                decision="deny",
                tenant_context=tenant_context,
                org_id=eff_org,
                workspace_id=eff_ws,
                reason="daily_request_limit exceeded",
            )
            raise QuotaExceededError(
                "Workspace daily AI request quota exceeded.",
                quota_kind="daily_requests",
            )
        if day_tokens + max(0, estimated_tokens) > quota["daily_token_limit"] and day_tokens > 0:
            self.record_usage(
                operation=operation,
                provider=prov_low or "gateway",
                model="",
                status="quota_exceeded",
                error_type="DailyTokenLimitExceeded",
                tenant_context=tenant_context,
            )
            log_tenant_event(
                action="ai.quota.exceeded",
                decision="deny",
                tenant_context=tenant_context,
                org_id=eff_org,
                workspace_id=eff_ws,
                reason="daily_token_limit exceeded",
            )
            raise QuotaExceededError(
                "Workspace daily AI token quota exceeded.",
                quota_kind="daily_tokens",
            )
        if month_tokens + max(0, estimated_tokens) > quota["monthly_token_limit"] and month_tokens > 0:
            self.record_usage(
                operation=operation,
                provider=prov_low or "gateway",
                model="",
                status="quota_exceeded",
                error_type="MonthlyTokenLimitExceeded",
                tenant_context=tenant_context,
            )
            raise QuotaExceededError(
                "Workspace monthly AI token quota exceeded.",
                quota_kind="monthly_tokens",
            )
        return quota

    def record_usage(
        self,
        *,
        operation: str,
        provider: str,
        model: str,
        status: str,
        fallback_used: bool = False,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        latency_ms: float = 0.0,
        error_type: str | None = None,
        tenant_context: TenantContext | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
    ) -> dict[str, Any]:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        p_tok = max(0, int(prompt_tokens))
        c_tok = max(0, int(completion_tokens))
        tot_tok = p_tok + c_tok
        cost = estimate_cost_usd(provider, p_tok, c_tok)
        now = _now_iso()
        day_str = _today_day()
        event_id = f"aiu-{uuid.uuid4().hex[:16]}"
        actor = tenant_context.principal_id if tenant_context is not None else None
        cid = (tenant_context.correlation_id if tenant_context and tenant_context.correlation_id else None) or get_correlation_id()

        tbl = self.tables["ai_usage_events"]
        row_values = {
            "event_id": event_id,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "user_id": actor[:64] if actor else None,
            "operation": str(operation)[:32],
            "provider": str(provider)[:48],
            "model": str(model or "")[:128],
            "status": str(status)[:32],
            "fallback_used": 1 if fallback_used else 0,
            "prompt_tokens": p_tok,
            "completion_tokens": c_tok,
            "total_tokens": tot_tok,
            "latency_ms": float(latency_ms),
            "estimated_cost_usd": cost,
            "error_type": str(error_type)[:64] if error_type else None,
            "correlation_id": cid[:64] if cid else None,
            "created_at": now,
            "usage_day": day_str,
        }
        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )
            run_db_write_tx(self.engine, lambda conn: conn.execute(tbl.insert().values(**row_values)))

        if self._metrics is not None:
            self._metrics.record_ai_call(
                operation=operation,
                provider=provider,
                outcome=status,
                duration_seconds=max(0.0, float(latency_ms) / 1000.0),
                prompt_tokens=p_tok,
                completion_tokens=c_tok,
                fallback_used=fallback_used,
                quota_exceeded=(status == "quota_exceeded"),
            )
        return row_values

    def get_usage_summary(
        self,
        *,
        limit_recent: int = 25,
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
        quota = self.get_quota(org_id=eff_org, workspace_id=eff_ws)
        day_reqs, day_tokens, month_tokens = self._current_usage_totals(eff_org, eff_ws)

        tbl = self.tables["ai_usage_events"]
        with sqlite_lock_scope(self._lock, self.engine):
            with self.engine.connect() as conn:
                rows = (
                    conn.execute(
                        select(tbl)
                        .where(and_(tbl.c.org_id == eff_org, tbl.c.workspace_id == eff_ws))
                        .order_by(tbl.c.created_at.desc())
                        .limit(500)
                    )
                    .mappings()
                    .all()
                )

        by_provider: dict[str, dict[str, Any]] = {}
        by_status: dict[str, int] = {}
        total_cost = 0.0
        total_fallbacks = 0
        total_prompt = 0
        total_completion = 0
        lat_sum = 0.0
        for r in rows:
            prov = str(r["provider"])
            st = str(r["status"])
            by_status[st] = by_status.get(st, 0) + 1
            total_cost += float(r["estimated_cost_usd"] or 0.0)
            total_fallbacks += int(r["fallback_used"] or 0)
            total_prompt += int(r["prompt_tokens"] or 0)
            total_completion += int(r["completion_tokens"] or 0)
            lat_sum += float(r["latency_ms"] or 0.0)
            p_entry = by_provider.setdefault(
                prov,
                {"requests": 0, "tokens": 0, "fallbacks": 0, "errors": 0, "avg_latency_ms": 0.0, "_lat_sum": 0.0},
            )
            p_entry["requests"] += 1
            p_entry["tokens"] += int(r["total_tokens"] or 0)
            p_entry["fallbacks"] += int(r["fallback_used"] or 0)
            if st in {"failed", "quota_exceeded"}:
                p_entry["errors"] += 1
            p_entry["_lat_sum"] += float(r["latency_ms"] or 0.0)

        for p_entry in by_provider.values():
            cnt = max(1, p_entry["requests"])
            p_entry["avg_latency_ms"] = round(p_entry.pop("_lat_sum") / cnt, 2)

        recent = [
            {
                "event_id": r["event_id"],
                "operation": r["operation"],
                "provider": r["provider"],
                "model": r["model"],
                "status": r["status"],
                "fallback_used": bool(r["fallback_used"]),
                "prompt_tokens": int(r["prompt_tokens"] or 0),
                "completion_tokens": int(r["completion_tokens"] or 0),
                "total_tokens": int(r["total_tokens"] or 0),
                "latency_ms": round(float(r["latency_ms"] or 0.0), 2),
                "estimated_cost_usd": round(float(r["estimated_cost_usd"] or 0.0), 6),
                "error_type": r["error_type"],
                "correlation_id": r["correlation_id"],
                "created_at": r["created_at"],
            }
            for r in rows[: max(1, min(100, int(limit_recent)))]
        ]
        return {
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "today": {
                "requests": day_reqs,
                "tokens": day_tokens,
                "request_limit": quota["daily_request_limit"],
                "token_limit": quota["daily_token_limit"],
                "remaining_requests": max(0, quota["daily_request_limit"] - day_reqs),
                "remaining_tokens": max(0, quota["daily_token_limit"] - day_tokens),
            },
            "month": {
                "tokens": month_tokens,
                "token_limit": quota["monthly_token_limit"],
                "remaining_tokens": max(0, quota["monthly_token_limit"] - month_tokens),
            },
            "totals": {
                "sampled_events": len(rows),
                "prompt_tokens": total_prompt,
                "completion_tokens": total_completion,
                "total_tokens": total_prompt + total_completion,
                "avg_latency_ms": round(lat_sum / max(1, len(rows)), 2),
                "fallbacks": total_fallbacks,
                "estimated_cost_usd": round(total_cost, 6),
                "by_status": by_status,
                "by_provider": by_provider,
            },
            "quota": quota,
            "recent_events": recent,
        }
