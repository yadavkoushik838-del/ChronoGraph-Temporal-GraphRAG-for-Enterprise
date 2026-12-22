from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import threading
import time
import traceback
import uuid
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar, Token
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from app.config import settings

_CORRELATION_ID_CTX: ContextVar[str | None] = ContextVar(
    "chronograph_correlation_id",
    default=None,
)
_SAFE_CORRELATION_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

_SENSITIVE_KEY_EXACT = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "apikey",
        "x_api_key",
        "x-api-key",
        "authorization",
        "auth",
        "credential",
        "credentials",
        "private_key",
        "access_token",
        "refresh_token",
        "bot_token",
        "pat",
        "cookie",
        "set_cookie",
        "set-cookie",
        "neo4j_password",
        "chronograph_api_key",
        "slack_bot_token",
        "github_token",
        "jira_api_token",
        "jira_email",
        "email",
        "phone",
    }
)
_SAFE_CONFIG_FLAGS = frozenset(
    {
        "neo4j_password_configured",
        "api_auth_enabled",
        "slack_configured",
        "github_configured",
        "jira_configured",
        "openai_compat_configured",
        "token_count",
        "tokens",
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "daily_token_limit",
        "monthly_token_limit",
    }
)

_URL_CREDENTIALS_RE = re.compile(r"(://)([^/\s:@]+):([^/\s@]+)@")
_BEARER_RE = re.compile(r"(?i)\b(Bearer)\s+[A-Za-z0-9._~+/=-]{6,}")
_API_KEY_HEADER_RE = re.compile(
    r"(?i)\b(X-API-Key|Authorization|api[_-]?key|password|token)\s*[:=]\s*(['\"]?)([^\s,;\"']{4,})\2"
)
_KNOWN_SECRET_PREFIX_RE = re.compile(
    r"\b(?:xox[baprs]-[A-Za-z0-9-]{8,}|xapp-[A-Za-z0-9-]{8,}|ghp_[A-Za-z0-9]{12,}|github_pat_[A-Za-z0-9_]{12,}|ATATT[A-Za-z0-9_-]{8,}|sk-[A-Za-z0-9_-]{12,})"
)
_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"
)
_STANDARD_LOG_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "correlation_id",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
        "event",
        "context",
    }
)

_HISTOGRAM_BUCKETS: tuple[float, ...] = (0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0)


def generate_correlation_id(prefix: str = "req") -> str:
    clean_prefix = re.sub(r"[^A-Za-z0-9_-]", "", prefix) or "req"
    return f"{clean_prefix}-{uuid.uuid4().hex[:12]}"


def sanitize_correlation_id(raw: str | None) -> str | None:
    if not raw or not isinstance(raw, str):
        return None
    trimmed = raw.strip()
    if _SAFE_CORRELATION_RE.match(trimmed):
        return trimmed
    return None


def get_correlation_id() -> str | None:
    return _CORRELATION_ID_CTX.get()


def set_correlation_id(correlation_id: str | None) -> Token[str | None]:
    return _CORRELATION_ID_CTX.set(correlation_id)


@contextmanager
def correlation_context(correlation_id: str | None = None) -> Iterator[str]:
    resolved = sanitize_correlation_id(correlation_id) or generate_correlation_id()
    token = _CORRELATION_ID_CTX.set(resolved)
    try:
        yield resolved
    finally:
        _CORRELATION_ID_CTX.reset(token)


def _runtime_secrets(extra_secrets: tuple[str, ...] = ()) -> tuple[str, ...]:
    candidates = [
        settings.chronograph_api_key,
        settings.neo4j_password,
        settings.slack_bot_token,
        settings.github_token,
        settings.jira_api_token,
        settings.jira_email,
        *extra_secrets,
    ]
    return tuple(sorted({s.strip() for s in candidates if isinstance(s, str) and len(s.strip()) >= 3}, key=len, reverse=True))


def redact_secrets(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Scrub tokens, API keys, credentials, private keys, and URL passwords from arbitrary text."""
    if not text:
        return ""
    masked = _PRIVATE_KEY_RE.sub("[REDACTED_PRIVATE_KEY]", text)
    masked = _URL_CREDENTIALS_RE.sub(r"\1***:***@", masked)
    masked = _BEARER_RE.sub(r"\1 [REDACTED]", masked)
    masked = _KNOWN_SECRET_PREFIX_RE.sub("[REDACTED]", masked)
    masked = _API_KEY_HEADER_RE.sub(r"\1=[REDACTED]", masked)
    for sec in _runtime_secrets(extra_secrets):
        if sec in masked:
            masked = masked.replace(sec, "[REDACTED]")
    return masked


def _is_sensitive_key(key: str) -> bool:
    low = key.strip().lower().replace("-", "_")
    if low in _SAFE_CONFIG_FLAGS:
        return False
    if low in _SENSITIVE_KEY_EXACT:
        return True
    return any(
        low.endswith(suffix)
        for suffix in (
            "_password",
            "_passwd",
            "_secret",
            "_token",
            "_api_key",
            "_apikey",
            "_private_key",
            "_credential",
            "_credentials",
            "_authorization",
            "_email",
        )
    )


def sanitize_log_value(value: Any, extra_secrets: tuple[str, ...] = (), *, _depth: int = 0) -> Any:
    """Recursively redact sensitive keys and secret patterns in structured log payloads."""
    if _depth > 6:
        return "[TRUNCATED]"
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if _is_sensitive_key(key_str):
                sanitized[key_str] = "[REDACTED]"
            else:
                sanitized[key_str] = sanitize_log_value(v, extra_secrets, _depth=_depth + 1)
        return sanitized
    if isinstance(value, (list, tuple, set)):
        return [sanitize_log_value(item, extra_secrets, _depth=_depth + 1) for item in value]
    if isinstance(value, str):
        return redact_secrets(value, extra_secrets)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact_secrets(str(value), extra_secrets)


def sanitize_dependency_error(raw_error: str | None) -> str | None:
    """Return a sanitized category string without connection URIs, stack traces, or credentials."""
    if not raw_error:
        return None
    low = raw_error.lower()
    if "no pulled models" in low or "no models" in low:
        return "No pulled models available."
    if "timeout" in low or "timed out" in low:
        return "Connection timed out."
    if "not configured" in low:
        return "Service not configured."
    if (
        "authentication" in low
        or "unauthorized" in low
        or "unauthenticated" in low
        or "forbidden" in low
        or "invalid credential" in low
        or "401" in low
        or "403" in low
    ):
        return "Authentication failed."
    if "refused" in low or "unreachable" in low or "connect" in low or "resolve" in low or "gaierror" in low:
        return "Service unreachable."
    return "Dependency check failed."


class RedactingLogFilter(logging.Filter):
    """Inject correlation_id and redact sensitive data across message and structured fields."""

    def filter(self, record: logging.LogRecord) -> bool:
        cid = getattr(record, "correlation_id", None) or get_correlation_id() or "system"
        record.correlation_id = cid
        if isinstance(record.msg, str):
            record.msg = redact_secrets(record.msg)
        else:
            record.msg = redact_secrets(str(record.msg))
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: (redact_secrets(str(v)) if isinstance(v, (str, Exception)) else v)
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    redact_secrets(str(v)) if isinstance(v, (str, Exception)) else v
                    for v in record.args
                )
        ctx = getattr(record, "context", None)
        if ctx is not None:
            record.context = sanitize_log_value(ctx)
        return True


class StructuredJsonFormatter(logging.Formatter):
    """Single-line JSON log formatter preserving correlation IDs and sanitized metadata."""

    def format(self, record: logging.LogRecord) -> str:
        message = redact_secrets(record.getMessage())
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            ),
            "level": record.levelname,
            "logger": record.name,
            "correlation_id": getattr(record, "correlation_id", None) or get_correlation_id() or "system",
            "message": message,
        }
        event = getattr(record, "event", None)
        if event:
            payload["event"] = str(event)
        context = getattr(record, "context", None)
        if isinstance(context, dict) and context:
            payload["context"] = sanitize_log_value(context)
        else:
            extras = {
                k: v
                for k, v in record.__dict__.items()
                if k not in _STANDARD_LOG_ATTRS and not k.startswith("_")
            }
            if extras:
                payload["context"] = sanitize_log_value(extras)
        if record.exc_info and record.exc_info[0] is not None:
            exc_type, exc_val, exc_tb = record.exc_info
            payload["error_type"] = exc_type.__name__
            if exc_val is not None:
                payload["error_summary"] = redact_secrets(str(exc_val))[:300]
            if record.levelno >= logging.ERROR and exc_tb is not None:
                tb_lines = traceback.format_tb(exc_tb, limit=6)
                payload["trace_summary"] = redact_secrets("".join(tb_lines))[:1000]
        return json.dumps(payload, default=str, ensure_ascii=True)


class StructuredTextFormatter(logging.Formatter):
    """Compact human-readable formatter carrying correlation IDs and redacted messages."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        cid = getattr(record, "correlation_id", None) or get_correlation_id() or "system"
        msg = redact_secrets(record.getMessage())
        ctx = getattr(record, "context", None)
        suffix = f" {json.dumps(sanitize_log_value(ctx), default=str)}" if isinstance(ctx, dict) and ctx else ""
        return f"{ts} {record.levelname} [{cid}] {record.name}: {msg}{suffix}"


def configure_logging(
    *,
    level: str | None = None,
    log_format: str | None = None,
) -> None:
    """Configure root Python logging with redaction filter and structured formatting."""
    resolved_level_name = (level or settings.log_level or "INFO").strip().upper()
    resolved_level = getattr(logging, resolved_level_name, logging.INFO)
    resolved_format = (log_format or settings.log_format or "json").strip().lower()

    formatter: logging.Formatter = (
        StructuredTextFormatter() if resolved_format == "text" else StructuredJsonFormatter()
    )
    redacting_filter = RedactingLogFilter()

    root = logging.getLogger()
    root.setLevel(resolved_level)

    managed_handler: logging.Handler | None = None
    for handler in root.handlers:
        if getattr(handler, "_chronograph_managed", False):
            managed_handler = handler
            break

    if managed_handler is None:
        if not root.handlers:
            managed_handler = logging.StreamHandler()
            managed_handler._chronograph_managed = True  # type: ignore[attr-defined]
            root.addHandler(managed_handler)
        else:
            managed_handler = root.handlers[0]
            managed_handler._chronograph_managed = True  # type: ignore[attr-defined]

    managed_handler.setFormatter(formatter)
    managed_handler.filters = [
        f for f in managed_handler.filters if not isinstance(f, RedactingLogFilter)
    ]
    managed_handler.addFilter(redacting_filter)

    for noisy in ("httpx", "httpcore", "neo4j.io", "neo4j.pool"):
        logging.getLogger(noisy).setLevel(max(resolved_level, logging.WARNING))


def _sanitize_label(value: str | None, *, default: str = "unknown") -> str:
    raw = (value or "").strip()
    if not raw:
        return default
    cleaned = re.sub(r"[^A-Za-z0-9_./{}-]", "_", raw)[:64]
    return cleaned or default


def _prom_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


class MetricsRegistry:
    """Thread-safe lightweight in-process operational metrics collector (low-cardinality labels only)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], int] = {}
        self._summaries: dict[tuple[str, tuple[tuple[str, str], ...]], dict[str, Any]] = {}

    def _inc(self, name: str, labels: dict[str, str], amount: int = 1) -> None:
        key = (name, tuple(sorted((k, _sanitize_label(v)) for k, v in labels.items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0) + int(amount)

    def _observe(self, name: str, labels: dict[str, str], duration_seconds: float) -> None:
        dur = max(0.0, float(duration_seconds))
        key = (name, tuple(sorted((k, _sanitize_label(v)) for k, v in labels.items())))
        with self._lock:
            bucket_stat = self._summaries.get(key)
            if bucket_stat is None:
                bucket_stat = {
                    "count": 0,
                    "sum": 0.0,
                    "max": 0.0,
                    "buckets": {b: 0 for b in _HISTOGRAM_BUCKETS},
                }
                self._summaries[key] = bucket_stat
            bucket_stat["count"] += 1
            bucket_stat["sum"] += dur
            if dur > bucket_stat["max"]:
                bucket_stat["max"] = dur
            for upper in _HISTOGRAM_BUCKETS:
                if dur <= upper:
                    bucket_stat["buckets"][upper] += 1

    def record_http_request(
        self,
        *,
        method: str,
        route: str,
        status_code: int,
        duration_seconds: float,
    ) -> None:
        safe_method = _sanitize_label(method.upper(), default="GET")
        safe_route = _sanitize_label(route, default="unmatched")
        status_class = f"{int(status_code) // 100}xx"
        self._inc(
            "chronograph_http_requests_total",
            {"method": safe_method, "route": safe_route, "status_code": str(int(status_code))},
        )
        self._observe(
            "chronograph_http_request_duration_seconds",
            {"method": safe_method, "route": safe_route},
            duration_seconds,
        )
        if int(status_code) >= 400:
            self._inc(
                "chronograph_http_errors_total",
                {"method": safe_method, "route": safe_route, "status_class": status_class},
            )

    def record_ingestion(
        self,
        *,
        dataset_category: str,
        valid: int,
        updated: int,
        duplicates: int,
        failed: int,
        duration_seconds: float,
    ) -> None:
        cat = _sanitize_label(dataset_category, default="batch")
        outcome = "partial_failure" if failed > 0 else "success"
        self._inc("chronograph_ingestion_batches_total", {"dataset": cat, "outcome": outcome})
        if valid:
            self._inc("chronograph_ingestion_records_total", {"outcome": "valid"}, valid)
        if updated:
            self._inc("chronograph_ingestion_records_total", {"outcome": "updated"}, updated)
        if duplicates:
            self._inc("chronograph_ingestion_records_total", {"outcome": "duplicate"}, duplicates)
        if failed:
            self._inc("chronograph_ingestion_records_total", {"outcome": "failed"}, failed)
        self._observe("chronograph_ingestion_duration_seconds", {"dataset": cat}, duration_seconds)

    def record_connector_sync(
        self,
        *,
        provider: str,
        outcome: str,
        duration_seconds: float,
        failed_targets: int = 0,
    ) -> None:
        prov = _sanitize_label(provider, default="unknown")
        out = _sanitize_label(outcome, default="unknown")
        self._inc("chronograph_connector_syncs_total", {"provider": prov, "outcome": out})
        self._observe("chronograph_connector_sync_duration_seconds", {"provider": prov}, duration_seconds)
        if failed_targets > 0 or out == "error":
            self._inc(
                "chronograph_connector_failures_total",
                {"provider": prov},
                max(1, failed_targets),
            )

    def record_query(
        self,
        *,
        mode: str,
        synthesis_category: str,
        duration_seconds: float,
        failed: bool = False,
    ) -> None:
        m = _sanitize_label(mode, default="sync")
        cat = _sanitize_label(synthesis_category, default="unknown")
        self._inc("chronograph_queries_total", {"mode": m, "outcome": "error" if failed else cat})
        self._observe("chronograph_query_duration_seconds", {"mode": m}, duration_seconds)

    def record_background_task(self, *, task_type: str, outcome: str) -> None:
        self._inc(
            "chronograph_background_tasks_total",
            {
                "task_type": _sanitize_label(task_type),
                "outcome": _sanitize_label(outcome),
            },
        )

    def record_ai_call(
        self,
        *,
        operation: str,
        provider: str,
        outcome: str,
        duration_seconds: float,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        fallback_used: bool = False,
        quota_exceeded: bool = False,
    ) -> None:
        op = _sanitize_label(operation, default="chat")
        prov = _sanitize_label(provider, default="unknown")
        out = _sanitize_label(outcome, default="success")
        self._inc("chronograph_ai_requests_total", {"operation": op, "provider": prov, "outcome": out})
        self._observe("chronograph_ai_latency_seconds", {"operation": op, "provider": prov}, duration_seconds)
        if prompt_tokens > 0:
            self._inc("chronograph_ai_tokens_total", {"kind": "prompt", "provider": prov}, prompt_tokens)
        if completion_tokens > 0:
            self._inc("chronograph_ai_tokens_total", {"kind": "completion", "provider": prov}, completion_tokens)
        if fallback_used:
            self._inc("chronograph_ai_fallbacks_total", {"operation": op, "provider": prov})
        if quota_exceeded:
            self._inc("chronograph_ai_quota_rejections_total", {"operation": op})

    def snapshot(self, gauges: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            counters_out: dict[str, list[dict[str, Any]]] = {}
            for (name, label_pairs), value in sorted(self._counters.items()):
                counters_out.setdefault(name, []).append(
                    {"labels": dict(label_pairs), "value": value}
                )
            durations_out: dict[str, list[dict[str, Any]]] = {}
            for (name, label_pairs), stat in sorted(self._summaries.items()):
                cnt = stat["count"]
                durations_out.setdefault(name, []).append(
                    {
                        "labels": dict(label_pairs),
                        "count": cnt,
                        "sum_seconds": round(stat["sum"], 6),
                        "avg_seconds": round(stat["sum"] / cnt, 6) if cnt else 0.0,
                        "max_seconds": round(stat["max"], 6),
                        "buckets": {str(k): v for k, v in stat["buckets"].items()},
                    }
                )
        return {
            "gauges": gauges or {},
            "counters": counters_out,
            "durations": durations_out,
        }

    def to_prometheus_text(self, gauges: dict[str, Any] | None = None) -> str:
        snap = self.snapshot(gauges=gauges)
        lines: list[str] = []
        for g_name, g_val in sorted((snap.get("gauges") or {}).items()):
            if isinstance(g_val, bool):
                num_val = 1 if g_val else 0
            elif isinstance(g_val, (int, float)):
                num_val = g_val
            else:
                continue
            metric_key = f"chronograph_{_sanitize_label(g_name)}"
            lines.append(f"# TYPE {metric_key} gauge")
            lines.append(f"{metric_key} {num_val}")

        for name, items in sorted((snap.get("counters") or {}).items()):
            lines.append(f"# TYPE {name} counter")
            for item in items:
                lbl_str = ",".join(
                    f'{k}="{_prom_escape(str(v))}"' for k, v in sorted(item["labels"].items())
                )
                label_part = f"{{{lbl_str}}}" if lbl_str else ""
                lines.append(f"{name}{label_part} {item['value']}")

        for name, items in sorted((snap.get("durations") or {}).items()):
            lines.append(f"# TYPE {name} histogram")
            for item in items:
                base_labels = {k: str(v) for k, v in sorted(item["labels"].items())}
                for le, count in item["buckets"].items():
                    lbls = {**base_labels, "le": le}
                    lbl_str = ",".join(f'{k}="{_prom_escape(v)}"' for k, v in lbls.items())
                    lines.append(f"{name}_bucket{{{lbl_str}}} {count}")
                inf_lbls = {**base_labels, "le": "+Inf"}
                inf_str = ",".join(f'{k}="{_prom_escape(v)}"' for k, v in inf_lbls.items())
                lines.append(f"{name}_bucket{{{inf_str}}} {item['count']}")
                base_str = ",".join(f'{k}="{_prom_escape(v)}"' for k, v in base_labels.items())
                base_part = f"{{{base_str}}}" if base_str else ""
                lines.append(f"{name}_sum{base_part} {item['sum_seconds']}")
                lines.append(f"{name}_count{base_part} {item['count']}")

        return "\n".join(lines) + "\n"


class BackgroundTaskManager:
    """Tracks in-process background tasks with cancellation signaling, bounded join, and failure visibility."""

    def __init__(self, metrics: MetricsRegistry | None = None) -> None:
        self._metrics = metrics
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._threads: dict[str, threading.Thread] = {}
        self._recent_failures: deque[dict[str, Any]] = deque(maxlen=20)
        self._logger = logging.getLogger("chronograph.tasks")

    @property
    def stop_event(self) -> threading.Event:
        return self._stop_event

    @property
    def recent_failures(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._recent_failures)

    def spawn(
        self,
        name: str,
        target: Callable[[threading.Event], Any],
        *,
        task_type: str = "background",
        correlation_id: str | None = None,
        tenant_context: Any | None = None,
        require_tenant_context: bool = False,
        enforce_data_plane_guard: bool = False,
    ) -> threading.Thread | None:
        if require_tenant_context and tenant_context is None:
            raise RuntimeError("Tenant-scoped background task requires explicit TenantContext.")
        if tenant_context is not None and (
            enforce_data_plane_guard
            or task_type in {"ingestion", "connector_sync", "query", "summarization"}
        ):
            from app.auth.context import enforce_default_workspace_data_plane

            enforce_default_workspace_data_plane(
                tenant_context,
                default_workspace_id=settings.default_workspace_id,
            )

        if self._stop_event.is_set():
            if self._metrics:
                self._metrics.record_background_task(task_type=task_type, outcome="cancelled")
            return None

        task_id = f"{name}-{uuid.uuid4().hex[:8]}"
        cid = sanitize_correlation_id(correlation_id) or get_correlation_id() or generate_correlation_id("bg")

        def _runner() -> None:
            if self._metrics:
                self._metrics.record_background_task(task_type=task_type, outcome="started")
            from app.auth.context import tenant_context_scope

            with correlation_context(cid), tenant_context_scope(tenant_context):
                try:
                    target(self._stop_event)
                    outcome = "cancelled" if self._stop_event.is_set() else "succeeded"
                    if self._metrics:
                        self._metrics.record_background_task(task_type=task_type, outcome=outcome)
                except Exception as exc:
                    if self._metrics:
                        self._metrics.record_background_task(task_type=task_type, outcome="failed")
                    safe_err = redact_secrets(str(exc))[:300]
                    entry = {
                        "task_id": task_id,
                        "task_type": task_type,
                        "correlation_id": cid,
                        "org_id": getattr(tenant_context, "org_id", None),
                        "workspace_id": getattr(tenant_context, "workspace_id", None),
                        "error_type": type(exc).__name__,
                        "error": safe_err,
                        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    }
                    with self._lock:
                        self._recent_failures.append(entry)
                    self._logger.warning(
                        "Background task %s (%s) failed: %s",
                        task_id,
                        task_type,
                        type(exc).__name__,
                        extra={"event": "background_task.failed", "context": entry},
                    )
                finally:
                    with self._lock:
                        self._threads.pop(task_id, None)

        thread = threading.Thread(target=_runner, name=f"cg-{task_id}", daemon=True)
        with self._lock:
            if self._stop_event.is_set():
                if self._metrics:
                    self._metrics.record_background_task(task_type=task_type, outcome="cancelled")
                return None
            self._threads[task_id] = thread
        thread.start()
        return thread

    def active_count(self) -> int:
        with self._lock:
            return sum(1 for t in self._threads.values() if t.is_alive())

    def shutdown(self, timeout: float = 2.0) -> dict[str, int]:
        """Signal all tracked background tasks to stop and join up to timeout seconds."""
        self._stop_event.set()
        with self._lock:
            threads = list(self._threads.values())

        deadline = time.monotonic() + max(0.0, float(timeout))
        joined = 0
        timed_out = 0
        for th in threads:
            if not th.is_alive():
                joined += 1
                continue
            remaining = max(0.01, deadline - time.monotonic())
            th.join(timeout=remaining)
            if th.is_alive():
                timed_out += 1
                if self._metrics:
                    self._metrics.record_background_task(task_type="shutdown_join", outcome="timeout")
            else:
                joined += 1
        return {"tracked": len(threads), "joined": joined, "timed_out": timed_out}


_ATOMIC_LOCKS_GUARD = threading.Lock()
_ATOMIC_PATH_LOCKS: dict[str, threading.Lock] = {}


def _get_atomic_path_lock(target: Path) -> threading.Lock:
    key = str(target.resolve())
    with _ATOMIC_LOCKS_GUARD:
        lock = _ATOMIC_PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _ATOMIC_PATH_LOCKS[key] = lock
        return lock


def write_json_atomic(target: Path, payload: Any, *, indent: int = 2) -> None:
    """Persist JSON safely via unique temp file in same directory, fsync, and os.replace."""
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=indent, ensure_ascii=True)
    path_lock = _get_atomic_path_lock(target)
    with path_lock:
        fd, tmp_name = tempfile.mkstemp(
            dir=str(target.parent),
            prefix=f".{target.name}.{os.getpid()}.",
            suffix=".tmp",
        )
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
                try:
                    os.fsync(handle.fileno())
                except OSError:
                    pass
            # Windows NTFS can briefly return AccessDenied/PermissionError when concurrent
            # readers/indexers touch target during os.replace; retry briefly before failing.
            for attempt in range(6):
                try:
                    os.replace(tmp_path, target)
                    break
                except PermissionError:
                    if attempt == 5:
                        raise
                    time.sleep(0.01 * (attempt + 1))
        except Exception:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass
            raise
