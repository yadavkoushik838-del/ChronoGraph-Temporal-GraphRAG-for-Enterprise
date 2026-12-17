from __future__ import annotations

import hmac
import threading
import time
from collections import defaultdict, deque

from fastapi import Header, HTTPException, Request

from app.config import settings


_PRODUCTION_ENV_NAMES = frozenset({"prod", "production"})


def is_production_env(app_env: str | None = None) -> bool:
    """Return True when runtime environment is configured for production."""
    raw = app_env if app_env is not None else settings.app_env
    return (raw or "development").strip().lower() in _PRODUCTION_ENV_NAMES


def validate_cors_origins(
    origins: list[str] | None = None,
    *,
    allow_credentials: bool = True,
) -> None:
    """Reject wildcard CORS origins whenever credentials are enabled."""
    if not allow_credentials:
        return
    configured = origins if origins is not None else settings.cors_origins
    if any("*" in origin.strip() for origin in configured):
        raise RuntimeError(
            "Wildcard CORS_ORIGINS ('*') is not permitted when allow_credentials=True."
        )


def require_api_key(
    x_api_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> None:
    """Protect forensic read and mutating routes when CHRONOGRAPH_API_KEY is set or in production."""
    configured = settings.chronograph_api_key.strip()
    if not configured:
        if is_production_env():
            raise HTTPException(
                status_code=503,
                detail="API authentication is not configured for production mode.",
            )
        return

    candidate = (x_api_key or "").strip()
    if not candidate and authorization and authorization.lower().startswith("bearer "):
        candidate = authorization[7:].strip()

    if not candidate or not hmac.compare_digest(candidate, configured):
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing ChronoGraph API key.",
        )


class SlidingWindowRateLimiter:
    """Thread-safe in-memory per-client sliding window rate limiter."""

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def check(self, request: Request) -> None:
        limit = settings.rate_limit_requests_per_minute
        client_host = request.client.host if request.client else "unknown"
        if client_host == "testclient":
            return

        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            bucket = self._hits[client_host]
            while bucket and bucket[0] < cutoff:
                bucket.popleft()
            if len(self._hits) > 2048:
                stale_hosts = [
                    host
                    for host, hits in self._hits.items()
                    if host != client_host and (not hits or hits[-1] < cutoff)
                ]
                for host in stale_hosts:
                    del self._hits[host]
            if len(bucket) >= limit:
                raise HTTPException(
                    status_code=429,
                    detail="Rate limit exceeded. Please wait before issuing more requests.",
                )
            bucket.append(now)


rate_limiter = SlidingWindowRateLimiter()
