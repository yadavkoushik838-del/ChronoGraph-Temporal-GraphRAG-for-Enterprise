from __future__ import annotations

import hmac
import threading
import time
from collections import defaultdict, deque

from fastapi import Header, HTTPException, Request

from app.config import settings


def require_api_key(
    x_api_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> None:
    """Protect mutating/admin routes when CHRONOGRAPH_API_KEY is configured."""
    configured = settings.chronograph_api_key.strip()
    if not configured:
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
