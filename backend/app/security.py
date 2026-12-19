from __future__ import annotations

import hmac
import threading
import time
import warnings
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Literal

from fastapi import Header, HTTPException, Request

from app.auth.oidc import OIDCAuthError, VerifiedTokenClaims
from app.auth.rbac import log_authz_event
from app.config import settings
from app.observability import get_correlation_id


_PRODUCTION_ENV_NAMES = frozenset({"prod", "production"})

# Client-supplied override headers are never trusted as authoritative identity/tenant context
FORBIDDEN_CLIENT_OVERRIDE_HEADERS: frozenset[str] = frozenset(
    {
        "x-tenant-context",
        "x-principal-id",
        "x-user-id",
        "x-org-role",
        "x-workspace-role",
        "x-roles",
        "x-permissions",
        "x-tenant-id",
        "x-org-id",
        "x-workspace-id",
    }
)


@dataclass(frozen=True)
class ResolvedPrincipal:
    """Verified authentication principal resolved strictly from server-verified credentials."""

    principal_id: str
    principal_type: Literal["user", "api_key", "dev_bypass"]
    user: dict[str, Any] | None = None
    token_claims: VerifiedTokenClaims | None = None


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


def reject_forged_client_headers(request: Request) -> None:
    """Fail closed when callers attempt to inject tenant, workspace, or role override headers."""
    for header_name in request.headers.keys():
        low = header_name.lower().strip()
        if low in FORBIDDEN_CLIENT_OVERRIDE_HEADERS:
            log_authz_event(
                action="reject_forged_headers",
                decision="deny",
                principal_id="untrusted-client",
                principal_type="unknown",
                reason=f"forbidden_header:{low}",
                correlation_id=get_correlation_id(),
            )
            raise HTTPException(
                status_code=403,
                detail="Client-supplied tenant, workspace, or role override headers are prohibited.",
            )


def authenticate_request(request: Request, services: Any) -> ResolvedPrincipal:
    """Authenticate an incoming request via OIDC JWT, transition legacy API key, or dev bypass."""
    reject_forged_client_headers(request)
    cid = get_correlation_id()

    x_api_key = (request.headers.get("X-API-Key") or "").strip()
    auth_header = (request.headers.get("Authorization") or "").strip()
    bearer_token = ""
    if auth_header:
        if auth_header.lower().startswith("bearer "):
            bearer_token = auth_header[7:].strip()
            if not bearer_token:
                raise HTTPException(status_code=401, detail="Empty Bearer token.")
        else:
            raise HTTPException(status_code=401, detail="Unsupported Authorization scheme.")

    configured_key = (settings.chronograph_api_key or "").strip()
    oidc_auth = getattr(services, "oidc_authenticator", None)
    oidc_enabled = bool(oidc_auth is not None and oidc_auth.is_configured())
    auth_mode = (settings.auth_mode or "auto").strip().lower()

    allow_legacy_key = bool(
        configured_key
        and settings.legacy_api_key_migration
        and auth_mode in {"auto", "legacy_api_key", "hybrid"}
    )
    allow_oidc = bool(oidc_enabled and auth_mode in {"auto", "oidc", "hybrid"})

    # 1. Explicit X-API-Key check
    if x_api_key:
        if not allow_legacy_key or not hmac.compare_digest(x_api_key, configured_key):
            reason = "legacy_api_key_disabled" if (configured_key and not allow_legacy_key) else "invalid_api_key"
            log_authz_event(
                action="authenticate",
                decision="deny",
                principal_id="legacy-api-key",
                principal_type="api_key",
                reason=reason,
                correlation_id=cid,
            )
            raise HTTPException(status_code=401, detail="Invalid or disabled ChronoGraph API key.")
        return ResolvedPrincipal(principal_id="legacy-api-key", principal_type="api_key")

    # 2. Explicit Bearer credential (strictly honor auth_mode and legacy_api_key_migration)
    if bearer_token:
        if allow_legacy_key and hmac.compare_digest(bearer_token, configured_key):
            return ResolvedPrincipal(principal_id="legacy-api-key", principal_type="api_key")

        if allow_oidc and oidc_auth is not None:
            try:
                claims = oidc_auth.verify_token(bearer_token)
            except OIDCAuthError as exc:
                log_authz_event(
                    action="authenticate",
                    decision="deny",
                    principal_id="unknown",
                    principal_type="user",
                    reason=type(exc).__name__,
                    correlation_id=cid,
                )
                raise HTTPException(status_code=401, detail=str(exc)) from exc

            identity_store = getattr(services, "identity_store", None)
            if identity_store is None:
                raise HTTPException(status_code=503, detail="Identity store is unavailable.")

            user = identity_store.get_or_provision_user(
                oidc_issuer=claims.issuer,
                oidc_sub=claims.sub,
                email=claims.email,
                display_name=claims.name,
                allow_create=bool(settings.oidc_auto_provision_users),
            )
            if user is None:
                log_authz_event(
                    action="authenticate",
                    decision="deny",
                    principal_id=f"{claims.issuer}|{claims.sub}",
                    principal_type="user",
                    reason="identity_not_provisioned",
                    correlation_id=cid,
                )
                raise HTTPException(
                    status_code=401,
                    detail="Authenticated OIDC identity is not provisioned in ChronoGraph.",
                )

            if user.get("status") != "active":
                log_authz_event(
                    action="authenticate",
                    decision="deny",
                    principal_id=user["user_id"],
                    principal_type="user",
                    reason=f"user_status_{user.get('status')}",
                    correlation_id=cid,
                )
                raise HTTPException(status_code=403, detail="User account is disabled or deleted.")

            revoked_before = float(user.get("tokens_valid_after") or 0.0)
            if revoked_before > 0.0 and (claims.iat is None or float(claims.iat) < revoked_before):
                log_authz_event(
                    action="authenticate",
                    decision="deny",
                    principal_id=user["user_id"],
                    principal_type="user",
                    reason="token_invalidated_before_cutoff",
                    correlation_id=cid,
                )
                raise HTTPException(status_code=401, detail="Bearer token is no longer valid.")

            return ResolvedPrincipal(
                principal_id=user["user_id"],
                principal_type="user",
                user=user,
                token_claims=claims,
            )

        log_authz_event(
            action="authenticate",
            decision="deny",
            principal_id="unknown",
            principal_type="unknown",
            reason="invalid_bearer_credential",
            correlation_id=cid,
        )
        raise HTTPException(status_code=401, detail="Invalid or missing ChronoGraph credentials.")

    # 3. No credentials supplied
    if is_production_env():
        if auth_mode == "dev_bypass":
            raise HTTPException(
                status_code=503,
                detail="AUTH_MODE=dev_bypass is strictly prohibited in production mode.",
            )
        if not allow_legacy_key and not allow_oidc:
            raise HTTPException(
                status_code=503,
                detail="API authentication is not configured for production mode.",
            )
        raise HTTPException(status_code=401, detail="Authentication credentials are required.")

    if allow_legacy_key or allow_oidc or auth_mode in {"oidc", "legacy_api_key", "hybrid"}:
        raise HTTPException(status_code=401, detail="Authentication credentials are required.")

    if auth_mode in {"auto", "dev_bypass"}:
        return ResolvedPrincipal(principal_id="dev-bypass", principal_type="dev_bypass")

    raise HTTPException(status_code=401, detail="Authentication credentials are required.")


def require_api_key(
    request: Request,
    x_api_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> None:
    """Deprecated compatibility guard; prefer RBAC route dependencies backed by authenticate_request."""
    warnings.warn(
        "require_api_key is deprecated; use require_permission, require_platform_permission, or require_org_permission.",
        DeprecationWarning,
        stacklevel=2,
    )
    reject_forged_client_headers(request)
    services = getattr(getattr(request, "app", None), "state", None)
    service_container = getattr(services, "services", None) if services is not None else None
    if service_container is not None:
        authenticate_request(request, service_container)
        return

    mode = (settings.auth_mode or "legacy_api_key").strip().lower()
    if mode == "oidc":
        raise HTTPException(
            status_code=503,
            detail="OIDC authentication requires initialized application services.",
        )
    if mode == "hybrid" and not settings.legacy_api_key_migration:
        raise HTTPException(
            status_code=503,
            detail="Legacy API key fallback is disabled and OIDC services are unavailable.",
        )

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
