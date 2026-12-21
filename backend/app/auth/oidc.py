from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import jwt
from jwt import PyJWK
from jwt.exceptions import InvalidTokenError
from sqlalchemy import and_, delete, select
from sqlalchemy.dialects import postgresql as pg_dialect
from sqlalchemy.dialects import sqlite as sqlite_dialect
from sqlalchemy.engine import Connection, Engine

from app.observability import write_json_atomic

ALLOWED_ASYMMETRIC_ALGS: frozenset[str] = frozenset({"RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "EdDSA"})


class OIDCAuthError(RuntimeError):
    """Base error for fail-closed OIDC/JWT validation failures."""


class OIDCConfigurationError(OIDCAuthError):
    """Raised when provider metadata or JWKS endpoints are misconfigured or unreachable."""


@dataclass(frozen=True)
class OIDCProviderConfig:
    """Provider-neutral OIDC Relying Party configuration supporting Keycloak, Entra ID, Auth0, etc."""

    issuer: str
    audience: str
    jwks_uri: str | None = None
    allowed_algorithms: tuple[str, ...] = ("RS256", "ES256", "EdDSA")
    entra_tenant_id: str | None = None
    subject_claim: str = "sub"
    email_claim: str = "email"
    name_claim: str = "name"
    require_exp: bool = True
    require_nbf: bool = True
    require_iat: bool = False
    leeway_seconds: int = 30
    name: str = "default"

    def normalized_issuer(self) -> str:
        return self.issuer.strip().rstrip("/")


@dataclass(frozen=True)
class VerifiedTokenClaims:
    """Validated claims extracted safely from a verified asymmetric JWT."""

    issuer: str
    sub: str
    audience: tuple[str, ...]
    jti: str | None
    exp: int | float
    nbf: int | float | None
    iat: int | float | None
    email: str | None
    email_verified: bool
    name: str | None
    tid: str | None
    raw_claims: dict[str, Any] = field(default_factory=dict)


class TokenRevocationStore:
    """Thread-safe, PostgreSQL-backed (or dev/test SQLite/JSON) denylist tracking revoked JTIs."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        app_env: str | None = None,
    ) -> None:
        from app.config import settings
        from app.db.database import (
            SQLITE_ALLOWED_ENVS,
            create_control_plane_engine,
            resolve_control_plane_database_url,
        )
        from app.db.schema import build_control_plane_metadata

        self._lock = threading.Lock()
        self._owns_engine = False
        self.engine: Engine | None = None
        self._tables: dict[str, Any] = {}
        self._file_path: Path | None = None
        self._revoked: dict[str, float] = {}

        env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
        if engine is not None:
            self.engine = engine
        elif (database_url or "").strip():
            resolved_url = resolve_control_plane_database_url(
                database_url=database_url,
                storage_dir=storage_dir,
                app_env=env,
            )
            self.engine = create_control_plane_engine(resolved_url)
            self._owns_engine = True
        elif env not in SQLITE_ALLOWED_ENVS:
            # In production, try resolving configured PostgreSQL URL before failing closed.
            resolved_url = resolve_control_plane_database_url(
                database_url=None,
                storage_dir=storage_dir,
                app_env=env,
            )
            self.engine = create_control_plane_engine(resolved_url)
            self._owns_engine = True

        if self.engine is not None:
            metadata, tables = build_control_plane_metadata()
            self._tables = tables
            if self._owns_engine and env in SQLITE_ALLOWED_ENVS:
                metadata.create_all(self.engine)
        else:
            self._file_path = (Path(storage_dir) / "revoked_tokens.json") if storage_dir else None
            self._load()

    def close(self) -> None:
        if self._owns_engine and self.engine is not None:
            self.engine.dispose()

    def _load(self) -> None:
        if not self._file_path or not self._file_path.exists():
            return
        with self._lock:
            try:
                loaded = json.loads(self._file_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    now = time.time()
                    self._revoked = {
                        str(k): float(v)
                        for k, v in loaded.items()
                        if isinstance(v, (int, float)) and float(v) > now
                    }
            except Exception:
                self._revoked = {}

    def _save_unlocked(self) -> None:
        if self._file_path is None:
            return
        write_json_atomic(self._file_path, self._revoked, indent=2)

    def revoke_token(self, jti: str, exp: float | None = None) -> None:
        clean = (jti or "").strip()
        if not clean:
            raise ValueError("jti is required to revoke an individual token.")
        now = time.time()
        expires_at = float(exp) if exp is not None else (now + 86400.0)
        if expires_at <= now:
            raise ValueError("Token revocation expiration must be in the future.")

        if self.engine is not None:
            from app.db.database import run_db_write_tx, sqlite_lock_scope

            tbl = self._tables["revoked_tokens"]

            def _tx(conn: Connection) -> None:
                conn.execute(delete(tbl).where(tbl.c.expires_at <= now))
                insert_fn = (
                    pg_dialect.insert(tbl)
                    if getattr(conn.dialect, "name", "") == "postgresql"
                    else sqlite_dialect.insert(tbl)
                )
                stmt = insert_fn.values(
                    jti=clean,
                    expires_at=expires_at,
                    revoked_at=now,
                ).on_conflict_do_update(
                    index_elements=[tbl.c.jti],
                    set_={"expires_at": expires_at, "revoked_at": now},
                )
                conn.execute(stmt)

            with sqlite_lock_scope(self._lock, self.engine):
                run_db_write_tx(self.engine, _tx)
            return

        with self._lock:
            self._prune_unlocked(now)
            self._revoked[clean] = expires_at
            self._save_unlocked()

    def is_revoked(self, jti: str | None) -> bool:
        clean = (jti or "").strip()
        if not clean:
            return False
        now = time.time()
        if self.engine is not None:
            from app.db.database import run_db_write_tx, sqlite_lock_scope

            tbl = self._tables["revoked_tokens"]
            with sqlite_lock_scope(self._lock, self.engine):
                with self.engine.connect() as conn:
                    row = conn.execute(
                        select(tbl.c.expires_at).where(tbl.c.jti == clean)
                    ).first()
                if row is None:
                    return False
                exp_val = float(row[0])
                if exp_val <= now:
                    def _cleanup(conn: Connection) -> None:
                        conn.execute(delete(tbl).where(and_(tbl.c.jti == clean, tbl.c.expires_at <= now)))

                    run_db_write_tx(self.engine, _cleanup)
                    return False
                return True

        with self._lock:
            exp = self._revoked.get(clean)
            if exp is None:
                return False
            if exp <= now:
                self._revoked.pop(clean, None)
                self._save_unlocked()
                return False
            return True

    def _prune_unlocked(self, now: float) -> None:
        expired = [k for k, v in self._revoked.items() if v <= now]
        for k in expired:
            del self._revoked[k]


class JWKSCache:
    """Thread-safe, single-flight, rate-limited JWKS fetcher & key lookup cache per issuer."""

    def __init__(
        self,
        *,
        ttl_seconds: int = 3600,
        refresh_cooldown_seconds: float = 30.0,
        timeout_seconds: float = 3.0,
        transport: httpx.BaseTransport | None = None,
        clock_fn=time.monotonic,
        require_https: bool = False,
    ) -> None:
        self.ttl_seconds = max(10, int(ttl_seconds))
        self.refresh_cooldown_seconds = max(0.0, float(refresh_cooldown_seconds))
        self.timeout_seconds = max(0.5, float(timeout_seconds))
        self.transport = transport
        self._clock = clock_fn
        self.require_https = bool(require_https)
        self._guard = threading.Lock()
        self._issuer_locks: dict[str, threading.Lock] = {}
        self._jwks_uris: dict[str, str] = {}
        self._keys_by_issuer: dict[str, dict[str, PyJWK]] = {}
        self._fetched_at: dict[str, float] = {}

    def _get_issuer_lock(self, issuer: str) -> threading.Lock:
        with self._guard:
            lock = self._issuer_locks.get(issuer)
            if lock is None:
                lock = threading.Lock()
                self._issuer_locks[issuer] = lock
            return lock

    @staticmethod
    def _validate_endpoint_url(url: str, *, require_https: bool = False) -> str:
        parsed = urlparse(url)
        allowed_schemes = {"https"} if require_https else {"https", "http"}
        if parsed.scheme not in allowed_schemes or not parsed.netloc or parsed.username or parsed.password:
            raise OIDCConfigurationError(f"Invalid or insecure OIDC metadata/JWKS URL: {url!r}")
        return url

    def _resolve_jwks_uri(self, cfg: OIDCProviderConfig) -> str:
        norm_iss = cfg.normalized_issuer()
        must_use_https = self.require_https or norm_iss.startswith("https://")
        if cfg.jwks_uri:
            return self._validate_endpoint_url(cfg.jwks_uri.strip(), require_https=must_use_https)
        with self._guard:
            cached_uri = self._jwks_uris.get(norm_iss)
        if cached_uri:
            return cached_uri

        discovery_url = self._validate_endpoint_url(
            f"{norm_iss}/.well-known/openid-configuration",
            require_https=self.require_https,
        )
        try:
            with httpx.Client(
                timeout=self.timeout_seconds,
                transport=self.transport,
                follow_redirects=False,
            ) as client:
                resp = client.get(discovery_url)
                resp.raise_for_status()
                meta = resp.json()
        except Exception as exc:
            raise OIDCConfigurationError(
                f"Failed to fetch OIDC discovery document for {norm_iss}: {type(exc).__name__}"
            ) from exc

        if not isinstance(meta, dict):
            raise OIDCConfigurationError(f"OIDC discovery document must be a JSON object for {norm_iss}.")
        meta_issuer = meta.get("issuer")
        if not isinstance(meta_issuer, str) or meta_issuer.strip().rstrip("/") != norm_iss:
            raise OIDCConfigurationError(f"OIDC discovery issuer mismatch for {norm_iss}.")

        jwks_uri = meta.get("jwks_uri")
        if not isinstance(jwks_uri, str) or not jwks_uri.strip():
            raise OIDCConfigurationError(f"OIDC discovery metadata missing jwks_uri for {norm_iss}.")
        validated = self._validate_endpoint_url(jwks_uri.strip(), require_https=must_use_https)
        with self._guard:
            self._jwks_uris[norm_iss] = validated
        return validated

    def _fetch_jwks(self, cfg: OIDCProviderConfig) -> dict[str, PyJWK]:
        jwks_url = self._resolve_jwks_uri(cfg)
        try:
            with httpx.Client(
                timeout=self.timeout_seconds,
                transport=self.transport,
                follow_redirects=False,
            ) as client:
                resp = client.get(jwks_url)
                resp.raise_for_status()
                payload = resp.json()
        except Exception as exc:
            raise OIDCConfigurationError(
                f"Failed to fetch JWKS from {jwks_url}: {type(exc).__name__}"
            ) from exc

        keys_list = payload.get("keys") if isinstance(payload, dict) else None
        if not isinstance(keys_list, list) or not keys_list:
            raise OIDCConfigurationError("JWKS response contained no signing keys.")

        parsed_keys: dict[str, PyJWK] = {}
        allowed_ktys = {"RSA", "EC", "OKP"}
        for jwk_dict in keys_list:
            if not isinstance(jwk_dict, dict):
                continue
            use = jwk_dict.get("use")
            if use and use != "sig":
                continue
            kty = str(jwk_dict.get("kty") or "").strip().upper()
            if kty not in allowed_ktys:
                continue
            kid = jwk_dict.get("kid")
            if not isinstance(kid, str) or not kid.strip():
                continue
            try:
                parsed_keys[kid.strip()] = PyJWK.from_dict(jwk_dict)
            except (jwt.exceptions.PyJWKError, jwt.exceptions.InvalidKeyError, TypeError, ValueError):
                continue

        if not parsed_keys:
            raise OIDCConfigurationError("JWKS response contained zero usable signing keys with 'kid'.")
        return parsed_keys

    def get_signing_key(self, cfg: OIDCProviderConfig, kid: str | None) -> PyJWK:
        if not isinstance(kid, str) or not kid.strip():
            raise OIDCAuthError("JWT header is missing required 'kid'.")
        clean_kid = kid.strip()
        norm_iss = cfg.normalized_issuer()
        now = self._clock()

        with self._guard:
            cached_map = self._keys_by_issuer.get(norm_iss)
            fetched_at = self._fetched_at.get(norm_iss, 0.0)
            is_fresh = cached_map is not None and (now - fetched_at) < self.ttl_seconds
            if is_fresh and clean_kid in cached_map:
                return cached_map[clean_kid]

        issuer_lock = self._get_issuer_lock(norm_iss)
        with issuer_lock:
            now = self._clock()
            with self._guard:
                cached_map = self._keys_by_issuer.get(norm_iss)
                fetched_at = self._fetched_at.get(norm_iss, 0.0)
                is_fresh = cached_map is not None and (now - fetched_at) < self.ttl_seconds
                if is_fresh and clean_kid in cached_map:
                    return cached_map[clean_kid]

                cooldown_active = (
                    cached_map is not None
                    and self.refresh_cooldown_seconds > 0
                    and (now - fetched_at) < self.refresh_cooldown_seconds
                    and is_fresh
                )
            if cooldown_active:
                raise OIDCAuthError("Unknown JWT signing key ID ('kid') during JWKS refresh cooldown.")

            fresh_keys = self._fetch_jwks(cfg)
            with self._guard:
                merged = dict(self._keys_by_issuer.get(norm_iss) or {}) if is_fresh else {}
                merged.update(fresh_keys)
                self._keys_by_issuer[norm_iss] = merged
                self._fetched_at[norm_iss] = self._clock()

        key = merged.get(clean_kid)
        if key is None:
            raise OIDCAuthError("Unknown JWT signing key ID ('kid').")
        return key


class OIDCAuthenticator:
    """Standards-compliant, provider-neutral asymmetric JWT verifier."""

    def __init__(
        self,
        providers: list[OIDCProviderConfig] | None = None,
        *,
        jwks_cache: JWKSCache | None = None,
        revocation_store: TokenRevocationStore | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._providers: dict[str, OIDCProviderConfig] = {}
        for cfg in providers or []:
            self.register_provider(cfg)
        self.jwks_cache = jwks_cache or JWKSCache()
        self.revocation_store = revocation_store or TokenRevocationStore()

    def register_provider(self, config: OIDCProviderConfig) -> None:
        exact_iss = config.issuer.strip()
        if not exact_iss:
            raise ValueError("OIDC issuer must be non-empty.")
        bad_algs = set(config.allowed_algorithms) - ALLOWED_ASYMMETRIC_ALGS
        if bad_algs:
            raise ValueError(f"Disallowed or symmetric JWT algorithms requested: {sorted(bad_algs)}")
        with self._lock:
            self._providers[exact_iss] = config

    def list_providers(self) -> list[OIDCProviderConfig]:
        with self._lock:
            return list(self._providers.values())

    def is_configured(self) -> bool:
        with self._lock:
            return bool(self._providers)

    def _get_provider(self, issuer: str) -> OIDCProviderConfig | None:
        clean = issuer.strip()
        with self._lock:
            return self._providers.get(clean)

    def verify_token(self, token: str) -> VerifiedTokenClaims:
        raw_token = (token or "").strip()
        if not raw_token or raw_token.count(".") != 2:
            raise OIDCAuthError("Malformed Bearer JWT structure.")

        try:
            header = jwt.get_unverified_header(raw_token)
            unverified_claims = jwt.decode(
                raw_token,
                options={"verify_signature": False, "verify_exp": False, "verify_nbf": False, "verify_aud": False},
            )
        except InvalidTokenError as exc:
            raise OIDCAuthError("Invalid JWT header or payload encoding.") from exc

        if not isinstance(header, dict) or not isinstance(unverified_claims, dict):
            raise OIDCAuthError("Malformed JWT header or claims object.")

        alg = header.get("alg")
        if not isinstance(alg, str) or alg not in ALLOWED_ASYMMETRIC_ALGS:
            raise OIDCAuthError("Unsupported or insecure JWT signing algorithm.")

        iss = unverified_claims.get("iss")
        if not isinstance(iss, str) or not iss.strip():
            raise OIDCAuthError("JWT is missing required 'iss' claim.")

        cfg = self._get_provider(iss)
        if cfg is None:
            raise OIDCAuthError("Untrusted OIDC token issuer.")
        if alg not in cfg.allowed_algorithms:
            raise OIDCAuthError("JWT algorithm not allowed for configured issuer.")

        signing_key = self.jwks_cache.get_signing_key(cfg, header.get("kid"))

        required_claims = ["iss", "sub", "aud"]
        if cfg.require_exp:
            required_claims.append("exp")
        if cfg.require_nbf:
            required_claims.append("nbf")
        if cfg.require_iat:
            required_claims.append("iat")

        expected_kty = (
            "RSA"
            if alg.startswith(("RS", "PS"))
            else ("EC" if alg.startswith("ES") else ("OKP" if alg == "EdDSA" else None))
        )
        signing_kty = str(getattr(signing_key, "key_type", "") or "").strip().upper()
        if not expected_kty or signing_kty != expected_kty:
            raise OIDCAuthError("JWT header algorithm does not match JWK key type.")
        jwk_data = getattr(signing_key, "_jwk_data", None)
        if isinstance(jwk_data, dict):
            jwk_alg = jwk_data.get("alg")
            if isinstance(jwk_alg, str) and jwk_alg.strip() and jwk_alg.strip() != alg:
                raise OIDCAuthError("JWT header algorithm does not match JWK 'alg'.")

        try:
            verified = jwt.decode(
                raw_token,
                signing_key.key,
                algorithms=[alg],
                audience=cfg.audience,
                issuer=cfg.issuer,
                leeway=cfg.leeway_seconds,
                options={
                    "require": required_claims,
                    "verify_signature": True,
                    "verify_exp": cfg.require_exp,
                    "verify_nbf": cfg.require_nbf,
                    "verify_aud": True,
                    "verify_iss": True,
                },
            )
        except (
            InvalidTokenError,
            jwt.exceptions.InvalidKeyError,
            jwt.exceptions.PyJWKError,
            TypeError,
            ValueError,
        ) as exc:
            raise OIDCAuthError(f"JWT validation failed: {type(exc).__name__}") from exc

        sub = verified.get(cfg.subject_claim)
        if not isinstance(sub, str) or not sub.strip():
            raise OIDCAuthError("JWT is missing non-empty subject claim.")

        # Entra ID multi-tenant issuer safety check when entra_tenant_id is configured
        token_tid = verified.get("tid")
        if cfg.entra_tenant_id:
            if not isinstance(token_tid, str) or token_tid.strip() != cfg.entra_tenant_id.strip():
                raise OIDCAuthError("JWT tenant ('tid') claim does not match allowed tenant.")

        jti_raw = verified.get("jti")
        jti = str(jti_raw).strip() if isinstance(jti_raw, str) and jti_raw.strip() else None
        if jti and self.revocation_store.is_revoked(jti):
            raise OIDCAuthError("JWT token has been revoked.")

        aud_raw = verified.get("aud")
        aud_tuple = (aud_raw,) if isinstance(aud_raw, str) else tuple(str(x) for x in (aud_raw or []))

        email_val = verified.get(cfg.email_claim)
        email_str = str(email_val).strip() if isinstance(email_val, str) and email_val.strip() else None
        name_val = verified.get(cfg.name_claim)
        name_str = str(name_val).strip() if isinstance(name_val, str) and name_val.strip() else None

        exp_val = verified.get("exp")
        nbf_val = verified.get("nbf")
        iat_val = verified.get("iat")
        if iat_val is not None and not isinstance(iat_val, (int, float)):
            raise OIDCAuthError("JWT 'iat' claim must be numeric.")

        return VerifiedTokenClaims(
            issuer=str(verified["iss"]).strip().rstrip("/"),
            sub=sub.strip(),
            audience=aud_tuple,
            jti=jti,
            exp=float(exp_val) if exp_val is not None else 0.0,
            nbf=float(nbf_val) if nbf_val is not None else None,
            iat=float(iat_val) if iat_val is not None else None,
            email=email_str,
            email_verified=bool(verified.get("email_verified", False)),
            name=name_str,
            tid=str(token_tid).strip() if isinstance(token_tid, str) and token_tid.strip() else None,
            raw_claims=verified,
        )
