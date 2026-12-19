from __future__ import annotations

import base64
import tempfile
import time
import warnings

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from jwt import PyJWK

from app.auth import (
    IdentityStore,
    JWKSCache,
    MembershipRuleError,
    OIDCAuthError,
    OIDCAuthenticator,
    OIDCConfigurationError,
    OIDCProviderConfig,
    ROLE_ORG_OWNER,
    ROLE_WS_ADMIN,
)
from app.config import settings
from app.main import create_app
from app.security import require_api_key


def _b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _int_b64u(val: int) -> str:
    return _b64u(val.to_bytes((val.bit_length() + 7) // 8, "big"))


def _rsa_keypair_and_jwk(kid: str) -> tuple[rsa.RSAPrivateKey, dict[str, str]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub = private_key.public_key().public_numbers()
    jwk = {
        "kty": "RSA",
        "use": "sig",
        "kid": kid,
        "n": _int_b64u(pub.n),
        "e": _int_b64u(pub.e),
    }
    return private_key, jwk


def _ec_keypair_and_jwk(kid: str) -> tuple[ec.EllipticCurvePrivateKey, dict[str, str]]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    pub = private_key.public_key().public_numbers()
    jwk = {
        "kty": "EC",
        "use": "sig",
        "kid": kid,
        "crv": "P-256",
        "x": _int_b64u(pub.x),
        "y": _int_b64u(pub.y),
    }
    return private_key, jwk


def _build_oidc_token(
    *,
    private_key,
    kid: str,
    alg: str,
    issuer: str = "https://idp.example.test",
    audience: str = "chronograph-api",
    sub: str = "user-sub-1",
) -> str:
    now = int(time.time())
    return jwt.encode(
        {
            "iss": issuer,
            "aud": audience,
            "sub": sub,
            "email": f"{sub}@example.test",
            "name": "Stage1 Test User",
            "iat": now - 5,
            "nbf": now - 5,
            "exp": now + 300,
        },
        private_key,
        algorithm=alg,
        headers={"kid": kid},
    )


def test_jwks_skips_symmetric_oct_and_malformed_keys_safely() -> None:
    def _oct_only_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/certs"):
            return httpx.Response(
                200,
                json={
                    "keys": [
                        {
                            "kty": "oct",
                            "use": "sig",
                            "kid": "sym-1",
                            "k": _b64u(b"super-secret-symmetric-hmac-key!!"),
                        },
                        {
                            "kty": "RSA",
                            "use": "sig",
                            "kid": "bad-rsa",
                            "n": "AQAB",
                            "e": "AQAB",
                        },
                    ]
                },
            )
        return httpx.Response(404)

    provider = OIDCProviderConfig(
        issuer="https://idp.example.test",
        audience="chronograph-api",
        jwks_uri="https://idp.example.test/certs",
        allowed_algorithms=("RS256",),
    )
    cache = JWKSCache(transport=httpx.MockTransport(_oct_only_handler), require_https=False)
    with pytest.raises(OIDCConfigurationError, match="zero usable signing keys"):
        cache.get_signing_key(provider, "sym-1")

    _, valid_rsa_jwk = _rsa_keypair_and_jwk("good-rsa")

    def _mixed_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "keys": [
                    {"kty": "oct", "use": "sig", "kid": "sym-1", "k": _b64u(b"hmac-key")},
                    {"kty": "RSA", "use": "sig", "kid": "bad-rsa", "n": "AQAB", "e": "AQAB"},
                    valid_rsa_jwk,
                ]
            },
        )

    mixed_cache = JWKSCache(transport=httpx.MockTransport(_mixed_handler), require_https=False)
    resolved = mixed_cache.get_signing_key(provider, "good-rsa")
    assert resolved.key_type == "RSA"
    with pytest.raises(OIDCAuthError, match="Unknown JWT signing key ID"):
        mixed_cache.get_signing_key(provider, "sym-1")


def test_verify_token_rejects_mismatched_jwk_key_type_and_alg_gracefully(monkeypatch) -> None:
    rsa_priv, rsa_jwk = _rsa_keypair_and_jwk("rsa-kid")
    ec_priv, ec_jwk = _ec_keypair_and_jwk("ec-kid")
    alg_bound_jwk = dict(rsa_jwk, kid="rsa-384-only", alg="RS384")

    def _jwks_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"keys": [rsa_jwk, ec_jwk, alg_bound_jwk]})

    cache = JWKSCache(transport=httpx.MockTransport(_jwks_handler), require_https=False)
    provider = OIDCProviderConfig(
        issuer="https://idp.example.test",
        audience="chronograph-api",
        jwks_uri="https://idp.example.test/certs",
        allowed_algorithms=("RS256", "ES256"),
    )
    authenticator = OIDCAuthenticator([provider], jwks_cache=cache)

    # 1. RS256 token referencing EC key kid -> OIDCAuthError (never TypeError / InvalidKeyError / 500)
    swapped_kid_token = _build_oidc_token(private_key=rsa_priv, kid="ec-kid", alg="RS256")
    with pytest.raises(OIDCAuthError, match="does not match JWK key type"):
        authenticator.verify_token(swapped_kid_token)

    # 2. ES256 token referencing RSA key kid -> OIDCAuthError
    es_swapped = _build_oidc_token(private_key=ec_priv, kid="rsa-kid", alg="ES256")
    with pytest.raises(OIDCAuthError, match="does not match JWK key type"):
        authenticator.verify_token(es_swapped)

    # 3. RS256 token referencing RSA JWK pinned to alg="RS384" -> OIDCAuthError
    wrong_alg_jwk = _build_oidc_token(private_key=rsa_priv, kid="rsa-384-only", alg="RS256")
    with pytest.raises(OIDCAuthError, match="does not match JWK 'alg'"):
        authenticator.verify_token(wrong_alg_jwk)

    # 4. Defense in depth: even if cache returns an oct key, verify_token rejects it
    sym_key = PyJWK.from_dict({"kty": "oct", "kid": "sym-kid", "k": _b64u(b"hmac-secret-32-bytes-minimum-padding")})
    monkeypatch.setattr(cache, "get_signing_key", lambda *_args, **_kwargs: sym_key)
    sym_token = jwt.encode(
        {
            "iss": "https://idp.example.test",
            "aud": "chronograph-api",
            "sub": "sym-user",
            "exp": int(time.time()) + 300,
            "nbf": int(time.time()) - 5,
        },
        b"hmac-secret-32-bytes-minimum-padding",
        algorithm="HS256",
        headers={"kid": "sym-kid"},
    )
    with pytest.raises(OIDCAuthError):
        authenticator.verify_token(sym_token)

    # 5. Direct HTTP endpoint check in oidc mode must return 401 rather than 500
    monkeypatch.undo()
    with tempfile.TemporaryDirectory() as tmpdir:
        monkeypatch.setattr(settings, "app_env", "development")
        monkeypatch.setattr(settings, "auth_mode", "oidc")
        monkeypatch.setattr(settings, "identity_database_url", "")
        monkeypatch.setattr(settings, "storage_dir", tmpdir)
        monkeypatch.setattr(settings, "neo4j_uri", "")
        monkeypatch.setattr(settings, "oidc_issuer_url", "https://idp.example.test")
        monkeypatch.setattr(settings, "oidc_audience", "chronograph-api")
        monkeypatch.setattr(settings, "oidc_jwks_url", "https://idp.example.test/certs")
        app = create_app()
        with TestClient(app, raise_server_exceptions=False) as client:
            app.state.services.oidc_authenticator = authenticator
            resp = client.get(
                "/api/v1/auth/me",
                headers={"Authorization": f"Bearer {swapped_kid_token}"},
            )
            assert resp.status_code == 401


def test_workspace_membership_removed_without_org_membership_returns_403(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        store = IdentityStore(storage_dir=tmpdir)
        try:
            org = store.create_organization(slug="acme-stage1", name="Acme Stage1")
            ws = store.create_workspace(org_id=org["org_id"], slug="sec", name="Security")
            owner = store.create_user(
                oidc_issuer="https://idp.example.test",
                oidc_sub="owner-sub",
                email="owner@acme.test",
            )
            outsider = store.create_user(
                oidc_issuer="https://idp.example.test",
                oidc_sub="outsider-sub",
                email="outsider@acme.test",
            )
            store.upsert_org_membership(
                org_id=org["org_id"],
                user_id=owner["user_id"],
                org_role=ROLE_ORG_OWNER,
            )

            with pytest.raises(ValueError, match="cannot be blank"):
                store.create_organization(slug="blank-id", name="Blank", org_id="   ")
            with pytest.raises(ValueError, match="cannot be blank"):
                store.create_workspace(org_id=org["org_id"], slug="blank-ws", name="Blank WS", workspace_id="   ")

            with pytest.raises(MembershipRuleError, match="without an organization membership"):
                store.upsert_workspace_membership(
                    org_id=org["org_id"],
                    workspace_id=ws["workspace_id"],
                    user_id=outsider["user_id"],
                    ws_role=ROLE_WS_ADMIN,
                    status="removed",
                )
        finally:
            store.close()

        # Verify over HTTP API with real OIDC owner token
        rsa_priv, rsa_jwk = _rsa_keypair_and_jwk("rsa-1")
        cache = JWKSCache(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"keys": [rsa_jwk]})
            ),
            require_https=False,
        )
        authenticator = OIDCAuthenticator(
            [
                OIDCProviderConfig(
                    issuer="https://idp.example.test",
                    audience="chronograph-api",
                    jwks_uri="https://idp.example.test/certs",
                    allowed_algorithms=("RS256",),
                )
            ],
            jwks_cache=cache,
        )
        monkeypatch.setattr(settings, "app_env", "development")
        monkeypatch.setattr(settings, "auth_mode", "oidc")
        monkeypatch.setattr(settings, "identity_database_url", "")
        monkeypatch.setattr(settings, "storage_dir", tmpdir)
        monkeypatch.setattr(settings, "neo4j_uri", "")
        monkeypatch.setattr(settings, "oidc_issuer_url", "https://idp.example.test")
        monkeypatch.setattr(settings, "oidc_audience", "chronograph-api")
        monkeypatch.setattr(settings, "oidc_jwks_url", "https://idp.example.test/certs")
        app = create_app()
        owner_token = _build_oidc_token(private_key=rsa_priv, kid="rsa-1", alg="RS256", sub="owner-sub")
        with TestClient(app, raise_server_exceptions=False) as client:
            app.state.services.oidc_authenticator = authenticator
            resp = client.post(
                f"/api/v1/orgs/{org['org_id']}/workspaces/{ws['workspace_id']}/memberships",
                headers={"Authorization": f"Bearer {owner_token}"},
                json={"user_id": outsider["user_id"], "ws_role": ROLE_WS_ADMIN, "status": "removed"},
            )
            assert resp.status_code == 403


def test_deprecated_require_api_key_respects_auth_mode_and_warns(monkeypatch) -> None:
    app = FastAPI()

    @app.get("/compat-check", dependencies=[Depends(require_api_key)])
    def _compat() -> dict[str, str]:
        return {"ok": "yes"}

    monkeypatch.setattr(settings, "app_env", "development")
    monkeypatch.setattr(settings, "chronograph_api_key", "local-secret-test-key")
    monkeypatch.setattr(settings, "auth_mode", "oidc")
    monkeypatch.setattr(settings, "legacy_api_key_migration", False)

    with TestClient(app, raise_server_exceptions=False) as client:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            resp_oidc = client.get("/compat-check", headers={"X-API-Key": "local-secret-test-key"})
        assert resp_oidc.status_code == 503
        assert any(issubclass(w.category, DeprecationWarning) for w in caught)

        monkeypatch.setattr(settings, "auth_mode", "hybrid")
        monkeypatch.setattr(settings, "legacy_api_key_migration", False)
        resp_hybrid_off = client.get("/compat-check", headers={"X-API-Key": "local-secret-test-key"})
        assert resp_hybrid_off.status_code == 503

        monkeypatch.setattr(settings, "auth_mode", "legacy_api_key")
        resp_bad = client.get("/compat-check", headers={"X-API-Key": "wrong"})
        assert resp_bad.status_code == 401
        resp_ok = client.get("/compat-check", headers={"X-API-Key": "local-secret-test-key"})
        assert resp_ok.status_code == 200
