from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from fastapi.testclient import TestClient

from app.auth import (
    PERM_PLATFORM_ROLE_ASSIGN,
    PERM_WS_GRAPH_READ,
    ROLE_ANALYST,
    ROLE_ORG_ADMIN,
    ROLE_ORG_MEMBER,
    ROLE_ORG_OWNER,
    ROLE_PLATFORM_ADMIN,
    ROLE_PLATFORM_SUPPORT,
    ROLE_SECURITY_AUDITOR,
    ROLE_VIEWER,
    ROLE_WS_ADMIN,
    IdentityConflictError,
    IdentityStore,
    JWKSCache,
    MembershipRuleError,
    OIDCAuthError,
    OIDCAuthenticator,
    OIDCConfigurationError,
    OIDCProviderConfig,
    RBACService,
    TenantContext,
    TokenRevocationStore,
    WorkspaceNotPartitionedError,
    get_current_tenant_context,
    require_current_tenant_context,
)
from app.config import settings
from app.main import create_app
from app.observability import BackgroundTaskManager
from app.services.container import build_services, validate_runtime_security


# ---------------------------------------------------------------------------
# Deterministic Asymmetric Keypair + Mock OIDC Helpers
# ---------------------------------------------------------------------------


def _generate_rsa_keypair() -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_dict = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk_dict["use"] = "sig"
    return private_key, jwk_dict


def _generate_ec_keypair() -> tuple[Any, dict[str, Any]]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk_dict = json.loads(jwt.algorithms.ECAlgorithm.to_jwk(private_key.public_key()))
    jwk_dict["use"] = "sig"
    return private_key, jwk_dict


def _mint_jwt(
    private_key: Any,
    *,
    kid: str,
    alg: str = "RS256",
    iss: str = "https://idp.chronograph.local/realms/chronograph",
    sub: str = "sub-alice",
    aud: str | list[str] = "chronograph-api",
    exp_offset: float = 300.0,
    nbf_offset: float = -5.0,
    iat_offset: float = -5.0,
    jti: str | None = "jti-1",
    email: str | None = "alice@acme.com",
    name: str | None = "Alice",
    extra: dict[str, Any] | None = None,
    omit_claims: tuple[str, ...] = (),
) -> str:
    now = time.time()
    payload: dict[str, Any] = {
        "iss": iss,
        "sub": sub,
        "aud": aud,
        "exp": int(now + exp_offset),
        "nbf": int(now + nbf_offset),
        "iat": now + iat_offset,
    }
    if jti is not None:
        payload["jti"] = jti
    if email is not None:
        payload["email"] = email
        payload["email_verified"] = True
    if name is not None:
        payload["name"] = name
    if extra:
        payload.update(extra)
    for k in omit_claims:
        payload.pop(k, None)
    return jwt.encode(payload, private_key, algorithm=alg, headers={"kid": kid})


def _make_isolated_oidc_client(
    tmp_path: Path,
    *,
    issuer: str = "https://idp.chronograph.local/realms/chronograph",
    audience: str = "chronograph-api",
    jwks_by_kid: dict[str, dict[str, Any]] | None = None,
    jwks_uri: str | None = None,
) -> tuple[TestClient, Any, dict[str, int]]:
    orig_storage = settings.storage_dir
    orig_key = settings.chronograph_api_key
    orig_env = settings.app_env
    orig_mode = settings.auth_mode
    orig_iss = settings.oidc_issuer_url

    settings.storage_dir = str(tmp_path)
    settings.chronograph_api_key = ""
    settings.app_env = "development"
    settings.auth_mode = "oidc"
    settings.oidc_issuer_url = ""

    fetch_counts = {"discovery": 0, "jwks": 0}
    key_map = jwks_by_kid or {}

    def _oidc_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/.well-known/openid-configuration"):
            fetch_counts["discovery"] += 1
            return httpx.Response(
                200,
                json={
                    "issuer": issuer,
                    "jwks_uri": f"{issuer}/protocol/openid-connect/certs",
                },
            )
        if request.url.path.endswith("/certs"):
            fetch_counts["jwks"] += 1
            return httpx.Response(
                200,
                json={
                    "keys": [{**jwk, "kid": kid} for kid, jwk in key_map.items()],
                },
            )
        return httpx.Response(404)

    try:
        app = create_app()
        rev_store = TokenRevocationStore(storage_dir=tmp_path)
        jwks_cache = JWKSCache(
            ttl_seconds=3600,
            refresh_cooldown_seconds=30.0,
            transport=httpx.MockTransport(_oidc_handler),
        )
        oidc_auth = OIDCAuthenticator(
            providers=[
                OIDCProviderConfig(
                    issuer=issuer,
                    audience=audience,
                    jwks_uri=jwks_uri,
                )
            ],
            jwks_cache=jwks_cache,
            revocation_store=rev_store,
        )
        services = build_services(str(tmp_path))
        services.oidc_authenticator = oidc_auth
        services.revocation_store = rev_store
        app.state.services = services
        client = TestClient(app)
        return client, services, fetch_counts
    finally:
        settings.storage_dir = orig_storage
        settings.chronograph_api_key = orig_key
        settings.app_env = orig_env
        settings.auth_mode = orig_mode
        settings.oidc_issuer_url = orig_iss


# ---------------------------------------------------------------------------
# 1. JWT Validation, Rotation & Revocation Tests
# ---------------------------------------------------------------------------


def test_oidc_jwt_validation_edge_cases_and_algorithm_safety(tmp_path):
    priv_rsa, jwk_rsa = _generate_rsa_keypair()
    priv_other, _ = _generate_rsa_keypair()
    priv_ec, jwk_ec = _generate_ec_keypair()

    issuer = "https://idp.chronograph.local/realms/chronograph"
    calls = {"jwks": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/certs"):
            calls["jwks"] += 1
            return httpx.Response(
                200,
                json={"keys": [{**jwk_rsa, "kid": "rsa-1"}, {**jwk_ec, "kid": "ec-1"}]},
            )
        return httpx.Response(404)

    cache = JWKSCache(refresh_cooldown_seconds=0.0, transport=httpx.MockTransport(handler))
    rev = TokenRevocationStore(storage_dir=tmp_path)
    auth = OIDCAuthenticator(
        providers=[
            OIDCProviderConfig(
                issuer=issuer,
                audience="chronograph-api",
                jwks_uri=f"{issuer}/certs",
            )
        ],
        jwks_cache=cache,
        revocation_store=rev,
    )

    # Valid RS256 & ES256 tokens pass
    rs_claims = auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", alg="RS256"))
    assert rs_claims.sub == "sub-alice"
    ec_claims = auth.verify_token(_mint_jwt(priv_ec, kid="ec-1", alg="ES256", sub="sub-bob"))
    assert ec_claims.sub == "sub-bob"

    # Invalid signature (signed with wrong private key)
    with pytest.raises(OIDCAuthError, match="JWT validation failed"):
        auth.verify_token(_mint_jwt(priv_other, kid="rsa-1"))

    # Expired token
    with pytest.raises(OIDCAuthError, match="ExpiredSignatureError"):
        auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", exp_offset=-120.0, nbf_offset=-300.0, iat_offset=-300.0))

    # Not-before in future beyond leeway
    with pytest.raises(OIDCAuthError, match="ImmatureSignatureError"):
        auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", nbf_offset=120.0))

    # Wrong issuer
    with pytest.raises(OIDCAuthError, match="Untrusted OIDC token issuer"):
        auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", iss="https://evil.example/realms/x"))

    # Wrong audience
    with pytest.raises(OIDCAuthError, match="InvalidAudienceError"):
        auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", aud="wrong-client"))

    # Missing required claims (sub, nbf, exp, aud)
    for claim_name in ("sub", "nbf", "exp", "aud"):
        with pytest.raises(OIDCAuthError):
            auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", omit_claims=(claim_name,)))

    # Disallowed / insecure algorithms ("none" & "HS256" key confusion)
    alg_none = jwt.encode({"iss": issuer, "sub": "a", "aud": "chronograph-api"}, None, algorithm=None)
    with pytest.raises(OIDCAuthError, match="algorithm"):
        auth.verify_token(alg_none)

    pub_pem = priv_rsa.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )

    def _b64u(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    hs_header = _b64u(json.dumps({"alg": "HS256", "typ": "JWT", "kid": "rsa-1"}).encode("utf-8"))
    hs_payload = _b64u(
        json.dumps(
            {
                "iss": issuer,
                "sub": "a",
                "aud": "chronograph-api",
                "exp": int(time.time()) + 100,
                "nbf": int(time.time()),
            }
        ).encode("utf-8")
    )
    hs_sig = _b64u(hmac.new(pub_pem, f"{hs_header}.{hs_payload}".encode("ascii"), hashlib.sha256).digest())
    hs256_confused = f"{hs_header}.{hs_payload}.{hs_sig}"
    with pytest.raises(OIDCAuthError, match="algorithm"):
        auth.verify_token(hs256_confused)

    # Entra ID tid check
    entra_auth = OIDCAuthenticator(
        providers=[
            OIDCProviderConfig(
                issuer=issuer,
                audience="chronograph-api",
                jwks_uri=f"{issuer}/certs",
                entra_tenant_id="tenant-expected-123",
            )
        ],
        jwks_cache=cache,
    )
    assert entra_auth.verify_token(
        _mint_jwt(priv_rsa, kid="rsa-1", extra={"tid": "tenant-expected-123"})
    ).tid == "tenant-expected-123"
    with pytest.raises(OIDCAuthError, match="tid"):
        entra_auth.verify_token(_mint_jwt(priv_rsa, kid="rsa-1", extra={"tid": "tenant-wrong-999"}))

    # Revoked token rejected immediately via jti
    rev_tok = _mint_jwt(priv_rsa, kid="rsa-1", jti="revoked-jti-42")
    assert auth.verify_token(rev_tok).jti == "revoked-jti-42"
    rev.revoke_token("revoked-jti-42", exp=time.time() + 300.0)
    with pytest.raises(OIDCAuthError, match="revoked"):
        auth.verify_token(rev_tok)


def test_jwks_key_rotation_and_refresh_storm_protection():
    priv1, jwk1 = _generate_rsa_keypair()
    priv2, jwk2 = _generate_rsa_keypair()
    issuer = "https://kc.local/realms/dev"

    state: dict[str, Any] = {
        "keys": [{**jwk1, "kid": "k1"}],
        "jwks_fetches": 0,
        "fake_clock": 100.0,
    }
    fetch_lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/.well-known/openid-configuration"):
            return httpx.Response(200, json={"issuer": issuer, "jwks_uri": f"{issuer}/certs"})
        if request.url.path.endswith("/certs"):
            with fetch_lock:
                state["jwks_fetches"] += 1
            return httpx.Response(200, json={"keys": list(state["keys"])})
        return httpx.Response(404)

    cache = JWKSCache(
        ttl_seconds=3600,
        refresh_cooldown_seconds=30.0,
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: state["fake_clock"],
    )
    auth = OIDCAuthenticator(
        providers=[OIDCProviderConfig(issuer=issuer, audience="chronograph-api")],
        jwks_cache=cache,
    )

    # Initial verification caches k1 via discovery
    assert auth.verify_token(_mint_jwt(priv1, kid="k1", iss=issuer)).sub == "sub-alice"
    assert state["jwks_fetches"] == 1

    # Concurrent storm of 10 random forged unknown 'kid' tokens within cooldown hits ZERO extra JWKS calls
    barrier = threading.Barrier(10, timeout=3.0)

    def _forged_worker(idx: int) -> None:
        barrier.wait()
        with pytest.raises(OIDCAuthError, match="cooldown"):
            auth.verify_token(_mint_jwt(priv2, kid=f"unknown-{idx}", iss=issuer))

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(_forged_worker, i) for i in range(10)]
        for f in futs:
            f.result(timeout=5.0)
    assert state["jwks_fetches"] == 1

    # IdP rotates to include k2 and cooldown elapses -> single-flight refresh fetches k2 once for 5 concurrent threads
    state["keys"] = [{**jwk1, "kid": "k1"}, {**jwk2, "kid": "k2"}]
    state["fake_clock"] = 135.0
    tok_k2 = _mint_jwt(priv2, kid="k2", iss=issuer)
    rot_barrier = threading.Barrier(5, timeout=3.0)

    def _rotated_worker() -> str:
        rot_barrier.wait()
        return auth.verify_token(tok_k2).sub

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = [f.result(timeout=5.0) for f in [pool.submit(_rotated_worker) for _ in range(5)]]
    assert results == ["sub-alice"] * 5
    assert state["jwks_fetches"] == 2
    # Previous k1 token also remains valid cleanly during rotation grace
    assert auth.verify_token(_mint_jwt(priv1, kid="k1", iss=issuer)).sub == "sub-alice"


# ---------------------------------------------------------------------------
# 2. Global Identity Mapping & Membership Lifecycle Tests
# ---------------------------------------------------------------------------


def test_global_user_identity_uniqueness_cross_issuer_separation_and_email_rules(tmp_path):
    store = IdentityStore(storage_dir=tmp_path)
    try:
        u1 = store.create_user(
            oidc_issuer="https://keycloak.a/realms/main",
            oidc_sub="shared-sub-001",
            email="alex@acme.com",
            display_name="Alex A",
        )
        # Same sub under a different issuer is a distinct global user
        u2 = store.create_user(
            oidc_issuer="https://entra.microsoft.com/tid-123",
            oidc_sub="shared-sub-001",
            email="alex@acme.com",
            display_name="Alex Entra",
        )
        assert u1["user_id"] != u2["user_id"]

        # Duplicate (oidc_issuer, oidc_sub) rejected even with different email
        with pytest.raises(IdentityConflictError, match="Duplicate user identity"):
            store.create_user(
                oidc_issuer="https://keycloak.a/realms/main",
                oidc_sub="shared-sub-001",
                email="spoofed-other@acme.com",
            )

        # Grant Org A membership only to u1 -> u2 (same email + same sub on different issuer) gets zero access
        org_a = store.create_organization(slug="acme-a", name="Acme A")
        ws_a = store.create_workspace(org_id=org_a["org_id"], slug="forensics", name="Forensics")
        store.upsert_org_membership(org_id=org_a["org_id"], user_id=u1["user_id"], org_role=ROLE_ORG_OWNER)
        store.upsert_workspace_membership(
            org_id=org_a["org_id"],
            workspace_id=ws_a["workspace_id"],
            user_id=u1["user_id"],
            ws_role=ROLE_WS_ADMIN,
        )

        assert store.get_user_by_identity("https://entra.microsoft.com/tid-123", "shared-sub-001")["user_id"] == u2["user_id"]
        assert store.list_user_org_memberships(u2["user_id"]) == []
        assert store.list_user_workspace_memberships(u2["user_id"]) == []
    finally:
        store.close()


def test_membership_invariants_cascading_deactivation_and_last_owner_guard(tmp_path):
    store = IdentityStore(storage_dir=tmp_path)
    try:
        owner = store.create_user(oidc_issuer="https://idp.test", oidc_sub="owner-1")
        analyst = store.create_user(oidc_issuer="https://idp.test", oidc_sub="analyst-1")
        org = store.create_organization(slug="org-one", name="Org One")
        ws1 = store.create_workspace(org_id=org["org_id"], slug="ws-1", name="WS One")

        # Cannot assign workspace membership without active parent OrganizationMembership
        with pytest.raises(MembershipRuleError, match="active organization membership"):
            store.upsert_workspace_membership(
                org_id=org["org_id"],
                workspace_id=ws1["workspace_id"],
                user_id=analyst["user_id"],
                ws_role=ROLE_ANALYST,
            )

        store.upsert_org_membership(org_id=org["org_id"], user_id=owner["user_id"], org_role=ROLE_ORG_OWNER)
        store.upsert_org_membership(org_id=org["org_id"], user_id=analyst["user_id"], org_role=ROLE_ORG_MEMBER)
        store.upsert_workspace_membership(
            org_id=org["org_id"],
            workspace_id=ws1["workspace_id"],
            user_id=analyst["user_id"],
            ws_role=ROLE_ANALYST,
        )

        # Last Organization Owner cannot be demoted or removed
        with pytest.raises(IdentityConflictError, match="last active Organization Owner"):
            store.upsert_org_membership(org_id=org["org_id"], user_id=owner["user_id"], org_role=ROLE_ORG_ADMIN)
        with pytest.raises(IdentityConflictError, match="last active Organization Owner"):
            store.deactivate_org_membership(org["org_id"], owner["user_id"])

        # Removing analyst's org membership cascades deactivation to workspace membership + bumps tokens_valid_after
        assert len(store.list_user_workspace_memberships(analyst["user_id"])) == 1
        store.deactivate_org_membership(org["org_id"], analyst["user_id"])
        assert store.list_user_workspace_memberships(analyst["user_id"]) == []
        assert store.get_workspace_membership(ws1["workspace_id"], analyst["user_id"])["status"] == "removed"
        assert float(store.get_user(analyst["user_id"])["tokens_valid_after"]) > 0.0
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 3. End-to-End FastAPI Security, RBAC, Workspace Isolation & TenantContext Tests
# ---------------------------------------------------------------------------


def test_end_to_end_oidc_membership_rbac_and_tenant_isolation(tmp_path, caplog):
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/protocol/openid-connect/certs",
    )

    with client:
        istore: IdentityStore = services.identity_store

        # Provision 2 organizations and 3 workspaces
        org_a = istore.create_organization(slug="acme-a", name="Acme A")
        org_b = istore.create_organization(slug="acme-b", name="Acme B")
        ws_a1 = istore.create_workspace(org_id=org_a["org_id"], slug="general", name="General")
        ws_a2 = istore.create_workspace(org_id=org_a["org_id"], slug="incident", name="Confidential Incident")
        ws_b1 = istore.create_workspace(org_id=org_b["org_id"], slug="org-b-ws", name="Org B WS")

        # Provision distinct principals covering all 9 RBAC roles
        istore.create_user(oidc_issuer=issuer, oidc_sub="plat-admin", platform_role=ROLE_PLATFORM_ADMIN)
        istore.create_user(oidc_issuer=issuer, oidc_sub="plat-supp", platform_role=ROLE_PLATFORM_SUPPORT)
        u_org_owner = istore.create_user(oidc_issuer=issuer, oidc_sub="org-owner")
        u_org_admin = istore.create_user(oidc_issuer=issuer, oidc_sub="org-admin")
        u_auditor = istore.create_user(oidc_issuer=issuer, oidc_sub="sec-auditor")
        u_member = istore.create_user(oidc_issuer=issuer, oidc_sub="plain-member")
        u_ws_admin = istore.create_user(oidc_issuer=issuer, oidc_sub="ws-admin-a1")
        u_analyst = istore.create_user(oidc_issuer=issuer, oidc_sub="analyst-a1")
        u_viewer = istore.create_user(oidc_issuer=issuer, oidc_sub="viewer-a1")
        u_disabled = istore.create_user(oidc_issuer=issuer, oidc_sub="disabled-u", status="disabled")

        # Assign Org A memberships
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_org_owner["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_org_admin["user_id"], org_role=ROLE_ORG_ADMIN)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_auditor["user_id"], org_role=ROLE_SECURITY_AUDITOR)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_member["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_ws_admin["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_analyst["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_viewer["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=u_disabled["user_id"], org_role=ROLE_ORG_MEMBER)

        # Assign Default-Org / Default-Workspace memberships for live single-tenant data-plane RBAC tests
        for uid, o_role in (
            (u_ws_admin["user_id"], ROLE_ORG_MEMBER),
            (u_analyst["user_id"], ROLE_ORG_MEMBER),
            (u_viewer["user_id"], ROLE_ORG_MEMBER),
            (u_org_admin["user_id"], ROLE_ORG_ADMIN),
            (u_member["user_id"], ROLE_ORG_MEMBER),
            (u_disabled["user_id"], ROLE_ORG_MEMBER),
        ):
            istore.upsert_org_membership(org_id="default-org", user_id=uid, org_role=o_role)
        istore.upsert_workspace_membership(org_id="default-org", workspace_id="default-workspace", user_id=u_ws_admin["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id="default-org", workspace_id="default-workspace", user_id=u_analyst["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id="default-org", workspace_id="default-workspace", user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)
        istore.upsert_workspace_membership(org_id="default-org", workspace_id="default-workspace", user_id=u_disabled["user_id"], ws_role=ROLE_VIEWER)

        # Assign Workspace A1 memberships (note Org Admin has NO ws_a2 membership -> restricted!)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_ws_admin["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_analyst["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_disabled["user_id"], ws_role=ROLE_VIEWER)

        def hdr(sub: str, jti: str = "j1") -> dict[str, str]:
            return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub, jti=f'{sub}-{jti}')}"}

        ws_default_id = "default-workspace"
        ws_a1_id = ws_a1["workspace_id"]
        ws_a2_id = ws_a2["workspace_id"]
        ws_b1_id = ws_b1["workspace_id"]

        # Disabled user rejected
        assert client.get(f"/api/workspaces/{ws_default_id}/graph", headers=hdr("disabled-u")).status_code == 403

        # /api/v1/auth/me resolves server-verified memberships
        me = client.get("/api/v1/auth/me", headers=hdr("analyst-a1"))
        assert me.status_code == 200
        assert me.json()["user"]["oidc_sub"] == "analyst-a1"
        assert any(w["workspace_id"] == ws_a1_id and w["ws_role"] == ROLE_ANALYST for w in me.json()["workspaces"])

        # Forged client tenant / role override headers rejected unconditionally (HTTP 403)
        for bad_header in (
            {"X-Tenant-ID": org_b["org_id"]},
            {"X-Workspace-ID": ws_b1_id},
            {"X-Roles": ROLE_PLATFORM_ADMIN},
            {"X-Permissions": "*"},
            {"X-Principal-ID": u_org_owner["user_id"]},
            {"X-Tenant-Context": '{"org_id": "acme-b"}'},
        ):
            r_forged = client.get(
                f"/api/workspaces/{ws_default_id}/graph",
                headers={**hdr("analyst-a1"), **bad_header},
            )
            assert r_forged.status_code == 403, bad_header

        # Workspace Administrator ingests data into default-workspace -> succeeds (200)
        ing = client.post(
            f"/api/workspaces/{ws_default_id}/ingest/records",
            headers=hdr("ws-admin-a1"),
            json={
                "source_dataset": "rbac_test",
                "use_llm_extraction": False,
                "records": [
                    {
                        "id": "rbac-rec-1",
                        "source": "slack",
                        "timestamp": "2023-06-01T10:00:00Z",
                        "user": "Alice",
                        "channel": "#arch",
                        "text": "Alice proposed adopting GCP for stateless services.",
                    }
                ],
            },
        )
        assert ing.status_code == 200
        assert ing.json()["records_valid"] == 1

        # Viewer: allowed read-only graph/sources/summarize/query WITHOUT persisting conversations; blocked from all mutations
        assert client.get(f"/api/workspaces/{ws_default_id}/graph", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/timeline", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/analytics", headers=hdr("viewer-a1")).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_default_id}/summarize",
            headers=hdr("viewer-a1"),
            json={"target_type": "technology", "target_name": "GCP"},
        ).status_code == 200

        vq = client.post(
            f"/api/workspaces/{ws_default_id}/query",
            headers=hdr("viewer-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert vq.status_code == 200
        assert vq.json()["session_id"] is None  # Read-only query did NOT create persistent conversation
        assert services.conversations.list_sessions() == []

        v_stream = client.post(
            f"/api/workspaces/{ws_default_id}/query/stream",
            headers=hdr("viewer-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert v_stream.status_code == 200
        assert services.conversations.list_sessions() == []

        # Viewer mutating attempts all denied (403)
        for method, path, kwargs in (
            ("POST", f"/api/workspaces/{ws_default_id}/ingest/records", {"json": {"records": [{"id": "x"}], "use_llm_extraction": False}}),
            ("POST", f"/api/workspaces/{ws_default_id}/conversations", {}),
            ("PATCH", f"/api/workspaces/{ws_default_id}/settings", {"json": {"extraction_mode": "heuristic"}}),
            ("POST", f"/api/workspaces/{ws_default_id}/connectors/github/sync", {"json": {}}),
            ("POST", f"/api/workspaces/{ws_default_id}/query", {"json": {"question": "Who proposed GCP?", "session_id": "chat-forced"}}),
            ("POST", f"/api/workspaces/{ws_default_id}/query/stream", {"json": {"question": "Who proposed GCP?", "session_id": "chat-forced"}}),
            ("POST", f"/api/v1/workspaces/{ws_default_id}/memberships", {"json": {"user_id": u_member["user_id"], "ws_role": ROLE_ANALYST}}),
        ):
            r_deny = client.request(method, path, headers=hdr("viewer-a1"), **kwargs)
            assert r_deny.status_code == 403, f"Expected 403 for Viewer {method} {path}, got {r_deny.status_code}"

        # Analyst: can execute persisted queries + manage conversations, CANNOT administer/ingest/sync
        aq = client.post(
            f"/api/workspaces/{ws_default_id}/query",
            headers=hdr("analyst-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert aq.status_code == 200
        saved_sid = aq.json()["session_id"]
        assert saved_sid is not None
        assert len(services.conversations.list_sessions()) == 1

        assert client.post(f"/api/workspaces/{ws_default_id}/ingest/sample?extraction_mode=heuristic", headers=hdr("analyst-a1")).status_code == 403
        assert client.post(f"/api/v1/workspaces/{ws_default_id}/memberships", headers=hdr("analyst-a1"), json={"user_id": u_member["user_id"], "ws_role": ROLE_WS_ADMIN}).status_code == 403

        # Member (no workspace membership): cannot enter workspace OR grant admin privileges
        assert client.get(f"/api/workspaces/{ws_default_id}/graph", headers=hdr("plain-member")).status_code == 403
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/memberships",
            headers=hdr("plain-member"),
            json={"user_id": u_member["user_id"], "org_role": ROLE_ORG_ADMIN},
        ).status_code == 403

        # Workspace Administrator isolation: ws-admin-a1 cannot touch ws_a2, ws_b1, or Org admin routes
        assert client.get(f"/api/workspaces/{ws_a2_id}/graph", headers=hdr("ws-admin-a1")).status_code == 403
        assert client.get(f"/api/workspaces/{ws_b1_id}/graph", headers=hdr("ws-admin-a1")).status_code == 403
        assert client.post(
            f"/api/v1/workspaces/{ws_a2_id}/memberships",
            headers=hdr("ws-admin-a1"),
            json={"user_id": u_member["user_id"], "ws_role": ROLE_WS_ADMIN},
        ).status_code == 403
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/memberships",
            headers=hdr("ws-admin-a1"),
            json={"user_id": u_member["user_id"], "org_role": ROLE_ORG_OWNER},
        ).status_code == 403

        # Organization Administrator isolation:
        # 1. Can list workspaces inside Org A and cannot cross into Org B
        assert client.get(f"/api/v1/orgs/{org_a['org_id']}/workspaces", headers=hdr("org-admin")).status_code == 200
        assert client.get(f"/api/v1/orgs/{org_b['org_id']}/workspaces", headers=hdr("org-admin")).status_code == 403
        # 2. Cannot grant Organization Owner (privilege escalation blocked)
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/memberships",
            headers=hdr("org-admin"),
            json={"user_id": u_member["user_id"], "org_role": ROLE_ORG_OWNER},
        ).status_code == 403
        # 3. Control-plane vs data-plane: Org Admin without workspace membership cannot read default-workspace or ws_a2 sources
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("org-admin")).status_code == 403
        assert client.get(f"/api/workspaces/{ws_a2_id}/sources", headers=hdr("org-admin")).status_code == 403

        # Security Auditor: read-only org workspace inventory, zero mutation / workspace data plane
        assert client.get(f"/api/v1/orgs/{org_a['org_id']}/workspaces", headers=hdr("sec-auditor")).status_code == 200
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces",
            headers=hdr("sec-auditor"),
            json={"slug": "nope", "name": "Nope"},
        ).status_code == 403
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("sec-auditor")).status_code == 403

        # Platform Support: audited access to control-plane health summary & metrics ONLY; blocked from org provisioning & customer data
        caplog.set_level(logging.INFO, logger="chronograph.audit")
        ps_health = client.get("/api/v1/platform/health-summary", headers=hdr("plat-supp"))
        assert ps_health.status_code == 200
        assert "acme-a" not in ps_health.text and "Alice proposed" not in ps_health.text
        assert client.get("/api/metrics", headers=hdr("plat-supp")).status_code == 200
        assert client.post(
            "/api/v1/platform/orgs",
            headers=hdr("plat-supp"),
            json={"slug": "rogue", "name": "Rogue"},
        ).status_code == 403
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("plat-supp")).status_code == 403
        assert client.post(
            f"/api/workspaces/{ws_default_id}/query",
            headers=hdr("plat-supp"),
            json={"question": "Who proposed GCP?"},
        ).status_code == 403
        assert any(r.name == "chronograph.audit" and "platform_access" in r.message for r in caplog.records)

        # Platform Administrator: provisions/suspends orgs, blocked from customer workspace forensic queries
        pa_prov = client.post(
            "/api/v1/platform/orgs",
            headers=hdr("plat-admin"),
            json={"slug": "acme-c", "name": "Acme C"},
        )
        assert pa_prov.status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("plat-admin")).status_code == 403

        # Archived workspace permits reads and blocks mutations (verified on default-workspace + audit log on ws_a1)
        arch_ws_a1 = client.patch(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws_a1_id}/status",
            headers=hdr("org-admin"),
            json={"status": "archived"},
        )
        assert arch_ws_a1.status_code == 200
        assert any(r.name == "chronograph.audit" and "workspace_status_updated" in r.message for r in caplog.records)

        arch_def = client.patch(
            f"/api/v1/orgs/default-org/workspaces/{ws_default_id}/status",
            headers=hdr("org-admin"),
            json={"status": "archived"},
        )
        assert arch_def.status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("ws-admin-a1")).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_default_id}/ingest/records",
            headers=hdr("ws-admin-a1"),
            json={"records": [{"id": "blocked"}], "use_llm_extraction": False},
        ).status_code == 403

        # Organization suspension blocks all members immediately
        susp = client.patch(
            "/api/v1/platform/orgs/default-org/status",
            headers=hdr("plat-admin"),
            json={"status": "suspended"},
        )
        assert susp.status_code == 200
        assert client.get(f"/api/workspaces/{ws_default_id}/sources", headers=hdr("ws-admin-a1")).status_code == 403
        assert client.get("/api/workspaces/does-not-exist/sources", headers=hdr("ws-admin-a1")).status_code == 403

        # HTTP token self-revocation immediately rejects subsequent replay of that JWT
        rev_hdr = hdr("plat-admin", jti="self-revoke-1")
        assert client.get("/api/metrics", headers=rev_hdr).status_code == 200
        rev_res = client.post(
            "/api/v1/auth/tokens/revoke",
            headers=rev_hdr,
            json={"jti": "plat-admin-self-revoke-1", "exp": time.time() + 300},
        )
        assert rev_res.status_code == 200
        assert client.get("/api/metrics", headers=rev_hdr).status_code == 401


def test_tenant_context_propagation_background_jobs_legacy_key_and_prod_dev_bypass_guard(tmp_path):
    # 1. Missing TenantContext fails closed
    assert get_current_tenant_context() is None
    with pytest.raises(RuntimeError, match="Missing authoritative TenantContext"):
        require_current_tenant_context()

    task_mgr = BackgroundTaskManager()
    with pytest.raises(RuntimeError, match="requires explicit TenantContext"):
        task_mgr.spawn("no-ctx", lambda _stop: None, require_tenant_context=True)

    ctx_expected = RBACService.build_tenant_context(
        org_id="org-1",
        workspace_id="ws-1",
        principal_id="usr-1",
        principal_type="user",
        org_role=ROLE_ORG_MEMBER,
        ws_role=ROLE_ANALYST,
        correlation_id="cid-bg-1",
    )
    assert isinstance(ctx_expected, TenantContext)
    observed: list[TenantContext | None] = []
    done = threading.Event()

    def _bg_worker(_stop: threading.Event) -> None:
        observed.append(get_current_tenant_context())
        done.set()

    th = task_mgr.spawn("with-ctx", _bg_worker, tenant_context=ctx_expected, require_tenant_context=True)
    assert th is not None
    assert done.wait(timeout=3.0)
    th.join(timeout=2.0)
    assert observed == [ctx_expected]
    task_mgr.shutdown()

    # 2. Route propagation checks & Legacy API key scoping
    orig_env = settings.app_env
    orig_mode = settings.auth_mode
    orig_key = settings.chronograph_api_key
    orig_pw = settings.neo4j_password
    orig_storage = settings.storage_dir
    orig_db = settings.identity_database_url
    settings.storage_dir = str(tmp_path)
    try:
        # AUTH_MODE=dev_bypass rejected cleanly in production
        legacy_test_key = "testkey-" + ("x" * 12)
        settings.app_env = "production"
        settings.auth_mode = "dev_bypass"
        settings.chronograph_api_key = legacy_test_key
        settings.neo4j_password = "testpw-" + ("y" * 12)
        with pytest.raises(RuntimeError, match="dev_bypass is strictly prohibited"):
            validate_runtime_security()

        # Implicit SQLite fallback rejected cleanly in production
        settings.auth_mode = "legacy_api_key"
        with pytest.raises(RuntimeError, match="implicit SQLite fallback is prohibited"):
            create_app()

        # Legacy static key works ONLY on default-workspace and never impersonates a user;
        # build SQLite identity store under explicit test env, then validate production mode
        settings.app_env = "test"
        app = create_app()
        with TestClient(app) as client:
            settings.app_env = "production"
            settings.identity_database_url = "postgresql+psycopg://chronograph:testpass@localhost:5432/chronograph"
            istore: IdentityStore = app.state.services.identity_store
            other_ws = istore.create_workspace(org_id="default-org", slug="ws-secondary", name="Secondary")

            # Legacy key allowed on /api/v1/auth/me (explicitly marked api_key, user=None) and /api/graph
            me_legacy = client.get("/api/v1/auth/me", headers={"X-API-Key": legacy_test_key})
            assert me_legacy.status_code == 200
            assert me_legacy.json()["principal_type"] == "api_key"
            assert me_legacy.json()["user"] is None
            assert me_legacy.json()["scoped_workspace_id"] == "default-workspace"

            assert client.get("/api/graph", headers={"X-API-Key": legacy_test_key}).status_code == 200
            # Legacy key CANNOT cross into another workspace or org/platform admin routes
            assert client.get(
                f"/api/workspaces/{other_ws['workspace_id']}/graph",
                headers={"X-API-Key": legacy_test_key},
            ).status_code == 403
            assert client.get(
                "/api/v1/orgs/default-org/workspaces",
                headers={"X-API-Key": legacy_test_key},
            ).status_code == 403
            assert client.get(
                "/api/v1/platform/health-summary",
                headers={"X-API-Key": legacy_test_key},
            ).status_code == 403

            # Handler receives server-constructed TenantContext matching PERM_WS_GRAPH_READ
            ctx_check = RBACService.build_tenant_context(
                org_id="org-other",
                workspace_id=other_ws["workspace_id"],
                principal_id="usr-1",
                principal_type="user",
                org_role=ROLE_ORG_MEMBER,
                ws_role=ROLE_VIEWER,
            )
            assert ctx_check.has_permission(PERM_WS_GRAPH_READ)
            assert ctx_check.acl_scope_hash != ctx_expected.acl_scope_hash
    finally:
        settings.app_env = orig_env
        settings.auth_mode = orig_mode
        settings.chronograph_api_key = orig_key
        settings.neo4j_password = orig_pw
        settings.storage_dir = orig_storage
        settings.identity_database_url = orig_db


# ---------------------------------------------------------------------------
# 4. Phase 3.2A Security Remediation Regression Tests
# ---------------------------------------------------------------------------


def test_non_default_workspace_data_plane_routes_and_services_fail_closed(tmp_path, monkeypatch):
    from app.models import QueryRequest, SummarizeRequest
    from app.services.ingestion_service import ingest_records_batch
    from app.services.investigation_service import run_query, stream_query
    from app.summarization.summarizer import summarize_graph_scope

    monkeypatch.setattr(settings, "multi_tenant_data_plane_enabled", False)
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/protocol/openid-connect/certs",
    )
    orig_ext_mode = settings.extraction_mode

    def hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    try:
        with client:
            istore: IdentityStore = services.identity_store
            org_b = istore.create_organization(slug="org-beta", name="Org Beta")
            ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-beta", name="WS Beta")

            admin_def = istore.create_user(oidc_issuer=issuer, oidc_sub="def-admin")
            istore.upsert_org_membership(org_id="default-org", user_id=admin_def["user_id"], org_role=ROLE_ORG_OWNER)
            istore.upsert_workspace_membership(
                org_id="default-org",
                workspace_id="default-workspace",
                user_id=admin_def["user_id"],
                ws_role=ROLE_WS_ADMIN,
            )

            admin_b = istore.create_user(oidc_issuer=issuer, oidc_sub="beta-admin")
            istore.upsert_org_membership(org_id=org_b["org_id"], user_id=admin_b["user_id"], org_role=ROLE_ORG_OWNER)
            istore.upsert_workspace_membership(
                org_id=org_b["org_id"],
                workspace_id=ws_b["workspace_id"],
                user_id=admin_b["user_id"],
                ws_role=ROLE_WS_ADMIN,
            )

            # Populate default-workspace with graph records and a conversation
            ing_ok = client.post(
                "/api/workspaces/default-workspace/ingest/records",
                headers=hdr("def-admin"),
                json={
                    "source_dataset": "default_seed",
                    "use_llm_extraction": False,
                    "records": [
                        {
                            "id": "def-rec-1",
                            "source": "slack",
                            "timestamp": "2023-06-01T10:00:00Z",
                            "user": "Alice",
                            "channel": "#arch",
                            "text": "Alice proposed migrating billing workloads to GCP.",
                        }
                    ],
                },
            )
            assert ing_ok.status_code == 200
            q_def = client.post(
                "/api/workspaces/default-workspace/query",
                headers=hdr("def-admin"),
                json={"question": "Who proposed GCP?"},
            )
            assert q_def.status_code == 200
            sid = q_def.json()["session_id"]

            ws_b_id = ws_b["workspace_id"]
            blocked_calls = [
                ("GET", f"/api/workspaces/{ws_b_id}/graph", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/graph/node/Technology:gcp", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/timeline", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/sources", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/sources/def-rec-1", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/analytics", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/query", {"json": {"question": "Who proposed GCP?"}}),
                ("POST", f"/api/workspaces/{ws_b_id}/query/stream", {"json": {"question": "Who proposed GCP?"}}),
                ("POST", f"/api/workspaces/{ws_b_id}/summarize", {"json": {"target_type": "technology", "target_name": "GCP"}}),
                ("GET", f"/api/workspaces/{ws_b_id}/conversations", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/conversations", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/conversations/{sid}", {}),
                ("DELETE", f"/api/workspaces/{ws_b_id}/conversations/{sid}", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/ingest/sample?extraction_mode=heuristic", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/ingest/records", {"json": {"records": [{"id": "leak-rec"}], "use_llm_extraction": False}}),
                ("POST", f"/api/workspaces/{ws_b_id}/ingest/upload", {"files": {"file": ("batch.json", b"[]", "application/json")}}),
                ("GET", f"/api/workspaces/{ws_b_id}/ingest/history", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/settings", {}),
                ("PATCH", f"/api/workspaces/{ws_b_id}/settings", {"json": {"extraction_mode": "heuristic"}}),
                ("POST", f"/api/workspaces/{ws_b_id}/settings/test-connection", {}),
                ("GET", f"/api/workspaces/{ws_b_id}/connectors", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/connectors/github/test", {}),
                ("POST", f"/api/workspaces/{ws_b_id}/connectors/github/sync", {"json": {"use_llm_extraction": False}}),
            ]
            for method, path, kwargs in blocked_calls:
                res = client.request(method, path, headers=hdr("beta-admin"), **kwargs)
                assert res.status_code == 501, f"Expected 501 fail-closed for {method} {path}, got {res.status_code}"
                assert "def-rec-1" not in res.text
                assert "billing workloads" not in res.text

            # Verify default data and settings were untouched
            assert settings.extraction_mode == orig_ext_mode
            assert len(services.conversations.list_sessions()) == 1
            assert services.graph_store.get_source_by_id("def-rec-1") is not None

            # Verify direct service, SSE, connector, and background ingestion paths fail closed cleanly too
            non_def_ctx = RBACService.build_tenant_context(
                org_id=org_b["org_id"],
                workspace_id=ws_b_id,
                principal_id=admin_b["user_id"],
                principal_type="user",
                org_role=ROLE_ORG_OWNER,
                ws_role=ROLE_WS_ADMIN,
            )
            with pytest.raises(WorkspaceNotPartitionedError):
                run_query(
                    QueryRequest(question="Who proposed GCP?"),
                    graph_store=services.graph_store,
                    conversations=services.conversations,
                    ollama_manager=services.ollama_manager,
                    tenant_context=non_def_ctx,
                )
            with pytest.raises(WorkspaceNotPartitionedError):
                stream_query(
                    QueryRequest(question="Who proposed GCP?"),
                    graph_store=services.graph_store,
                    conversations=services.conversations,
                    ollama_manager=services.ollama_manager,
                    tenant_context=non_def_ctx,
                )
            with pytest.raises(WorkspaceNotPartitionedError):
                summarize_graph_scope(
                    SummarizeRequest(target_type="technology", target_name="GCP"),
                    services.graph_store,
                    ollama_manager=services.ollama_manager,
                    tenant_context=non_def_ctx,
                )
            with pytest.raises(WorkspaceNotPartitionedError):
                ingest_records_batch(
                    [{"id": "blocked-bg-1", "source": "slack", "timestamp": "2023-06-02T10:00:00Z", "text": "no bypass"}],
                    graph_store=services.graph_store,
                    extraction_mode="heuristic",
                    tenant_context=non_def_ctx,
                )
            with pytest.raises(WorkspaceNotPartitionedError):
                services.connector_manager.sync_connector(
                    "github",
                    graph_store=services.graph_store,
                    tenant_context=non_def_ctx,
                )
            with pytest.raises(WorkspaceNotPartitionedError):
                services.task_manager.spawn(
                    "blocked-ingest",
                    lambda _stop: None,
                    task_type="ingestion",
                    tenant_context=non_def_ctx,
                    require_tenant_context=True,
                )
    finally:
        settings.extraction_mode = orig_ext_mode


def test_workspace_onboarding_lifecycle_and_cross_org_isolation(tmp_path):
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/protocol/openid-connect/certs",
    )

    def hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore: IdentityStore = services.identity_store
        org_a = istore.create_organization(slug="onboard-a", name="Onboard A")
        org_b = istore.create_organization(slug="onboard-b", name="Onboard B")
        ws_b = istore.create_workspace(org_id=org_b["org_id"], slug="ws-b", name="Workspace B")

        owner_a = istore.create_user(oidc_issuer=issuer, oidc_sub="owner-a")
        org_admin_a = istore.create_user(oidc_issuer=issuer, oidc_sub="org-admin-a")
        member_a = istore.create_user(oidc_issuer=issuer, oidc_sub="member-a")
        analyst_cand = istore.create_user(oidc_issuer=issuer, oidc_sub="analyst-cand")
        outsider_b = istore.create_user(oidc_issuer=issuer, oidc_sub="outsider-b")

        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=owner_a["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=org_admin_a["user_id"], org_role=ROLE_ORG_ADMIN)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=member_a["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=analyst_cand["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_org_membership(org_id=org_b["org_id"], user_id=outsider_b["user_id"], org_role=ROLE_ORG_OWNER)

        # 1. Organization Owner creates a new workspace via HTTP and assigns the initial Workspace Administrator
        created_ws1 = client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces",
            headers=hdr("owner-a"),
            json={"slug": "incident-1", "name": "Incident One"},
        )
        assert created_ws1.status_code == 200
        ws1_id = created_ws1.json()["workspace_id"]

        assign_owner = client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws1_id}/memberships",
            headers=hdr("owner-a"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_WS_ADMIN},
        )
        assert assign_owner.status_code == 200
        assert assign_owner.json()["ws_role"] == ROLE_WS_ADMIN

        # Newly onboarded Workspace Administrator can also manage memberships within that workspace
        assert client.post(
            f"/api/v1/workspaces/{ws1_id}/memberships",
            headers=hdr("member-a"),
            json={"user_id": analyst_cand["user_id"], "ws_role": ROLE_VIEWER},
        ).status_code == 200

        # 2. Organization Administrator creates another workspace and assigns permitted workspace roles via HTTP (both routes)
        created_ws2 = client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces",
            headers=hdr("org-admin-a"),
            json={"slug": "incident-2", "name": "Incident Two"},
        )
        assert created_ws2.status_code == 200
        ws2_id = created_ws2.json()["workspace_id"]

        assign_via_org = client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws2_id}/memberships",
            headers=hdr("org-admin-a"),
            json={"user_id": analyst_cand["user_id"], "ws_role": ROLE_ANALYST},
        )
        assert assign_via_org.status_code == 200
        assign_via_ws = client.post(
            f"/api/v1/workspaces/{ws2_id}/memberships",
            headers=hdr("org-admin-a"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_VIEWER},
        )
        assert assign_via_ws.status_code == 200

        # 3. Unauthorized Member cannot assign workspace or org memberships
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws1_id}/memberships",
            headers=hdr("analyst-cand"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_ANALYST},
        ).status_code == 403
        assert client.post(
            f"/api/v1/workspaces/{ws2_id}/memberships",
            headers=hdr("analyst-cand"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_WS_ADMIN},
        ).status_code == 403

        # 4. Cross-organization workspace IDs & non-org targets rejected (403)
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws_b['workspace_id']}/memberships",
            headers=hdr("org-admin-a"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_ANALYST},
        ).status_code == 403
        assert client.post(
            f"/api/v1/workspaces/{ws_b['workspace_id']}/memberships",
            headers=hdr("org-admin-a"),
            json={"user_id": member_a["user_id"], "ws_role": ROLE_ANALYST},
        ).status_code == 403
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws1_id}/memberships",
            headers=hdr("org-admin-a"),
            json={"user_id": outsider_b["user_id"], "ws_role": ROLE_VIEWER},
        ).status_code == 403

        # 5. Organization Administrator does NOT automatically gain workspace data-plane access (even on default-workspace)
        istore.upsert_org_membership(org_id="default-org", user_id=org_admin_a["user_id"], org_role=ROLE_ORG_ADMIN)
        assert client.get("/api/workspaces/default-workspace/sources", headers=hdr("org-admin-a")).status_code == 403
        assert client.post(
            "/api/workspaces/default-workspace/query",
            headers=hdr("org-admin-a"),
            json={"question": "test"},
        ).status_code == 403

        # 6. Last Organization Owner removal remains rejected (409)
        assert client.delete(
            f"/api/v1/orgs/{org_a['org_id']}/memberships/{owner_a['user_id']}",
            headers=hdr("owner-a"),
        ).status_code == 409


def test_platform_role_isolation_and_owner_escalation_prevention(tmp_path):
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/protocol/openid-connect/certs",
    )

    def hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore: IdentityStore = services.identity_store
        org_a = istore.create_organization(slug="iso-org", name="Iso Org")

        # User holds BOTH Platform Administrator AND Organization Administrator
        dual_admin = istore.create_user(
            oidc_issuer=issuer,
            oidc_sub="dual-plat-org-admin",
            platform_role=ROLE_PLATFORM_ADMIN,
        )
        plain_org_admin = istore.create_user(oidc_issuer=issuer, oidc_sub="plain-org-admin")
        viewer_with_plat = istore.create_user(
            oidc_issuer=issuer,
            oidc_sub="plat-viewer",
            platform_role=ROLE_PLATFORM_ADMIN,
        )
        target_user = istore.create_user(oidc_issuer=issuer, oidc_sub="target-owner")

        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=dual_admin["user_id"], org_role=ROLE_ORG_ADMIN)
        istore.upsert_org_membership(org_id=org_a["org_id"], user_id=plain_org_admin["user_id"], org_role=ROLE_ORG_ADMIN)
        istore.upsert_org_membership(org_id="default-org", user_id=viewer_with_plat["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_workspace_membership(
            org_id="default-org",
            workspace_id="default-workspace",
            user_id=viewer_with_plat["user_id"],
            ws_role=ROLE_VIEWER,
        )

        # 1. Platform Admin + Org Admin CANNOT exploit merged permissions to assign Organization Owner via org route
        esc1 = client.post(
            f"/api/v1/orgs/{org_a['org_id']}/memberships",
            headers=hdr("dual-plat-org-admin"),
            json={"user_id": dual_admin["user_id"], "org_role": ROLE_ORG_OWNER},
        )
        assert esc1.status_code == 403

        # 2. Organization Administrator alone cannot grant Organization Owner
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/memberships",
            headers=hdr("plain-org-admin"),
            json={"user_id": target_user["user_id"], "org_role": ROLE_ORG_OWNER},
        ).status_code == 403

        # 3. Platform permissions NEVER appear in workspace TenantContext and acl_scope_hash stays workspace-scoped
        ctx_with_plat = RBACService.build_tenant_context(
            org_id="default-org",
            workspace_id="default-workspace",
            principal_id=viewer_with_plat["user_id"],
            principal_type="user",
            platform_role=ROLE_PLATFORM_ADMIN,
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_VIEWER,
        )
        ctx_ws_only = RBACService.build_tenant_context(
            org_id="default-org",
            workspace_id="default-workspace",
            principal_id=viewer_with_plat["user_id"],
            principal_type="user",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_VIEWER,
        )
        assert not any(p.startswith("platform:") or p.startswith("org:") for p in ctx_with_plat.permissions)
        assert ctx_with_plat.permissions == ctx_ws_only.permissions
        assert ctx_with_plat.acl_scope_hash == ctx_ws_only.acl_scope_hash
        assert PERM_PLATFORM_ROLE_ASSIGN not in RBACService.evaluate_effective_permissions(
            platform_role=ROLE_PLATFORM_ADMIN,
            org_role=ROLE_ORG_ADMIN,
        )
        assert client.post(
            "/api/workspaces/default-workspace/ingest/records",
            headers=hdr("plat-viewer"),
            json={"records": [{"id": "nope"}], "use_llm_extraction": False},
        ).status_code == 403

        # 4. Authorized platform owner bootstrapping + platform role assignment work strictly through dedicated platform routes
        boot_ok = client.post(
            f"/api/v1/platform/orgs/{org_a['org_id']}/owners",
            headers=hdr("dual-plat-org-admin"),
            json={"user_id": target_user["user_id"]},
        )
        assert boot_ok.status_code == 200
        assert boot_ok.json()["org_role"] == ROLE_ORG_OWNER

        # Plain Org Admin CANNOT invoke platform control-plane routes
        assert client.post(
            f"/api/v1/platform/orgs/{org_a['org_id']}/owners",
            headers=hdr("plain-org-admin"),
            json={"user_id": target_user["user_id"]},
        ).status_code == 403

        plat_role_ok = client.patch(
            f"/api/v1/platform/users/{target_user['user_id']}/platform-role",
            headers=hdr("dual-plat-org-admin"),
            json={"platform_role": ROLE_PLATFORM_SUPPORT},
        )
        assert plat_role_ok.status_code == 200
        assert plat_role_ok.json()["platform_role"] == ROLE_PLATFORM_SUPPORT


def test_auth_mode_enforcement_https_discovery_and_oidc_health_metrics(tmp_path):
    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/chronograph"
    orig_env = settings.app_env
    orig_mode = settings.auth_mode
    orig_key = settings.chronograph_api_key
    orig_mig = settings.legacy_api_key_migration
    orig_iss = settings.oidc_issuer_url
    orig_jwks = settings.oidc_jwks_url
    orig_pw = settings.neo4j_password
    orig_storage = settings.storage_dir
    orig_db = settings.identity_database_url
    legacy_test_key = "testkey-" + ("z" * 12)
    try:
        # 1. Production security rejects non-HTTPS OIDC issuer/jwks and mismatched AUTH_MODE=oidc config
        settings.storage_dir = str(tmp_path)
        settings.app_env = "production"
        settings.neo4j_password = "testpw-" + ("q" * 12)
        settings.auth_mode = "oidc"
        settings.chronograph_api_key = legacy_test_key
        settings.oidc_issuer_url = ""
        with pytest.raises(RuntimeError, match="OIDC_ISSUER_URL"):
            validate_runtime_security()

        settings.oidc_issuer_url = "http://insecure-idp.local/realms/main"
        with pytest.raises(RuntimeError, match="HTTPS"):
            validate_runtime_security()

        settings.oidc_issuer_url = issuer
        settings.oidc_jwks_url = "http://insecure-idp.local/certs"
        with pytest.raises(RuntimeError, match="HTTPS"):
            validate_runtime_security()

        settings.oidc_jwks_url = ""
        settings.auth_mode = "legacy_api_key"
        settings.legacy_api_key_migration = False
        with pytest.raises(RuntimeError, match="LEGACY_API_KEY_MIGRATION"):
            validate_runtime_security()

        # 2. Unconfigured production /api/metrics returns HTTP 503 cleanly (not 500)
        settings.app_env = "development"
        settings.auth_mode = "auto"
        settings.chronograph_api_key = ""
        settings.oidc_issuer_url = ""
        unconf_app = create_app()
        with TestClient(unconf_app) as unconf_client:
            settings.app_env = "production"
            m_503 = unconf_client.get("/api/metrics")
            assert m_503.status_code == 503

        # 3. AUTH_MODE=oidc rejects legacy X-API-Key & Bearer static key, masks /api/health & /api/ready, and verifies metrics once
        settings.app_env = "development"
        settings.legacy_api_key_migration = True
        settings.oidc_issuer_url = ""
        client, services, _ = _make_isolated_oidc_client(
            tmp_path / "oidc_strict",
            issuer=issuer,
            jwks_by_kid={"k1": jwk},
            jwks_uri=f"{issuer}/protocol/openid-connect/certs",
        )
        with client:
            istore: IdentityStore = services.identity_store
            istore.create_user(
                oidc_issuer=issuer,
                oidc_sub="plat-ops",
                platform_role=ROLE_PLATFORM_SUPPORT,
            )
            ws_u = istore.create_user(oidc_issuer=issuer, oidc_sub="ws-viewer")
            istore.upsert_org_membership(org_id="default-org", user_id=ws_u["user_id"], org_role=ROLE_ORG_MEMBER)
            istore.upsert_workspace_membership(
                org_id="default-org",
                workspace_id="default-workspace",
                user_id=ws_u["user_id"],
                ws_role=ROLE_VIEWER,
            )

            settings.app_env = "production"
            settings.auth_mode = "oidc"
            settings.chronograph_api_key = legacy_test_key
            settings.identity_database_url = "postgresql+psycopg://chronograph:testpass@localhost:5432/chronograph"
            # Without OIDC_ISSUER_URL configured in AUTH_MODE=oidc production, fail closed 503
            assert client.get("/api/workspaces/default-workspace/graph").status_code == 503

            settings.oidc_issuer_url = issuer

            # Legacy key rejected completely under AUTH_MODE=oidc
            assert client.get("/api/workspaces/default-workspace/graph", headers={"X-API-Key": legacy_test_key}).status_code == 401
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {legacy_test_key}"}).status_code == 401

            # OIDC JWT accepted cleanly
            ws_jwt = _mint_jwt(priv, kid="k1", iss=issuer, sub="ws-viewer")
            assert client.get(
                "/api/workspaces/default-workspace/graph",
                headers={"Authorization": f"Bearer {ws_jwt}"},
            ).status_code == 200

            # OIDC-only /api/health & /api/ready mask public connectors & internal errors
            settings.chronograph_api_key = ""
            h_res = client.get("/api/health")
            assert h_res.status_code == 200
            h_json = h_res.json()
            assert h_json["backend"]["api_auth_enabled"] is True
            assert h_json["connectors"] == []
            assert h_json["connectors_configured"] == {}
            assert h_json["neo4j_error"] is None
            assert h_json["ollama_error"] is None

            r_res = client.get("/api/ready?allow_demo=true")
            assert r_res.status_code == 200
            assert r_res.json()["connectors"] == []
            assert r_res.json()["connectors_configured"] == {}

            # /api/metrics calls OIDC verification once per request and authorizes Platform Support
            verify_calls = {"count": 0}
            orig_verify = services.oidc_authenticator.verify_token

            def _counting_verify(tok: str):
                verify_calls["count"] += 1
                return orig_verify(tok)

            services.oidc_authenticator.verify_token = _counting_verify  # type: ignore[method-assign]
            plat_jwt = _mint_jwt(priv, kid="k1", iss=issuer, sub="plat-ops")
            m_ok = client.get("/api/metrics", headers={"Authorization": f"Bearer {plat_jwt}"})
            assert m_ok.status_code == 200
            assert verify_calls["count"] == 1
            assert client.get("/api/metrics", headers={"Authorization": f"Bearer {ws_jwt}"}).status_code == 403

            # AUTH_MODE=legacy_api_key rejects OIDC JWTs and respects LEGACY_API_KEY_MIGRATION=false
            settings.auth_mode = "legacy_api_key"
            settings.chronograph_api_key = legacy_test_key
            assert client.get("/api/workspaces/default-workspace/graph", headers={"Authorization": f"Bearer {ws_jwt}"}).status_code == 401
            assert client.get("/api/workspaces/default-workspace/graph", headers={"X-API-Key": legacy_test_key}).status_code == 200

            settings.auth_mode = "hybrid"
            settings.legacy_api_key_migration = False
            assert client.get("/api/v1/auth/me", headers={"X-API-Key": legacy_test_key}).status_code == 401
            assert client.get("/api/graph", headers={"X-API-Key": legacy_test_key}).status_code == 401

        # 4. JWKSCache HTTPS requirement, discovery issuer check, and disabled HTTP redirects
        https_cache = JWKSCache(require_https=True)
        with pytest.raises(OIDCConfigurationError):
            https_cache._validate_endpoint_url("http://idp.example/certs", require_https=True)

        redirect_cache = JWKSCache(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(302, headers={"Location": "https://evil.example/meta"})
            )
        )
        with pytest.raises(OIDCConfigurationError):
            redirect_cache._resolve_jwks_uri(OIDCProviderConfig(issuer=issuer, audience="chronograph-api"))

        mismatch_cache = JWKSCache(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={"issuer": "https://other-issuer.example", "jwks_uri": f"{issuer}/certs"},
                )
            )
        )
        with pytest.raises(OIDCConfigurationError, match="issuer mismatch"):
            mismatch_cache._resolve_jwks_uri(OIDCProviderConfig(issuer=issuer, audience="chronograph-api"))
    finally:
        settings.app_env = orig_env
        settings.auth_mode = orig_mode
        settings.chronograph_api_key = orig_key
        settings.legacy_api_key_migration = orig_mig
        settings.oidc_issuer_url = orig_iss
        settings.oidc_jwks_url = orig_jwks
        settings.neo4j_password = orig_pw
        settings.storage_dir = orig_storage
        settings.identity_database_url = orig_db
