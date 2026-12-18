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
    OIDCProviderConfig,
    RBACService,
    TenantContext,
    TokenRevocationStore,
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

        # Assign Workspace A1 memberships (note Org Admin has NO ws_a2 membership -> restricted!)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_ws_admin["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_analyst["user_id"], ws_role=ROLE_ANALYST)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)
        istore.upsert_workspace_membership(org_id=org_a["org_id"], workspace_id=ws_a1["workspace_id"], user_id=u_disabled["user_id"], ws_role=ROLE_VIEWER)

        def hdr(sub: str, jti: str = "j1") -> dict[str, str]:
            return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub, jti=f'{sub}-{jti}')}"}

        ws_a1_id = ws_a1["workspace_id"]
        ws_a2_id = ws_a2["workspace_id"]
        ws_b1_id = ws_b1["workspace_id"]

        # Disabled user rejected
        assert client.get(f"/api/workspaces/{ws_a1_id}/graph", headers=hdr("disabled-u")).status_code == 403

        # /api/v1/auth/me resolves server-verified memberships
        me = client.get("/api/v1/auth/me", headers=hdr("analyst-a1"))
        assert me.status_code == 200
        assert me.json()["user"]["oidc_sub"] == "analyst-a1"
        assert me.json()["workspaces"][0]["ws_role"] == ROLE_ANALYST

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
                f"/api/workspaces/{ws_a1_id}/graph",
                headers={**hdr("analyst-a1"), **bad_header},
            )
            assert r_forged.status_code == 403, bad_header

        # Workspace Administrator ingests data in ws_a1 -> succeeds (200)
        ing = client.post(
            f"/api/workspaces/{ws_a1_id}/ingest/records",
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
        assert client.get(f"/api/workspaces/{ws_a1_id}/graph", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_a1_id}/timeline", headers=hdr("viewer-a1")).status_code == 200
        assert client.get(f"/api/workspaces/{ws_a1_id}/analytics", headers=hdr("viewer-a1")).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a1_id}/summarize",
            headers=hdr("viewer-a1"),
            json={"target_type": "technology", "target_name": "GCP"},
        ).status_code == 200

        vq = client.post(
            f"/api/workspaces/{ws_a1_id}/query",
            headers=hdr("viewer-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert vq.status_code == 200
        assert vq.json()["session_id"] is None  # Read-only query did NOT create persistent conversation
        assert services.conversations.list_sessions() == []

        v_stream = client.post(
            f"/api/workspaces/{ws_a1_id}/query/stream",
            headers=hdr("viewer-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert v_stream.status_code == 200
        assert services.conversations.list_sessions() == []

        # Viewer mutating attempts all denied (403)
        for method, path, kwargs in (
            ("POST", f"/api/workspaces/{ws_a1_id}/ingest/records", {"json": {"records": [{"id": "x"}], "use_llm_extraction": False}}),
            ("POST", f"/api/workspaces/{ws_a1_id}/conversations", {}),
            ("PATCH", f"/api/workspaces/{ws_a1_id}/settings", {"json": {"extraction_mode": "heuristic"}}),
            ("POST", f"/api/workspaces/{ws_a1_id}/connectors/github/sync", {"json": {}}),
            ("POST", f"/api/workspaces/{ws_a1_id}/query", {"json": {"question": "Who proposed GCP?", "session_id": "chat-forced"}}),
            ("POST", f"/api/v1/workspaces/{ws_a1_id}/memberships", {"json": {"user_id": u_member["user_id"], "ws_role": ROLE_ANALYST}}),
        ):
            r_deny = client.request(method, path, headers=hdr("viewer-a1"), **kwargs)
            assert r_deny.status_code == 403, f"Expected 403 for Viewer {method} {path}, got {r_deny.status_code}"

        # Analyst: can execute persisted queries + manage conversations, CANNOT administer/ingest/sync
        aq = client.post(
            f"/api/workspaces/{ws_a1_id}/query",
            headers=hdr("analyst-a1"),
            json={"question": "Who proposed GCP?"},
        )
        assert aq.status_code == 200
        saved_sid = aq.json()["session_id"]
        assert saved_sid is not None
        assert len(services.conversations.list_sessions()) == 1

        assert client.post(f"/api/workspaces/{ws_a1_id}/ingest/sample?extraction_mode=heuristic", headers=hdr("analyst-a1")).status_code == 403
        assert client.post(f"/api/v1/workspaces/{ws_a1_id}/memberships", headers=hdr("analyst-a1"), json={"user_id": u_member["user_id"], "ws_role": ROLE_WS_ADMIN}).status_code == 403

        # Member (no workspace membership): cannot enter workspace OR grant admin privileges
        assert client.get(f"/api/workspaces/{ws_a1_id}/graph", headers=hdr("plain-member")).status_code == 403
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
        # 3. Control-plane vs data-plane: Org Admin without workspace membership in ws_a2 cannot read ws_a2 sources/queries
        assert client.get(f"/api/workspaces/{ws_a2_id}/sources", headers=hdr("org-admin")).status_code == 403

        # Security Auditor: read-only org workspace inventory, zero mutation / workspace data plane
        assert client.get(f"/api/v1/orgs/{org_a['org_id']}/workspaces", headers=hdr("sec-auditor")).status_code == 200
        assert client.post(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces",
            headers=hdr("sec-auditor"),
            json={"slug": "nope", "name": "Nope"},
        ).status_code == 403
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("sec-auditor")).status_code == 403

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
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("plat-supp")).status_code == 403
        assert client.post(
            f"/api/workspaces/{ws_a1_id}/query",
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
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("plat-admin")).status_code == 403

        # Archived workspace permits reads and blocks mutations
        arch = client.patch(
            f"/api/v1/orgs/{org_a['org_id']}/workspaces/{ws_a1_id}/status",
            headers=hdr("org-admin"),
            json={"status": "archived"},
        )
        assert arch.status_code == 200
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("ws-admin-a1")).status_code == 200
        assert client.post(
            f"/api/workspaces/{ws_a1_id}/ingest/records",
            headers=hdr("ws-admin-a1"),
            json={"records": [{"id": "blocked"}], "use_llm_extraction": False},
        ).status_code == 403

        # Organization suspension blocks all members immediately
        susp = client.patch(
            f"/api/v1/platform/orgs/{org_a['org_id']}/status",
            headers=hdr("plat-admin"),
            json={"status": "suspended"},
        )
        assert susp.status_code == 200
        assert client.get(f"/api/workspaces/{ws_a1_id}/sources", headers=hdr("ws-admin-a1")).status_code == 403
        assert client.get("/api/workspaces/does-not-exist/sources", headers=hdr("ws-admin-a1")).status_code == 403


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

        # Legacy static key works ONLY on default-workspace and never impersonates a user
        settings.auth_mode = "legacy_api_key"
        app = create_app()
        with TestClient(app) as client:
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
