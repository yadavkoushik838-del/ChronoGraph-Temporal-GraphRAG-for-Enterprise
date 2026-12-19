from __future__ import annotations

import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from sqlalchemy import and_, select

from app.auth import (
    ROLE_ORG_MEMBER,
    ROLE_ORG_OWNER,
    ROLE_WS_ADMIN,
    IdentityConflictError,
    IdentityStore,
)


def test_concurrent_first_login_user_provisioning_is_race_safe() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_url = f"sqlite:///{(Path(tmpdir) / 'concurrent_users.db').resolve().as_posix()}"
        bootstrap = IdentityStore(database_url=db_url, app_env="test")
        bootstrap.close()

        barrier = threading.Barrier(6)

        def _login_worker(idx: int) -> str:
            worker_store = IdentityStore(database_url=db_url, app_env="test")
            try:
                barrier.wait(timeout=5.0)
                user = worker_store.get_or_provision_user(
                    oidc_issuer="https://idp.example.test",
                    oidc_sub="shared-concurrent-sub",
                    email="shared@example.test",
                    display_name=f"Concurrent User {idx}",
                    allow_create=True,
                )
                assert user is not None
                return str(user["user_id"])
            finally:
                worker_store.close()

        with ThreadPoolExecutor(max_workers=6) as pool:
            user_ids = list(pool.map(_login_worker, range(6)))

        assert len(set(user_ids)) == 1


def test_concurrent_last_owner_removal_preserves_at_least_one_owner() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_url = f"sqlite:///{(Path(tmpdir) / 'owner_race.db').resolve().as_posix()}"
        seed = IdentityStore(database_url=db_url, app_env="test")
        try:
            org = seed.create_organization(slug="race-org", name="Race Org")
            u1 = seed.create_user(oidc_issuer="https://idp.example.test", oidc_sub="owner-1")
            u2 = seed.create_user(oidc_issuer="https://idp.example.test", oidc_sub="owner-2")
            seed.upsert_org_membership(org_id=org["org_id"], user_id=u1["user_id"], org_role=ROLE_ORG_OWNER)
            seed.upsert_org_membership(org_id=org["org_id"], user_id=u2["user_id"], org_role=ROLE_ORG_OWNER)
        finally:
            seed.close()

        barrier = threading.Barrier(2)

        def _demote(target_uid: str) -> str:
            worker = IdentityStore(database_url=db_url, app_env="test")
            try:
                barrier.wait(timeout=5.0)
                try:
                    worker.upsert_org_membership(
                        org_id=org["org_id"],
                        user_id=target_uid,
                        org_role=ROLE_ORG_MEMBER,
                        status="active",
                    )
                    return "ok"
                except IdentityConflictError:
                    return "blocked"
            finally:
                worker.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted(pool.map(_demote, [u1["user_id"], u2["user_id"]]))

        assert outcomes == ["blocked", "ok"]

        verify = IdentityStore(database_url=db_url, app_env="test")
        try:
            org_mem = verify.tables["organization_memberships"]
            with verify.engine.connect() as conn:
                active_owners = conn.execute(
                    select(org_mem.c.user_id).where(
                        and_(
                            org_mem.c.org_id == org["org_id"],
                            org_mem.c.org_role == ROLE_ORG_OWNER,
                            org_mem.c.status == "active",
                        )
                    )
                ).all()
            assert len(active_owners) == 1
        finally:
            verify.close()


def test_resolve_user_workspace_bundle_uses_single_transaction_and_atomic_deactivation(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_url = f"sqlite:///{(Path(tmpdir) / 'bundle_tx.db').resolve().as_posix()}"
        store = IdentityStore(database_url=db_url, app_env="test")
        try:
            org = store.create_organization(slug="bundle-org", name="Bundle Org")
            ws = store.create_workspace(org_id=org["org_id"], slug="sec", name="Security")
            user = store.create_user(oidc_issuer="https://idp.example.test", oidc_sub="sub-bundle")
            store.upsert_org_membership(
                org_id=org["org_id"],
                user_id=user["user_id"],
                org_role=ROLE_ORG_MEMBER,
            )
            store.upsert_workspace_membership(
                org_id=org["org_id"],
                workspace_id=ws["workspace_id"],
                user_id=user["user_id"],
                ws_role=ROLE_WS_ADMIN,
            )

            connect_calls = 0
            orig_connect = store.engine.connect

            def _counting_connect(*args, **kwargs):
                nonlocal connect_calls
                connect_calls += 1
                return orig_connect(*args, **kwargs)

            monkeypatch.setattr(store.engine, "connect", _counting_connect)
            bundle = store.resolve_user_workspace_bundle(user["user_id"], ws["workspace_id"])
            assert connect_calls == 1
            assert bundle["user"]["user_id"] == user["user_id"]
            assert bundle["organization"]["org_id"] == org["org_id"]
            assert bundle["workspace"]["workspace_id"] == ws["workspace_id"]
            assert bundle["org_membership"]["status"] == "active"
            assert bundle["ws_membership"]["status"] == "active"

            # Deactivating org membership atomically cascades workspace membership removal and revokes tokens
            store.deactivate_org_membership(org["org_id"], user["user_id"])
            after = store.resolve_user_workspace_bundle(user["user_id"], ws["workspace_id"])
            assert after["org_membership"]["status"] == "removed"
            assert after["ws_membership"]["status"] == "removed"
            assert after["user"]["tokens_valid_after"] > 0.0
        finally:
            store.close()
