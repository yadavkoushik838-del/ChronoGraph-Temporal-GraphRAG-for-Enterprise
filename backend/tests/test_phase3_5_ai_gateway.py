from __future__ import annotations

import json
import tempfile
from typing import Iterator

import httpx
import pytest

from app.ai_gateway import (
    AIGateway,
    AIUsageMeterStore,
    CircuitBreaker,
    GatewayChatMessage,
    GatewayChatRequest,
    GatewayChatResponse,
    GatewayEmbedRequest,
    GatewayProviderError,
    OpenAICompatibleProviderAdapter,
    QuotaExceededError,
)
from app.auth import ROLE_ANALYST, ROLE_ORG_MEMBER, ROLE_ORG_OWNER, ROLE_VIEWER, ROLE_WS_ADMIN, RBACService
from app.extraction.extractor import extract_structured_record
from app.observability import MetricsRegistry
from app.retrieval.embeddings import SemanticVectorEmbedder, normalize_vector
from app.temporal_rag.answer import stream_synthesize_answer, synthesize_answer


class _FailingAdapter:
    name = "ollama"
    supports_embed = False

    def __init__(self, *, retryable: bool = True, fail_times: int = 99) -> None:
        self.calls = 0
        self.retryable = retryable
        self.fail_times = fail_times

    def health_summary(self, *, probe: bool = False) -> dict[str, object]:
        return {"provider": self.name, "available": False, "configured": True, "ready": False}

    def chat_completion(self, request: GatewayChatRequest) -> GatewayChatResponse:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise GatewayProviderError(
                "Simulated upstream outage Bearer sk-secret-token-1234567890",
                provider=self.name,
                retryable=self.retryable,
                status_code=503,
            )
        return GatewayChatResponse(
            content="Recovered answer [slack-001]",
            provider=self.name,
            model=request.model or "llama3.2:3b",
            prompt_tokens=20,
            completion_tokens=10,
        )

    def stream_chat(self, request: GatewayChatRequest) -> tuple[Iterator[str], str]:
        raise GatewayProviderError("Stream down", provider=self.name, retryable=True, status_code=503)


class _SuccessAdapter:
    name = "openai_compatible"
    supports_embed = True

    def __init__(self, content: str = "### Confirmed Facts\n- Migration approved [slack-001]") -> None:
        self.content = content
        self.calls = 0

    def health_summary(self, *, probe: bool = False) -> dict[str, object]:
        return {"provider": self.name, "available": True, "configured": True, "ready": True, "model": "gpt-local"}

    def chat_completion(self, request: GatewayChatRequest) -> GatewayChatResponse:
        self.calls += 1
        return GatewayChatResponse(
            content=self.content,
            provider=self.name,
            model=request.model or "gpt-local",
            prompt_tokens=45,
            completion_tokens=25,
        )

    def stream_chat(self, request: GatewayChatRequest) -> tuple[Iterator[str], str]:
        self.calls += 1

        def _gen() -> Iterator[str]:
            yield "### Confirmed Facts\n"
            yield "- Streamed token [slack-001]"

        return _gen(), (request.model or "gpt-local")

    def embed_texts(self, request: GatewayEmbedRequest):
        from app.ai_gateway.models import GatewayEmbedResponse

        return GatewayEmbedResponse(
            embeddings=[[0.25, 0.5, 0.75] for _ in request.texts],
            provider=self.name,
            model=request.model or "text-embed-local",
            prompt_tokens=18,
        )


def _ctx(org_id: str, ws_id: str, user_id: str, role: str = ROLE_ANALYST):
    return RBACService.build_tenant_context(
        org_id=org_id,
        workspace_id=ws_id,
        principal_id=user_id,
        principal_type="user",
        org_role=ROLE_ORG_OWNER,
        ws_role=role,
    )


def test_circuit_breaker_open_half_open_and_recovery(monkeypatch) -> None:
    now = [100.0]
    monkeypatch.setattr("app.ai_gateway.circuit_breaker.time.monotonic", lambda: now[0])
    cb = CircuitBreaker(failure_threshold=2, recovery_timeout_seconds=10.0)
    assert cb.allow_request("ollama") is True
    cb.record_failure("ollama", "timeout")
    assert cb.snapshot()["ollama"]["state"] == "closed"
    cb.record_failure("ollama", "timeout")
    assert cb.snapshot()["ollama"]["state"] == "open"
    assert cb.allow_request("ollama") is False

    now[0] += 11.0
    assert cb.allow_request("ollama") is True
    assert cb.snapshot()["ollama"]["state"] == "half_open"
    cb.record_success("ollama")
    snap = cb.snapshot()["ollama"]
    assert snap["state"] == "closed"
    assert snap["consecutive_failures"] == 0


def test_ai_gateway_retry_fallback_metering_and_secret_redaction() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        usage = AIUsageMeterStore(tmpdir, app_env="test")
        metrics = MetricsRegistry()
        try:
            ctx = _ctx("default-org", "default-workspace", "gw-tester")
            primary = _FailingAdapter(retryable=True, fail_times=2)
            secondary = _SuccessAdapter()
            gateway = AIGateway(
                providers={"ollama": primary, "openai_compatible": secondary},
                usage_store=usage,
                circuit_breaker=CircuitBreaker(failure_threshold=2, recovery_timeout_seconds=30.0),
                metrics=metrics,
                max_retries=1,
                retry_backoff_seconds=0.0,
            )

            # Retry once then recover on secondary provider
            res = gateway.chat_completion(
                GatewayChatRequest(
                    operation="chat",
                    messages=[GatewayChatMessage(role="user", content="Why migrate AWS to GCP?")],
                    provider="ollama",
                ),
                tenant_context=ctx,
            )
            assert primary.calls == 2  # 1 initial + 1 retry
            assert secondary.calls == 1
            assert res.provider == "openai_compatible"
            assert res.fallback_used is True
            assert "sk-secret-token-1234567890" not in (res.fallback_reason or "")
            assert "REDACTED" in (res.fallback_reason or "")

            # Metrics and SQL usage recorded both success + latency
            summary = usage.get_usage_summary(tenant_context=ctx)
            assert summary["today"]["requests"] == 1
            assert summary["totals"]["sampled_events"] == 1
            assert summary["totals"]["fallbacks"] == 1
            assert summary["totals"]["prompt_tokens"] == 45
            assert summary["totals"]["completion_tokens"] == 25
            prom = metrics.to_prometheus_text()
            assert "chronograph_ai_requests_total{" in prom
            assert "chronograph_ai_fallbacks_total{" in prom

            # Streaming fallback succeeds through secondary provider
            stream_it, s_prov, _ = gateway.stream_chat(
                GatewayChatRequest(
                    operation="stream",
                    messages=[GatewayChatMessage(role="user", content="Explain timeline")],
                    provider="ollama",
                ),
                tenant_context=ctx,
            )
            chunks = list(stream_it)
            assert s_prov == "openai_compatible"
            assert "".join(chunks) == "### Confirmed Facts\n- Streamed token [slack-001]"

            # Exhaust all providers and trigger heuristic callback cleanly
            gateway.circuit_breaker.record_failure("openai_compatible", "down")
            gateway.circuit_breaker.record_failure("openai_compatible", "down")
            with pytest.raises(GatewayProviderError):
                gateway.chat_completion(
                    GatewayChatRequest(
                        operation="chat",
                        messages=[GatewayChatMessage(role="user", content="Test")],
                    ),
                    tenant_context=ctx,
                )
            fb_res = gateway.chat_completion(
                GatewayChatRequest(
                    operation="chat",
                    messages=[GatewayChatMessage(role="user", content="Test")],
                ),
                tenant_context=ctx,
                fallback_fn=lambda reason: f"Heuristic answer ({reason})",
            )
            assert fb_res.provider == "heuristic"
            assert fb_res.fallback_used is True
        finally:
            usage.close()


def test_openai_compatible_adapter_with_httpx_mock_transport() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/models"):
            return httpx.Response(200, json={"data": [{"id": "local-mixtral"}]})
        if request.url.path.endswith("/chat/completions"):
            body = json.loads(request.content.decode("utf-8"))
            if body.get("stream"):
                sse = (
                    'data: {"choices":[{"delta":{"content":"### Confirmed Facts\\n"}}]}\n\n'
                    'data: {"choices":[{"delta":{"content":"- Verified [slack-001]"}}]}\n\n'
                    "data: [DONE]\n\n"
                )
                return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})
            return httpx.Response(
                200,
                json={
                    "model": "local-mixtral",
                    "choices": [{"message": {"content": '{"entities":[],"relationships":[]}'}}],
                    "usage": {"prompt_tokens": 30, "completion_tokens": 12},
                },
            )
        if request.url.path.endswith("/embeddings"):
            return httpx.Response(
                200,
                json={"model": "local-embed", "data": [{"embedding": [0.1, 0.2, 0.3]}], "usage": {"prompt_tokens": 8}},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(_handler)
    adapter = OpenAICompatibleProviderAdapter(
        base_url="http://mock-vllm.local/v1",
        api_key="test-key",
        default_model="local-mixtral",
        transport=transport,
    )
    status = adapter.health_summary(probe=True)
    assert status["available"] is True and status["ready"] is True

    resp = adapter.chat_completion(
        GatewayChatRequest(
            operation="extract",
            messages=[GatewayChatMessage(role="user", content="Extract entities")],
            json_mode=True,
        )
    )
    assert resp.provider == "openai_compatible"
    assert resp.prompt_tokens == 30 and resp.completion_tokens == 12

    stream_iter, model_used = adapter.stream_chat(
        GatewayChatRequest(
            operation="stream",
            messages=[GatewayChatMessage(role="user", content="Answer question")],
        )
    )
    assert model_used == "local-mixtral"
    assert "".join(stream_iter).strip() == '{"entities":[],"relationships":[]}'

    emb = adapter.embed_texts(GatewayEmbedRequest(texts=["AWS egress spike"]))
    assert emb.embeddings == [[0.1, 0.2, 0.3]]


def test_gateway_pipeline_integration_and_quota_enforcement() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        usage = AIUsageMeterStore(tmpdir, app_env="test")
        try:
            ctx = _ctx("default-org", "default-workspace", "analyst-1")
            other_ctx = _ctx("org-2", "ws-2", "analyst-2")
            success_adapter = _SuccessAdapter(
                content='{"entities":[{"name":"GCP","type":"Technology"}],"relationships":[{"source":"Alice","source_type":"Person","relation":"PROPOSED","target":"GCP","target_type":"Technology","evidence":"Alice proposed GCP"}]}'
            )
            gateway = AIGateway(
                providers={"ollama": _FailingAdapter(retryable=False), "openai_compatible": success_adapter},
                usage_store=usage,
                max_retries=0,
            )

            # Extraction routes through gateway fallback to openai_compatible cleanly
            ext = extract_structured_record(
                {"id": "slk-100", "source": "slack", "timestamp": "2023-04-01T10:00:00Z", "text": "Alice proposed GCP."},
                mode="auto",
                ai_gateway=gateway,
            )
            assert ext.entities and any(e.name == "GCP" for e in ext.entities)

            # Embeddings use gateway cleanly
            embedder = SemanticVectorEmbedder(ai_gateway=gateway)
            vecs, model_tag = embedder.embed_texts([("Alice proposed GCP", ["GCP"])], prefer_ollama=True)
            assert vecs[0] == pytest.approx(normalize_vector([0.25, 0.5, 0.75]))
            assert "text-embed-local" in model_tag

            # Synthesis & streaming synthesis use gateway cleanly
            ev = [
                {
                    "source_id": "slack-001",
                    "source_type": "slack",
                    "timestamp": "2023-04-01T10:00:00Z",
                    "author": "alice",
                    "entities": ["GCP"],
                    "relationships": [],
                    "text": "Alice proposed GCP.",
                }
            ]
            syn = synthesize_answer(
                question="Who proposed GCP?",
                evidence=ev,
                subgraph={"nodes": [], "edges": []},
                mode="openai_compatible",
                ai_gateway=gateway,
                provider="openai_compatible",
            )
            assert "openai_compatible" in syn["synthesis_mode"]
            stream_chunks = list(
                stream_synthesize_answer(
                    question="Who proposed GCP?",
                    evidence=ev,
                    subgraph={"nodes": [], "edges": []},
                    mode="openai_compatible",
                    ai_gateway=gateway,
                    provider="openai_compatible",
                )
            )
            assert stream_chunks[-1]["type"] == "final"
            assert "openai_compatible" in stream_chunks[-1]["synthesis_mode"]

            # Enforce hard daily request quota & tenant isolation
            usage.update_quota(daily_request_limit=2, enforce_hard_limit=True, tenant_context=ctx)
            with pytest.raises(QuotaExceededError):
                gateway.chat_completion(
                    GatewayChatRequest(
                        operation="chat",
                        messages=[GatewayChatMessage(role="user", content="Blocked by quota")],
                    ),
                    tenant_context=ctx,
                )
            # Disallowed provider rejected cleanly
            usage.update_quota(
                daily_request_limit=100,
                allowed_providers=["ollama"],
                default_provider="ollama",
                enforce_hard_limit=True,
                tenant_context=ctx,
            )
            with pytest.raises(QuotaExceededError, match="disabled"):
                gateway.chat_completion(
                    GatewayChatRequest(
                        operation="chat",
                        messages=[GatewayChatMessage(role="user", content="Provider blocked")],
                        provider="openai_compatible",
                    ),
                    tenant_context=ctx,
                )
            # Other workspace quota unaffected
            other_res = gateway.chat_completion(
                GatewayChatRequest(
                    operation="chat",
                    messages=[GatewayChatMessage(role="user", content="Allowed in other tenant")],
                    provider="openai_compatible",
                ),
                tenant_context=other_ctx,
            )
            assert other_res.provider == "openai_compatible"
        finally:
            usage.close()


def test_ai_gateway_http_endpoints_rbac_and_quota_429(tmp_path) -> None:
    from tests.test_identity_and_rbac import _generate_rsa_keypair, _make_isolated_oidc_client, _mint_jwt

    priv, jwk = _generate_rsa_keypair()
    issuer = "https://idp.chronograph.local/realms/main"
    client, services, _ = _make_isolated_oidc_client(
        tmp_path,
        issuer=issuer,
        jwks_by_kid={"k1": jwk},
        jwks_uri=f"{issuer}/certs",
    )

    def _hdr(sub: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {_mint_jwt(priv, kid='k1', iss=issuer, sub=sub)}"}

    with client:
        istore = services.identity_store
        assert istore is not None
        org_id = istore.default_org_id
        ws_id = istore.default_workspace_id

        u_admin = istore.create_user(oidc_issuer=issuer, oidc_sub="ai-admin")
        u_viewer = istore.create_user(oidc_issuer=issuer, oidc_sub="ai-viewer")
        istore.upsert_org_membership(org_id=org_id, user_id=u_admin["user_id"], org_role=ROLE_ORG_OWNER)
        istore.upsert_org_membership(org_id=org_id, user_id=u_viewer["user_id"], org_role=ROLE_ORG_MEMBER)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_id, user_id=u_admin["user_id"], ws_role=ROLE_WS_ADMIN)
        istore.upsert_workspace_membership(org_id=org_id, workspace_id=ws_id, user_id=u_viewer["user_id"], ws_role=ROLE_VIEWER)

        # Ingest sample records cleanly in default workspace
        r_ing = client.post("/api/ingest/sample?include_all=false&extraction_mode=heuristic", headers=_hdr("ai-admin"))
        assert r_ing.status_code == 200

        r_status = client.get("/api/ai/status", headers=_hdr("ai-viewer"))
        assert r_status.status_code == 200
        body_st = r_status.json()
        assert "providers" in body_st and "circuit_breakers" in body_st and "quota" in body_st

        # Viewer cannot read/write workspace settings quota (403), Admin can read & update (200)
        assert client.put("/api/ai/quota", json={"daily_request_limit": 5}, headers=_hdr("ai-viewer")).status_code == 403
        r_quota = client.put(
            "/api/ai/quota",
            json={"daily_request_limit": 1, "daily_token_limit": 1000, "enforce_hard_limit": True},
            headers=_hdr("ai-admin"),
        )
        assert r_quota.status_code == 200
        assert r_quota.json()["quota"]["daily_request_limit"] == 1

        # Record 1 usage event so hard quota triggers HTTP 429 on AI query & stream
        assert services.ai_usage_store is not None
        ctx_adm = RBACService.build_tenant_context(
            org_id=org_id,
            workspace_id=ws_id,
            principal_id=u_admin["user_id"],
            principal_type="user",
            org_role=ROLE_ORG_OWNER,
            ws_role=ROLE_WS_ADMIN,
        )
        services.ai_usage_store.record_usage(
            operation="query",
            provider="ollama",
            model="llama3.2:3b",
            status="success",
            prompt_tokens=10,
            completion_tokens=10,
            latency_ms=5.0,
            tenant_context=ctx_adm,
        )
        r_q = client.post(
            "/api/query",
            json={"question": "Why did the company migrate from AWS to GCP?"},
            headers=_hdr("ai-admin"),
        )
        assert r_q.status_code == 429
        r_stream = client.post(
            "/api/query/stream",
            json={"question": "Why did the company migrate from AWS to GCP?"},
            headers=_hdr("ai-admin"),
        )
        assert r_stream.status_code == 429
