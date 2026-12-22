from __future__ import annotations

import logging
import time
from typing import Any, Callable, Iterator

from app.ai_gateway.circuit_breaker import CircuitBreaker
from app.ai_gateway.metering import AIUsageMeterStore, estimate_cost_usd
from app.ai_gateway.models import (
    CircuitOpenError,
    GatewayChatRequest,
    GatewayChatResponse,
    GatewayEmbedRequest,
    GatewayEmbedResponse,
    GatewayProviderError,
    QuotaExceededError,
)
from app.ai_gateway.providers import (
    AIProviderAdapter,
    OllamaProviderAdapter,
    OpenAICompatibleProviderAdapter,
    estimate_token_count,
)
from app.auth.context import TenantContext, get_current_tenant_context
from app.auth.rbac import log_tenant_event
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager
from app.observability import MetricsRegistry, redact_secrets

logger = logging.getLogger("chronograph.ai_gateway")


class AIGateway:
    """Central provider-independent AI gateway with routing, retries, circuit breaking, fallback, and metering."""

    def __init__(
        self,
        *,
        ollama_manager: OllamaClientManager | None = None,
        providers: dict[str, AIProviderAdapter] | None = None,
        usage_store: AIUsageMeterStore | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        metrics: MetricsRegistry | None = None,
        max_retries: int | None = None,
        retry_backoff_seconds: float | None = None,
    ) -> None:
        self.ollama_manager = ollama_manager or OllamaClientManager()
        self.usage_store = usage_store
        self.metrics = metrics
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            failure_threshold=settings.ai_circuit_failure_threshold,
            recovery_timeout_seconds=settings.ai_circuit_recovery_seconds,
        )
        self.max_retries = settings.ai_max_retries if max_retries is None else max(0, int(max_retries))
        self.retry_backoff_seconds = (
            settings.ai_retry_backoff_seconds
            if retry_backoff_seconds is None
            else max(0.0, float(retry_backoff_seconds))
        )
        self.providers: dict[str, AIProviderAdapter] = providers if providers is not None else {
            "ollama": OllamaProviderAdapter(self.ollama_manager),
            "openai_compatible": OpenAICompatibleProviderAdapter(),
        }

    def register_provider(self, name: str, adapter: AIProviderAdapter) -> None:
        self.providers[name.strip().lower()] = adapter

    def _resolve_provider_order(
        self,
        requested_provider: str | None,
        quota: dict[str, Any] | None,
    ) -> list[str]:
        candidates: list[str] = []
        if requested_provider:
            candidates.append(requested_provider.strip().lower())
        if quota and quota.get("default_provider"):
            candidates.append(str(quota["default_provider"]).strip().lower())
        if settings.ai_default_provider:
            candidates.append(str(settings.ai_default_provider).strip().lower())
        candidates.extend(settings.ai_fallback_providers)
        allowed = (
            {str(p).lower() for p in (quota.get("allowed_providers") or [])}
            if quota and quota.get("enforce_hard_limit")
            else None
        )
        order: list[str] = []
        for item in candidates:
            if not item or item == "heuristic":
                continue
            adapter = self.providers.get(item)
            if adapter is None:
                continue
            if not bool(adapter.health_summary(probe=False).get("configured", True)):
                continue
            if allowed is not None and item not in allowed:
                continue
            if item not in order:
                order.append(item)
        return order

    def _record_meter(
        self,
        *,
        operation: str,
        provider: str,
        model: str,
        status: str,
        fallback_used: bool = False,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        latency_ms: float = 0.0,
        error_type: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        usage_recorded_metrics = False
        if self.usage_store is not None:
            try:
                self.usage_store.record_usage(
                    operation=operation,
                    provider=provider,
                    model=model,
                    status=status,
                    fallback_used=fallback_used,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    latency_ms=latency_ms,
                    error_type=error_type,
                    tenant_context=tenant_context,
                )
                usage_recorded_metrics = getattr(self.usage_store, "_metrics", None) is self.metrics
            except Exception as exc:
                logger.warning("AI usage metering write failed non-fatally: %s", type(exc).__name__)
        if self.metrics is not None and not usage_recorded_metrics:
            self.metrics.record_ai_call(
                operation=operation,
                provider=provider,
                outcome=status,
                duration_seconds=max(0.0, float(latency_ms) / 1000.0),
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                fallback_used=fallback_used,
                quota_exceeded=(status == "quota_exceeded"),
            )

    def chat_completion(
        self,
        request: GatewayChatRequest,
        *,
        tenant_context: TenantContext | None = None,
        fallback_fn: Callable[[str | None], str] | None = None,
    ) -> GatewayChatResponse:
        ctx = tenant_context or get_current_tenant_context()
        est_tokens = request.estimated_tokens or sum(estimate_token_count(m.content) for m in request.messages)
        primary_prov = (request.provider or settings.ai_default_provider or "ollama").strip().lower()

        quota: dict[str, Any] | None = None
        if self.usage_store is not None:
            quota = self.usage_store.check_quota(
                operation=request.operation,
                provider=primary_prov,
                estimated_tokens=est_tokens,
                tenant_context=ctx,
            )

        provider_order = self._resolve_provider_order(request.provider, quota)
        errors: list[str] = []
        t_start = time.monotonic()

        for prov_idx, prov_name in enumerate(provider_order):
            adapter = self.providers[prov_name]
            if not self.circuit_breaker.allow_request(prov_name):
                errors.append(f"{prov_name}:circuit_open")
                continue

            eff_req = request
            if not eff_req.model and quota and quota.get("default_model") and prov_idx == 0:
                eff_req = GatewayChatRequest(
                    operation=request.operation,
                    messages=request.messages,
                    provider=prov_name,
                    model=str(quota["default_model"]),
                    json_mode=request.json_mode,
                    num_predict=request.num_predict,
                    context_window=request.context_window,
                    temperature=request.temperature,
                    timeout_seconds=request.timeout_seconds,
                    estimated_tokens=est_tokens,
                    metadata=request.metadata,
                )

            attempts = 1 + self.max_retries
            for attempt in range(attempts):
                t_call = time.monotonic()
                try:
                    res = adapter.chat_completion(eff_req)
                    self.circuit_breaker.record_success(prov_name)
                    res.latency_ms = round((time.monotonic() - t_call) * 1000.0, 2)
                    res.fallback_used = prov_idx > 0
                    if prov_idx > 0 and errors:
                        res.fallback_reason = "; ".join(errors)
                    res.estimated_cost_usd = estimate_cost_usd(
                        res.provider,
                        res.prompt_tokens,
                        res.completion_tokens,
                    )
                    self._record_meter(
                        operation=request.operation,
                        provider=res.provider,
                        model=res.model,
                        status="fallback" if prov_idx > 0 else "success",
                        fallback_used=prov_idx > 0,
                        prompt_tokens=res.prompt_tokens,
                        completion_tokens=res.completion_tokens,
                        latency_ms=res.latency_ms,
                        tenant_context=ctx,
                    )
                    if prov_idx > 0:
                        log_tenant_event(
                            action="ai.gateway.fallback",
                            decision="allow",
                            tenant_context=ctx,
                            reason=f"Routed {request.operation} to fallback provider {prov_name}",
                        )
                    return res
                except QuotaExceededError:
                    raise
                except GatewayProviderError as exc:
                    safe_msg = redact_secrets(str(exc))[:180]
                    errors.append(f"{prov_name}:{type(exc).__name__}({safe_msg})")
                    if exc.retryable and attempt + 1 < attempts:
                        time.sleep(min(2.0, self.retry_backoff_seconds * (2 ** attempt)))
                        continue
                    self.circuit_breaker.record_failure(prov_name, safe_msg)
                    break
                except Exception as exc:
                    safe_msg = redact_secrets(str(exc))[:180]
                    errors.append(f"{prov_name}:{type(exc).__name__}({safe_msg})")
                    self.circuit_breaker.record_failure(prov_name, safe_msg)
                    break

        total_ms = round((time.monotonic() - t_start) * 1000.0, 2)
        err_summary = "; ".join(errors) if errors else "No AI provider available"
        if fallback_fn is not None:
            fb_content = fallback_fn(err_summary)
            p_tok = est_tokens
            c_tok = estimate_token_count(fb_content)
            self._record_meter(
                operation=request.operation,
                provider="heuristic",
                model="deterministic-fallback",
                status="fallback",
                fallback_used=True,
                prompt_tokens=p_tok,
                completion_tokens=c_tok,
                latency_ms=total_ms,
                error_type="ProviderFallback",
                tenant_context=ctx,
            )
            log_tenant_event(
                action="ai.gateway.fallback",
                decision="allow",
                tenant_context=ctx,
                reason=redact_secrets(err_summary)[:200],
            )
            return GatewayChatResponse(
                content=fb_content,
                provider="heuristic",
                model="deterministic-fallback",
                prompt_tokens=p_tok,
                completion_tokens=c_tok,
                total_tokens=p_tok + c_tok,
                latency_ms=total_ms,
                fallback_used=True,
                fallback_reason=redact_secrets(err_summary),
                estimated_cost_usd=0.0,
            )

        self._record_meter(
            operation=request.operation,
            provider=provider_order[0] if provider_order else primary_prov,
            model=request.model or "",
            status="failed",
            fallback_used=False,
            prompt_tokens=est_tokens,
            completion_tokens=0,
            latency_ms=total_ms,
            error_type="AllProvidersFailed",
            tenant_context=ctx,
        )
        raise GatewayProviderError(
            f"All AI providers failed for {request.operation}: {redact_secrets(err_summary)}",
            provider=primary_prov,
            retryable=False,
            status_code=503,
        )

    def stream_chat(
        self,
        request: GatewayChatRequest,
        *,
        tenant_context: TenantContext | None = None,
    ) -> tuple[Iterator[str], str, str]:
        """Return (delta_iterator, provider_name, active_model), raising GatewayProviderError if unavailable."""
        ctx = tenant_context or get_current_tenant_context()
        est_tokens = request.estimated_tokens or sum(estimate_token_count(m.content) for m in request.messages)
        primary_prov = (request.provider or settings.ai_default_provider or "ollama").strip().lower()
        quota: dict[str, Any] | None = None
        if self.usage_store is not None:
            quota = self.usage_store.check_quota(
                operation=request.operation,
                provider=primary_prov,
                estimated_tokens=est_tokens,
                tenant_context=ctx,
            )
        provider_order = self._resolve_provider_order(request.provider, quota)
        errors: list[str] = []
        for prov_idx, prov_name in enumerate(provider_order):
            adapter = self.providers[prov_name]
            if not self.circuit_breaker.allow_request(prov_name):
                errors.append(f"{prov_name}:circuit_open")
                continue
            try:
                raw_iter, active_model = adapter.stream_chat(request)
                t0 = time.monotonic()
                return (
                    self._wrap_stream_iter(
                        raw_iter=raw_iter,
                        operation=request.operation,
                        provider_name=prov_name,
                        active_model=active_model,
                        fallback_used=prov_idx > 0,
                        prompt_tokens=est_tokens,
                        started_at=t0,
                        tenant_context=ctx,
                    ),
                    prov_name,
                    active_model,
                )
            except GatewayProviderError as exc:
                self.circuit_breaker.record_failure(prov_name, str(exc))
                errors.append(f"{prov_name}:{redact_secrets(str(exc))[:120]}")
                continue

        raise GatewayProviderError(
            f"Streaming unavailable across providers: {'; '.join(errors) or 'none_configured'}",
            provider=primary_prov,
            retryable=True,
            status_code=503,
        )

    def embed_texts(
        self,
        request: GatewayEmbedRequest,
        *,
        tenant_context: TenantContext | None = None,
    ) -> GatewayEmbedResponse | None:
        """Attempt neural embeddings across healthy providers; returns None when callers should use local deterministic vectors."""
        ctx = tenant_context or get_current_tenant_context()
        est_tokens = sum(estimate_token_count(t) for t in request.texts)
        quota: dict[str, Any] | None = None
        if self.usage_store is not None:
            try:
                quota = self.usage_store.check_quota(
                    operation="embed",
                    provider=request.provider or "ollama",
                    estimated_tokens=est_tokens,
                    tenant_context=ctx,
                )
            except QuotaExceededError:
                return None

        order = self._resolve_provider_order(request.provider, quota)
        for prov_idx, prov_name in enumerate(order):
            adapter = self.providers[prov_name]
            if not getattr(adapter, "supports_embed", False):
                continue
            if not self.circuit_breaker.allow_request(prov_name):
                continue
            t0 = time.monotonic()
            try:
                res = adapter.embed_texts(request)
                self.circuit_breaker.record_success(prov_name)
                res.latency_ms = round((time.monotonic() - t0) * 1000.0, 2)
                res.fallback_used = prov_idx > 0
                self._record_meter(
                    operation="embed",
                    provider=res.provider,
                    model=res.model,
                    status="fallback" if prov_idx > 0 else "success",
                    fallback_used=prov_idx > 0,
                    prompt_tokens=res.prompt_tokens,
                    completion_tokens=0,
                    latency_ms=res.latency_ms,
                    tenant_context=ctx,
                )
                return res
            except GatewayProviderError as exc:
                self.circuit_breaker.record_failure(prov_name, str(exc))
                continue
            except CircuitOpenError:
                continue
        return None

    def status_summary(self, *, probe: bool = False) -> dict[str, Any]:
        providers_info = {}
        for name, adapter in sorted(self.providers.items()):
            providers_info[name] = adapter.health_summary(probe=probe)
        return {
            "default_provider": settings.ai_default_provider,
            "fallback_chain": settings.ai_fallback_providers,
            "timeout_seconds": settings.ai_request_timeout_seconds,
            "max_retries": self.max_retries,
            "providers": providers_info,
            "circuit_breakers": self.circuit_breaker.snapshot(),
        }

    def _wrap_stream_iter(
        self,
        *,
        raw_iter: Iterator[str],
        operation: str,
        provider_name: str,
        active_model: str,
        fallback_used: bool,
        prompt_tokens: int,
        started_at: float,
        tenant_context: TenantContext | None,
    ) -> Iterator[str]:
        collected: list[str] = []
        try:
            for delta in raw_iter:
                collected.append(delta)
                yield delta
            self.circuit_breaker.record_success(provider_name)
            c_tok = estimate_token_count("".join(collected))
            self._record_meter(
                operation=operation,
                provider=provider_name,
                model=active_model,
                status="fallback" if fallback_used else "success",
                fallback_used=fallback_used,
                prompt_tokens=prompt_tokens,
                completion_tokens=c_tok,
                latency_ms=round((time.monotonic() - started_at) * 1000.0, 2),
                tenant_context=tenant_context,
            )
        except Exception as exc:
            self.circuit_breaker.record_failure(provider_name, type(exc).__name__)
            raise
