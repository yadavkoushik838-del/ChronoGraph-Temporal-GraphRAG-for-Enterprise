from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal


class AIGatewayError(RuntimeError):
    """Base error raised by the ChronoGraph AI gateway."""


class QuotaExceededError(AIGatewayError):
    """Raised when a tenant workspace exceeds configured request, token, or provider quotas."""

    def __init__(self, message: str, *, quota_kind: str = "limit") -> None:
        super().__init__(message)
        self.quota_kind = quota_kind


class GatewayProviderError(AIGatewayError):
    """Raised when an AI provider fails during inference or embedding."""

    def __init__(
        self,
        message: str,
        *,
        provider: str = "unknown",
        retryable: bool = True,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.provider = provider
        self.retryable = retryable
        self.status_code = status_code


class GatewayTimeoutError(GatewayProviderError):
    """Raised when an AI provider exceeds its bounded timeout budget."""

    def __init__(self, message: str, *, provider: str = "unknown") -> None:
        super().__init__(message, provider=provider, retryable=True, status_code=504)


class CircuitOpenError(GatewayProviderError):
    """Raised when a provider circuit breaker is open due to recent failures."""

    def __init__(self, provider: str) -> None:
        super().__init__(
            f"Circuit breaker open for AI provider {provider!r}.",
            provider=provider,
            retryable=False,
            status_code=503,
        )


@dataclass(frozen=True)
class GatewayChatMessage:
    role: Literal["system", "user", "assistant"]
    content: str


@dataclass(frozen=True)
class GatewayChatRequest:
    operation: Literal["chat", "stream", "extract", "summarize"]
    messages: list[GatewayChatMessage]
    provider: str | None = None
    model: str | None = None
    json_mode: bool = False
    num_predict: int = 700
    context_window: int = 2048
    temperature: float = 0.1
    timeout_seconds: float | None = None
    estimated_tokens: int | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class GatewayChatResponse:
    content: str
    provider: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    latency_ms: float = 0.0
    fallback_used: bool = False
    fallback_reason: str | None = None
    estimated_cost_usd: float = 0.0


@dataclass(frozen=True)
class GatewayEmbedRequest:
    texts: list[str]
    provider: str | None = None
    model: str | None = None
    timeout_seconds: float = 5.0


@dataclass
class GatewayEmbedResponse:
    embeddings: list[list[float]]
    provider: str
    model: str
    prompt_tokens: int = 0
    latency_ms: float = 0.0
    fallback_used: bool = False
