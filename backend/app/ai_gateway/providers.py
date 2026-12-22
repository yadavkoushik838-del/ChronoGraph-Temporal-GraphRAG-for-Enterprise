from __future__ import annotations

import concurrent.futures
import logging
from typing import Any, Iterator, Protocol

import httpx

from app.ai_gateway.models import (
    GatewayChatRequest,
    GatewayChatResponse,
    GatewayEmbedRequest,
    GatewayEmbedResponse,
    GatewayProviderError,
    GatewayTimeoutError,
)
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager, resolve_manager_active_model

logger = logging.getLogger("chronograph.ai_gateway.providers")


def estimate_token_count(text: str) -> int:
    clean = (text or "").strip()
    if not clean:
        return 0
    return max(1, (len(clean) + 3) // 4)


class AIProviderAdapter(Protocol):
    name: str
    supports_embed: bool

    def is_available(self, model_name: str | None = None) -> tuple[bool, str | None, str | None]:
        ...

    def chat_completion(self, request: GatewayChatRequest) -> GatewayChatResponse:
        ...

    def stream_chat(self, request: GatewayChatRequest) -> tuple[Iterator[str], str]:
        ...

    def embed_texts(self, request: GatewayEmbedRequest) -> GatewayEmbedResponse:
        ...

    def health_summary(self, *, probe: bool = False) -> dict[str, Any]:
        ...


class OllamaProviderAdapter:
    """Adapter wrapping existing OllamaClientManager and LlamaIndex chat primitives."""

    name = "ollama"
    supports_embed = True

    def __init__(self, ollama_manager: OllamaClientManager | None = None) -> None:
        self.ollama_manager = ollama_manager or OllamaClientManager()

    def is_available(self, model_name: str | None = None) -> tuple[bool, str | None, str | None]:
        ok, active_model, _models, err = resolve_manager_active_model(
            self.ollama_manager,
            model_name=model_name,
        )
        if not ok or not active_model:
            return False, None, err or "Ollama service or model unavailable."
        return True, active_model, None

    def chat_completion(self, request: GatewayChatRequest) -> GatewayChatResponse:
        from llama_index.core.llms import ChatMessage

        available, active_model, err = self.is_available(model_name=request.model)
        if not available or not active_model:
            raise GatewayProviderError(
                err or "Ollama unavailable.",
                provider=self.name,
                retryable=True,
                status_code=503,
            )

        llm = self.ollama_manager.get_llama_index_llm(
            model_name=active_model,
            json_mode=request.json_mode,
            num_predict=request.num_predict,
            context_window=request.context_window,
        )
        chat_msgs = [ChatMessage(role=m.role, content=m.content) for m in request.messages]
        timeout_sec = float(request.timeout_seconds or settings.ai_request_timeout_seconds or 60.0)

        def _invoke() -> Any:
            return llm.chat(chat_msgs)

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                fut = pool.submit(_invoke)
                resp = fut.result(timeout=timeout_sec)
        except concurrent.futures.TimeoutError as exc:
            raise GatewayTimeoutError(
                f"Ollama timed out after {timeout_sec:.1f}s.",
                provider=self.name,
            ) from exc
        except httpx.TimeoutException as exc:
            raise GatewayTimeoutError(
                f"Ollama request timed out: {type(exc).__name__}",
                provider=self.name,
            ) from exc
        except GatewayProviderError:
            raise
        except Exception as exc:
            raise GatewayProviderError(
                f"Ollama invocation error: {type(exc).__name__}: {exc}",
                provider=self.name,
                retryable=True,
            ) from exc

        text = resp.message.content if getattr(resp, "message", None) else str(resp)
        raw = getattr(resp, "raw", None)
        prompt_text = "\n".join(m.content for m in request.messages)
        prompt_tokens = estimate_token_count(prompt_text)
        completion_tokens = estimate_token_count(text)
        if isinstance(raw, dict):
            prompt_tokens = int(raw.get("prompt_eval_count") or prompt_tokens)
            completion_tokens = int(raw.get("eval_count") or completion_tokens)

        return GatewayChatResponse(
            content=text or "",
            provider=self.name,
            model=active_model,
            prompt_tokens=max(0, prompt_tokens),
            completion_tokens=max(0, completion_tokens),
            total_tokens=max(0, prompt_tokens + completion_tokens),
        )

    def stream_chat(self, request: GatewayChatRequest) -> tuple[Iterator[str], str]:
        from llama_index.core.llms import ChatMessage

        available, active_model, err = self.is_available(model_name=request.model)
        if not available or not active_model:
            raise GatewayProviderError(
                err or "Ollama unavailable.",
                provider=self.name,
                retryable=True,
                status_code=503,
            )

        llm = self.ollama_manager.get_llama_index_llm(
            model_name=active_model,
            json_mode=request.json_mode,
            num_predict=request.num_predict,
            context_window=request.context_window,
        )
        chat_msgs = [ChatMessage(role=m.role, content=m.content) for m in request.messages]

        try:
            stream_iter = llm.stream_chat(chat_msgs)
        except Exception as exc:
            raise GatewayProviderError(
                f"Ollama stream startup failed: {type(exc).__name__}: {exc}",
                provider=self.name,
                retryable=True,
            ) from exc

        def _delta_gen() -> Iterator[str]:
            for chunk in stream_iter:
                delta = getattr(chunk, "delta", None) or (
                    chunk.message.content if getattr(chunk, "message", None) else ""
                )
                if delta:
                    yield delta

        return _delta_gen(), active_model

    def embed_texts(self, request: GatewayEmbedRequest) -> GatewayEmbedResponse:
        vecs = self.ollama_manager.embed_texts(
            request.texts,
            model=request.model,
            probe_timeout=request.timeout_seconds,
        )
        if not vecs or len(vecs) != len(request.texts):
            raise GatewayProviderError(
                "Ollama embeddings unavailable or returned mismatched count.",
                provider=self.name,
                retryable=True,
                status_code=503,
            )
        prompt_tokens = sum(estimate_token_count(t) for t in request.texts)
        return GatewayEmbedResponse(
            embeddings=vecs,
            provider=self.name,
            model=(request.model or settings.embedding_model or "nomic-embed-text"),
            prompt_tokens=prompt_tokens,
        )

    def health_summary(self, *, probe: bool = False) -> dict[str, Any]:
        if probe:
            h = self.ollama_manager.check_health(use_cache=False)
            return {
                "provider": self.name,
                "configured": True,
                "available": bool(h.get("available")),
                "ready": bool(h.get("ready")),
                "active_model": h.get("active_model"),
                "models": list(h.get("models") or []),
                "base_url": h.get("base_url"),
            }
        return {
            "provider": self.name,
            "configured": True,
            "available": None,
            "ready": None,
            "active_model": self.ollama_manager.preferred_model,
            "base_url": self.ollama_manager.base_url,
        }


class OpenAICompatibleProviderAdapter:
    """Extensible adapter for OpenAI-compatible inference servers (vLLM, LiteLLM, TGI, etc.)."""

    name = "openai_compatible"
    supports_embed = True

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        default_model: str | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        raw_base = (
            base_url if base_url is not None else settings.ai_openai_compat_base_url or ""
        ).strip().rstrip("/")
        if raw_base.endswith("/v1"):
            raw_base = raw_base[:-3].rstrip("/")
        self.base_url = raw_base
        self.api_key = (
            api_key if api_key is not None else settings.ai_openai_compat_api_key or ""
        ).strip()
        self.default_model = (
            default_model or settings.ai_openai_compat_model or "gpt-4o-mini"
        ).strip()
        self.transport = transport

    def _headers(self) -> dict[str, str]:
        hdrs = {"Content-Type": "application/json"}
        if self.api_key:
            hdrs["Authorization"] = f"Bearer {self.api_key}"
        return hdrs

    def is_available(self, model_name: str | None = None) -> tuple[bool, str | None, str | None]:
        if not self.base_url:
            return False, None, "AI_OPENAI_COMPAT_BASE_URL is not configured."
        return True, (model_name or self.default_model), None

    def chat_completion(self, request: GatewayChatRequest) -> GatewayChatResponse:
        ok, model, err = self.is_available(model_name=request.model)
        if not ok or not model:
            raise GatewayProviderError(
                err or "OpenAI-compatible endpoint not configured.",
                provider=self.name,
                retryable=False,
                status_code=503,
            )

        timeout_sec = float(request.timeout_seconds or settings.ai_request_timeout_seconds or 60.0)
        payload: dict[str, Any] = {
            "model": model,
            "messages": [{"role": m.role, "content": m.content} for m in request.messages],
            "temperature": request.temperature,
            "max_tokens": request.num_predict,
        }
        if request.json_mode:
            payload["response_format"] = {"type": "json_object"}

        try:
            with httpx.Client(
                timeout=httpx.Timeout(timeout_sec, connect=min(timeout_sec, 5.0)),
                transport=self.transport,
            ) as client:
                resp = client.post(
                    f"{self.base_url}/v1/chat/completions",
                    headers=self._headers(),
                    json=payload,
                )
        except httpx.TimeoutException as exc:
            raise GatewayTimeoutError(
                f"OpenAI-compatible chat request timed out: {type(exc).__name__}",
                provider=self.name,
            ) from exc
        except httpx.RequestError as exc:
            raise GatewayProviderError(
                f"OpenAI-compatible connection error: {type(exc).__name__}",
                provider=self.name,
                retryable=True,
                status_code=502,
            ) from exc

        if resp.status_code >= 400:
            retryable = resp.status_code in {408, 429, 500, 502, 503, 504}
            raise GatewayProviderError(
                f"OpenAI-compatible HTTP {resp.status_code}",
                provider=self.name,
                retryable=retryable,
                status_code=resp.status_code,
            )

        data = resp.json()
        choices = data.get("choices") or []
        content = ""
        if choices and isinstance(choices[0], dict):
            msg = choices[0].get("message") or {}
            content = str(msg.get("content") or "")

        usage = data.get("usage") or {}
        prompt_text = "\n".join(m.content for m in request.messages)
        p_tok = int(usage.get("prompt_tokens") or estimate_token_count(prompt_text))
        c_tok = int(usage.get("completion_tokens") or estimate_token_count(content))
        t_tok = int(usage.get("total_tokens") or (p_tok + c_tok))
        return GatewayChatResponse(
            content=content,
            provider=self.name,
            model=str(data.get("model") or model),
            prompt_tokens=max(0, p_tok),
            completion_tokens=max(0, c_tok),
            total_tokens=max(0, t_tok),
        )

    def stream_chat(self, request: GatewayChatRequest) -> tuple[Iterator[str], str]:
        res = self.chat_completion(request)

        def _gen() -> Iterator[str]:
            if res.content:
                for tok in res.content.split(" "):
                    yield tok + " "

        return _gen(), res.model

    def embed_texts(self, request: GatewayEmbedRequest) -> GatewayEmbedResponse:
        ok, model, err = self.is_available(model_name=request.model)
        if not ok or not model:
            raise GatewayProviderError(
                err or "OpenAI-compatible endpoint not configured.",
                provider=self.name,
                retryable=False,
                status_code=503,
            )
        try:
            with httpx.Client(
                timeout=httpx.Timeout(request.timeout_seconds, connect=min(request.timeout_seconds, 5.0)),
                transport=self.transport,
            ) as client:
                resp = client.post(
                    f"{self.base_url}/v1/embeddings",
                    headers=self._headers(),
                    json={"model": model, "input": list(request.texts)},
                )
        except httpx.TimeoutException as exc:
            raise GatewayTimeoutError(
                f"OpenAI-compatible embed request timed out: {type(exc).__name__}",
                provider=self.name,
            ) from exc
        except httpx.RequestError as exc:
            raise GatewayProviderError(
                f"OpenAI-compatible embed connection error: {type(exc).__name__}",
                provider=self.name,
                retryable=True,
                status_code=502,
            ) from exc

        if resp.status_code >= 400:
            retryable = resp.status_code in {408, 429, 500, 502, 503, 504}
            raise GatewayProviderError(
                f"OpenAI-compatible embeddings HTTP {resp.status_code}",
                provider=self.name,
                retryable=retryable,
                status_code=resp.status_code,
            )
        data = resp.json()
        items = sorted(data.get("data") or [], key=lambda x: int(x.get("index", 0)))
        vecs = [[float(v) for v in item["embedding"]] for item in items if isinstance(item.get("embedding"), list)]
        if len(vecs) != len(request.texts):
            raise GatewayProviderError(
                "OpenAI-compatible embeddings count mismatch.",
                provider=self.name,
                retryable=True,
            )
        usage = data.get("usage") or {}
        p_tok = int(usage.get("prompt_tokens") or sum(estimate_token_count(t) for t in request.texts))
        return GatewayEmbedResponse(
            embeddings=vecs,
            provider=self.name,
            model=str(data.get("model") or model),
            prompt_tokens=max(0, p_tok),
        )

    def health_summary(self, *, probe: bool = False) -> dict[str, Any]:
        return {
            "provider": self.name,
            "configured": bool(self.base_url),
            "available": bool(self.base_url) if probe else None,
            "ready": bool(self.base_url) if probe else None,
            "active_model": self.default_model if self.base_url else None,
        }
