from __future__ import annotations

from typing import Any
import httpx

from app.config import settings


class OllamaClientManager:
    """Checks local Ollama availability, lists installed models, and creates LlamaIndex LLM clients."""

    def __init__(
        self,
        base_url: str | None = None,
        model: str | None = None,
        timeout: float | None = None,
        transport: httpx.BaseTransport | None = None,
    ):
        self.base_url = (base_url or settings.ollama_base_url).rstrip("/")
        self._resolved_base_url: str | None = None
        self.preferred_model = model or settings.ollama_model
        self.timeout = timeout or settings.ollama_timeout_seconds
        self.transport = transport

    def _candidate_base_urls(self) -> list[str]:
        if self._resolved_base_url:
            return [self._resolved_base_url]
        candidates: list[str] = []
        # Prefer direct IPv4 on local dev setups when no custom test transport is injected
        # so Windows dual-stack [::1] resolution does not delay every live health check.
        ipv4_url = None
        for prefix in ("http://localhost", "https://localhost"):
            if self.base_url.startswith(prefix):
                ipv4_url = self.base_url.replace("://localhost", "://127.0.0.1", 1)
                break
        if ipv4_url and self.transport is None:
            candidates.append(ipv4_url)
        candidates.append(self.base_url)
        if ipv4_url and ipv4_url not in candidates:
            candidates.append(ipv4_url)
        return candidates

    def list_models(self, probe_timeout: float = 2.5) -> tuple[bool, list[str], str | None]:
        """Return (available, model_names, error_message)."""
        last_error: str | None = None
        timeout_cfg = httpx.Timeout(probe_timeout, connect=min(probe_timeout, 1.2))
        for candidate in self._candidate_base_urls():
            try:
                with httpx.Client(
                    timeout=timeout_cfg,
                    transport=self.transport,
                ) as client:
                    resp = client.get(f"{candidate}/api/tags")
                    resp.raise_for_status()
                    payload = resp.json()
                models = [m.get("name", "") for m in payload.get("models", []) if m.get("name")]
                self._resolved_base_url = candidate
                return True, models, None
            except httpx.TimeoutException as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if "127.0.0.1" in candidate:
                    break
                continue
            except httpx.ConnectError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                continue
            except Exception as exc:
                return False, [], str(exc)

        self._resolved_base_url = None
        return False, [], last_error or f"Unable to connect to Ollama at {self.base_url}"

    def resolve_active_model(self) -> tuple[bool, str | None, list[str], str | None]:
        available, models, error = self.list_models()
        if not available:
            return False, None, [], error
        if not models:
            return True, None, [], "Ollama is running but has no pulled models."

        # Exact match first
        if self.preferred_model in models:
            return True, self.preferred_model, models, None

        # Match prefix (e.g. llama3 matches llama3:instruct or llama3:latest)
        pref_base = self.preferred_model.split(":")[0].lower()
        for candidate in models:
            if candidate.lower().startswith(pref_base):
                return True, candidate, models, None

        # Prefer llama3 variants if available
        for priority_prefix in ("llama3.1", "llama3:instruct", "llama3", "llama3.2", "mistral", "qwen"):
            for candidate in models:
                if candidate.lower().startswith(priority_prefix):
                    return True, candidate, models, None

        return True, models[0], models, None

    def check_health(self) -> dict[str, Any]:
        """Return structured Ollama connectivity and model-readiness telemetry."""
        available, active_model, models, error = self.resolve_active_model()
        return {
            "available": available,
            "ready": bool(available and active_model),
            "base_url": self.base_url,
            "configured_model": self.preferred_model,
            "active_model": active_model,
            "models": models,
            "error": error,
        }

    def get_llama_index_llm(
        self,
        model_name: str | None = None,
        json_mode: bool = False,
        num_predict: int = 1024,
    ) -> Any:
        from llama_index.llms.ollama import Ollama

        resolved_model = model_name or self.preferred_model
        return Ollama(
            model=resolved_model,
            base_url=self._resolved_base_url or self.base_url,
            request_timeout=self.timeout,
            json_mode=json_mode,
            temperature=0.1,
            context_window=4096,
            keep_alive="10m",
            additional_kwargs={"num_predict": num_predict, "num_ctx": 4096},
        )
