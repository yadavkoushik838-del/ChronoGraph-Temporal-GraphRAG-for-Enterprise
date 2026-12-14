from __future__ import annotations

from typing import Any
import httpx

from app.config import settings


class OllamaClientManager:
    """Checks local Ollama availability, lists installed models, and creates LlamaIndex LLM clients."""

    def __init__(self, base_url: str | None = None, model: str | None = None, timeout: float | None = None):
        self.base_url = (base_url or settings.ollama_base_url).rstrip("/")
        self.preferred_model = model or settings.ollama_model
        self.timeout = timeout or settings.ollama_timeout_seconds

    def list_models(self, probe_timeout: float = 0.75) -> tuple[bool, list[str], str | None]:
        """Return (available, model_names, error_message)."""
        try:
            with httpx.Client(timeout=probe_timeout) as client:
                resp = client.get(f"{self.base_url}/api/tags")
                resp.raise_for_status()
                payload = resp.json()
            models = [m.get("name", "") for m in payload.get("models", []) if m.get("name")]
            return True, models, None
        except Exception as exc:
            return False, [], str(exc)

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

    def get_llama_index_llm(
        self,
        model_name: str | None = None,
        json_mode: bool = False,
        num_predict: int = 512,
    ) -> Any:
        from llama_index.llms.ollama import Ollama

        resolved_model = model_name or self.preferred_model
        return Ollama(
            model=resolved_model,
            base_url=self.base_url,
            request_timeout=self.timeout,
            json_mode=json_mode,
            temperature=0.1,
            context_window=3072,
            keep_alive="10m",
            additional_kwargs={"num_predict": num_predict, "num_ctx": 3072},
        )
