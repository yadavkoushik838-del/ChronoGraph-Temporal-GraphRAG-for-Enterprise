from __future__ import annotations

import inspect
import logging
import os
import threading
import time
from typing import Any
import httpx

from app.config import settings
from app.observability import (
    BackgroundTaskManager,
    MetricsRegistry,
    correlation_context,
    redact_secrets,
)

logger = logging.getLogger(__name__)


def resolve_manager_active_model(
    manager: Any,
    model_name: str | None = None,
) -> tuple[bool, str | None, list[str], str | None]:
    """Invoke manager.resolve_active_model, forwarding `model_name` only when supported."""
    if model_name:
        try:
            sig = inspect.signature(manager.resolve_active_model)
            accepts_kw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
            if accepts_kw or "model_name" in sig.parameters:
                return manager.resolve_active_model(model_name=model_name)
        except (ValueError, TypeError):
            pass
    return manager.resolve_active_model()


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
        self._lock = threading.Lock()
        self._models_cache: tuple[float, bool, list[str], str | None] | None = None
        self._models_cache_ttl = 20.0
        self._llm_cache: dict[tuple[str, bool, int, int], Any] = {}
        self._warmup_started = False
        self._stop_event = threading.Event()
        self._warmup_thread: threading.Thread | None = None
        self._closed = False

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

    def list_models(self, probe_timeout: float = 2.5, use_cache: bool = False) -> tuple[bool, list[str], str | None]:
        """Return (available, model_names, error_message)."""
        if use_cache and self.transport is None and self._models_cache is not None:
            cached_at, ok, cached_models, cached_err = self._models_cache
            if (time.monotonic() - cached_at) < self._models_cache_ttl:
                return ok, list(cached_models), cached_err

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
                if self.transport is None:
                    self._models_cache = (time.monotonic(), True, list(models), None)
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
        err = last_error or f"Unable to connect to Ollama at {self.base_url}"
        if self.transport is None:
            self._models_cache = (time.monotonic(), False, [], err)
        return False, [], err

    def resolve_active_model(
        self,
        use_cache: bool = True,
        probe_timeout: float = 2.5,
        model_name: str | None = None,
    ) -> tuple[bool, str | None, list[str], str | None]:
        available, models, error = self.list_models(probe_timeout=probe_timeout, use_cache=use_cache)
        if not available:
            return False, None, [], redact_secrets(error) if error else error
        if not models:
            return True, None, [], "Ollama is running but has no pulled models."

        target_model = (model_name or "").strip() or self.preferred_model
        # Exact match first
        if target_model in models:
            return True, target_model, models, None

        # Match prefix (e.g. llama3 matches llama3:instruct or llama3:latest)
        pref_base = target_model.split(":")[0].lower()
        for candidate in models:
            if candidate.lower().startswith(pref_base):
                return True, candidate, models, None

        # Prefer llama3 variants if available
        for priority_prefix in ("llama3.1", "llama3:instruct", "llama3", "llama3.2", "mistral", "qwen"):
            for candidate in models:
                if candidate.lower().startswith(priority_prefix):
                    return True, candidate, models, None

        return True, models[0], models, None

    def check_health(
        self,
        *,
        use_cache: bool = False,
        probe_timeout: float = 2.5,
        model_name: str | None = None,
    ) -> dict[str, Any]:
        """Return structured Ollama connectivity and model-readiness telemetry."""
        target_model = (model_name or "").strip() or self.preferred_model
        available, active_model, models, error = self.resolve_active_model(
            use_cache=use_cache,
            probe_timeout=probe_timeout,
            model_name=target_model,
        )
        return {
            "available": available,
            "ready": bool(available and active_model),
            "base_url": self.base_url,
            "configured_model": target_model,
            "active_model": active_model,
            "models": models,
            "error": error,
        }

    def get_llama_index_llm(
        self,
        model_name: str | None = None,
        json_mode: bool = False,
        num_predict: int = 480,
        context_window: int = 2048,
    ) -> Any:
        from llama_index.llms.ollama import Ollama

        resolved_model = model_name or self.preferred_model
        resolved_base = self._resolved_base_url or self.base_url
        cache_key = (f"{resolved_base}|{resolved_model}", json_mode, num_predict, context_window)
        with self._lock:
            cached = self._llm_cache.get(cache_key)
            if cached is not None:
                return cached
            client = Ollama(
                model=resolved_model,
                base_url=resolved_base,
                request_timeout=self.timeout,
                json_mode=json_mode,
                temperature=0.1,
                context_window=context_window,
                keep_alive="30m",
                additional_kwargs={"num_predict": num_predict, "num_ctx": context_window},
            )
            self._llm_cache[cache_key] = client
            return client

    def set_preferred_model(self, model_name: str) -> None:
        with self._lock:
            self.preferred_model = model_name

    def embed_texts(
        self,
        texts: list[str],
        *,
        model: str | None = None,
        probe_timeout: float = 5.0,
    ) -> list[list[float]] | None:
        """Compute embeddings via Ollama `/api/embed` (or `/api/embeddings`) when model is pulled."""
        if not texts or self._closed:
            return None
        target = (model or settings.embedding_model or "").strip()
        if not target:
            return None
        available, models, _ = self.list_models(probe_timeout=min(probe_timeout, 2.0), use_cache=True)
        if not available or not models:
            return None
        matched_model = next(
            (m for m in models if m == target or m.lower().startswith(target.split(":")[0].lower())),
            None,
        )
        if not matched_model:
            return None

        base = self._resolved_base_url or self.base_url
        timeout_cfg = httpx.Timeout(probe_timeout, connect=min(probe_timeout, 1.5))
        try:
            with httpx.Client(timeout=timeout_cfg, transport=self.transport) as client:
                resp = client.post(
                    f"{base}/api/embed",
                    json={"model": matched_model, "input": list(texts)},
                )
                if resp.status_code == 200:
                    data = resp.json()
                    vecs = data.get("embeddings")
                    if isinstance(vecs, list) and len(vecs) == len(texts):
                        return [[float(v) for v in vec] for vec in vecs]
                # Legacy Ollama /api/embeddings fallback (single prompt per call)
                out: list[list[float]] = []
                for txt in texts:
                    r2 = client.post(
                        f"{base}/api/embeddings",
                        json={"model": matched_model, "prompt": txt},
                    )
                    r2.raise_for_status()
                    emb = r2.json().get("embedding")
                    if not isinstance(emb, list) or not emb:
                        return None
                    out.append([float(v) for v in emb])
                return out
        except Exception as exc:
            logger.debug("Ollama embedding request unavailable (%s): %s", matched_model, type(exc).__name__)
            return None

    def warm_up_async(
        self,
        context_window: int = 2048,
        *,
        task_manager: BackgroundTaskManager | None = None,
        metrics: MetricsRegistry | None = None,
        force: bool = False,
    ) -> threading.Thread | None:
        """Load the active Ollama model in the background so the first chat query avoids cold-start delay."""
        with self._lock:
            if self._closed or self._stop_event.is_set() or self._warmup_started:
                return None
            if not force:
                if self.transport is not None:
                    return None
                if os.getenv("PYTEST_CURRENT_TEST") or (settings.synthesis_mode or "auto").lower() == "heuristic":
                    return None
            self._warmup_started = True

        def _run(stop_event: threading.Event) -> None:
            if stop_event.is_set() or self._stop_event.is_set():
                return
            available, active_model, _, _ = self.resolve_active_model(use_cache=False)
            if not available or not active_model:
                return
            if stop_event.is_set() or self._stop_event.is_set():
                return
            base = self._resolved_base_url or self.base_url
            with httpx.Client(timeout=httpx.Timeout(10.0, connect=2.0), transport=self.transport) as client:
                client.post(
                    f"{base}/api/chat",
                    json={
                        "model": active_model,
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": False,
                        "keep_alive": "30m",
                        "options": {"num_ctx": context_window, "num_predict": 1},
                    },
                )
            logger.info(
                "Warmed Ollama model %s (num_ctx=%d).",
                active_model,
                context_window,
                extra={"event": "ollama.warmup.completed", "context": {"model": active_model}},
            )

        if task_manager is not None:
            th = task_manager.spawn(
                "ollama-warmup",
                _run,
                task_type="ollama_warmup",
                correlation_id="ollama-warmup",
            )
            with self._lock:
                self._warmup_thread = th
            return th

        def _standalone_runner() -> None:
            if metrics:
                metrics.record_background_task(task_type="ollama_warmup", outcome="started")
            with correlation_context("ollama-warmup"):
                try:
                    _run(self._stop_event)
                    outcome = "cancelled" if self._stop_event.is_set() else "succeeded"
                    if metrics:
                        metrics.record_background_task(task_type="ollama_warmup", outcome=outcome)
                except Exception as exc:
                    if metrics:
                        metrics.record_background_task(task_type="ollama_warmup", outcome="failed")
                    logger.debug("Non-fatal Ollama warmup skipped: %s", type(exc).__name__)

        th = threading.Thread(target=_standalone_runner, name="ollama-warmup", daemon=True)
        with self._lock:
            if self._closed or self._stop_event.is_set():
                return None
            self._warmup_thread = th
        th.start()
        return th

    def shutdown(self, timeout: float = 2.0) -> None:
        """Stop Ollama warmup safely within timeout and release cached LLM instances."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            th = self._warmup_thread
            self._llm_cache.clear()
        if th is not None and th.is_alive():
            th.join(timeout=max(0.05, float(timeout)))
