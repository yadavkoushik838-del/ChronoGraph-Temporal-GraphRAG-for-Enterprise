from __future__ import annotations

import logging
import signal
import threading
from typing import Any

from app.config import settings
from app.observability import configure_logging
from app.services.container import build_services, validate_runtime_security
from app.workers.runner import WorkerRunner

logger = logging.getLogger("chronograph.workers.cli")


def _resolve_worker_runner(runtime: Any) -> WorkerRunner:
    """Reuse or construct a WorkerRunner wired with full gateway, evaluation, and observability dependencies."""
    existing = getattr(runtime, "worker_runner", None)
    if existing is not None:
        if getattr(existing, "ai_gateway", None) is None and getattr(runtime, "ai_gateway", None) is not None:
            existing.ai_gateway = runtime.ai_gateway
        if (
            getattr(existing, "evaluation_store", None) is None
            and getattr(runtime, "evaluation_store", None) is not None
        ):
            existing.evaluation_store = runtime.evaluation_store
        if getattr(existing, "metrics", None) is None and getattr(runtime, "metrics", None) is not None:
            existing.metrics = runtime.metrics
        return existing

    return WorkerRunner(
        job_store=runtime.job_store,
        graph_store=runtime.graph_store,
        ollama_manager=runtime.ollama_manager,
        connector_manager=runtime.connector_manager,
        vector_store=runtime.vector_store,
        identity_store=runtime.identity_store,
        workspace_settings=runtime.workspace_settings,
        ai_gateway=runtime.ai_gateway,
        evaluation_store=runtime.evaluation_store,
        metrics=runtime.metrics,
        concurrency=settings.worker_concurrency,
        poll_interval_seconds=settings.worker_poll_interval_seconds,
        lease_seconds=settings.worker_lease_seconds,
        backoff_base_seconds=settings.worker_backoff_base_seconds,
    )


def run_standalone_worker(
    *,
    storage_dir: str | None = None,
    services: Any | None = None,
    stop_event: threading.Event | None = None,
) -> int:
    """Entrypoint for running the ChronoGraph background worker as an independent process."""
    configure_logging()
    validate_runtime_security()
    owned_services = services is None
    runtime = services if services is not None else build_services(storage_dir=storage_dir)
    shutdown_event = stop_event or threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info(
            "Worker received shutdown signal=%s",
            signum,
            extra={"event": "worker.cli.signal", "context": {"signal": signum}},
        )
        shutdown_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_signal)
            except (ValueError, RuntimeError):
                pass

    runner = _resolve_worker_runner(runtime)
    runner.start()
    logger.info(
        "Standalone worker started concurrency=%d ai_gateway=%s eval_store=%s",
        runner.concurrency,
        runner.ai_gateway is not None,
        runner.evaluation_store is not None,
        extra={
            "event": "worker.cli.started",
            "context": {
                "concurrency": runner.concurrency,
                "ai_gateway_enabled": runner.ai_gateway is not None,
                "evaluation_store_enabled": runner.evaluation_store is not None,
            },
        },
    )
    try:
        while not shutdown_event.is_set():
            shutdown_event.wait(timeout=1.0)
    finally:
        runner.stop(timeout_seconds=settings.shutdown_timeout_seconds)
        if owned_services:
            runtime.close(timeout_seconds=settings.shutdown_timeout_seconds)
        logger.info(
            "Standalone worker exited cleanly.",
            extra={"event": "worker.cli.stopped"},
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(run_standalone_worker())
