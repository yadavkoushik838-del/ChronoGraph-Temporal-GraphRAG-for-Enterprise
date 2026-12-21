from __future__ import annotations

import logging
import signal
import threading

from app.config import settings
from app.observability import configure_logging
from app.services.container import build_services, validate_runtime_security
from app.workers.runner import WorkerRunner

logger = logging.getLogger("chronograph.workers.cli")


def run_standalone_worker() -> int:
    """Entrypoint for running the ChronoGraph background worker as an independent process."""
    configure_logging()
    validate_runtime_security()
    services = build_services()
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("Worker received shutdown signal=%s", signum)
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_signal)
            except (ValueError, RuntimeError):
                pass

    runner = WorkerRunner(
        job_store=services.job_store,  # type: ignore[arg-type]
        graph_store=services.graph_store,
        ollama_manager=services.ollama_manager,
        connector_manager=services.connector_manager,
        vector_store=services.vector_store,
        identity_store=services.identity_store,
        workspace_settings=services.workspace_settings,
        metrics=services.metrics,
        concurrency=settings.worker_concurrency,
        poll_interval_seconds=settings.worker_poll_interval_seconds,
        lease_seconds=settings.worker_lease_seconds,
        backoff_base_seconds=settings.worker_backoff_base_seconds,
    )
    runner.start()
    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=1.0)
    finally:
        runner.stop(timeout_seconds=settings.shutdown_timeout_seconds)
        services.close(timeout_seconds=settings.shutdown_timeout_seconds)
    return 0


if __name__ == "__main__":
    raise SystemExit(run_standalone_worker())
