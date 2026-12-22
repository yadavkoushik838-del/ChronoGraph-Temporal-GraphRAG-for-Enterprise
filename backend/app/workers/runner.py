from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from typing import Any

from app.auth import ROLE_WS_ADMIN, RBACService, WorkspaceNotPartitionedError, enforce_default_workspace_data_plane
from app.config import settings
from app.observability import correlation_context, redact_secrets
from app.retrieval.embeddings import SemanticVectorEmbedder
from app.services.ingestion_service import execute_bitemporal_correction, ingest_records_batch
from app.workers.store import BackgroundJobStore

logger = logging.getLogger("chronograph.workers")


class PermanentJobError(Exception):
    """Raised for non-retryable background job failures that go directly to dead_letter."""


class WorkerRunner:
    """Thread-pooled background worker consuming jobs from BackgroundJobStore."""

    def __init__(
        self,
        *,
        job_store: BackgroundJobStore,
        graph_store: Any,
        ollama_manager: Any,
        connector_manager: Any | None = None,
        vector_store: Any | None = None,
        identity_store: Any | None = None,
        workspace_settings: Any | None = None,
        ai_gateway: Any | None = None,
        evaluation_store: Any | None = None,
        metrics: Any | None = None,
        concurrency: int | None = None,
        poll_interval_seconds: float | None = None,
        lease_seconds: int | None = None,
        backoff_base_seconds: float | None = None,
        worker_prefix: str | None = None,
        custom_handlers: dict[str, Any] | None = None,
    ) -> None:
        self.job_store = job_store
        self.graph_store = graph_store
        self.ollama_manager = ollama_manager
        self.connector_manager = connector_manager
        self.vector_store = vector_store
        self.identity_store = identity_store
        self.workspace_settings = workspace_settings
        self.ai_gateway = ai_gateway
        self.evaluation_store = evaluation_store
        self.metrics = metrics
        self.concurrency = max(1, min(16, int(concurrency or settings.worker_concurrency or 2)))
        self.poll_interval_seconds = max(
            0.05, float(poll_interval_seconds or settings.worker_poll_interval_seconds or 1.0)
        )
        self.lease_seconds = max(15, int(lease_seconds or settings.worker_lease_seconds or 120))
        self.backoff_base_seconds = max(
            0.1, float(backoff_base_seconds or settings.worker_backoff_base_seconds or 2.0)
        )
        base_prefix = (worker_prefix or f"worker-{os.getpid()}-{uuid.uuid4().hex[:6]}").strip()
        self._worker_ids = [f"{base_prefix}-{idx + 1}"[:64] for idx in range(self.concurrency)]
        self._custom_handlers = dict(custom_handlers or {})

        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._started = False

    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._started and any(t.is_alive() for t in self._threads)

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._stop_event.clear()
            self._threads = []
            for wid in self._worker_ids:
                t = threading.Thread(
                    target=self._worker_loop,
                    args=(wid,),
                    name=f"chronograph-{wid}",
                    daemon=True,
                )
                self._threads.append(t)
                t.start()
            self._started = True
            logger.info(
                "Background worker runner started concurrency=%d",
                self.concurrency,
                extra={
                    "event": "worker.runner.started",
                    "context": {"concurrency": self.concurrency, "workers": list(self._worker_ids)},
                },
            )

    def stop(self, timeout_seconds: float = 10.0) -> dict[str, Any]:
        self._stop_event.set()
        with self._lock:
            threads = list(self._threads)
            self._started = False
        deadline = time.monotonic() + max(0.5, float(timeout_seconds))
        for t in threads:
            remaining = max(0.05, deadline - time.monotonic())
            t.join(timeout=remaining)
        released = 0
        for wid in self._worker_ids:
            try:
                released += self.job_store.release_worker_jobs(wid)
            except Exception:
                pass
        still_alive = sum(1 for t in threads if t.is_alive())
        logger.info(
            "Background worker runner stopped released_jobs=%d still_alive=%d",
            released,
            still_alive,
            extra={
                "event": "worker.runner.stopped",
                "context": {"released_jobs": released, "still_alive": still_alive},
            },
        )
        return {"stopped": True, "released_jobs": released, "still_alive": still_alive}

    def _worker_loop(self, worker_id: str) -> None:
        while not self._stop_event.is_set():
            try:
                processed = self.process_one(worker_id=worker_id)
            except Exception as exc:
                logger.warning(
                    "Worker poll cycle error worker_id=%s error_type=%s",
                    worker_id,
                    type(exc).__name__,
                    extra={
                        "event": "worker.loop.error",
                        "context": {"worker_id": worker_id, "error_type": type(exc).__name__},
                    },
                )
                processed = False
            if not processed:
                self._stop_event.wait(self.poll_interval_seconds)

    def run_until_idle(self, *, max_jobs: int = 100, worker_id: str | None = None) -> int:
        wid = worker_id or self._worker_ids[0]
        count = 0
        while count < max_jobs:
            if not self.process_one(worker_id=wid):
                break
            count += 1
        return count

    def _validate_and_build_context(self, job: dict[str, Any]):
        org_id = str(job["org_id"])
        ws_id = str(job["workspace_id"])
        if self.identity_store is not None:
            org = self.identity_store.get_organization(org_id)
            if not org or org.get("status") != "active":
                raise PermanentJobError(f"Organization '{org_id}' is missing or inactive.")
            ws = self.identity_store.get_workspace(ws_id)
            if not ws or ws.get("org_id") != org_id or ws.get("status") != "active":
                raise PermanentJobError(f"Workspace '{ws_id}' is missing or inactive.")
        ctx = RBACService.build_tenant_context(
            org_id=org_id,
            workspace_id=ws_id,
            principal_id=str(job.get("created_by_user_id") or "worker:runner"),
            principal_type=str(job.get("created_by_type") or "service_account"),
            org_role=None,
            ws_role=ROLE_WS_ADMIN,
            correlation_id=job.get("correlation_id"),
        )
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        return ctx

    def process_one(self, *, worker_id: str | None = None) -> bool:
        wid = worker_id or self._worker_ids[0]
        job = self.job_store.claim_next_job(worker_id=wid, lease_seconds=self.lease_seconds)
        if job is None:
            return False

        job_id = job["job_id"]
        attempt_no = int(job["attempt_number"])
        corr_id = job.get("correlation_id") or f"job-{job_id}"
        current_stage = "claimed"

        with correlation_context(corr_id):
            logger.info(
                "Worker claimed job_id=%s type=%s attempt=%d",
                job_id,
                job["job_type"],
                attempt_no,
                extra={
                    "event": "worker.job.claimed",
                    "context": {
                        "job_id": job_id,
                        "job_type": job["job_type"],
                        "attempt_number": attempt_no,
                        "worker_id": wid,
                        "org_id": job["org_id"],
                        "workspace_id": job["workspace_id"],
                    },
                },
            )
            try:
                ctx = self._validate_and_build_context(job)
                current_stage = "executing"
                result = self._dispatch(job, worker_id=wid, attempt_number=attempt_no, ctx=ctx)
                self.job_store.complete_job(
                    job_id,
                    worker_id=wid,
                    attempt_number=attempt_no,
                    result=result,
                    progress_current=int(result.get("processed_count", result.get("records_valid", 1)) or 1),
                    progress_total=int(result.get("total_count", result.get("records_received", 1)) or 1),
                )
                logger.info(
                    "Worker completed job_id=%s type=%s",
                    job_id,
                    job["job_type"],
                    extra={
                        "event": "worker.job.completed",
                        "context": {"job_id": job_id, "job_type": job["job_type"], "worker_id": wid},
                    },
                )
            except (ValueError, PermissionError, WorkspaceNotPartitionedError, PermanentJobError) as exc:
                self.job_store.fail_job(
                    job_id,
                    worker_id=wid,
                    attempt_number=attempt_no,
                    stage=current_stage,
                    error=f"{type(exc).__name__}: {redact_secrets(str(exc))}",
                    backoff_base_seconds=self.backoff_base_seconds,
                    permanent=True,
                )
            except Exception as exc:
                self.job_store.fail_job(
                    job_id,
                    worker_id=wid,
                    attempt_number=attempt_no,
                    stage=current_stage,
                    error=f"{type(exc).__name__}: {redact_secrets(str(exc))}",
                    backoff_base_seconds=self.backoff_base_seconds,
                    permanent=False,
                )
                logger.warning(
                    "Worker job attempt failed job_id=%s error_type=%s",
                    job_id,
                    type(exc).__name__,
                    extra={
                        "event": "worker.job.failed",
                        "context": {
                            "job_id": job_id,
                            "job_type": job["job_type"],
                            "attempt_number": attempt_no,
                            "worker_id": wid,
                            "error_type": type(exc).__name__,
                        },
                    },
                )
        return True

    def _heartbeat_or_abort(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt_number: int,
        stage: str,
        progress_current: int | None = None,
        progress_total: int | None = None,
    ) -> None:
        ok = self.job_store.heartbeat_job(
            job_id,
            worker_id=worker_id,
            attempt_number=attempt_number,
            stage=stage,
            progress_current=progress_current,
            progress_total=progress_total,
            lease_seconds=self.lease_seconds,
        )
        if not ok:
            raise PermanentJobError("Job was cancelled or lease ownership changed.")

    def _dispatch(
        self,
        job: dict[str, Any],
        *,
        worker_id: str,
        attempt_number: int,
        ctx: Any,
    ) -> dict[str, Any]:
        jtype = job["job_type"]
        payload = job.get("payload") or {}
        if jtype in self._custom_handlers:
            return dict(self._custom_handlers[jtype](job, ctx) or {})

        if jtype == "ingest_records":
            raw_records = list(payload.get("records") or [])
            if not raw_records:
                raise PermanentJobError("ingest_records job has no records.")
            self._heartbeat_or_abort(
                job["job_id"],
                worker_id=worker_id,
                attempt_number=attempt_number,
                stage="normalizing",
                progress_current=0,
                progress_total=len(raw_records),
            )
            ws_cfg = self.workspace_settings.get(tenant_context=ctx) if self.workspace_settings is not None else {}
            eff_extraction_mode = payload.get("extraction_mode") or ws_cfg.get("extraction_mode")
            eff_model = payload.get("model_name") or ws_cfg.get("ollama_model")

            self._heartbeat_or_abort(
                job["job_id"],
                worker_id=worker_id,
                attempt_number=attempt_number,
                stage="extracting_and_persisting",
                progress_current=0,
                progress_total=len(raw_records),
            )
            outcome = ingest_records_batch(
                raw_records,
                graph_store=self.graph_store,
                ollama_manager=self.ollama_manager,
                ai_gateway=self.ai_gateway,
                dataset_name=str(payload.get("dataset_name") or "async_batch"),
                extraction_mode=eff_extraction_mode,
                allow_overwrite=bool(payload.get("allow_overwrite", False)),
                allow_content_updates=bool(payload.get("allow_content_updates", False)),
                metrics=self.metrics,
                tenant_context=ctx,
                model_name=eff_model,
                vector_store=self.vector_store,
            )
            return {
                "run_id": outcome["run_id"],
                "correlation_id": outcome.get("correlation_id"),
                "records_received": outcome["records_received"],
                "records_valid": outcome["records_valid"],
                "records_updated": outcome["records_updated"],
                "records_duplicates": outcome["records_duplicates"],
                "records_failed": outcome["records_failed"],
                "records_stored_in_neo4j": outcome["records_stored_in_neo4j"],
                "entities_extracted": outcome["entities_extracted"],
                "relationships_extracted": outcome["relationships_extracted"],
                "extraction_mode": outcome["extraction_mode"],
                "succeeded_records": outcome["succeeded_records"],
                "processed_count": outcome["records_received"],
                "total_count": outcome["records_received"],
            }

        if jtype == "connector_sync":
            if self.connector_manager is None:
                raise RuntimeError("ConnectorManager is not configured on worker.")
            provider = str(payload.get("provider") or "").strip().lower()
            if not provider:
                raise PermanentJobError("connector_sync requires provider.")
            self._heartbeat_or_abort(
                job["job_id"],
                worker_id=worker_id,
                attempt_number=attempt_number,
                stage="syncing_connector",
            )
            ws_cfg = self.workspace_settings.get(tenant_context=ctx) if self.workspace_settings is not None else {}
            eff_mode = payload.get("extraction_mode") or ws_cfg.get("extraction_mode")
            eff_model = payload.get("model_name") or ws_cfg.get("ollama_model")
            res = self.connector_manager.sync_connector(
                provider,
                graph_store=self.graph_store,
                ollama_manager=self.ollama_manager,
                since=payload.get("since"),
                targets=payload.get("targets") or None,
                limit=payload.get("limit"),
                extraction_mode=eff_mode,
                model_name=eff_model,
                ai_gateway=self.ai_gateway,
                metrics=self.metrics,
                tenant_context=ctx,
            )
            if self.vector_store is not None and res.get("succeeded_records"):
                self._heartbeat_or_abort(
                    job["job_id"],
                    worker_id=worker_id,
                    attempt_number=attempt_number,
                    stage="indexing_embeddings",
                )
                synced_sources = self.graph_store.get_sources(limit=500, include_history=False, tenant_context=ctx)
                wanted = set(res["succeeded_records"])
                subset = [
                    {
                        "id": s["source_id"],
                        "source_type": s.get("source_type", "document"),
                        "title": s.get("title") or "",
                        "text": s.get("text") or "",
                        "timestamp": s.get("timestamp") or "",
                        "valid_from": s.get("valid_from"),
                        "valid_to": s.get("valid_to"),
                        "tx_from": s.get("tx_from"),
                    }
                    for s in synced_sources
                    if s.get("source_id") in wanted
                ]
                if subset:
                    emb_map = self.vector_store.upsert_record_embeddings(subset, tenant_context=ctx)
                    upd = getattr(self.graph_store, "update_source_embeddings", None)
                    if emb_map and callable(upd):
                        upd(emb_map, tenant_context=ctx)
            return {
                **res,
                "processed_count": int(res.get("records_valid", 0) or 0),
                "total_count": int(res.get("records_received", 0) or 0),
            }

        if jtype == "reindex_embeddings":
            wanted_ids = set(str(s) for s in (payload.get("source_ids") or []) if str(s).strip())
            sources = self.graph_store.get_sources(limit=500, include_history=False, tenant_context=ctx)
            if wanted_ids:
                sources = [s for s in sources if s.get("source_id") in wanted_ids]
            total = len(sources)
            self._heartbeat_or_abort(
                job["job_id"],
                worker_id=worker_id,
                attempt_number=attempt_number,
                stage="indexing_embeddings",
                progress_current=0,
                progress_total=total,
            )
            records = [
                {
                    "id": s["source_id"],
                    "source_type": s.get("source_type", "document"),
                    "title": s.get("title") or "",
                    "text": s.get("text") or "",
                    "timestamp": s.get("timestamp") or "",
                    "valid_from": s.get("valid_from"),
                    "valid_to": s.get("valid_to"),
                    "tx_from": s.get("tx_from"),
                }
                for s in sources
            ]
            emb_payload: dict[str, tuple[list[float], str]] = {}
            model_tag = "local-ngram-256"
            if self.vector_store is not None and records:
                emb_payload = self.vector_store.upsert_record_embeddings(records, tenant_context=ctx)
                if emb_payload:
                    model_tag = next(iter(emb_payload.values()))[1]
            elif records:
                embedder = SemanticVectorEmbedder()
                vecs, model_tag = embedder.embed_texts(
                    [(f"{r['title']} {r['text']}".strip(), None) for r in records],
                    prefer_ollama=bool(payload.get("prefer_ollama", False)),
                )
                emb_payload = {r["id"]: (v, model_tag) for r, v in zip(records, vecs, strict=True)}
            upd = getattr(self.graph_store, "update_source_embeddings", None)
            neo4j_updated = 0
            if emb_payload and callable(upd):
                neo4j_updated = int(upd(emb_payload, tenant_context=ctx) or 0)
            return {
                "indexed": len(emb_payload),
                "neo4j_updated": neo4j_updated,
                "embedding_model": model_tag,
                "processed_count": len(emb_payload),
                "total_count": total,
            }

        if jtype == "bitemporal_correction":
            ws_cfg = self.workspace_settings.get(tenant_context=ctx) if self.workspace_settings is not None else {}
            res = execute_bitemporal_correction(
                target_source_id=str(payload["target_source_id"]),
                text=str(payload["text"]),
                correction_source_id=payload.get("correction_source_id"),
                correction_type=str(payload.get("correction_type") or "amendment"),
                timestamp=payload.get("timestamp"),
                valid_from=payload.get("valid_from"),
                valid_to=payload.get("valid_to"),
                close_target_valid_to=payload.get("close_target_valid_to"),
                reason=str(payload.get("reason") or "Historical correction"),
                author=payload.get("author"),
                extraction_mode=payload.get("extraction_mode") or ws_cfg.get("extraction_mode"),
                model_name=payload.get("model_name") or ws_cfg.get("ollama_model"),
                ai_gateway=self.ai_gateway,
                graph_store=self.graph_store,
                ollama_manager=self.ollama_manager,
                vector_store=self.vector_store,
                tenant_context=ctx,
            )
            return {**res, "processed_count": 1, "total_count": 1}

        if jtype == "run_evaluation":
            from app.evaluation import EvaluationRunner

            dataset_name = str(payload.get("dataset_name") or "chronograph_core_forensics_v1")
            use_active_graph = bool(payload.get("use_active_graph", False))
            if use_active_graph:
                enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
            self._heartbeat_or_abort(
                job["job_id"],
                worker_id=worker_id,
                attempt_number=attempt_number,
                stage="evaluating",
                progress_current=0,
                progress_total=1,
            )
            runner = EvaluationRunner(
                eval_store=self.evaluation_store,
                ai_gateway=self.ai_gateway,
            )
            try:
                report = runner.run_evaluation(
                    dataset_name=dataset_name,
                    retrieval_mode=str(payload.get("retrieval_mode") or "hybrid"),
                    synthesis_mode=str(payload.get("synthesis_mode") or "heuristic"),
                    provider=payload.get("provider"),
                    model=payload.get("model"),
                    use_active_graph=use_active_graph,
                    graph_store=self.graph_store if use_active_graph else None,
                    vector_store=self.vector_store if use_active_graph else None,
                    tenant_context=ctx,
                    persist=self.evaluation_store is not None,
                )
            except (FileNotFoundError, ValueError) as exc:
                raise PermanentJobError(str(exc)) from exc
            return {
                "eval_run_id": report["eval_run_id"],
                "dataset_name": report["dataset_name"],
                "case_count": report["case_count"],
                "passed_count": report["passed_count"],
                "metrics": report["metrics"],
                "processed_count": report["case_count"],
                "total_count": report["case_count"],
            }

        raise PermanentJobError(f"Unknown background job_type '{jtype}'.")
