from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse

from app.api.deps import get_graph_store, get_metrics, get_ollama_manager, get_services, require_permission
from app.api.routes_jobs import build_poll_url
from app.auth import (
    PERM_WS_INGESTION_HISTORY,
    PERM_WS_INGESTION_RUN,
    TenantContext,
    enforce_default_workspace_data_plane,
)
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_all_sample_records, load_sample_records
from app.models import (
    CorrectionRequest,
    CorrectionResponse,
    IngestRecordsRequest,
    IngestResponse,
    JobEnqueueResponse,
)
from app.observability import MetricsRegistry
from app.security import rate_limiter
from app.services.container import ServiceContainer
from app.services.ingestion_service import execute_bitemporal_correction, ingest_records_batch


def _enqueue_async_ingest(
    *,
    services: ServiceContainer,
    prefix: str,
    ctx: TenantContext,
    records: list[dict[str, Any]],
    dataset_name: str,
    extraction_mode: str,
    model_name: str | None,
    allow_overwrite: bool = False,
    allow_content_updates: bool = True,
    idempotency_key: str | None = None,
) -> JSONResponse:
    enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
    if services.job_store is None:
        raise HTTPException(status_code=503, detail="Background job store is unavailable.")
    job, deduplicated = services.job_store.enqueue_job(
        job_type="ingest_records",
        payload={
            "records": records,
            "dataset_name": dataset_name,
            "extraction_mode": extraction_mode,
            "model_name": model_name,
            "allow_overwrite": allow_overwrite,
            "allow_content_updates": allow_content_updates,
        },
        idempotency_key=idempotency_key,
        progress_total=len(records),
        tenant_context=ctx,
    )
    body = JobEnqueueResponse(
        job_id=job["job_id"],
        org_id=job["org_id"],
        workspace_id=job["workspace_id"],
        job_type=job["job_type"],
        status=job["status"],
        stage=job["stage"],
        deduplicated=deduplicated,
        poll_url=build_poll_url(prefix, job["job_id"], job["workspace_id"]),
        correlation_id=job.get("correlation_id"),
    ).model_dump()
    return JSONResponse(status_code=202, content=body)


def create_ingestion_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["ingestion"],
    )

    @r.post(
        "/ingest/sample",
        response_model=IngestResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def ingest_sample(
        include_all: bool = Query(default=True, description="Include extended Slack/GitHub/Jira sample sets"),
        extraction_mode: str | None = Query(default=None, description="Override extraction mode: auto | ollama | heuristic"),
        force_reingest: bool = Query(default=False, description="Re-process records even if already ingested"),
        async_mode: bool = Query(default=False, description="Queue ingestion in background worker and return HTTP 202"),
        idempotency_key: str | None = Query(default=None),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        records = load_all_sample_records() if include_all else load_sample_records()
        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        effective_mode = extraction_mode or ws_cfg.get("extraction_mode") or settings.extraction_mode
        dataset_name = "sample_enterprise_corpus" if include_all else "sample_core_records"
        if async_mode:
            return _enqueue_async_ingest(
                services=services,
                prefix=prefix,
                ctx=ctx,
                records=records,
                dataset_name=dataset_name,
                extraction_mode=effective_mode,
                model_name=ws_cfg.get("ollama_model"),
                allow_overwrite=force_reingest,
                allow_content_updates=False,
                idempotency_key=idempotency_key,
            )
        res = ingest_records_batch(
            raw_records=records,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            dataset_name=dataset_name,
            extraction_mode=effective_mode,
            allow_overwrite=force_reingest,
            metrics=metrics,
            tenant_context=ctx,
            model_name=ws_cfg.get("ollama_model"),
            vector_store=services.vector_store,
            ai_gateway=services.ai_gateway,
        )
        return IngestResponse(**{k: v for k, v in res.items() if k in IngestResponse.model_fields})

    @r.post(
        "/ingest/records",
        response_model=IngestResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def ingest_records(
        request: IngestRecordsRequest,
        async_mode: bool = Query(default=False, description="Queue ingestion in background worker and return HTTP 202"),
        idempotency_key: str | None = Query(default=None),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        mode = (
            "heuristic"
            if not request.use_llm_extraction
            else (ws_cfg.get("extraction_mode") or settings.extraction_mode)
        )
        if async_mode:
            return _enqueue_async_ingest(
                services=services,
                prefix=prefix,
                ctx=ctx,
                records=request.records,
                dataset_name=request.source_dataset,
                extraction_mode=mode,
                model_name=ws_cfg.get("ollama_model"),
                allow_overwrite=False,
                allow_content_updates=True,
                idempotency_key=idempotency_key,
            )
        res = ingest_records_batch(
            raw_records=request.records,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            dataset_name=request.source_dataset,
            extraction_mode=mode,
            allow_content_updates=True,
            metrics=metrics,
            tenant_context=ctx,
            model_name=ws_cfg.get("ollama_model"),
            vector_store=services.vector_store,
            ai_gateway=services.ai_gateway,
        )
        return IngestResponse(**{k: v for k, v in res.items() if k in IngestResponse.model_fields})

    @r.post(
        "/ingest/upload",
        response_model=IngestResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    async def ingest_upload(
        file: UploadFile = File(...),
        extraction_mode: str | None = Query(default=None),
        async_mode: bool = Query(default=False, description="Queue upload ingestion in background worker and return HTTP 202"),
        idempotency_key: str | None = Query(default=None),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        if not file.filename or not file.filename.lower().endswith(".json"):
            raise HTTPException(status_code=400, detail="Only .json files are supported.")
        raw_bytes = await file.read()
        if len(raw_bytes) > 5 * 1024 * 1024:
            raise HTTPException(status_code=413, detail="Uploaded file exceeds 5MB limit.")
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

        if isinstance(parsed, dict):
            records = [parsed]
        elif isinstance(parsed, list):
            records = parsed
        else:
            raise HTTPException(status_code=400, detail="JSON root must be an object or an array of objects.")

        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        effective_mode = extraction_mode or ws_cfg.get("extraction_mode") or settings.extraction_mode
        if async_mode:
            return _enqueue_async_ingest(
                services=services,
                prefix=prefix,
                ctx=ctx,
                records=records,
                dataset_name=file.filename,
                extraction_mode=effective_mode,
                model_name=ws_cfg.get("ollama_model"),
                allow_overwrite=False,
                allow_content_updates=True,
                idempotency_key=idempotency_key,
            )
        res = ingest_records_batch(
            raw_records=records,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            dataset_name=file.filename,
            extraction_mode=effective_mode,
            allow_content_updates=True,
            metrics=metrics,
            tenant_context=ctx,
            model_name=ws_cfg.get("ollama_model"),
            vector_store=services.vector_store,
            ai_gateway=services.ai_gateway,
        )
        return IngestResponse(**{k: v for k, v in res.items() if k in IngestResponse.model_fields})

    @r.post(
        "/ingest/correction",
        response_model=CorrectionResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def ingest_correction(
        request: CorrectionRequest,
        async_mode: bool = Query(default=False),
        idempotency_key: str | None = Query(default=None),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        mode = (
            "heuristic"
            if not request.use_llm_extraction
            else (ws_cfg.get("extraction_mode") or settings.extraction_mode)
        )
        if async_mode:
            if services.job_store is None:
                raise HTTPException(status_code=503, detail="Background job store is unavailable.")
            target_src = graph_store.get_source_by_id(request.target_source_id, tenant_context=ctx)
            if not target_src:
                raise HTTPException(
                    status_code=404,
                    detail=f"Source record {request.target_source_id!r} not found.",
                )
            job, deduplicated = services.job_store.enqueue_job(
                job_type="bitemporal_correction",
                payload={
                    **request.model_dump(),
                    "extraction_mode": mode,
                    "model_name": ws_cfg.get("ollama_model"),
                },
                idempotency_key=idempotency_key,
                progress_total=1,
                tenant_context=ctx,
            )
            return JSONResponse(
                status_code=202,
                content=JobEnqueueResponse(
                    job_id=job["job_id"],
                    org_id=job["org_id"],
                    workspace_id=job["workspace_id"],
                    job_type=job["job_type"],
                    status=job["status"],
                    stage=job["stage"],
                    deduplicated=deduplicated,
                    poll_url=build_poll_url(prefix, job["job_id"], job["workspace_id"]),
                    correlation_id=job.get("correlation_id"),
                ).model_dump(),
            )
        try:
            res = execute_bitemporal_correction(
                target_source_id=request.target_source_id,
                text=request.text,
                correction_source_id=request.correction_source_id,
                correction_type=request.correction_type,
                timestamp=request.timestamp,
                valid_from=request.valid_from,
                valid_to=request.valid_to,
                close_target_valid_to=request.close_target_valid_to,
                reason=request.reason,
                author=request.author,
                extraction_mode=mode,
                model_name=ws_cfg.get("ollama_model"),
                ai_gateway=services.ai_gateway,
                graph_store=graph_store,
                ollama_manager=ollama_manager,
                vector_store=services.vector_store,
                tenant_context=ctx,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return CorrectionResponse(**res)

    @r.get("/ingest/history")
    def ingest_history(
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_HISTORY)),
        graph_store: GraphStore = Depends(get_graph_store),
    ) -> dict[str, Any]:
        analytics = graph_store.get_analytics(tenant_context=ctx)
        return {"runs": analytics["recent_ingestions"]}

    return r


router = create_ingestion_router("/api")
workspace_router = create_ingestion_router("/api/workspaces/{workspace_id}")
