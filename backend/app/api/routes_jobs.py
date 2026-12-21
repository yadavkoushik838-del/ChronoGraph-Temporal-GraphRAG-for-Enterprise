from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from app.api.deps import get_job_store, get_services, require_permission
from app.auth import (
    PERM_WS_INGESTION_HISTORY,
    PERM_WS_INGESTION_RUN,
    TenantContext,
    enforce_default_workspace_data_plane,
)
from app.config import settings
from app.models import (
    AsyncIngestRequest,
    AsyncReindexRequest,
    JobEnqueueResponse,
    JobStatusDTO,
)
from app.security import rate_limiter
from app.services.container import ServiceContainer
from app.workers.store import BackgroundJobStore


def build_poll_url(prefix: str, job_id: str, workspace_id: str) -> str:
    if "{workspace_id}" in prefix:
        return f"/api/workspaces/{workspace_id}/jobs/{job_id}"
    return f"/api/jobs/{job_id}"


def create_jobs_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(prefix=prefix, tags=["background-jobs"])

    @r.post(
        "/jobs/ingest",
        status_code=202,
        response_model=JobEnqueueResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def enqueue_ingest_job(
        request: AsyncIngestRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        job_store: BackgroundJobStore = Depends(get_job_store),
        services: ServiceContainer = Depends(get_services),
    ) -> JobEnqueueResponse:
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
        job, deduplicated = job_store.enqueue_job(
            job_type="ingest_records",
            payload={
                "records": request.records,
                "dataset_name": request.source_dataset,
                "extraction_mode": mode,
                "model_name": ws_cfg.get("ollama_model"),
                "allow_content_updates": True,
            },
            idempotency_key=request.idempotency_key,
            max_attempts=request.max_attempts,
            progress_total=len(request.records),
            tenant_context=ctx,
        )
        return JobEnqueueResponse(
            job_id=job["job_id"],
            org_id=job["org_id"],
            workspace_id=job["workspace_id"],
            job_type=job["job_type"],
            status=job["status"],
            stage=job["stage"],
            deduplicated=deduplicated,
            poll_url=build_poll_url(prefix, job["job_id"], job["workspace_id"]),
            correlation_id=job.get("correlation_id"),
        )

    @r.post(
        "/jobs/reindex-embeddings",
        status_code=202,
        response_model=JobEnqueueResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def enqueue_reindex_embeddings_job(
        request: AsyncReindexRequest | None = None,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        job_store: BackgroundJobStore = Depends(get_job_store),
    ) -> JobEnqueueResponse:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        req = request or AsyncReindexRequest()
        job, deduplicated = job_store.enqueue_job(
            job_type="reindex_embeddings",
            payload={"source_ids": req.source_ids},
            idempotency_key=req.idempotency_key,
            max_attempts=req.max_attempts,
            progress_total=len(req.source_ids),
            tenant_context=ctx,
        )
        return JobEnqueueResponse(
            job_id=job["job_id"],
            org_id=job["org_id"],
            workspace_id=job["workspace_id"],
            job_type=job["job_type"],
            status=job["status"],
            stage=job["stage"],
            deduplicated=deduplicated,
            poll_url=build_poll_url(prefix, job["job_id"], job["workspace_id"]),
            correlation_id=job.get("correlation_id"),
        )

    @r.get("/jobs")
    def list_jobs(
        status: str | None = Query(default=None),
        job_type: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_HISTORY)),
        job_store: BackgroundJobStore = Depends(get_job_store),
    ) -> dict[str, object]:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        jobs = job_store.list_jobs(
            status=status,
            job_type=job_type,
            limit=limit,
            tenant_context=ctx,
        )
        return {"jobs": jobs, "total": len(jobs)}

    @r.get("/jobs/{job_id}", response_model=JobStatusDTO)
    def get_job(
        job_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_HISTORY)),
        job_store: BackgroundJobStore = Depends(get_job_store),
    ) -> JobStatusDTO:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        job = job_store.get_job(job_id, tenant_context=ctx, include_attempts=True)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found.")
        return JobStatusDTO(**job)

    @r.post("/jobs/{job_id}/retry", response_model=JobStatusDTO)
    def retry_job(
        job_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        job_store: BackgroundJobStore = Depends(get_job_store),
    ) -> JobStatusDTO:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        job = job_store.retry_job(job_id, tenant_context=ctx)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found.")
        return JobStatusDTO(**job)

    @r.post("/jobs/{job_id}/cancel", response_model=JobStatusDTO)
    def cancel_job(
        job_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        job_store: BackgroundJobStore = Depends(get_job_store),
    ) -> JobStatusDTO:
        enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)
        job = job_store.cancel_job(job_id, tenant_context=ctx)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found.")
        return JobStatusDTO(**job)

    return r


router = create_jobs_router("/api")
workspace_router = create_jobs_router("/api/workspaces/{workspace_id}")
