from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse

from app.api.deps import (
    get_ai_gateway,
    get_evaluation_store,
    get_graph_store,
    get_services,
    require_permission,
)
from app.api.routes_jobs import build_poll_url
from app.auth import (
    PERM_WS_ANALYTICS_READ,
    PERM_WS_INVESTIGATION_CREATE,
    TenantContext,
    enforce_default_workspace_data_plane,
)
from app.config import settings
from app.evaluation import EvaluationRunner, EvaluationStore, get_dataset_catalog
from app.graph.neo4j_store import GraphStore
from app.models import EvaluationRunRequest, JobEnqueueResponse
from app.security import rate_limiter
from app.services.container import ServiceContainer


def create_evaluations_router(prefix: str = "/api") -> APIRouter:
    r = APIRouter(
        prefix=prefix,
        tags=["evaluations"],
    )

    @r.get("/evaluations/datasets")
    def list_evaluation_datasets(
        _ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
    ) -> dict[str, Any]:
        datasets = get_dataset_catalog()
        return {"datasets": datasets, "total": len(datasets)}

    @r.get("/evaluations")
    def list_evaluation_runs(
        dataset_name: str | None = Query(default=None),
        limit: int = Query(default=25, ge=1, le=100),
        ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
        eval_store: EvaluationStore = Depends(get_evaluation_store),
    ) -> dict[str, Any]:
        runs = eval_store.list_runs(
            dataset_name=dataset_name,
            limit=limit,
            tenant_context=ctx,
        )
        return {"runs": runs, "total": len(runs)}

    @r.get("/evaluations/{eval_run_id}")
    def get_evaluation_run(
        eval_run_id: str,
        ctx: TenantContext = Depends(require_permission(PERM_WS_ANALYTICS_READ)),
        eval_store: EvaluationStore = Depends(get_evaluation_store),
    ) -> dict[str, Any]:
        run = eval_store.get_run(eval_run_id, tenant_context=ctx)
        if not run:
            raise HTTPException(status_code=404, detail=f"Evaluation run '{eval_run_id}' not found.")
        return run

    @r.post(
        "/evaluations/run",
        dependencies=[Depends(rate_limiter.check)],
    )
    def run_evaluation(
        request: EvaluationRunRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INVESTIGATION_CREATE)),
        eval_store: EvaluationStore = Depends(get_evaluation_store),
        graph_store: GraphStore = Depends(get_graph_store),
        ai_gateway: Any = Depends(get_ai_gateway),
        services: ServiceContainer = Depends(get_services),
    ) -> Any:
        if request.use_active_graph:
            enforce_default_workspace_data_plane(ctx, default_workspace_id=settings.default_workspace_id)

        known = {d["dataset_name"] for d in get_dataset_catalog()}
        if request.dataset_name not in known:
            raise HTTPException(
                status_code=404,
                detail=f"Evaluation dataset '{request.dataset_name}' not found.",
            )

        if request.async_mode:
            if services.job_store is None:
                raise HTTPException(status_code=503, detail="Background job store is unavailable.")
            job, deduplicated = services.job_store.enqueue_job(
                job_type="run_evaluation",
                payload=request.model_dump(),
                idempotency_key=request.idempotency_key,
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

        runner = EvaluationRunner(
            eval_store=eval_store,
            ai_gateway=ai_gateway,
        )
        return runner.run_evaluation(
            dataset_name=request.dataset_name,
            retrieval_mode=request.retrieval_mode,
            synthesis_mode=request.synthesis_mode,
            provider=request.provider,
            model=request.model,
            use_active_graph=request.use_active_graph,
            graph_store=graph_store if request.use_active_graph else None,
            vector_store=services.vector_store if request.use_active_graph else None,
            tenant_context=ctx,
            persist=True,
        )

    return r


router = create_evaluations_router("/api")
workspace_router = create_evaluations_router("/api/workspaces/{workspace_id}")
