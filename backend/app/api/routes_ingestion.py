from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile

from app.api.deps import get_graph_store, get_metrics, get_ollama_manager, get_services, require_permission
from app.auth import PERM_WS_INGESTION_HISTORY, PERM_WS_INGESTION_RUN, TenantContext
from app.config import settings
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_all_sample_records, load_sample_records
from app.models import IngestRecordsRequest, IngestResponse
from app.observability import MetricsRegistry
from app.security import rate_limiter
from app.services.container import ServiceContainer
from app.services.ingestion_service import ingest_records_batch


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
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> IngestResponse:
        records = load_all_sample_records() if include_all else load_sample_records()
        ws_cfg = (
            services.workspace_settings.get(tenant_context=ctx)
            if services.workspace_settings is not None
            else {}
        )
        effective_mode = extraction_mode or ws_cfg.get("extraction_mode") or settings.extraction_mode
        res = ingest_records_batch(
            raw_records=records,
            graph_store=graph_store,
            ollama_manager=ollama_manager,
            dataset_name="sample_enterprise_corpus" if include_all else "sample_core_records",
            extraction_mode=effective_mode,
            allow_overwrite=force_reingest,
            metrics=metrics,
            tenant_context=ctx,
            model_name=ws_cfg.get("ollama_model"),
        )
        return IngestResponse(**{k: v for k, v in res.items() if k in IngestResponse.model_fields})

    @r.post(
        "/ingest/records",
        response_model=IngestResponse,
        dependencies=[Depends(rate_limiter.check)],
    )
    def ingest_records(
        request: IngestRecordsRequest,
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> IngestResponse:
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
        ctx: TenantContext = Depends(require_permission(PERM_WS_INGESTION_RUN)),
        graph_store: GraphStore = Depends(get_graph_store),
        ollama_manager: OllamaClientManager = Depends(get_ollama_manager),
        metrics: MetricsRegistry = Depends(get_metrics),
        services: ServiceContainer = Depends(get_services),
    ) -> IngestResponse:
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
        )
        return IngestResponse(**{k: v for k, v in res.items() if k in IngestResponse.model_fields})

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
