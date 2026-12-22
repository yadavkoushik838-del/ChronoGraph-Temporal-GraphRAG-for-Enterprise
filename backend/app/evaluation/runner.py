from __future__ import annotations

import json
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.auth.context import (
    TenantContext,
    compute_acl_scope_hash,
    get_current_tenant_context,
    tenant_context_scope,
)
from app.auth.rbac import PERM_WS_QUERY_EXECUTE, ROLE_ANALYST, ROLE_ORG_MEMBER, log_tenant_event
from app.config import settings
from app.evaluation.metrics import aggregate_evaluation_metrics, evaluate_case_output
from app.evaluation.store import EvaluationStore
from app.graph.neo4j_store import GraphStore
from app.ingestion.loader import load_sample_records
from app.models import QueryRequest
from app.retrieval.embeddings import SemanticVectorEmbedder, VectorIndexStore
from app.retrieval.temporal import retrieve_temporal_context
from app.services.ingestion_service import execute_bitemporal_correction, ingest_records_batch
from app.temporal_rag.answer import synthesize_answer

_BACKEND_DIR = Path(__file__).resolve().parents[2]
_DATASETS_DIR = _BACKEND_DIR / "evals" / "datasets"


def get_dataset_catalog() -> list[dict[str, Any]]:
    """Return metadata about available reproducible evaluation datasets."""
    if not _DATASETS_DIR.exists():
        return []
    catalog: list[dict[str, Any]] = []
    for path in sorted(_DATASETS_DIR.glob("*.json")):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        catalog.append(
            {
                "dataset_name": payload.get("dataset_name") or path.stem,
                "dataset_version": payload.get("dataset_version") or "1.0.0",
                "description": payload.get("description") or "",
                "case_count": len(payload.get("cases") or []),
                "record_count": len(payload.get("records") or []),
                "uses_sample_corpus": bool(payload.get("use_sample_records")),
                "file": path.name,
            }
        )
    return catalog


def load_eval_dataset(dataset_name: str) -> dict[str, Any]:
    clean = (dataset_name or "").strip().replace("\\", "/")
    if not clean or "/" in clean or ".." in clean:
        raise ValueError(f"Invalid dataset_name: {dataset_name!r}")
    candidate = _DATASETS_DIR / (clean if clean.endswith(".json") else f"{clean}.json")
    if not candidate.exists():
        raise KeyError(f"Evaluation dataset {dataset_name!r} not found.")
    return json.loads(candidate.read_text(encoding="utf-8"))


class EvaluationRunner:
    """Executes reproducible end-to-end Temporal GraphRAG evaluations and persists measured reports."""

    def __init__(
        self,
        *,
        eval_store: EvaluationStore | None = None,
        ai_gateway: Any | None = None,
    ) -> None:
        self.eval_store = eval_store
        self.ai_gateway = ai_gateway

    def run_evaluation(
        self,
        *,
        dataset_name: str = "chronograph_core_forensics_v1",
        retrieval_mode: str = "hybrid",
        synthesis_mode: str = "heuristic",
        provider: str | None = None,
        model: str | None = None,
        graph_store: Any | None = None,
        vector_store: Any | None = None,
        use_active_graph: bool = False,
        persist: bool = True,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        ctx = tenant_context or get_current_tenant_context()
        dataset = load_eval_dataset(dataset_name)
        cases = list(dataset.get("cases") or [])
        run_started = time.perf_counter()
        eval_run_id = f"eval-{uuid.uuid4().hex[:12]}"
        created_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        with tempfile.TemporaryDirectory() as tmpdir:
            temp_graph: GraphStore | None = None
            temp_vec: VectorIndexStore | None = None
            active_graph = graph_store
            active_vec = vector_store

            try:
                if not use_active_graph or active_graph is None:
                    # Isolate eval corpus cleanly in a fresh ephemeral graph + vector index
                    temp_graph = GraphStore(
                        uri="bolt://127.0.0.1:59999",
                        storage_dir=str(Path(tmpdir) / "eval_graph"),
                    )
                    db_path = (Path(tmpdir) / "eval_vec.db").resolve()
                    temp_vec = VectorIndexStore(
                        database_url=f"sqlite:///{db_path.as_posix()}",
                        default_org_id=ctx.org_id if ctx else settings.default_org_id,
                        default_workspace_id=ctx.workspace_id if ctx else settings.default_workspace_id,
                        app_env="test",
                        embedder=SemanticVectorEmbedder(),
                    )
                    active_graph = temp_graph
                    active_vec = temp_vec

                    raw_records = (
                        load_sample_records()
                        if dataset.get("use_sample_records")
                        else list(dataset.get("records") or [])
                    )
                    eval_perms = frozenset({PERM_WS_QUERY_EXECUTE})
                    eval_ctx = TenantContext(
                        org_id=settings.default_org_id,
                        workspace_id=settings.default_workspace_id,
                        principal_id="eval-runner",
                        principal_type="service_account",
                        org_role=ROLE_ORG_MEMBER,
                        ws_role=ROLE_ANALYST,
                        permissions=eval_perms,
                        correlation_id=f"eval-{eval_run_id}",
                        acl_scope_hash=compute_acl_scope_hash(
                            org_id=settings.default_org_id,
                            workspace_id=settings.default_workspace_id,
                            principal_id="eval-runner",
                            ws_role=ROLE_ANALYST,
                            permissions=eval_perms,
                        ),
                    )
                    with tenant_context_scope(eval_ctx):
                        if raw_records:
                            ingest_records_batch(
                                raw_records,
                                graph_store=active_graph,
                                vector_store=active_vec,
                                dataset_name=f"eval_{dataset_name}",
                                extraction_mode="heuristic",
                                tenant_context=eval_ctx,
                            )
                        tx_before_corrections: str | None = None
                        for idx_c, corr in enumerate(dataset.get("corrections") or []):
                            if idx_c == 0 and corr.get("capture_tx_before"):
                                from app.ingestion.normalizer import next_transaction_timestamp

                                tx_before_corrections = next_transaction_timestamp()
                            execute_bitemporal_correction(
                                target_source_id=str(corr["target_source_id"]),
                                correction_source_id=str(corr["correction_source_id"]),
                                correction_type=str(corr.get("correction_type") or "amendment"),
                                timestamp=corr.get("timestamp"),
                                valid_from=corr.get("valid_from"),
                                valid_to=corr.get("valid_to"),
                                close_target_valid_to=corr.get("close_target_valid_to"),
                                reason=str(corr.get("reason") or "Eval benchmark correction"),
                                author=corr.get("author"),
                                text=str(corr["text"]),
                                extraction_mode="heuristic",
                                graph_store=active_graph,
                                vector_store=active_vec,
                                tenant_context=eval_ctx,
                            )
                    query_ctx = eval_ctx
                else:
                    tx_before_corrections = None
                    query_ctx = ctx

                case_results: list[dict[str, Any]] = []
                with tenant_context_scope(query_ctx):
                    for raw_case in cases:
                        case = dict(raw_case)
                        tx_as_of = case.get("tx_as_of")
                        if case.get("use_tx_before_corrections") and tx_before_corrections:
                            tx_as_of = tx_before_corrections

                        req = QueryRequest(
                            question=str(case["question"]),
                            as_of=case.get("as_of"),
                            valid_at=case.get("valid_at"),
                            tx_as_of=tx_as_of,
                            include_history=bool(case.get("include_history", False)),
                            retrieval_mode=retrieval_mode,  # type: ignore[arg-type]
                            start_date=case.get("start_date"),
                            end_date=case.get("end_date"),
                            limit=int(case.get("limit") or 20),
                            provider=provider,
                        )
                        t0 = time.perf_counter()
                        ret = retrieve_temporal_context(
                            req,
                            active_graph,
                            tenant_context=query_ctx,
                            vector_store=active_vec,
                        )
                        t_ret = (time.perf_counter() - t0) * 1000.0

                        t1 = time.perf_counter()
                        syn = synthesize_answer(
                            question=req.question,
                            evidence=ret["evidence"],
                            subgraph=ret["subgraph"],
                            query_plan=ret["query_plan"],
                            mode=synthesis_mode,
                            model_name=model,
                            conflicts=ret.get("conflicts"),
                            ai_gateway=self.ai_gateway if synthesis_mode != "heuristic" else None,
                            provider=provider,
                        )
                        t_syn = (time.perf_counter() - t1) * 1000.0
                        total_ms = (time.perf_counter() - t0) * 1000.0
                        case_results.append(
                            evaluate_case_output(
                                case,
                                retrieval=ret,
                                synthesis=syn,
                                retrieval_ms=t_ret,
                                synthesis_ms=t_syn,
                                total_ms=total_ms,
                            )
                        )
            finally:
                if temp_vec is not None:
                    temp_vec.close()
                if temp_graph is not None:
                    temp_graph.close()

        metrics = aggregate_evaluation_metrics(case_results)
        duration_ms = round((time.perf_counter() - run_started) * 1000.0, 2)
        report: dict[str, Any] = {
            "eval_run_id": eval_run_id,
            "dataset_name": dataset.get("dataset_name") or dataset_name,
            "dataset_version": dataset.get("dataset_version") or "1.0.0",
            "retrieval_mode": retrieval_mode,
            "synthesis_mode": synthesis_mode,
            "provider": provider or ("heuristic" if synthesis_mode == "heuristic" else settings.ai_default_provider),
            "model": model,
            "case_count": metrics["case_count"],
            "passed_count": metrics["passed_count"],
            "metrics": metrics,
            "results": case_results,
            "duration_ms": duration_ms,
            "created_at": created_at,
        }

        if persist and self.eval_store is not None:
            saved = self.eval_store.save_run(report, tenant_context=ctx)
            log_tenant_event(
                action="evaluation.run.completed",
                decision="allow",
                tenant_context=ctx,
                permission=PERM_WS_QUERY_EXECUTE,
                reason=f"Evaluated {dataset_name}: {metrics['passed_count']}/{metrics['case_count']} passed ({saved['eval_run_id']})",
            )
            return saved
        return report
