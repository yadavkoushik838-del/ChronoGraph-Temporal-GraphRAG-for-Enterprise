from __future__ import annotations

from app.evaluation.metrics import (
    aggregate_evaluation_metrics,
    check_chronological_order,
    check_citation_precision,
    compute_precision_recall_mrr,
    evaluate_case_output,
)
from app.evaluation.runner import EvaluationRunner, get_dataset_catalog, load_eval_dataset
from app.evaluation.store import EvaluationStore

__all__ = [
    "EvaluationRunner",
    "EvaluationStore",
    "aggregate_evaluation_metrics",
    "check_chronological_order",
    "check_citation_precision",
    "compute_precision_recall_mrr",
    "evaluate_case_output",
    "get_dataset_catalog",
    "load_eval_dataset",
]
