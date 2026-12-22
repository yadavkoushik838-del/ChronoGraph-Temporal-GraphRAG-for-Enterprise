from __future__ import annotations

import argparse
import json
from pathlib import Path

from app.evaluation.runner import EvaluationRunner


def main() -> int:
    parser = argparse.ArgumentParser(description="Run reproducible ChronoGraph GraphRAG evaluations.")
    parser.add_argument("--dataset", default="chronograph_core_forensics_v1", help="Dataset name under backend/evals/datasets")
    parser.add_argument("--retrieval-mode", default="hybrid", choices=["hybrid", "graph", "vector"])
    parser.add_argument("--synthesis-mode", default="heuristic", choices=["heuristic", "auto", "ollama", "openai_compatible"])
    parser.add_argument("--out", default="", help="Optional output JSON report path")
    args = parser.parse_args()

    runner = EvaluationRunner()
    report = runner.run_evaluation(
        dataset_name=args.dataset,
        retrieval_mode=args.retrieval_mode,
        synthesis_mode=args.synthesis_mode,
        persist=False,
    )
    rendered = json.dumps(report, indent=2)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
