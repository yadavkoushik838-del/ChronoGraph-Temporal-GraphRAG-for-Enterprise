from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.config import DATA_DIR


def load_json_records(path: Path, mark_synthetic: bool = False) -> list[dict[str, Any]]:
    if not path.exists():
        raise FileNotFoundError(f"Dataset file not found: {path}")
    with path.open(encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, list):
        raise ValueError(f"Dataset at {path} must be a JSON array of records.")
    if mark_synthetic:
        for item in data:
            if isinstance(item, dict) and "synthetic" not in item:
                item["synthetic"] = True
    return data


def load_sample_records() -> list[dict[str, Any]]:
    """Load primary sample historical records (clearly marked synthetic)."""
    path = Path(DATA_DIR) / "sample_records.json"
    return load_json_records(path, mark_synthetic=True)


def load_all_sample_records() -> list[dict[str, Any]]:
    """Load primary sample records plus specialized Slack, GitHub, and Jira synthetic datasets."""
    data_root = Path(DATA_DIR)
    combined: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    candidate_files = [data_root / "sample_records.json"]
    samples_dir = data_root / "samples"
    if samples_dir.exists():
        candidate_files.extend(sorted(samples_dir.glob("*.json")))

    for file_path in candidate_files:
        if not file_path.exists():
            continue
        for record in load_json_records(file_path, mark_synthetic=True):
            rid = str(record.get("id") or "")
            if rid and rid in seen_ids:
                continue
            if rid:
                seen_ids.add(rid)
            combined.append(record)

    return combined
