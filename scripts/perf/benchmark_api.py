"""Controlled, read-only local API performance benchmark (PERF-07).

Supports two safe modes:
  1. --mode testclient (default): Runs bounded requests against FastAPI TestClient
     with isolated temporary storage (no external DBs or network touched).
  2. --mode live --base-url http://127.0.0.1:8000: Probes read-only endpoints on
     an explicitly specified local/staging backend.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return ordered[idx]


def _summarize(name: str, latencies_ms: list[float], errors: int, elapsed_s: float) -> dict[str, Any]:
    total = len(latencies_ms) + errors
    rps = total / elapsed_s if elapsed_s > 0 else 0.0
    return {
        "endpoint": name,
        "requests": total,
        "errors": errors,
        "error_rate_pct": round((errors / total) * 100.0, 2) if total else 0.0,
        "elapsed_s": round(elapsed_s, 3),
        "rps": round(rps, 2),
        "min_ms": round(min(latencies_ms), 2) if latencies_ms else 0.0,
        "avg_ms": round(statistics.mean(latencies_ms), 2) if latencies_ms else 0.0,
        "p50_ms": round(_percentile(latencies_ms, 50), 2),
        "p95_ms": round(_percentile(latencies_ms, 95), 2),
        "p99_ms": round(_percentile(latencies_ms, 99), 2),
        "max_ms": round(max(latencies_ms), 2) if latencies_ms else 0.0,
    }


def _run_testclient_bench(requests_per_endpoint: int, concurrency: int) -> dict[str, Any]:
    backend_dir = Path(__file__).resolve().parents[2] / "backend"
    sys.path.insert(0, str(backend_dir))

    with tempfile.TemporaryDirectory(prefix="cg-perf-") as tmpdir:
        os.environ["APP_ENV"] = "development"
        os.environ["AUTH_MODE"] = "dev_bypass"
        os.environ["IDENTITY_DATABASE_URL"] = f"sqlite:///{Path(tmpdir) / 'perf.db'}"
        os.environ["CHRONOGRAPH_STORAGE_DIR"] = str(Path(tmpdir) / "state")
        os.environ["WORKER_EMBEDDED_ENABLED"] = "false"

        from app.main import create_app
        from fastapi.testclient import TestClient

        app = create_app()
        endpoints = [
            ("GET /api/live", "/api/live"),
            ("GET /api/health", "/api/health"),
            ("GET /api/metrics?format=prometheus", "/api/metrics?format=prometheus"),
        ]
        results = []
        with TestClient(app) as client:
            for label, path in endpoints:
                # Warmup
                client.get(path)
                latencies_ms: list[float] = []
                errors = 0

                def _hit(_: int, target_path: str = path) -> tuple[float, bool]:
                    t0 = time.perf_counter()
                    resp = client.get(target_path)
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    return dt_ms, resp.status_code >= 400

                wall_start = time.perf_counter()
                with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                    for dt_ms, is_err in pool.map(_hit, range(requests_per_endpoint)):
                        if is_err:
                            errors += 1
                        else:
                            latencies_ms.append(dt_ms)
                wall_elapsed = time.perf_counter() - wall_start
                results.append(_summarize(label, latencies_ms, errors, wall_elapsed))

        return {
            "mode": "testclient",
            "concurrency": concurrency,
            "requests_per_endpoint": requests_per_endpoint,
            "results": results,
        }


def _run_live_bench(base_url: str, requests_per_endpoint: int, concurrency: int) -> dict[str, Any]:
    import httpx

    endpoints = [
        ("GET /api/live", "/api/live"),
        ("GET /api/health", "/api/health"),
        ("GET /api/ready?allow_demo=true", "/api/ready?allow_demo=true"),
    ]
    results = []
    with httpx.Client(base_url=base_url.rstrip("/"), timeout=10.0) as client:
        for label, path in endpoints:
            latencies_ms: list[float] = []
            errors = 0

            def _hit(_: int, target_path: str = path) -> tuple[float, bool]:
                t0 = time.perf_counter()
                try:
                    resp = client.get(target_path)
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    return dt_ms, resp.status_code >= 400
                except httpx.HTTPError:
                    return (time.perf_counter() - t0) * 1000.0, True

            wall_start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                for dt_ms, is_err in pool.map(_hit, range(requests_per_endpoint)):
                    if is_err:
                        errors += 1
                    else:
                        latencies_ms.append(dt_ms)
            wall_elapsed = time.perf_counter() - wall_start
            results.append(_summarize(label, latencies_ms, errors, wall_elapsed))

    return {
        "mode": "live",
        "base_url": base_url,
        "concurrency": concurrency,
        "requests_per_endpoint": requests_per_endpoint,
        "results": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="ChronoGraph bounded API benchmark (PERF-07)")
    parser.add_argument("--mode", choices=["testclient", "live"], default="testclient")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--requests", type=int, default=60)
    parser.add_argument("--concurrency", type=int, default=6)
    args = parser.parse_args()

    bounded_reqs = max(1, min(args.requests, 500))
    bounded_conc = max(1, min(args.concurrency, 32))

    if args.mode == "live":
        report = _run_live_bench(args.base_url, bounded_reqs, bounded_conc)
    else:
        report = _run_testclient_bench(bounded_reqs, bounded_conc)

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
