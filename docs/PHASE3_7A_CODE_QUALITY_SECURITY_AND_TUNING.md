# ChronoGraph — Phase 3.7A: Code Quality, Security Triage & Operational Tuning

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `0f111aebe3f2fced3a9ce49d8d16270f45b8aff5`
**Artifact Source Triaged:** GitHub Actions `Supply-Chain Security Scan` run `51961164226` (all 4 artifacts downloaded and parsed).

---

## 1. Security Artifact Triage (Exact Counts)

| Scan / Artifact | Total HIGH/CRITICAL | Breakdown | Exploitability & Disposition |
|---|---:|---|---|
| **`trivy-fs-reports`** (`6,018` B) | **`0`** | `0` HIGH, `0` CRITICAL | **Clean.** Promoted to **blocking `CRITICAL` gate** (`exit-code: "1"`) in `.github/workflows/security.yml`. |
| **`pip-audit-report`** (`2,302` B) | **`1`** dep | `pillow==13.0.0` (`CVE-2026-137940`) | Transitive via `llama-index-core` (not directly imported or used for image processing in ChronoGraph). Track upstream `pillow` / `llama-index-core` patch. |
| **`trivy-backend-image-report`** (`49,899` B) | **`1`** | `setuptools` (`CVE-2025-47273`, HIGH, fixed in `78.1.1`) | Base-image (`python:3.11-slim`) bundled wheel; `backend/.venv` already has `setuptools==84.2.1`. Update base image digest / rebuild in next container refresh. |
| **`trivy-frontend-image-report`** (`65,910` B) | **`40`** | **`39` HIGH, `1` CRITICAL** (`cross-spawn@7.0.6`, `CVE-2026-137199`, fixed in `7.1.0`) | Mostly Node base-image CLI (`tar` x22, `pacote` x2, `brace-expansion` x5, `cross-spawn` x3, `sigstore` x1, `http-cache-semantics` x1, `ip-address` x1, `picomatch` x1), Alpine (`busybox` x2, `ssl_client` x1), and dev-only `parse5` x1. Caused in part by `frontend/Dockerfile` copying full `node_modules` (including dev deps & bundled `npm@10.9.9`) into the runtime image. |

### Frontend `npm audit` Status (Dev vs Production)
- **Production-bundled dependencies:** `0` PostCSS advisories (resolved in Phase 3.6H via `next@16.5.3` → `postcss@8.5.23`).
- **Dev/test-only dependencies:** `4` High rollup entries stemming from single root advisory `GHSA-wp8c-jm64-5g84` (`parse5@7.3.0` via `jest-environment-jsdom@29.7.0` / `jsdom`). Even `jest-environment-jsdom@30.4.1` still pins `jsdom@^26.1.0`. Never bundled into `.next/`. **No forced overrides applied.**

### CI Security Gate Change
- Updated [`.github/workflows/security.yml`](../.github/workflows/security.yml) to add a **blocking `CRITICAL` gate (`exit-code: "1"`, `ignore-unfixed: true`)** on `trivy-filesystem`.
- Kept `trivy-container-images` and `pip-audit` in advisory JSON-upload mode until `node:22-alpine` runtime slimming (`npm prune --omit=dev` / upgraded `npm`) and upstream `pillow` fix are scheduled.

---

## 2. ESLint React Compiler Warnings Review (13 Warnings)

All 13 warnings come from two new React 19 Compiler rules introduced in `eslint-config-next@16.5.3`:
- **`react-hooks/purity` (1 warning):** `frontend/components/ChatView.tsx:211` (`id: \`user-${Date.now()}\``). Inspected directly: it is inside the async event handler `sendQuestion()`, **not** during React render. False positive; kept as `"warn"` rather than introducing unnecessary code churn.
- **`react-hooks/set-state-in-effect` (12 warnings):** Standard data-fetching and prop-sync `useEffect` hooks across `app/page.tsx`, `AnalyticsView.tsx`, `ChatView.tsx`, `EvaluationsAIView.tsx`, `GraphView.tsx`, `InvestigationsView.tsx`, `SourcesView.tsx`, and `TimelineView.tsx`. Because all 12 preserve existing AbortController/cancellation behavior and pass Jest + production builds cleanly, they are **deferred from mechanical rewriting** to avoid introducing subtle race conditions during a hardening phase.
- **No frontend files modified** in Phase 3.7A; `npm run lint` remains `0 errors, 13 warnings`, `typecheck` `0`, Jest `12/12`, `next build` `0`.

---

## 3. Operational Tuning

### Airflow Scheduler Memory Limit
- **Finding:** `chronograph-airflow-scheduler` reached **`858.2MiB / 1GiB` (`83.81%`)** in Phase 3.6F.
- **Change:** Updated `docker-compose.yml` (`airflow-scheduler`) from hardcoded `mem_limit: 1g` to configurable **`mem_limit: ${AIRFLOW_SCHEDULER_MEM_LIMIT:-1536m}`** (`airflow-init` and `airflow-webserver` kept at `1g`).
- **Recommendation:** Production hosts running parallel DAGs should set `AIRFLOW_SCHEDULER_MEM_LIMIT=2g`.

### Uvicorn Multi-Worker Configuration (Documented Default)
- `backend/Dockerfile` keeps default single-process `uvicorn app.main:app --host 0.0.0.0 --port 8000 --timeout-graceful-shutdown 15` so embedded background workers (`WORKER_EMBEDDED_ENABLED=true`) never run duplicate loops in dev/single-node Compose.
- **Production recommendation:** When scaling horizontally or with `WORKER_EMBEDDED_ENABLED=false` + dedicated worker container, run `uvicorn ... --workers 2` (or `4` based on CPU cores) and `--proxy-headers --forwarded-allow-ips="*"` behind Caddy.

---

## 4. Verification Results

- **Docker Compose validation:** `docker compose -f docker-compose.yml -f docker-compose.tls.yml -f docker-compose.observability.yml --profile with-airflow --profile with-tls --profile with-observability config --quiet` — **exit code `0`**.
- **Backend tests:** `pytest tests/test_phase3_6e_hardening.py tests/test_docker_config.py -q` — **`6 passed in 0.50s`**.
- **Running containers:** Zero `medicore-*` or existing `chronograph-*` containers modified or restarted.

---

## 5. Remaining Risks & Next Milestones

1. **Frontend runtime image bloat (`trivy-frontend-image-report`):** Follow-up Dockerfile hardening (`npm ci --omit=dev` or Next.js standalone output in runner stage) will eliminate dev-only Node findings including `parse5` and most `tar`/`cross-spawn` entries.
2. **Transitive `pillow==13.0.0` (`CVE-2026-137940`)** & base-image `setuptools` (`CVE-2025-47273`): Re-verify upon upstream patch releases.
3. **Phase 3.7B (not started):** Live Prometheus/Alertmanager/Grafana validation when ready to pull observability images.
