# ChronoGraph — Phase 3.7A.1: Runtime Image Security Remediation

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `5f8315ce3eec49f2ac7616287f8360ecd470c907`

---

## 1. Root Cause Analysis

### Frontend Image (`trivy-frontend-image-report`: 39 HIGH, 1 CRITICAL)
The previous `frontend/Dockerfile` copied the **entire** `/app/node_modules` directory (all dev/test dependencies including `jest`, `jsdom`, `parse5`) into the `runner` stage and started the server via `CMD ["npm", "run", "start"]`, which kept `node:22-alpine`'s bundled `npm`/`npx`/`corepack` packages (`tar`, `cross-spawn`, `pacote`, `brace-expansion`, `sigstore`, etc.) inside the production image.

### Backend Image (`trivy-backend-image-report`: 1 HIGH; `pip-audit`: 1 dep)
- Verified live inside `chronograph-backend:staging-2f91f66`: **`setuptools==84.2.1`**, **`pillow==13.0.0`**.
- `setuptools` (`CVE-2025-47273`, fixed in `78.1.1`) in Trivy comes from the base `python:3.11-slim` image metadata/bundled wheel rather than ChronoGraph's installed `setuptools==84.2.1`.
- `pillow==13.0.0` (`CVE-2026-137940`) is a transitive dependency of `llama-index-core`; ChronoGraph does not directly import or expose Pillow image parsing. No breaking upgrade was forced.

---

## 2. Changes Made

- **[`frontend/next.config.ts`](../frontend/next.config.ts):** Enabled `output: 'standalone'` while preserving `poweredByHeader: false` and all security headers.
- **[`frontend/Dockerfile`](../frontend/Dockerfile):**
  - Switched `runner` stage to copy only `/app/.next/standalone` and `/app/.next/static`.
  - Runs `apk upgrade --no-cache` in `runner` (upgraded `busybox`, `busybox-binsh`, and `ssl_client` to `1.38.0-r13`).
  - Removed unused `/usr/local/lib/node_modules/npm`, `/usr/local/lib/node_modules/corepack`, and `/usr/local/bin/{npm,npx,corepack}` from the runtime image.
  - Replaced `CMD ["npm", "run", "start"]` with `CMD ["node", "server.js"]` running as non-root `chronograph` (`uid=101`).

---

## 3. Local Build & Smoke-Test Verification

| Check | Before (`staging-2f91f66`) | After (`standalone-37a1`) |
|---|---|---|
| Image size | **`1.23 GB`** | **`331 MB`** (**-73%**) |
| Layer export time | `76.9s` | `6.5s` |
| HTTP smoke test (`GET /`) | `200 OK` | **`200 OK`** |
| Security headers (CSP, nosniff, DENY, Referrer, Permissions, no `X-Powered-By`) | Present | **All present** |
| Bundled `npm` / `npx` / `corepack` | Present | **Removed (`NPM_REMOVED`)** |
| Dev-only `parse5` in runtime `node_modules` | Present | **Absent (`PARSE5_ABSENT`)** |
| Runtime user | `chronograph` (non-root) | **`uid=101(chronograph)`** |

*Running `medicore-*` and existing `chronograph-*` containers/volumes were not modified.*

---

## 4. CI Re-Scan Verification

Updated Trivy container scan counts will be recorded from the GitHub Actions `Supply-Chain Security Scan` run triggered by this commit.
