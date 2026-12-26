# ChronoGraph — Phase 3.7B: Live Observability & Alerting Validation

**Repository:** `https://github.com/yadavkoushik838-del/ChronoGraph-Temporal-GraphRAG-for-Enterprise`
**Branch:** `main`
**Baseline Commit:** `5e53d5ae770f4f9953f005630f4d77418bb85f8d`
**Isolation Guarantee:** Executed strictly on dedicated network `chronograph-obs-37b` with disposable containers (`cg-obs-prom`, `cg-obs-am`, `cg-obs-grafana`, `cg-obs-backend`, `cg-obs-webhook`). All 9 pre-existing `medicore-*` and `chronograph-*` containers/volumes remained untouched and healthy.

---

## 1. Static Config Validation (`promtool` & `amtool`)

| Tool & Command | Result |
|---|---|
| `promtool check config /etc/prometheus/prometheus.yml` | **`SUCCESS`** — 1 rule file found, valid syntax |
| `promtool check rules /etc/prometheus/alerts.yml` | **`SUCCESS`** — **7 rules** found |
| `amtool check-config /etc/alertmanager/alertmanager.yml` | **`SUCCESS`** — global config, route, 0 inhibit rules, 1 receiver |

---

## 2. Live Stack Validation

### Prometheus (`prom/prometheus:v2.55.1`, `127.0.0.1:9091`)
- **Bearer-token authenticated scraping:** Enabled `authorization: { type: Bearer, credentials_file: /run/secrets/metrics_token }` matching `cg-obs-backend` (`AUTH_MODE=legacy_api_key`).
- **Active targets:**
  - `chronograph-backend` (`http://backend:8000/api/metrics?format=prometheus`): **`up`**
  - `prometheus` (`http://localhost:9090/metrics`): **`up`**
  - `alertmanager` (`http://alertmanager:9093/metrics`): **`up`**
- **Metric query sample:** `chronograph_database_available` returned `1` result (`val = 1`).
- **Loaded alert rules (`7/7` `health: ok`):**
  1. `ChronoGraphBackendDown` (`inactive`, `ok`)
  2. `ChronoGraphDatabaseUnavailable` (`inactive`, `ok`)
  3. `ChronoGraphGraphUnavailable` (`pending` → **`firing`**, `ok` — expected because Neo4j was omitted from the minimal obs-only network)
  4. `ChronoGraphHighHttp5xxRate` (`inactive`, `ok`)
  5. `ChronoGraphHighQueryLatencyP95` (`inactive`, `ok`)
  6. `ChronoGraphConnectorFailuresDetected` (`inactive`, `ok`)
  7. `ChronoGraphAIQuotaRejectionsHigh` (`inactive`, `ok`)

### Grafana (`grafana/grafana:11.3.1`, `127.0.0.1:3003`)
- **Auth enforcement:** Unauthenticated `GET /api/dashboards/uid/chronograph-overview` returned **`401 Unauthorized`** (`GF_AUTH_ANONYMOUS_ENABLED=false`).
- **Datasource provisioning:** `Prometheus(Prometheus)` active and healthy.
- **Datasource proxy query:** `GET /api/datasources/proxy/uid/Prometheus/api/v1/query?query=chronograph_database_available` returned **`status: success`, `1` result**.
- **Dashboard `chronograph-overview` (`8/8` panels verified):**
  1. `stat` — PostgreSQL Available
  2. `stat` — Neo4j Graph Available
  3. `stat` — Ollama Ready
  4. `stat` — In-Flight Requests
  5. `timeseries` — HTTP Request Rate (req/s)
  6. `timeseries` — HTTP Request Latency p95 (s)
  7. `timeseries` — GraphRAG Query Latency p95 (s)
  8. `timeseries` — AI Gateway Requests & Failures

### Alertmanager (`prom/alertmanager:v0.27.0`, `127.0.0.1:9094`) & Local Webhook
No external notifications were sent. Alertmanager routed to an isolated `local-test-webhook` receiver (`http://webhook:9999/alerts`). **Two end-to-end deliveries verified:**
1. **Real Prometheus rule firing:** `ChronoGraphGraphUnavailable` (`severity: warning`, `component: neo4j`, `status: firing`) evaluated naturally from `chronograph_graph_available == 0` for `> 2m` and delivered JSON to `cg-obs-webhook`.
2. **Controlled synthetic alert:** `ChronoGraphSyntheticTestAlert` posted via `POST /api/v2/alerts` and delivered JSON (`status: firing`) to `cg-obs-webhook`.

---

## 3. Resource Usage Snapshot (`docker stats --no-stream`)

| Container | CPU % | Memory Usage / Limit | Memory % |
|---|---:|---:|---:|
| `cg-obs-prom` | `2.35%` | `119.2MiB / 512MiB` | `23.29%` |
| `cg-obs-am` | `0.22%` | `38.91MiB / 128MiB` | `30.40%` |
| `cg-obs-grafana` | `0.33%` | `124.4MiB / 512MiB` | `24.29%` |
| `cg-obs-backend` | `0.22%` | `206.3MiB / 512MiB` | `40.29%` |
| `cg-obs-webhook` | `0.02%` | `13.18MiB / 7.594GiB` | `0.17%` |

---

## 4. Isolated Teardown & Remaining Prerequisites

- Removed `cg-obs-grafana`, `cg-obs-prom`, `cg-obs-am`, `cg-obs-backend`, `cg-obs-webhook`, network `chronograph-obs-37b`, and temporary config/token directory.
- Verified all 9 original `medicore-*` and `chronograph-*` containers remain running and healthy.
- **Production cutover items (Phase 3.7C, not started):** mount real Prometheus bearer-token secret file, inject real Alertmanager notification receivers (Slack/PagerDuty/SMTP), and attach TLS ingress via `docker-compose.tls.yml`.
