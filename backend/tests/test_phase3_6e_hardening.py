"""Validation tests for Phase 3.6E: Reverse Proxy TLS, Frontend Security, Observability & Supply-Chain CI."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_caddy_tls_override_and_caddyfile():
    caddyfile = (REPO_ROOT / "docker" / "caddy" / "Caddyfile").read_text(encoding="utf-8")
    assert "Strict-Transport-Security" in caddyfile
    assert "X-Content-Type-Options" in caddyfile
    assert "X-Frame-Options" in caddyfile
    assert "Referrer-Policy" in caddyfile
    assert "Permissions-Policy" in caddyfile
    assert "max_size 10MB" in caddyfile
    assert "flush_interval -1" in caddyfile
    assert "respond @metrics \"Forbidden\" 403" in caddyfile
    assert "reverse_proxy @api backend:8000" in caddyfile
    assert "reverse_proxy frontend:3000" in caddyfile

    tls_compose = yaml.safe_load((REPO_ROOT / "docker-compose.tls.yml").read_text(encoding="utf-8"))
    caddy = tls_compose["services"]["caddy"]
    assert "with-tls" in caddy["profiles"]
    assert caddy["image"].startswith("caddy:")
    assert any(":80" in str(p) for p in caddy["ports"])
    assert any(":443" in str(p) for p in caddy["ports"])
    assert "caddy_data" in tls_compose["volumes"]
    assert "caddy_config" in tls_compose["volumes"]


def test_frontend_next_config_security_headers():
    next_cfg = (REPO_ROOT / "frontend" / "next.config.ts").read_text(encoding="utf-8")
    assert "poweredByHeader: false" in next_cfg
    assert "Content-Security-Policy" in next_cfg
    assert "Strict-Transport-Security" in next_cfg
    assert "X-Content-Type-Options" in next_cfg
    assert "Referrer-Policy" in next_cfg
    assert "Permissions-Policy" in next_cfg
    assert "X-Frame-Options" in next_cfg
    assert "frame-ancestors 'none'" in next_cfg


def test_observability_compose_and_configs():
    obs = yaml.safe_load((REPO_ROOT / "docker-compose.observability.yml").read_text(encoding="utf-8"))
    for svc_name in ("prometheus", "alertmanager", "grafana"):
        svc = obs["services"][svc_name]
        assert "with-observability" in svc["profiles"]
        for port in svc["ports"]:
            assert "127.0.0.1" in str(port), f"{svc_name} port should default to localhost binding"

    grafana_env = obs["services"]["grafana"]["environment"]
    assert str(grafana_env["GF_AUTH_ANONYMOUS_ENABLED"]).lower() == "false"
    assert str(grafana_env["GF_USERS_ALLOW_SIGN_UP"]).lower() == "false"

    prom_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "prometheus" / "prometheus.yml").read_text(encoding="utf-8")
    )
    scrape_jobs = {j["job_name"]: j for j in prom_cfg["scrape_configs"]}
    assert "chronograph-backend" in scrape_jobs
    assert scrape_jobs["chronograph-backend"]["metrics_path"] == "/api/metrics"
    assert scrape_jobs["chronograph-backend"]["params"]["format"] == ["prometheus"]

    alerts_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "prometheus" / "alerts.yml").read_text(encoding="utf-8")
    )
    all_rules = [rule for group in alerts_cfg["groups"] for rule in group["rules"]]
    alert_names = {r["alert"] for r in all_rules}
    assert {
        "ChronoGraphBackendDown",
        "ChronoGraphDatabaseUnavailable",
        "ChronoGraphGraphUnavailable",
        "ChronoGraphHighHttp5xxRate",
        "ChronoGraphHighQueryLatencyP95",
        "ChronoGraphConnectorFailuresDetected",
        "ChronoGraphAIQuotaRejectionsHigh",
        "ChronoGraphFrontendDown",
        "ChronoGraphHostHighCpu",
        "ChronoGraphHostHighMemory",
        "ChronoGraphHostDiskLow",
        "ChronoGraphBackupFailed",
    }.issubset(alert_names)

    # Confirm alert expressions reference real exported metric names
    joined_exprs = "\n".join(r["expr"] for r in all_rules)
    for metric in (
        "chronograph_database_available",
        "chronograph_graph_available",
        "chronograph_http_errors_total",
        "chronograph_http_requests_total",
        "chronograph_query_duration_seconds_bucket",
        "chronograph_connector_failures_total",
        "chronograph_ai_quota_rejections_total",
    ):
        assert metric in joined_exprs

    am_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "alertmanager" / "alertmanager.yml").read_text(encoding="utf-8")
    )
    assert am_cfg["route"]["receiver"]
    assert am_cfg["receivers"]

    am_prod_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "alertmanager" / "alertmanager.prod.yml.example").read_text(
            encoding="utf-8"
        )
    )
    assert am_prod_cfg["route"]["receiver"]
    receiver_names = {r["name"] for r in am_prod_cfg["receivers"]}
    assert {"telegram-default", "telegram-and-email-critical"}.issubset(receiver_names)

    ds_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "datasources" / "prometheus.yml").read_text(
            encoding="utf-8"
        )
    )
    assert ds_cfg["datasources"][0]["uid"] == "Prometheus"

    dash_prov = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "dashboards" / "dashboards.yml").read_text(
            encoding="utf-8"
        )
    )
    assert dash_prov["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"

    dashboard = json.loads(
        (REPO_ROOT / "monitoring" / "grafana" / "dashboards" / "chronograph-overview.json").read_text(
            encoding="utf-8"
        )
    )
    assert dashboard["uid"] == "chronograph-overview"
    assert len(dashboard["panels"]) >= 6


def test_supply_chain_security_workflow():
    wf = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "security.yml").read_text(encoding="utf-8"))
    jobs = wf["jobs"]
    assert "pip-audit" in jobs
    assert "trivy-filesystem" in jobs
    assert "trivy-container-images" in jobs
    raw = (REPO_ROOT / ".github" / "workflows" / "security.yml").read_text(encoding="utf-8")
    assert "pip-audit-report.json" in raw
    assert "trivy-fs-report.sarif" in raw
    assert "trivy-fs-report.json" in raw
