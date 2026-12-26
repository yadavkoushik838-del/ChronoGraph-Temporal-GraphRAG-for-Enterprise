from __future__ import annotations

from pathlib import Path
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_docker_compose_and_dockerfiles_valid():
    compose_path = PROJECT_ROOT / "docker-compose.yml"
    assert compose_path.exists()
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    services = compose.get("services", {})
    assert {"neo4j", "backend", "frontend", "ollama"}.issubset(set(services.keys()))

    backend_build = services["backend"]["build"]
    assert backend_build["context"] == "."
    assert backend_build["dockerfile"] == "backend/Dockerfile"
    assert "DOCKER_OLLAMA_BASE_URL" in services["backend"]["environment"]["OLLAMA_BASE_URL"]

    assert "healthcheck" in services["ollama"]
    assert services["ollama"]["profiles"] == ["with-ollama"]

    ollama_override_path = PROJECT_ROOT / "docker-compose.ollama.yml"
    assert ollama_override_path.exists()
    ollama_override = yaml.safe_load(ollama_override_path.read_text(encoding="utf-8"))
    ov_backend = ollama_override["services"]["backend"]
    assert ov_backend["environment"]["OLLAMA_BASE_URL"] == "http://ollama:11434"
    assert ov_backend["depends_on"]["ollama"]["condition"] == "service_healthy"

    backend_dockerfile = (PROJECT_ROOT / "backend" / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY backend/requirements.txt" in backend_dockerfile
    assert "COPY backend/app" in backend_dockerfile
    assert "COPY data ./data" in backend_dockerfile
    assert "COPY backend/docker-entrypoint.sh" in backend_dockerfile
    assert "../data" not in backend_dockerfile
    assert "USER chronograph" in backend_dockerfile
    assert "/api/live" in backend_dockerfile
    assert "--timeout-graceful-shutdown" in backend_dockerfile

    entrypoint = (PROJECT_ROOT / "backend" / "docker-entrypoint.sh").read_text(encoding="utf-8")
    assert "http://ollama:11434" in entrypoint
    assert "/api/tags" in entrypoint

    frontend_dockerfile = (PROJECT_ROOT / "frontend" / "Dockerfile").read_text(encoding="utf-8")
    assert "npm run build" in frontend_dockerfile
    assert "npm" in frontend_dockerfile
    assert "USER chronograph" in frontend_dockerfile

    # Healthchecks, localhost-only port bindings, restart policy, memory limits, and Airflow profile
    assert "healthcheck" in services["backend"]
    assert "healthcheck" in services["frontend"]
    assert "healthcheck" in services["airflow-webserver"]
    assert "healthcheck" in services["airflow-scheduler"]
    assert services["neo4j"]["restart"] == "unless-stopped"
    assert services["backend"]["restart"] == "unless-stopped"
    assert services["frontend"]["restart"] == "unless-stopped"
    assert services["backend"].get("stop_grace_period") == "20s"
    assert services["neo4j"].get("stop_grace_period") == "30s"
    assert services["frontend"].get("stop_grace_period") == "15s"
    assert "LOG_FORMAT" in services["backend"]["environment"]
    assert "READINESS_PROBE_TIMEOUT_SECONDS" in services["backend"]["environment"]
    assert "WORKER_EMBEDDED_ENABLED" in services["backend"]["environment"]
    assert "DB_POOL_SIZE" in services["backend"]["environment"]
    assert "NEO4J_QUERY_TIMEOUT_SECONDS" in services["backend"]["environment"]
    assert any("/api/live" in str(part) for part in services["backend"]["healthcheck"]["test"])
    assert (PROJECT_ROOT / "docs" / "OPERATIONS_RUNBOOK.md").exists()
    assert any("127.0.0.1" in p for p in services["neo4j"]["ports"])
    assert any("127.0.0.1" in p for p in services["airflow-webserver"]["ports"])
    assert "NEO4J_server_memory_heap_max__size" in services["neo4j"]["environment"]
    assert (PROJECT_ROOT / ".dockerignore").exists()
    assert (PROJECT_ROOT / "frontend" / ".dockerignore").exists()
    assert {
        "airflow-postgres",
        "airflow-init",
        "airflow-webserver",
        "airflow-scheduler",
    }.issubset(set(services.keys()))
    assert services["airflow-webserver"]["profiles"] == ["with-airflow"]
    assert services["airflow-scheduler"]["profiles"] == ["with-airflow"]
    assert services["airflow-webserver"]["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert services["airflow-webserver"]["depends_on"]["backend"]["condition"] == "service_healthy"
    assert services["airflow-scheduler"]["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert services["airflow-scheduler"]["depends_on"]["backend"]["condition"] == "service_healthy"
    assert services["backend"]["environment"]["POSTGRES_HOST"] == "postgres"

    volumes = compose.get("volumes", {})
    assert {"neo4j_data", "backend_state", "ollama_data", "airflow_db_data", "airflow_logs"}.issubset(
        set(volumes.keys())
    )

    airflow_dockerfile = (PROJECT_ROOT / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "apache/airflow" in airflow_dockerfile
    assert "PYTHONPATH" in airflow_dockerfile

    airflow_reqs = (PROJECT_ROOT / "airflow" / "requirements-airflow.txt").read_text(
        encoding="utf-8"
    )
    assert "apache-airflow==" not in airflow_reqs


def test_ci_workflow_valid():
    ci_path = PROJECT_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_path.exists()
    workflow = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    jobs = workflow.get("jobs", {})
    assert {
        "backend-ci",
        "neo4j-integration-ci",
        "postgres-integration-ci",
        "frontend-ci",
        "security-and-compose-ci",
    }.issubset(set(jobs.keys()))

    raw = ci_path.read_text(encoding="utf-8")
    for required_token in (
        "pip check",
        "ruff check",
        "compileall",
        "python -m pytest",
        "test_neo4j_live.py",
        "test_postgres_live.py",
        "postgres:16-alpine",
        "CHRONOGRAPH_TEST_POSTGRES_URL",
        "with-keycloak",
        "neo4j:5",
        "npm run typecheck",
        "npm run lint",
        "npm test",
        "npm run build",
        "gitleaks",
    ):
        assert required_token in raw

    pytest_ini = (PROJECT_ROOT / "backend" / "pytest.ini").read_text(encoding="utf-8")
    assert "pythonpath = ." in pytest_ini
