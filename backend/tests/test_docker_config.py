from __future__ import annotations

from pathlib import Path
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_docker_compose_and_dockerfiles_valid():
    compose_path = PROJECT_ROOT / "docker-compose.yml"
    assert compose_path.exists()
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    services = compose.get("services", {})
    assert {"neo4j", "backend", "frontend"}.issubset(set(services.keys()))

    backend_build = services["backend"]["build"]
    assert backend_build["context"] == "."
    assert backend_build["dockerfile"] == "backend/Dockerfile"

    backend_dockerfile = (PROJECT_ROOT / "backend" / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY backend/requirements.txt" in backend_dockerfile
    assert "COPY backend/app" in backend_dockerfile
    assert "COPY data ./data" in backend_dockerfile
    assert "../data" not in backend_dockerfile

    frontend_dockerfile = (PROJECT_ROOT / "frontend" / "Dockerfile").read_text(encoding="utf-8")
    assert "npm run build" in frontend_dockerfile
    assert "npm" in frontend_dockerfile
