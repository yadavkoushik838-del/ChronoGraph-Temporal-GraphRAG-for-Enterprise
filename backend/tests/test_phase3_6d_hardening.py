from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DR_DIR = PROJECT_ROOT / "scripts" / "dr"
GIT_BASH_WINDOWS = Path(r"C:\Program Files\Git\bin\bash.exe")


def _find_powershell() -> str | None:
    return shutil.which("powershell") or shutil.which("pwsh")


def _find_working_posix_bash() -> str | None:
    candidates: list[str] = []
    if os.name == "nt" and GIT_BASH_WINDOWS.exists():
        candidates.append(str(GIT_BASH_WINDOWS))
    which_bash = shutil.which("bash")
    if which_bash and "system32" not in which_bash.lower():
        candidates.append(which_bash)
    for candidate in candidates:
        try:
            probe = subprocess.run(
                [candidate, "-c", "printf ok"],
                capture_output=True,
                text=True,
                timeout=10,
            )
        except OSError:
            continue
        if probe.returncode == 0 and probe.stdout == "ok":
            return candidate
    return None


def _ps_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _to_bash_path(path: Path) -> str:
    resolved = path.resolve().as_posix()
    if os.name == "nt" and len(resolved) >= 3 and resolved[1:3] == ":/":
        return f"/{resolved[0].lower()}{resolved[2:]}"
    return resolved


def test_sec02_keycloak_postgres_and_tls_compose_config() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]

    # Keycloak must use dedicated PostgreSQL 16 service instead of embedded H2
    assert "keycloak-postgres" in services
    kc_db = services["keycloak-postgres"]
    assert kc_db["image"] == "postgres:16-alpine"
    assert kc_db["profiles"] == ["with-keycloak"]
    assert "healthcheck" in kc_db
    assert "keycloak_db_data:/var/lib/postgresql/data" in kc_db["volumes"]

    kc = services["keycloak"]
    assert kc["environment"]["KC_DB"] == "postgres"
    assert "jdbc:postgresql://keycloak-postgres:5432/" in kc["environment"]["KC_DB_URL"]
    assert kc["depends_on"]["keycloak-postgres"]["condition"] == "service_healthy"
    assert "healthcheck" in kc
    assert not any("/opt/keycloak/data/h2" in str(v) for v in kc["volumes"])
    # Existing H2 volume declaration preserved (never silently deleted)
    assert "keycloak_data" in compose["volumes"]
    assert "keycloak_db_data" in compose["volumes"]

    # Production TLS override enforces HTTPS-only start mode and sslmode=require
    tls_override = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.keycloak-tls.yml").read_text(encoding="utf-8")
    )
    kc_tls = tls_override["services"]["keycloak"]
    assert kc_tls["command"][0] == "start"
    assert kc_tls["environment"]["KC_HTTP_ENABLED"] == "false"
    assert kc_tls["environment"]["KC_HOSTNAME_STRICT"] == "true"
    assert "sslmode=" in kc_tls["environment"]["KC_DB_URL"]
    assert "require" in kc_tls["environment"]["KC_DB_URL"]


def test_airflow_fernet_key_wired_and_env_documented() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    for svc_name in ("airflow-init", "airflow-webserver", "airflow-scheduler"):
        assert "AIRFLOW__CORE__FERNET_KEY" in services[svc_name]["environment"]
        assert "AIRFLOW_FERNET_KEY" in services[svc_name]["environment"]["AIRFLOW__CORE__FERNET_KEY"]

    env_example = (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8")
    for token in (
        "AIRFLOW_FERNET_KEY=",
        "KEYCLOAK_DB_NAME=",
        "KEYCLOAK_DB_USER=",
        "KEYCLOAK_DB_SSLMODE=",
        "KEYCLOAK_TLS_CERT_PATH=",
        "KEYCLOAK_TLS_KEY_PATH=",
    ):
        assert token in env_example

    gitignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    for pattern in ("docker/keycloak/tls/", "*.key", "*.pem"):
        assert pattern in gitignore


def test_airflow_backup_and_dr02_scripts_safety_and_parsing() -> None:
    af_ps1 = (DR_DIR / "backup_airflow_postgres.ps1").read_text(encoding="utf-8")
    af_sh = (DR_DIR / "backup_airflow_postgres.sh").read_text(encoding="utf-8")
    rep_sh = (DR_DIR / "replicate_backups.sh").read_text(encoding="utf-8")
    sched_ps1 = (DR_DIR / "register_backup_schedule.ps1").read_text(encoding="utf-8")
    cron_ex = (DR_DIR / "chronograph-backup.cron.example").read_text(encoding="utf-8")

    for text in (af_ps1, af_sh):
        assert "chronograph-airflow-db" in text
        assert "airflow-postgres" in text
        assert "150000" in text
        assert "160000" in text
        assert "medicore-postgres" in text
        assert "chronograph-postgres" in text
        assert "Config.Env" not in text
        assert "DRY-RUN" in text
        assert "chronograph-airflow-[0-9]{8}T[0-9]{6}Z" in text

    assert "trap 'trap - EXIT INT TERM" in af_sh
    assert "ALLOW_PLAINTEXT_UPLOAD" in rep_sh
    assert "DRY_RUN" in rep_sh
    assert "backup_postgres.sh" in cron_ex
    assert "backup_airflow_postgres.sh" in cron_ex
    assert "replicate_backups.sh" in cron_ex

    pwsh = _find_powershell()
    if pwsh:
        for name in ("backup_airflow_postgres.ps1", "register_backup_schedule.ps1"):
            script_path = (DR_DIR / name).resolve()
            cmd = (
                "$t=$null; $e=$null; "
                f"[System.Management.Automation.Language.Parser]::ParseFile({_ps_quote(str(script_path))}, [ref]$t, [ref]$e) | Out-Null; "
                "if ($e.Count -gt 0) { $e | ForEach-Object { Write-Error $_.ToString() }; exit 1 }"
            )
            res = subprocess.run([pwsh, "-NoProfile", "-Command", cmd], capture_output=True, text=True)
            assert res.returncode == 0, f"Syntax error in {name}: {res.stderr}"

        # Dry-run schedule script emits preview without modifying Task Scheduler
        res_sched = subprocess.run(
            [pwsh, "-NoProfile", "-File", str((DR_DIR / "register_backup_schedule.ps1").resolve())],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert res_sched.returncode == 0
        assert "[DRY-RUN]" in res_sched.stdout
        assert "COMPOSE_PROJECT_NAME=chronograph" in res_sched.stdout

        # Airflow backup script refuses primary postgres & medicore-postgres before Docker
        for bad_svc in ("postgres", "medicore-postgres", "keycloak-postgres"):
            res_bad = subprocess.run(
                [
                    pwsh, "-NoProfile", "-File",
                    str((DR_DIR / "backup_airflow_postgres.ps1").resolve()),
                    "-Service", bad_svc,
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert res_bad.returncode != 0
            assert "Refusing" in (res_bad.stdout + res_bad.stderr)
    else:
        assert "[DRY-RUN]" in sched_ps1


def test_bash_airflow_backup_and_replication_behavioral(tmp_path: Path) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")

    af_script = _to_bash_path(DR_DIR / "backup_airflow_postgres.sh")
    rep_script = _to_bash_path(DR_DIR / "replicate_backups.sh")

    for bad_svc in ("postgres", "medicore-postgres", "keycloak-postgres"):
        env = os.environ.copy()
        env["CHRONOGRAPH_AIRFLOW_BACKUP_SERVICE"] = bad_svc
        res = subprocess.run([bash_exe, af_script], capture_output=True, text=True, env=env, timeout=30)
        assert res.returncode == 2
        assert "Refusing" in res.stderr

    # Replication refuses plaintext dumps by default and accepts verified encrypted archive in dry-run
    plain_dir = tmp_path / "plain"
    plain_dir.mkdir()
    p_dump = plain_dir / "chronograph-postgres-20261226T000000Z.dump"
    p_dump.write_bytes(b"plain")
    res_plain = subprocess.run(
        [bash_exe, rep_script, _to_bash_path(plain_dir), "s3://example-bucket/prod"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_plain.returncode == 2
    assert "REFUSING plaintext upload" in res_plain.stderr

    enc_dir = tmp_path / "enc"
    enc_dir.mkdir()
    e_dump = enc_dir / "chronograph-postgres-20261226T000000Z.dump.gpg"
    e_dump.write_bytes(b"encrypted-bytes")
    import hashlib

    sha = hashlib.sha256(b"encrypted-bytes").hexdigest()
    (enc_dir / f"{e_dump.name}.sha256").write_text(f"{sha}  {e_dump.name}\n", encoding="ascii")
    res_enc = subprocess.run(
        [bash_exe, rep_script, _to_bash_path(enc_dir), "s3://example-bucket/prod"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_enc.returncode == 0, res_enc.stderr
    assert "[DRY-RUN]" in res_enc.stdout
