from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from app.db.schema import build_control_plane_metadata

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DR_DIR = PROJECT_ROOT / "scripts" / "dr"
GIT_BASH_WINDOWS = Path(r"C:\Program Files\Git\bin\bash.exe")
HEAD_ALEMBIC_REV = "0005_phase35_gateway_eval"


def _expected_tables() -> list[str]:
    _, tables = build_control_plane_metadata()
    return sorted(set(tables.keys()) | {"alembic_version"})


def _sample_metadata_csv(rev: str = HEAD_ALEMBIC_REV, *, offset: int = 0) -> str:
    lines = [f"__alembic_version__,{rev}"]
    for idx, table in enumerate(_expected_tables()):
        count = 1 if table == "alembic_version" else idx + offset
        lines.append(f"{table},{count}")
    return "\n".join(lines)


def _sample_row_counts_csv(*, offset: int = 0) -> str:
    lines: list[str] = []
    for idx, table in enumerate(_expected_tables()):
        count = 1 if table == "alembic_version" else idx + offset
        lines.append(f"{table},{count}")
    return "\n".join(lines)


def _sample_row_counts_dict(*, offset: int = 0) -> dict[str, int]:
    return {
        table: (1 if table == "alembic_version" else idx + offset)
        for idx, table in enumerate(_expected_tables())
    }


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


def _write_python3_shim(stub_dir: Path) -> None:
    shim = stub_dir / "python3"
    py_exe = Path(sys.executable).resolve().as_posix()
    shim.write_text(f'#!/usr/bin/env bash\nexec "{py_exe}" "$@"\n', encoding="utf-8")
    shim.chmod(0o755)


def _seed_expired_artifacts(backup_dir: Path) -> dict[str, Path]:
    backup_dir.mkdir(parents=True, exist_ok=True)
    old_ts = time.time() - (45 * 86400)
    names = {
        "eligible_dump": "chronograph-postgres-20200101T000000Z.dump",
        "eligible_manifest": "chronograph-postgres-20200101T000000Z.dump.manifest.json",
        "eligible_gpg_sha": "chronograph-postgres-20200101T000000Z.dump.gpg.sha256",
        "keep_airflow": "chronograph-airflow-20200101T000000Z.dump",
        "keep_notes": "chronograph-notes.txt",
        "keep_pg_notes": "chronograph-postgres-notes.txt",
        "keep_pg_bak": "chronograph-postgres-20200101T000000Z.dump.bak",
        "keep_unrelated": "unrelated.dump",
    }
    paths: dict[str, Path] = {}
    for key, fname in names.items():
        path = backup_dir / fname
        path.write_bytes(b"seed")
        os.utime(path, (old_ts, old_ts))
        paths[key] = path
    return paths


def _write_mock_dump_fixtures(
    tmp_path: Path,
    *,
    filename: str = "chronograph-postgres-20261226T000000Z.dump",
    alembic_rev: str = HEAD_ALEMBIC_REV,
    counts: dict[str, int] | None = None,
    write_sha: bool = True,
    manifest_sha_override: str | None = None,
) -> tuple[Path, Path, Path]:
    dump_path = tmp_path / filename
    dump_bytes = b"PGDMP-mock-archive-content-12345"
    dump_path.write_bytes(dump_bytes)
    sha256 = hashlib.sha256(dump_bytes).hexdigest()
    sha_path = Path(f"{dump_path}.sha256")
    if write_sha:
        sha_path.write_text(f"{sha256}  {dump_path.name}\n", encoding="ascii")
    manifest_path = Path(f"{dump_path}.manifest.json")
    manifest = {
        "schema_version": 2,
        "created_at_utc": "2026-12-26T00:00:00Z",
        "project": "chronograph",
        "service": "postgres",
        "container_name": "chronograph-postgres",
        "database_name": "chronograph",
        "postgres_version": "16.4",
        "alembic_revision": alembic_rev,
        "format": "pg_dump_custom",
        "backup_file": dump_path.name,
        "backup_bytes": len(dump_bytes),
        "plaintext_file": dump_path.name,
        "plaintext_bytes": len(dump_bytes),
        "plaintext_sha256": manifest_sha_override if manifest_sha_override is not None else sha256,
        "sha256": manifest_sha_override if manifest_sha_override is not None else sha256,
        "toc_verified": True,
        "encrypted_file": None,
        "encrypted_bytes": None,
        "encrypted_sha256": None,
        "table_row_counts": _sample_row_counts_dict() if counts is None else counts,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return dump_path, manifest_path, sha_path


def _run_ps_mocked_backup(
    pwsh: str,
    backup_dir: Path,
    *,
    container_ids: list[str],
    inspect_line: str,
    env_user: str = "chronograph",
    env_db: str = "chronograph",
    preflight_line: str = "chronograph|160004|16.4",
    preflight_exit: int = 0,
    service: str = "postgres",
    database_name: str = "",
    database_user: str = "",
    retention_days: int = 30,
    apply_retention: bool = False,
    metadata_csv: str | None = None,
    metadata_exit: int = 0,
    toc_exit: int = 0,
    gpg_recipient: str = "",
    allow_untrusted_gpg: bool = False,
    remove_plaintext: bool = False,
    mock_gpg: bool = False,
    gpg_fail: bool = False,
    missing_gpg: bool = False,
) -> tuple[subprocess.CompletedProcess[str], Path, Path, Path, Path]:
    marker = backup_dir.parent / "pg_dump_called.marker"
    rm_marker = backup_dir.parent / "container_rm_called.marker"
    gpg_log = backup_dir.parent / "gpg_args.log"
    docker_log = backup_dir.parent / "ps_docker_calls.log"
    ids_ps = "@(" + ",".join(_ps_quote(cid) for cid in container_ids) + ")"
    meta_out = _sample_metadata_csv() if metadata_csv is None else metadata_csv
    script_path = (DR_DIR / "backup_postgres.ps1").resolve()

    gpg_mock_block = ""
    if missing_gpg:
        gpg_mock_block = """
function global:Get-Command {
    param([string]$Name, [string]$ErrorAction)
    if ($Name -eq 'gpg') { return $null }
    Microsoft.PowerShell.Core\\Get-Command -Name $Name -ErrorAction $ErrorAction
}
"""
    elif mock_gpg:
        fail_bit = "$global:LASTEXITCODE = 2; return" if gpg_fail else ""
        gpg_mock_block = f"""
function global:Get-Command {{
    param([string]$Name, [string]$ErrorAction)
    if ($Name -eq 'gpg') {{ return [pscustomobject]@{{ Name = 'gpg' }} }}
    Microsoft.PowerShell.Core\\Get-Command -Name $Name -ErrorAction $ErrorAction
}}
function global:gpg {{
    $GArgs = @($args | ForEach-Object {{ "$_" }})
    ($GArgs -join ' ') | Set-Content -LiteralPath {_ps_quote(str(gpg_log))} -Encoding ASCII
    {fail_bit}
    $outIdx = [Array]::IndexOf($GArgs, '--output')
    $outFile = $GArgs[$outIdx + 1]
    [System.IO.File]::WriteAllBytes($outFile, [byte[]](1,2,3,4,5,6,7,8,9,10,11,12))
    $global:LASTEXITCODE = 0
}}
"""

    ps_script = f"""
$ErrorActionPreference = 'Stop'
$marker = {_ps_quote(str(marker))}
$rmMarker = {_ps_quote(str(rm_marker))}
{gpg_mock_block}
function global:docker {{
    $ArgsList = @($args | ForEach-Object {{ "$_" }})
    $joined = $ArgsList -join ' '
    Add-Content -LiteralPath {_ps_quote(str(docker_log))} -Value $joined -Encoding ASCII
    $global:LASTEXITCODE = 0
    if ($ArgsList -contains 'ps' -and $ArgsList -contains '-q') {{
        return {ids_ps}
    }}
    if ($ArgsList[0] -eq 'inspect') {{
        if ($joined -match 'Config\\.Env') {{
            throw 'Refusing unexpected Config.Env inspection'
        }}
        return {_ps_quote(inspect_line)}
    }}
    if ($ArgsList[0] -eq 'cp') {{
        $dest = $ArgsList[2]
        [System.IO.File]::WriteAllBytes($dest, [byte[]](80,71,68,77,80,45,116,101,115,116))
        return
    }}
    if ($joined -match ' rm -f ') {{
        'rm' | Set-Content -LiteralPath $rmMarker -Encoding ASCII
        return
    }}
    if ($joined -match 'pg_dump') {{
        'called' | Set-Content -LiteralPath $marker -Encoding ASCII
        return
    }}
    if ($joined -match 'pg_restore --list') {{
        $global:LASTEXITCODE = {toc_exit}
        if ({toc_exit} -ne 0) {{ return }}
        return @('; Mock TOC', '1; 0 0 TABLE public alembic_version chronograph')
    }}
    if ($joined -match 'POSTGRES_USER') {{
        return {_ps_quote(env_user)}
    }}
    if ($joined -match 'POSTGRES_DB') {{
        return {_ps_quote(env_db)}
    }}
    if ($joined -match 'server_version_num') {{
        $global:LASTEXITCODE = {preflight_exit}
        if ({preflight_exit} -ne 0) {{ return }}
        return {_ps_quote(preflight_line)}
    }}
    if ($joined -match '__alembic_version__') {{
        $global:LASTEXITCODE = {metadata_exit}
        if ({metadata_exit} -ne 0) {{ return }}
        return ({_ps_quote(meta_out)} -split "`n")
    }}
    throw "Unexpected docker invocation: $joined"
}}
$invokeParams = @{{
    Service = {_ps_quote(service)}
    BackupDir = {_ps_quote(str(backup_dir))}
    RetentionDays = {retention_days}
}}
if ({_ps_quote(database_name)}) {{ $invokeParams['DatabaseName'] = {_ps_quote(database_name)} }}
if ({_ps_quote(database_user)}) {{ $invokeParams['DatabaseUser'] = {_ps_quote(database_user)} }}
if ({_ps_quote(gpg_recipient)}) {{
    $invokeParams['EncryptWithGpgRecipient'] = {_ps_quote(gpg_recipient)}
}}
if (${str(allow_untrusted_gpg).lower()}) {{ $invokeParams['AllowUntrustedGpgKey'] = $true }}
if (${str(remove_plaintext).lower()}) {{ $invokeParams['RemovePlaintextAfterEncrypt'] = $true }}
if (${str(apply_retention).lower()}) {{ $invokeParams['ApplyRetentionDelete'] = $true }}
& {_ps_quote(str(script_path))} @invokeParams
"""
    res = subprocess.run(
        [pwsh, "-NoProfile", "-Command", ps_script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    return res, marker, rm_marker, gpg_log, docker_log


def _run_bash_mocked_backup(
    bash_exe: str,
    tmp_path: Path,
    *,
    container_ids: list[str],
    inspect_line: str,
    env_user: str = "chronograph",
    env_db: str = "chronograph",
    preflight_line: str = "chronograph|160004|16.4",
    preflight_exit: int = 0,
    service: str | None = "postgres",
    database_name: str = "",
    database_user: str = "",
    retention_days: str = "30",
    apply_retention: bool = False,
    metadata_csv: str | None = None,
    metadata_exit: int = 0,
    toc_exit: int = 0,
    gpg_recipient: str = "",
    age_recipient: str = "",
    allow_untrusted_gpg: bool = False,
    remove_plaintext: bool = False,
    mock_gpg: bool = False,
    gpg_fail: bool = False,
    mock_age: bool = False,
    backup_dir: Path | None = None,
    hide_tools: bool = False,
) -> tuple[subprocess.CompletedProcess[str], Path, Path, Path, Path]:
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir(parents=True, exist_ok=True)
    target_dir = backup_dir if backup_dir is not None else (tmp_path / "should-not-exist")
    marker = tmp_path / "pg_dump_called.marker"
    docker_log = tmp_path / "docker_calls.log"
    rm_marker = tmp_path / "container_rm_called.marker"
    gpg_log = tmp_path / "gpg_args.log"
    _write_python3_shim(stub_dir)

    stub = stub_dir / "docker"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s\\n" "$*" >> "{_to_bash_path(docker_log)}"\n'
        'joined="$*"\n'
        'case "$joined" in\n'
        '  *" ps -q "*) printf "%s\\n" "$MOCK_CONTAINER_IDS" ;;\n'
        '  inspect*)\n'
        '    case "$joined" in\n'
        '      *Config.Env*) echo "unexpected Config.Env inspect" >&2; exit 99 ;;\n'
        '    esac\n'
        '    printf "%s\\n" "$MOCK_INSPECT_LINE" ;;\n'
        f'  *" rm -f "*) echo rm > "{_to_bash_path(rm_marker)}" ;;\n'
        f'  *pg_dump*) echo called > "{_to_bash_path(marker)}"; printf "PGDMP-bash-test" ;;\n'
        '  cp*)\n'
        '    exit 0 ;;\n'
        '  *"pg_restore --list"*)\n'
        '    if [ "$MOCK_TOC_EXIT" -ne 0 ]; then exit "$MOCK_TOC_EXIT"; fi\n'
        '    printf "; Mock TOC\\n1; 0 0 TABLE public alembic_version chronograph\\n" ;;\n'
        '  *POSTGRES_USER*) printf "%s" "$MOCK_ENV_USER" ;;\n'
        '  *POSTGRES_DB*) printf "%s" "$MOCK_ENV_DB" ;;\n'
        '  *server_version_num*)\n'
        '    if [ "$MOCK_PREFLIGHT_EXIT" -ne 0 ]; then exit "$MOCK_PREFLIGHT_EXIT"; fi\n'
        '    printf "%s\\n" "$MOCK_PREFLIGHT_LINE" ;;\n'
        '  *__alembic_version__*)\n'
        '    if [ "$MOCK_META_EXIT" -ne 0 ]; then exit "$MOCK_META_EXIT"; fi\n'
        '    printf "%s\\n" "$MOCK_META_CSV" ;;\n'
        '  *) echo "unexpected docker call: $joined" >&2; exit 97 ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)

    if mock_gpg:
        gpg_stub = stub_dir / "gpg"
        fail_cmd = "exit 2" if gpg_fail else ""
        gpg_stub.write_text(
            "#!/usr/bin/env bash\n"
            f'printf "%s\\n" "$*" > "{_to_bash_path(gpg_log)}"\n'
            f"{fail_cmd}\n"
            'out=""\n'
            'while [ "$#" -gt 0 ]; do\n'
            '  if [ "$1" = "--output" ]; then out="$2"; shift 2; else shift; fi\n'
            'done\n'
            'printf "ENCRYPTED-GPG-PAYLOAD" > "$out"\n',
            encoding="utf-8",
        )
        gpg_stub.chmod(0o755)

    if mock_age:
        age_stub = stub_dir / "age"
        age_stub.write_text(
            "#!/usr/bin/env bash\n"
            'out=""\n'
            'while [ "$#" -gt 0 ]; do\n'
            '  if [ "$1" = "-o" ]; then out="$2"; shift 2; else shift; fi\n'
            'done\n'
            'printf "ENCRYPTED-AGE-PAYLOAD" > "$out"\n',
            encoding="utf-8",
        )
        age_stub.chmod(0o755)

    env = os.environ.copy()
    path_val = (
        f"{_to_bash_path(stub_dir)}"
        if hide_tools
        else (
            f"{_to_bash_path(stub_dir)}:{env.get('PATH', '')}"
            if os.name != "nt"
            else f"{stub_dir};{env.get('PATH', '')}"
        )
    )
    env.update(
        {
            "PATH": path_val,
            "CHRONOGRAPH_BACKUP_DIR": _to_bash_path(target_dir),
            "CHRONOGRAPH_BACKUP_DB": database_name,
            "CHRONOGRAPH_BACKUP_USER": database_user,
            "CHRONOGRAPH_BACKUP_RETENTION_DAYS": retention_days,
            "CHRONOGRAPH_APPLY_RETENTION_DELETE": "true" if apply_retention else "false",
            "CHRONOGRAPH_GPG_RECIPIENT": gpg_recipient,
            "CHRONOGRAPH_AGE_RECIPIENT": age_recipient,
            "CHRONOGRAPH_GPG_ALLOW_UNTRUSTED_KEY": "true" if allow_untrusted_gpg else "false",
            "CHRONOGRAPH_REMOVE_PLAINTEXT_AFTER_ENCRYPT": "true" if remove_plaintext else "false",
            "MOCK_CONTAINER_IDS": "\n".join(container_ids),
            "MOCK_INSPECT_LINE": inspect_line,
            "MOCK_ENV_USER": env_user,
            "MOCK_ENV_DB": env_db,
            "MOCK_PREFLIGHT_LINE": preflight_line,
            "MOCK_PREFLIGHT_EXIT": str(preflight_exit),
            "MOCK_META_CSV": _sample_metadata_csv() if metadata_csv is None else metadata_csv,
            "MOCK_META_EXIT": str(metadata_exit),
            "MOCK_TOC_EXIT": str(toc_exit),
        }
    )
    if service is None:
        env.pop("CHRONOGRAPH_BACKUP_SERVICE", None)
    else:
        env["CHRONOGRAPH_BACKUP_SERVICE"] = service

    script_path = _to_bash_path(DR_DIR / "backup_postgres.sh")
    stub_bash_dir = _to_bash_path(stub_dir)
    if hide_tools:
        # Git for Windows ships /usr/bin/gpg; override `command -v` for gpg/age deterministically.
        wrapper = (
            'command() { '
            'if [ "$1" = "-v" ] && { [ "$2" = "gpg" ] || [ "$2" = "age" ]; }; then '
            'return 1; fi; '
            'builtin command "$@"; '
            '}; '
            f'source "{script_path}"'
        )
        cmd = [bash_exe, "-c", wrapper]
    elif mock_gpg or mock_age:
        # Git Bash prepends /usr/bin ahead of Windows PATH; put stub dir first inside Bash.
        wrapper = f'export PATH="{stub_bash_dir}:$PATH"; source "{script_path}"'
        cmd = [bash_exe, "-c", wrapper]
    else:
        cmd = [bash_exe, script_path]
    res = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    return res, marker, docker_log, rm_marker, gpg_log


def _run_ps_mocked_restore(
    pwsh: str,
    backup_file: Path,
    *,
    manifest_file: Path | None = None,
    checksum_file: Path | None = None,
    verify_db_name: str = "chronograph_restore_verify",
    pg_ver_line: str = "160004|16.4",
    restored_rev: str = HEAD_ALEMBIC_REV,
    rows_csv: str | None = None,
    restore_exit: int = 0,
) -> tuple[subprocess.CompletedProcess[str], Path]:
    docker_log = backup_file.parent / "restore_docker_calls.log"
    csv_out = _sample_row_counts_csv() if rows_csv is None else rows_csv
    script_path = (DR_DIR / "verify_postgres_restore.ps1").resolve()
    ps_script = f"""
$ErrorActionPreference = 'Stop'
function global:docker {{
    $ArgsList = @($args | ForEach-Object {{ "$_" }})
    $joined = $ArgsList -join ' '
    Add-Content -LiteralPath {_ps_quote(str(docker_log))} -Value $joined -Encoding ASCII
    $global:LASTEXITCODE = 0
    if ($ArgsList[0] -eq 'run') {{ return 'mock-verify-cid' }}
    if ($ArgsList[0] -eq 'rm') {{ return }}
    if ($joined -match 'pg_isready') {{ return }}
    if ($joined -match 'server_version_num') {{ return {_ps_quote(pg_ver_line)} }}
    if ($joined -match 'pg_restore --list') {{ return '; TOC' }}
    if ($joined -match 'createdb') {{ return }}
    if ($joined -match 'pg_restore --exit-on-error') {{
        $global:LASTEXITCODE = {restore_exit}
        return
    }}
    if ($joined -match 'SELECT version_num FROM alembic_version') {{
        return {_ps_quote(restored_rev)}
    }}
    if ($joined -match 'pg_tables') {{
        return ({_ps_quote(csv_out)} -split "`n")
    }}
    throw "Unexpected docker invocation: $joined"
}}
$params = @{{
    BackupFile = {_ps_quote(str(backup_file))}
    VerifyDbName = {_ps_quote(verify_db_name)}
}}
if ({_ps_quote(str(manifest_file) if manifest_file else "")}) {{
    $params['ManifestFile'] = {_ps_quote(str(manifest_file) if manifest_file else "")}
}}
if ({_ps_quote(str(checksum_file) if checksum_file else "")}) {{
    $params['ChecksumFile'] = {_ps_quote(str(checksum_file) if checksum_file else "")}
}}
& {_ps_quote(str(script_path))} @params
"""
    res = subprocess.run(
        [pwsh, "-NoProfile", "-Command", ps_script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    return res, docker_log


def _run_bash_mocked_restore(
    bash_exe: str,
    tmp_path: Path,
    backup_file: Path,
    *,
    manifest_file: Path | None = None,
    checksum_file: Path | None = None,
    verify_db_name: str = "chronograph_restore_verify",
    pg_ver_line: str = "160004|16.4",
    restored_rev: str = HEAD_ALEMBIC_REV,
    rows_csv: str | None = None,
    restore_exit: int = 0,
) -> tuple[subprocess.CompletedProcess[str], Path]:
    stub_dir = tmp_path / "restore_bin"
    stub_dir.mkdir(parents=True, exist_ok=True)
    _write_python3_shim(stub_dir)
    docker_log = tmp_path / "restore_docker_calls.log"
    stub = stub_dir / "docker"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s\\n" "$*" >> "{_to_bash_path(docker_log)}"\n'
        'joined="$*"\n'
        'case "$joined" in\n'
        '  run*) echo mock-verify-cid ;;\n'
        '  rm*) exit 0 ;;\n'
        '  *pg_isready*) exit 0 ;;\n'
        '  *server_version_num*) printf "%s\\n" "$MOCK_PG_VER" ;;\n'
        '  *"pg_restore --list"*) printf "; TOC\\n" ;;\n'
        '  *createdb*) exit 0 ;;\n'
        '  *"pg_restore --exit-on-error"*) exit "$MOCK_RESTORE_EXIT" ;;\n'
        '  *"SELECT version_num FROM alembic_version"*) printf "%s\\n" "$MOCK_REV" ;;\n'
        '  *pg_tables*) printf "%s\\n" "$MOCK_ROWS_CSV" ;;\n'
        '  *) echo "unexpected docker call: $joined" >&2; exit 97 ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    env = os.environ.copy()
    env.update(
        {
            "PATH": (
                f"{_to_bash_path(stub_dir)}:{env.get('PATH', '')}"
                if os.name != "nt"
                else f"{stub_dir};{env.get('PATH', '')}"
            ),
            "CHRONOGRAPH_VERIFY_DB_NAME": verify_db_name,
            "MOCK_PG_VER": pg_ver_line,
            "MOCK_REV": restored_rev,
            "MOCK_ROWS_CSV": _sample_row_counts_csv() if rows_csv is None else rows_csv,
            "MOCK_RESTORE_EXIT": str(restore_exit),
        }
    )
    cmd = [bash_exe, _to_bash_path(DR_DIR / "verify_postgres_restore.sh"), _to_bash_path(backup_file)]
    if manifest_file is not None or checksum_file is not None:
        cmd.append(_to_bash_path(manifest_file) if manifest_file else "")
    if checksum_file is not None:
        cmd.append(_to_bash_path(checksum_file))
    res = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=60)
    return res, docker_log


def test_dr_scripts_exist_and_enforce_safety_guards() -> None:
    backup_ps1 = (DR_DIR / "backup_postgres.ps1").read_text(encoding="utf-8")
    verify_ps1 = (DR_DIR / "verify_postgres_restore.ps1").read_text(encoding="utf-8")
    backup_sh = (DR_DIR / "backup_postgres.sh").read_text(encoding="utf-8")
    verify_sh = (DR_DIR / "verify_postgres_restore.sh").read_text(encoding="utf-8")

    for text in (backup_ps1, verify_ps1, backup_sh, verify_sh):
        assert "down -v" not in text
        assert "chronograph_dev_password" not in text
        assert "DROP DATABASE" not in text.upper()
        assert "postgres_data" not in text
        assert "neo4j_data" not in text

    for text in (backup_ps1, backup_sh):
        assert "--format=custom" in text
        assert "--no-owner" in text
        assert "--no-acl" in text
        assert "pg_restore --list" in text
        assert "alembic_version" in text
        assert "DRY-RUN" in text
        assert "chronograph-postgres" in text
        assert "airflow-postgres" in text
        assert "medicore-postgres" in text
        assert "chronograph-airflow-db" in text
        assert "com.docker.compose.project" in text
        assert "com.docker.compose.service" in text
        assert "Config.Env" not in text
        assert "current_database()" in text
        assert "server_version_num" in text
        assert "160000" in text
        assert "170000" in text
        assert "^16(\\.|$)" in text
        assert "-e POSTGRES_PASSWORD=" not in text
        assert "REPEATABLE READ READ ONLY" in text
        assert "__alembic_version__" in text
        assert "chronograph-postgres-[0-9]{8}T[0-9]{6}Z" in text
        assert "plaintext_bytes" in text
        assert "encrypted_bytes" in text
        assert "2>/dev/null || true" not in text

    assert backup_ps1.index("Get-Command gpg") < backup_ps1.index("New-Item")
    assert backup_ps1.index("server_version_num") < backup_ps1.index("New-Item")
    assert backup_sh.index("command -v gpg") < backup_sh.index('mkdir -p "$BACKUP_DIR"')
    assert backup_sh.index("SERVER_VERSION_NUM") < backup_sh.index('mkdir -p "$BACKUP_DIR"')
    # Guard against Bash-style single-quote escapes and PS 5.1 CreateProcess-stripped double quotes
    assert "'\\''" not in backup_ps1
    assert '"com.docker.compose.project"' not in backup_ps1
    assert '-AtF "|"' not in backup_ps1
    assert '-AtF "|"' not in verify_ps1
    assert "MSYS_NO_PATHCONV=1" in backup_sh
    assert "MSYS_NO_PATHCONV=1" in verify_sh
    assert "resolve_python_bin" in backup_sh
    assert "resolve_python_bin" in verify_sh
    assert "GetUnresolvedProviderPathFromPSPath" in backup_ps1
    assert "GetUnresolvedProviderPathFromPSPath" in verify_ps1
    assert "trap 'trap - EXIT INT TERM" in backup_sh
    assert "trap 'trap - EXIT INT TERM" in verify_sh
    assert "UTF8Encoding]::new($false)" in backup_ps1
    assert "docker cp" in backup_ps1
    assert "Remove-Item -LiteralPath $dumpPath" in backup_ps1
    assert "AllowUntrustedGpgKey" in backup_ps1
    assert "CHRONOGRAPH_GPG_ALLOW_UNTRUSTED_KEY" in backup_sh
    assert "CHRONOGRAPH_BACKUP_SERVICE-postgres" in backup_sh
    assert "-name 'chronograph-postgres-*'" in backup_sh
    assert "-name 'chronograph-*'" not in backup_sh

    for text in (verify_ps1, verify_sh):
        assert "--rm" in text
        assert "--network none" in text
        assert "--exit-on-error" in text
        assert "--single-transaction" in text
        assert "chronograph_restore_verify" in text
        assert "pg_isready -h 127.0.0.1" in text
        assert "server_version_num" in text
        assert "WARNING" in text or "Write-Warning" in text
        assert "missing required non-empty 'alembic_revision'" in text
        assert "missing required non-empty 'table_row_counts'" in text

    expected_tables = _expected_tables()
    assert len(expected_tables) == 20
    for table_name in expected_tables:
        assert f'"{table_name}"' in verify_ps1, f"Missing {table_name} in verify_postgres_restore.ps1"
        assert f'"{table_name}"' in verify_sh, f"Missing {table_name} in verify_postgres_restore.sh"

    gitignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    for pattern in (
        "backups/",
        "*.dump",
        "*.dump.gpg",
        "*.dump.age",
        "*.dump.sha256",
        "*.dump.toc",
        "*.dump.manifest.json",
        "*.dump.partial",
    ):
        assert pattern in gitignore


def test_dr_powershell_scripts_parse_without_syntax_errors() -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    for name in ("backup_postgres.ps1", "verify_postgres_restore.ps1"):
        script_path = (DR_DIR / name).resolve()
        cmd = (
            "$tokens=$null; $errors=$null; "
            "[System.Management.Automation.Language.Parser]::ParseFile("
            f"{_ps_quote(str(script_path))}, [ref]$tokens, [ref]$errors) | Out-Null; "
            "if ($errors.Count -gt 0) { "
            "$errors | ForEach-Object { Write-Error $_.ToString() }; exit 1 }"
        )
        res = subprocess.run([pwsh, "-NoProfile", "-Command", cmd], capture_output=True, text=True)
        assert res.returncode == 0, f"Syntax error in {name}: {res.stderr}"


@pytest.mark.parametrize(
    ("service", "database_name", "extra"),
    [
        ("airflow-postgres", "", {}),
        ("medicore-postgres", "", {}),
        ("chronograph-airflow-db", "", {}),
        ("POSTGRES", "", {}),
        ("unrelated-db", "", {}),
        ("postgres", "airflow", {}),
        ("postgres", "medicore", {}),
        ("postgres", "CHRONOGRAPH", {}),
        ("postgres", "", {"retention_days": 0}),
        ("postgres", "", {"remove_plaintext": True}),
        ("postgres", "", {"gpg_recipient": "ops@example.com", "missing_gpg": True}),
    ],
)
def test_powershell_backup_rejects_invalid_targets_before_docker(
    tmp_path: Path, service: str, database_name: str, extra: dict[str, object]
) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    backup_dir = tmp_path / "should-not-exist"
    res, marker, _, _, docker_log = _run_ps_mocked_backup(
        pwsh,
        backup_dir,
        container_ids=[],
        inspect_line="",
        service=service,
        database_name=database_name,
        **extra,  # type: ignore[arg-type]
    )
    assert res.returncode != 0
    assert not backup_dir.exists()
    assert not marker.exists()
    assert not docker_log.exists()


@pytest.mark.parametrize(
    ("kwargs", "expected_snippet"),
    [
        ({"container_ids": [], "inspect_line": ""}, "Expected exactly 1 running container"),
        ({"container_ids": ["c1", "c2"], "inspect_line": ""}, "Expected exactly 1 running container"),
        (
            {"container_ids": ["c1"], "inspect_line": "malformed-no-pipes"},
            "Unexpected container metadata format",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-airflow-db|chronograph|postgres"},
            "Refusing forbidden container",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/medicore-postgres|chronograph|postgres"},
            "Refusing forbidden container",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-postgres|medicore|postgres"},
            "Refusing Compose project",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-postgres|chronograph|airflow-postgres"},
            "Refusing Compose service label",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/other-postgres|chronograph|postgres"},
            "Refusing container name",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "env_db": "other_db",
            },
            "Refusing configured database",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "other_db|160004|16.4",
            },
            "Refusing live database",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|159999|15.9",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|170000|17.0",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|not-a-number|16.4",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_exit": 1,
            },
            "PostgreSQL preflight verification failed",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "database_user": "bad;user",
            },
            "Invalid characters",
        ),
    ],
)
def test_powershell_backup_fails_closed_on_mismatched_container_or_version(
    tmp_path: Path, kwargs: dict[str, object], expected_snippet: str
) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    backup_dir = tmp_path / "should-not-exist"
    res, marker, _, _, _ = _run_ps_mocked_backup(pwsh, backup_dir, **kwargs)  # type: ignore[arg-type]
    assert res.returncode != 0
    assert expected_snippet in (res.stdout + res.stderr)
    assert not backup_dir.exists()
    assert not marker.exists()


@pytest.mark.parametrize(
    ("service", "database_name", "extra"),
    [
        ("airflow-postgres", "", {}),
        ("medicore-postgres", "", {}),
        ("chronograph-airflow-db", "", {}),
        ("POSTGRES", "", {}),
        ("unrelated-db", "", {}),
        ("", "", {}),
        ("postgres", "airflow", {}),
        ("postgres", "medicore", {}),
        ("postgres", "CHRONOGRAPH", {}),
        ("postgres", "", {"retention_days": "0"}),
        ("postgres", "", {"remove_plaintext": True}),
        ("postgres", "", {"gpg_recipient": "a@b.c", "age_recipient": "age1test"}),
        ("postgres", "", {"gpg_recipient": "a@b.c", "hide_tools": True}),
        ("postgres", "", {"age_recipient": "age1test", "hide_tools": True}),
    ],
)
def test_bash_backup_rejects_invalid_targets_before_docker(
    tmp_path: Path, service: str, database_name: str, extra: dict[str, object]
) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    res, marker, docker_log, _, _ = _run_bash_mocked_backup(
        bash_exe,
        tmp_path,
        container_ids=[],
        inspect_line="",
        service=service,
        database_name=database_name,
        **extra,  # type: ignore[arg-type]
    )
    assert res.returncode == 2
    assert not (tmp_path / "should-not-exist").exists()
    assert not marker.exists()
    assert not docker_log.exists()


@pytest.mark.parametrize(
    ("kwargs", "expected_snippet"),
    [
        ({"container_ids": [], "inspect_line": ""}, "Expected exactly 1 running container"),
        ({"container_ids": ["c1", "c2"], "inspect_line": ""}, "Expected exactly 1 running container"),
        (
            {"container_ids": ["c1"], "inspect_line": "malformed-no-pipes"},
            "Unexpected container metadata format",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-airflow-db|chronograph|postgres"},
            "Refusing forbidden container",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/medicore-postgres|chronograph|postgres"},
            "Refusing forbidden container",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-postgres|medicore|postgres"},
            "Refusing Compose project",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/chronograph-postgres|chronograph|airflow-postgres"},
            "Refusing Compose service label",
        ),
        (
            {"container_ids": ["c1"], "inspect_line": "/other-postgres|chronograph|postgres"},
            "Refusing container name",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "env_db": "other_db",
            },
            "Refusing configured database",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "other_db|160004|16.4",
            },
            "Refusing live database",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|159999|15.9",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|170000|17.0",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_line": "chronograph|not-a-number|16.4",
            },
            "Refusing PostgreSQL version",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "preflight_exit": 1,
            },
            "PostgreSQL preflight verification failed",
        ),
        (
            {
                "container_ids": ["c1"],
                "inspect_line": "/chronograph-postgres|chronograph|postgres",
                "database_user": "bad;user",
            },
            "Invalid characters",
        ),
    ],
)
def test_bash_backup_fails_closed_on_mismatched_container_or_version(
    tmp_path: Path, kwargs: dict[str, object], expected_snippet: str
) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    res, marker, _, _, _ = _run_bash_mocked_backup(bash_exe, tmp_path, **kwargs)  # type: ignore[arg-type]
    assert res.returncode != 0
    assert expected_snippet in res.stderr
    assert not (tmp_path / "should-not-exist").exists()
    assert not marker.exists()


def test_powershell_backup_positive_path_bom_free_and_retention(tmp_path: Path) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    backup_dir = tmp_path / "backups"
    seeded = _seed_expired_artifacts(backup_dir)

    res, marker, rm_marker, _, _ = _run_ps_mocked_backup(
        pwsh,
        backup_dir,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        apply_retention=False,
    )
    assert res.returncode == 0, res.stderr
    assert marker.exists() and rm_marker.exists()
    manifests = [path for path in backup_dir.glob("chronograph-postgres-*.dump.manifest.json") if path != seeded["eligible_manifest"]]
    assert len(manifests) == 1
    assert not list(backup_dir.glob("*.partial"))

    raw = manifests[0].read_bytes()
    assert not raw.startswith(b"\xef\xbb\xbf"), "Manifest must be BOM-free UTF-8"
    data = json.loads(raw.decode("utf-8"))
    dump_path = backup_dir / data["backup_file"]
    assert dump_path.exists()
    assert data["schema_version"] == 2
    assert data["project"] == "chronograph"
    assert data["service"] == "postgres"
    assert data["container_name"] == "chronograph-postgres"
    assert data["database_name"] == "chronograph"
    assert data["alembic_revision"] == HEAD_ALEMBIC_REV
    assert data["backup_bytes"] == dump_path.stat().st_size == data["plaintext_bytes"]
    assert data["sha256"] == data["plaintext_sha256"]
    assert data["sha256"] == hashlib.sha256(dump_path.read_bytes()).hexdigest()
    assert len(data["table_row_counts"]) == 20

    # Dry-run kept all seeded files
    assert all(p.exists() for p in seeded.values())
    assert "[DRY-RUN]" in res.stdout
    assert "chronograph-airflow-" not in res.stdout
    assert "chronograph-notes.txt" not in res.stdout

    # Apply retention deletes ONLY eligible chronograph-postgres-* artifacts
    res2, _, _, _, _ = _run_ps_mocked_backup(
        pwsh,
        backup_dir,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        apply_retention=True,
    )
    assert res2.returncode == 0, res2.stderr
    assert not seeded["eligible_dump"].exists()
    assert not seeded["eligible_manifest"].exists()
    assert not seeded["eligible_gpg_sha"].exists()
    for key in ("keep_airflow", "keep_notes", "keep_pg_notes", "keep_pg_bak", "keep_unrelated"):
        assert seeded[key].exists(), f"{key} must never be deleted"


def test_powershell_backup_gpg_encryption_trust_and_cleanup(tmp_path: Path) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    backup_dir = tmp_path / "enc_backups"
    res, _, _, gpg_log, _ = _run_ps_mocked_backup(
        pwsh,
        backup_dir,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        gpg_recipient="ops@example.com",
        remove_plaintext=True,
        mock_gpg=True,
    )
    assert res.returncode == 0, res.stderr
    assert "--trust-model" not in gpg_log.read_text(encoding="ascii")
    manifest_path = next(backup_dir.glob("*.manifest.json"))
    data = json.loads(manifest_path.read_bytes().decode("utf-8"))
    assert data["backup_file"].endswith(".dump.gpg")
    assert not (backup_dir / data["plaintext_file"]).exists()
    enc_path = backup_dir / data["backup_file"]
    assert enc_path.exists()
    assert data["backup_bytes"] == data["encrypted_bytes"] == enc_path.stat().st_size
    assert data["plaintext_bytes"] == 10
    assert data["encrypted_sha256"] == hashlib.sha256(enc_path.read_bytes()).hexdigest()

    # Opt-in flag passes --trust-model always
    backup_dir2 = tmp_path / "enc_untrusted"
    res2, _, _, gpg_log2, _ = _run_ps_mocked_backup(
        pwsh,
        backup_dir2,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        gpg_recipient="ops@example.com",
        allow_untrusted_gpg=True,
        mock_gpg=True,
    )
    assert res2.returncode == 0, res2.stderr
    assert "--trust-model always" in gpg_log2.read_text(encoding="ascii")


@pytest.mark.parametrize(
    "fail_kwargs",
    [
        {"toc_exit": 1},
        {"metadata_exit": 1},
        {"metadata_csv": "alembic_version,1"},
        {"metadata_csv": "__alembic_version__,0005_phase35_gateway_eval"},
        {"gpg_recipient": "ops@example.com", "remove_plaintext": True, "mock_gpg": True, "gpg_fail": True},
    ],
)
def test_powershell_backup_cleans_up_all_artifacts_on_failure(
    tmp_path: Path, fail_kwargs: dict[str, object]
) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    backup_dir = tmp_path / "fail_backups"
    res, _, rm_marker, _, _ = _run_ps_mocked_backup(
        pwsh,
        backup_dir,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        **fail_kwargs,  # type: ignore[arg-type]
    )
    assert res.returncode != 0
    assert rm_marker.exists()
    assert not backup_dir.exists() or list(backup_dir.iterdir()) == []


def test_bash_backup_positive_path_encryption_and_retention(tmp_path: Path) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    backup_dir = tmp_path / "backups"
    seeded = _seed_expired_artifacts(backup_dir)

    res, marker, _, rm_marker, _ = _run_bash_mocked_backup(
        bash_exe,
        tmp_path,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=backup_dir,
        apply_retention=False,
    )
    assert res.returncode == 0, res.stderr
    assert marker.exists() and rm_marker.exists()
    manifests = [path for path in backup_dir.glob("chronograph-postgres-*.dump.manifest.json") if path != seeded["eligible_manifest"]]
    assert len(manifests) == 1
    data = json.loads(manifests[0].read_bytes().decode("utf-8"))
    dump_path = backup_dir / data["backup_file"]
    assert data["schema_version"] == 2
    assert data["backup_bytes"] == dump_path.stat().st_size == data["plaintext_bytes"]
    assert data["alembic_revision"] == HEAD_ALEMBIC_REV
    assert len(data["table_row_counts"]) == 20
    assert all(p.exists() for p in seeded.values())
    assert "[DRY-RUN]" in res.stdout
    assert "chronograph-airflow-" not in res.stdout
    assert "chronograph-notes.txt" not in res.stdout

    # Apply retention deletes ONLY eligible chronograph-postgres-* artifacts
    res2, _, _, _, _ = _run_bash_mocked_backup(
        bash_exe,
        tmp_path,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=backup_dir,
        apply_retention=True,
    )
    assert res2.returncode == 0, res2.stderr
    assert not seeded["eligible_dump"].exists()
    assert not seeded["eligible_manifest"].exists()
    assert not seeded["eligible_gpg_sha"].exists()
    for key in ("keep_airflow", "keep_notes", "keep_pg_notes", "keep_pg_bak", "keep_unrelated"):
        assert seeded[key].exists(), f"{key} must never be deleted"

    # GPG without opt-in omits --trust-model always and updates backup_file/backup_bytes
    enc_dir = tmp_path / "enc"
    res3, _, _, _, gpg_log = _run_bash_mocked_backup(
        bash_exe,
        tmp_path / "gpg_case",
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=enc_dir,
        gpg_recipient="ops@example.com",
        remove_plaintext=True,
        mock_gpg=True,
    )
    assert res3.returncode == 0, res3.stderr
    assert "--trust-model" not in gpg_log.read_text(encoding="ascii")
    enc_manifest = json.loads(next(enc_dir.glob("*.manifest.json")).read_text(encoding="utf-8"))
    assert enc_manifest["backup_file"].endswith(".dump.gpg")
    assert not (enc_dir / enc_manifest["plaintext_file"]).exists()
    enc_file = enc_dir / enc_manifest["backup_file"]
    assert enc_manifest["backup_bytes"] == enc_manifest["encrypted_bytes"] == enc_file.stat().st_size

    # Age encryption + opt-in GPG untrusted flag check
    age_dir = tmp_path / "age"
    res4, _, _, _, _ = _run_bash_mocked_backup(
        bash_exe,
        tmp_path / "age_case",
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=age_dir,
        age_recipient="age1recipient",
        remove_plaintext=True,
        mock_age=True,
    )
    assert res4.returncode == 0, res4.stderr
    age_manifest = json.loads(next(age_dir.glob("*.manifest.json")).read_text(encoding="utf-8"))
    assert age_manifest["backup_file"].endswith(".dump.age")

    enc_untrusted_dir = tmp_path / "enc_untrusted"
    res5, _, _, _, gpg_log5 = _run_bash_mocked_backup(
        bash_exe,
        tmp_path / "gpg_untrusted_case",
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=enc_untrusted_dir,
        gpg_recipient="ops@example.com",
        allow_untrusted_gpg=True,
        mock_gpg=True,
    )
    assert res5.returncode == 0, res5.stderr
    assert "--trust-model always" in gpg_log5.read_text(encoding="ascii")


@pytest.mark.parametrize(
    "fail_kwargs",
    [
        {"toc_exit": 1},
        {"metadata_exit": 1},
        {"metadata_csv": "alembic_version,1"},
        {"metadata_csv": "__alembic_version__,0005_phase35_gateway_eval"},
        {"gpg_recipient": "ops@example.com", "remove_plaintext": True, "mock_gpg": True, "gpg_fail": True},
    ],
)
def test_bash_backup_cleans_up_all_artifacts_on_failure(
    tmp_path: Path, fail_kwargs: dict[str, object]
) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    backup_dir = tmp_path / "fail_backups"
    res, _, _, rm_marker, _ = _run_bash_mocked_backup(
        bash_exe,
        tmp_path,
        container_ids=["cid1"],
        inspect_line="/chronograph-postgres|chronograph|postgres",
        backup_dir=backup_dir,
        **fail_kwargs,  # type: ignore[arg-type]
    )
    assert res.returncode != 0
    assert rm_marker.exists()
    assert not backup_dir.exists() or list(backup_dir.iterdir()) == []


@pytest.mark.parametrize("bad_db", ["chronograph", "CHRONOGRAPH", "postgres", "airflow", "template0"])
def test_powershell_restore_rejects_unsafe_db_names(tmp_path: Path, bad_db: str) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    dump_path, manifest_path, sha_path = _write_mock_dump_fixtures(tmp_path)
    res, docker_log = _run_ps_mocked_restore(
        pwsh, dump_path, manifest_file=manifest_path, checksum_file=sha_path, verify_db_name=bad_db
    )
    assert res.returncode != 0
    assert "Refusing unsafe VerifyDbName" in (res.stdout + res.stderr)
    assert not docker_log.exists()


@pytest.mark.parametrize("bad_db", ["chronograph", "CHRONOGRAPH", "postgres", "airflow", "template0"])
def test_bash_restore_rejects_unsafe_db_names(tmp_path: Path, bad_db: str) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    dump_path, manifest_path, sha_path = _write_mock_dump_fixtures(tmp_path)
    res, docker_log = _run_bash_mocked_restore(
        bash_exe,
        tmp_path,
        dump_path,
        manifest_file=manifest_path,
        checksum_file=sha_path,
        verify_db_name=bad_db,
    )
    assert res.returncode == 2
    assert "Refusing unsafe VERIFY_DB" in res.stderr
    assert not docker_log.exists()


def test_powershell_restore_behavioral_validation(tmp_path: Path) -> None:
    pwsh = _find_powershell()
    if not pwsh:
        pytest.skip("PowerShell not installed")
    dump_path, manifest_path, sha_path = _write_mock_dump_fixtures(tmp_path)

    # Positive path + isolation flags check
    res, docker_log = _run_ps_mocked_restore(
        pwsh, dump_path, manifest_file=manifest_path, checksum_file=sha_path
    )
    assert res.returncode == 0, res.stderr
    assert "ISOLATED RESTORE VERIFICATION PASSED" in res.stdout
    log_text = docker_log.read_text(encoding="ascii")
    assert "--rm" in log_text and "--network none" in log_text and ":ro" in log_text

    # Encrypted file rejected before Docker
    gpg_path = tmp_path / "x.dump.gpg"
    gpg_path.write_bytes(b"enc")
    res_enc, _ = _run_ps_mocked_restore(pwsh, gpg_path)
    assert res_enc.returncode != 0 and "Decrypt backup" in (res_enc.stdout + res_enc.stderr)

    # Missing alembic_revision rejected before Docker
    bad_dir = tmp_path / "missing_rev"
    bad_dir.mkdir()
    bd, bm, bs = _write_mock_dump_fixtures(bad_dir, alembic_rev="")
    res_rev, bad_log = _run_ps_mocked_restore(pwsh, bd, manifest_file=bm, checksum_file=bs)
    assert res_rev.returncode != 0 and "alembic_revision" in (res_rev.stdout + res_rev.stderr)
    assert not bad_log.exists()

    # Empty table_row_counts rejected before Docker
    empty_dir = tmp_path / "empty_counts"
    empty_dir.mkdir()
    ed, em, es = _write_mock_dump_fixtures(empty_dir, counts={})
    res_cnt, empty_log = _run_ps_mocked_restore(pwsh, ed, manifest_file=em, checksum_file=es)
    assert res_cnt.returncode != 0 and "table_row_counts" in (res_cnt.stdout + res_cnt.stderr)
    assert not empty_log.exists()

    # Bad checksum rejected before Docker
    chk_dir = tmp_path / "bad_sha"
    chk_dir.mkdir()
    cd, cm, cs = _write_mock_dump_fixtures(chk_dir)
    cs.write_text(("0" * 64) + f"  {cd.name}\n", encoding="ascii")
    res_sha, sha_log = _run_ps_mocked_restore(pwsh, cd, manifest_file=cm, checksum_file=cs)
    assert res_sha.returncode != 0 and "mismatch" in (res_sha.stdout + res_sha.stderr).lower()
    assert not sha_log.exists()

    # Non-PG-16 verify image rejected
    res_pg15, _ = _run_ps_mocked_restore(
        pwsh, dump_path, manifest_file=manifest_path, checksum_file=sha_path, pg_ver_line="150008|15.8"
    )
    assert res_pg15.returncode != 0 and "Only PostgreSQL major version 16" in (
        res_pg15.stdout + res_pg15.stderr
    )

    # Row-count mismatch fails restore and cleans up ephemeral container
    res_mm, log_mm = _run_ps_mocked_restore(
        pwsh,
        dump_path,
        manifest_file=manifest_path,
        checksum_file=sha_path,
        rows_csv=_sample_row_counts_csv(offset=5),
    )
    assert res_mm.returncode != 0 and "Row count mismatch" in (res_mm.stdout + res_mm.stderr)
    assert "rm -f chronograph-dr-verify-" in log_mm.read_text(encoding="ascii")

    # Mid-restore pg_restore failure aborts loudly AND cleans up ephemeral container
    fail_dir = tmp_path / "mid_restore_fail"
    fail_dir.mkdir()
    fd, fm, fs = _write_mock_dump_fixtures(fail_dir)
    res_fail, fail_log = _run_ps_mocked_restore(
        pwsh, fd, manifest_file=fm, checksum_file=fs, restore_exit=2
    )
    assert res_fail.returncode != 0 and "pg_restore failed" in (res_fail.stdout + res_fail.stderr)
    assert "rm -f chronograph-dr-verify-" in fail_log.read_text(encoding="ascii")


def test_bash_restore_behavioral_and_cross_platform_ps1_manifest(tmp_path: Path) -> None:
    pwsh = _find_powershell()
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")

    dump_path, manifest_path, sha_path = _write_mock_dump_fixtures(tmp_path)
    res, docker_log = _run_bash_mocked_restore(
        bash_exe, tmp_path / "ok", dump_path, manifest_file=manifest_path, checksum_file=sha_path
    )
    assert res.returncode == 0, res.stderr
    assert "ISOLATED RESTORE VERIFICATION PASSED" in res.stdout
    log_text = docker_log.read_text(encoding="ascii")
    assert "--rm" in log_text and "--network none" in log_text and ":ro" in log_text

    # Missing .sha256 warns cleanly
    noshadir = tmp_path / "nosha"
    noshadir.mkdir()
    nd, nm, _ = _write_mock_dump_fixtures(noshadir, write_sha=False)
    res_warn, _ = _run_bash_mocked_restore(bash_exe, tmp_path / "warn", nd, manifest_file=nm)
    assert res_warn.returncode == 0 and "WARNING" in res_warn.stderr

    # Missing alembic_revision and empty counts rejected before Docker
    bad_dir = tmp_path / "missing_rev"
    bad_dir.mkdir()
    bd, bm, bs = _write_mock_dump_fixtures(bad_dir, alembic_rev="")
    res_rev, bad_log = _run_bash_mocked_restore(
        bash_exe, tmp_path / "rev_run", bd, manifest_file=bm, checksum_file=bs
    )
    assert res_rev.returncode != 0 and "alembic_revision" in res_rev.stderr
    assert not bad_log.exists()

    empty_dir = tmp_path / "empty_counts"
    empty_dir.mkdir()
    ed, em, es = _write_mock_dump_fixtures(empty_dir, counts={})
    res_cnt, empty_log = _run_bash_mocked_restore(
        bash_exe, tmp_path / "cnt_run", ed, manifest_file=em, checksum_file=es
    )
    assert res_cnt.returncode != 0 and "table_row_counts" in res_cnt.stderr
    assert not empty_log.exists()

    # Non-PG-16 verify image rejected and container cleaned up
    res_pg15, pg15_log = _run_bash_mocked_restore(
        bash_exe,
        tmp_path / "pg15_run",
        dump_path,
        manifest_file=manifest_path,
        checksum_file=sha_path,
        pg_ver_line="150008|15.8",
    )
    assert res_pg15.returncode != 0 and "Only PostgreSQL major version 16" in res_pg15.stderr
    assert "rm -f chronograph-dr-verify-" in pg15_log.read_text(encoding="ascii")

    # Mid-restore pg_restore failure aborts cleanly and destroys verify container
    res_mid, mid_log = _run_bash_mocked_restore(
        bash_exe,
        tmp_path / "mid_fail_run",
        dump_path,
        manifest_file=manifest_path,
        checksum_file=sha_path,
        restore_exit=2,
    )
    assert res_mid.returncode != 0
    assert "rm -f chronograph-dr-verify-" in mid_log.read_text(encoding="ascii")

    # Cross-platform F5 regression: manifest written by PowerShell 5.1 reads strictly in Bash/Python
    if pwsh:
        ps_backup_dir = tmp_path / "ps_to_bash"
        res_ps, _, _, _, _ = _run_ps_mocked_backup(
            pwsh,
            ps_backup_dir,
            container_ids=["cid1"],
            inspect_line="/chronograph-postgres|chronograph|postgres",
        )
        assert res_ps.returncode == 0, res_ps.stderr
        ps_manifest = next(ps_backup_dir.glob("*.manifest.json"))
        ps_dump = next(ps_backup_dir.glob("*.dump"))
        ps_sha = Path(f"{ps_dump}.sha256")
        assert not ps_manifest.read_bytes().startswith(b"\xef\xbb\xbf")
        res_xplat, _ = _run_bash_mocked_restore(
            bash_exe,
            tmp_path / "xplat_run",
            ps_dump,
            manifest_file=ps_manifest,
            checksum_file=ps_sha,
        )
        assert res_xplat.returncode == 0, res_xplat.stderr
        assert "ISOLATED RESTORE VERIFICATION PASSED" in res_xplat.stdout


def test_bash_backup_cleans_up_on_sigterm(tmp_path: Path) -> None:
    bash_exe = _find_working_posix_bash()
    if not bash_exe:
        pytest.skip("Runnable POSIX bash unavailable in this environment")
    stub_dir = tmp_path / "sig_bin"
    stub_dir.mkdir(parents=True, exist_ok=True)
    _write_python3_shim(stub_dir)
    backup_dir = tmp_path / "sig_backups"
    pg_dump_marker = tmp_path / "pg_dump_started.marker"
    rm_marker = tmp_path / "sig_rm.marker"
    stub = stub_dir / "docker"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        'joined="$*"\n'
        'case "$joined" in\n'
        '  *" ps -q "*) printf "cid1\\n" ;;\n'
        '  inspect*) printf "/chronograph-postgres|chronograph|postgres\\n" ;;\n'
        '  *POSTGRES_USER*) printf "chronograph" ;;\n'
        '  *POSTGRES_DB*) printf "chronograph" ;;\n'
        '  *server_version_num*) printf "chronograph|160004|16.4\\n" ;;\n'
        f'  *" rm -f "*) echo rm > "{_to_bash_path(rm_marker)}" ;;\n'
        f'  *pg_dump*) echo started > "{_to_bash_path(pg_dump_marker)}"; sleep 0.4; printf "PARTIAL" ;;\n'
        '  *) echo "unexpected: $joined" >&2; exit 97 ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    script_path = _to_bash_path(DR_DIR / "backup_postgres.sh")
    driver = (
        f'export PATH="{_to_bash_path(stub_dir)}:$PATH"; '
        f'export CHRONOGRAPH_BACKUP_DIR="{_to_bash_path(backup_dir)}"; '
        f'"{bash_exe}" "{script_path}" & '
        'child_pid=$!; '
        f'for _ in $(seq 1 50); do [ -f "{_to_bash_path(pg_dump_marker)}" ] && break; sleep 0.05; done; '
        'kill -TERM "$child_pid"; '
        'wait "$child_pid"; rc=$?; exit "$rc"'
    )
    res = subprocess.run([bash_exe, "-c", driver], capture_output=True, text=True, timeout=60)
    assert res.returncode != 0
    assert rm_marker.exists(), "SIGTERM trap must remove container temp files"
    assert not backup_dir.exists() or list(backup_dir.iterdir()) == []
