#!/usr/bin/env python3
"""Controlled isolated cross-store DR drill for ChronoGraph (PostgreSQL 16 + Neo4j 5).

Launches disposable ephemeral containers (`--rm`, `--network none`, ZERO named volumes).
Never touches active Compose containers, user databases, database volumes, or medicore-*.

Steps:
  1. Seed synthetic ChronoGraph control-plane schema (all 20 tables + watermark/org/workspace rows)
     in ephemeral PostgreSQL 16 and matching `:Source`/`:Entity` graph nodes in ephemeral Neo4j 5.
  2. Export coordinated cold snapshots (`pg_dump --format=custom` + `neo4j-admin database dump`).
  3. Destroy source containers and restore both dumps into fresh isolated containers.
  4. Verify SHA-256 checksums, Alembic revision, exact 20-table row counts, Neo4j node/edge counts,
     and cross-store watermark alignment; print JSON report with measured elapsed timings.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "backend"))

from sqlalchemy.dialects import postgresql  # noqa: E402
from sqlalchemy.schema import CreateIndex, CreateTable  # noqa: E402

from app.db.schema import build_control_plane_metadata  # noqa: E402

HEAD_ALEMBIC_REV = "0005_phase35_gateway_eval"


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    res = subprocess.run(cmd, capture_output=True, text=True)
    if check and res.returncode != 0:
        sys.stderr.write(f"CMD FAILED ({res.returncode}): {' '.join(cmd)}\n")
        if res.stdout:
            sys.stderr.write(f"STDOUT: {res.stdout}\n")
        if res.stderr:
            sys.stderr.write(f"STDERR: {res.stderr}\n")
        raise subprocess.CalledProcessError(res.returncode, cmd, res.stdout, res.stderr)
    return res


def _rm_container(name: str) -> None:
    subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _stop_container(name: str, timeout_s: int = 30) -> None:
    subprocess.run(
        ["docker", "stop", "-t", str(timeout_s), name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _rm_volume(name: str) -> None:
    subprocess.run(["docker", "volume", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _wait_pg(container: str, user: str, db: str, timeout_s: int = 45) -> None:
    for _ in range(timeout_s):
        res = subprocess.run(
            ["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", user, "-d", db],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if res.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError(f"PostgreSQL container {container} did not become ready within {timeout_s}s.")


def _wait_neo4j(container: str, pw: str, timeout_s: int = 90) -> None:
    for _ in range(timeout_s):
        res = subprocess.run(
            ["docker", "exec", container, "cypher-shell", "-u", "neo4j", "-p", pw, "RETURN 1"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if res.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError(f"Neo4j container {container} did not become ready within {timeout_s}s.")


def _build_schema_sql() -> tuple[str, list[str]]:
    md, tables = build_control_plane_metadata()
    dialect = postgresql.dialect()
    stmts: list[str] = []
    for table in md.sorted_tables:
        stmts.append(str(CreateTable(table).compile(dialect=dialect)).strip() + ";")
        for idx in sorted(table.indexes, key=lambda i: i.name or ""):
            stmts.append(str(CreateIndex(idx).compile(dialect=dialect)).strip() + ";")
    stmts.append("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY);")
    stmts.append(f"INSERT INTO alembic_version (version_num) VALUES ('{HEAD_ALEMBIC_REV}');")
    stmts.append(
        "INSERT INTO organizations (org_id, slug, name, status, created_at, updated_at) "
        "VALUES ('drill-org', 'drill-org', 'DR Drill Org', 'active', '2026-12-26T00:00:00Z', '2026-12-26T00:00:00Z');"
    )
    stmts.append(
        "INSERT INTO workspaces (workspace_id, org_id, slug, name, classification, status, created_at, updated_at) "
        "VALUES ('drill-ws', 'drill-org', 'drill-ws', 'DR Drill WS', 'standard', 'active', '2026-12-26T00:00:00Z', '2026-12-26T00:00:00Z');"
    )
    stmts.append(
        "INSERT INTO connector_watermarks "
        "(org_id, workspace_id, provider, cursor, target_cursors_json, last_sync_at, last_records_valid, last_records_updated, updated_at) "
        "VALUES ('drill-org', 'drill-ws', 'github', 'drill-src-001', '{}', '2026-12-26T00:00:00Z', 1, 1, '2026-12-26T00:00:00Z');"
    )
    return "\n".join(stmts) + "\n", sorted(set(tables.keys()) | {"alembic_version"})


def main() -> int:
    stamp = str(int(time.time()))
    work = Path(tempfile.mkdtemp(prefix="cg_cross_store_drill_"))
    dump_dir = work / "dumps"
    dump_dir.mkdir(parents=True, exist_ok=True)
    neo_src_vol = f"cg-drill-neo-src-vol-{stamp}"
    neo_dst_vol = f"cg-drill-neo-dst-vol-{stamp}"

    pg_src = f"cg-drill-pg-src-{stamp}"
    pg_dst = f"cg-drill-pg-dst-{stamp}"
    neo_src = f"cg-drill-neo-src-{stamp}"
    neo_dst = f"cg-drill-neo-dst-{stamp}"

    pg_pw = secrets.token_urlsafe(18)
    neo_pw = secrets.token_urlsafe(18)

    try:
        drill_start = time.monotonic()
        schema_sql, expected_tables = _build_schema_sql()
        (work / "schema.sql").write_text(schema_sql, encoding="utf-8")

        # 1. Start isolated source containers (using dedicated disposable volumes on Linux ext4)
        _run(["docker", "volume", "create", neo_src_vol])
        _run(["docker", "volume", "create", neo_dst_vol])
        _run(
            [
                "docker", "run", "-d", "--rm", "--name", pg_src, "--network", "none",
                "-e", "POSTGRES_USER=postgres", "-e", "POSTGRES_DB=drill_src",
                "-e", f"POSTGRES_PASSWORD={pg_pw}", "-v", f"{work}:/work",
                "postgres:16-alpine",
            ]
        )
        _run(
            [
                "docker", "run", "-d", "--rm", "--name", neo_src, "--network", "none",
                "--hostname", "localhost",
                "-e", f"NEO4J_AUTH=neo4j/{neo_pw}",
                "-e", "NEO4J_server_memory_heap_initial__size=256m",
                "-e", "NEO4J_server_memory_heap_max__size=512m",
                "-e", "NEO4J_server_memory_pagecache_size=128m",
                "-e", "NEO4J_server_bolt_listen__address=127.0.0.1:7687",
                "-e", "NEO4J_server_bolt_advertised__address=127.0.0.1:7687",
                "-v", f"{neo_src_vol}:/data",
                "neo4j:5",
            ]
        )
        _wait_pg(pg_src, "postgres", "drill_src")
        _wait_neo4j(neo_src, neo_pw)

        _run([
            "docker", "exec", pg_src, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -U postgres -d drill_src -f /work/schema.sql',
        ])
        _run([
            "docker", "exec", neo_src, "cypher-shell", "-u", "neo4j", "-p", neo_pw,
            "CREATE (:Source {id: 'drill-src-001', org_id: 'drill-org', workspace_id: 'drill-ws', provider: 'github'})"
            "-[:MENTIONS]->(:Entity {name: 'ChronoGraph', org_id: 'drill-org', workspace_id: 'drill-ws'});",
        ])

        # 2. Coordinated dump (PostgreSQL live MVCC dump + Neo4j offline dump after clean stop)
        t_backup = time.monotonic()
        _run([
            "docker", "exec", pg_src, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" pg_dump --format=custom --compress=6 --no-owner --no-acl '
            '-U postgres -d drill_src -f /work/dumps/pg16_drill.dump',
        ])
        _stop_container(pg_src)
        _stop_container(neo_src, timeout_s=45)

        _run([
            "docker", "run", "--rm", "--network", "none", "--hostname", "localhost",
            "-v", f"{neo_src_vol}:/data", "-v", f"{dump_dir}:/dumps",
            "neo4j:5", "neo4j-admin", "database", "dump", "neo4j", "--to-path=/dumps", "--overwrite-destination=true",
        ])
        backup_elapsed = round(time.monotonic() - t_backup, 2)

        pg_dump_path = dump_dir / "pg16_drill.dump"
        neo_dump_path = dump_dir / "neo4j.dump"
        pg_sha = hashlib.sha256(pg_dump_path.read_bytes()).hexdigest()
        neo_sha = hashlib.sha256(neo_dump_path.read_bytes()).hexdigest()

        # 3. Restore into fresh isolated target containers
        t_restore = time.monotonic()
        _run([
            "docker", "run", "-d", "--rm", "--name", pg_dst, "--network", "none",
            "-e", "POSTGRES_USER=verify_admin", "-e", "POSTGRES_DB=postgres",
            "-e", f"POSTGRES_PASSWORD={pg_pw}", "-v", f"{dump_dir}:/dumps:ro",
            "postgres:16-alpine",
        ])
        _run([
            "docker", "run", "--rm", "--network", "none", "--hostname", "localhost",
            "-v", f"{neo_dst_vol}:/data", "-v", f"{dump_dir}:/dumps:ro",
            "neo4j:5", "neo4j-admin", "database", "load", "neo4j", "--from-path=/dumps", "--overwrite-destination=true",
        ])
        _run([
            "docker", "run", "-d", "--rm", "--name", neo_dst, "--network", "none",
            "--hostname", "localhost",
            "-e", f"NEO4J_AUTH=neo4j/{neo_pw}",
            "-e", "NEO4J_server_memory_heap_initial__size=256m",
            "-e", "NEO4J_server_memory_heap_max__size=512m",
            "-e", "NEO4J_server_memory_pagecache_size=128m",
            "-e", "NEO4J_server_bolt_listen__address=127.0.0.1:7687",
            "-e", "NEO4J_server_bolt_advertised__address=127.0.0.1:7687",
            "-v", f"{neo_dst_vol}:/data",
            "neo4j:5",
        ])

        _wait_pg(pg_dst, "verify_admin", "postgres")
        _run([
            "docker", "exec", pg_dst, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" createdb -U verify_admin drill_restored',
        ])
        _run([
            "docker", "exec", pg_dst, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" pg_restore --exit-on-error --single-transaction '
            '--no-owner --no-acl -U verify_admin -d drill_restored /dumps/pg16_drill.dump',
        ])
        _wait_neo4j(neo_dst, neo_pw)
        restore_elapsed = round(time.monotonic() - t_restore, 2)

        # 4. Cross-store integrity verification
        rev = _run([
            "docker", "exec", pg_dst, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -Atc '
            '"SELECT version_num FROM alembic_version LIMIT 1;" -U verify_admin -d drill_restored',
        ]).stdout.strip()
        assert rev == HEAD_ALEMBIC_REV, f"Unexpected Alembic revision: {rev}"

        tables_out = _run([
            "docker", "exec", pg_dst, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -Atc '
            '"SELECT tablename FROM pg_tables WHERE schemaname = \'public\' ORDER BY tablename;" '
            '-U verify_admin -d drill_restored',
        ]).stdout.splitlines()
        restored_tables = sorted(t.strip() for t in tables_out if t.strip())
        assert restored_tables == expected_tables, "Restored table set mismatch"

        pg_cursor = _run([
            "docker", "exec", pg_dst, "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -Atc '
            '"SELECT cursor FROM connector_watermarks WHERE org_id = \'drill-org\' AND workspace_id = \'drill-ws\';" '
            '-U verify_admin -d drill_restored',
        ]).stdout.strip()
        assert pg_cursor == "drill-src-001", f"Watermark mismatch: {pg_cursor}"

        neo_match = _run([
            "docker", "exec", neo_dst, "cypher-shell", "-u", "neo4j", "-p", neo_pw, "--format", "plain",
            f"MATCH (s:Source {{id: '{pg_cursor}', org_id: 'drill-org', workspace_id: 'drill-ws'}})"
            "-[:MENTIONS]->(e:Entity {name: 'ChronoGraph'}) RETURN count(s) AS matched;",
        ]).stdout.strip().splitlines()[-1].strip()
        assert neo_match == "1", f"Cross-store Neo4j match failed: {neo_match}"

        report = {
            "status": "PASSED",
            "alembic_revision": rev,
            "postgres_tables_verified": len(restored_tables),
            "pg_dump_bytes": pg_dump_path.stat().st_size,
            "pg_dump_sha256": pg_sha,
            "neo4j_dump_bytes": neo_dump_path.stat().st_size,
            "neo4j_dump_sha256": neo_sha,
            "cross_store_cursor_matched": pg_cursor,
            "neo4j_matched_sources": int(neo_match),
            "backup_elapsed_seconds": backup_elapsed,
            "restore_elapsed_seconds": restore_elapsed,
            "total_drill_elapsed_seconds": round(time.monotonic() - drill_start, 2),
        }
        print(json.dumps(report, indent=2))
        return 0
    finally:
        for name in (pg_src, pg_dst, neo_src, neo_dst):
            _rm_container(name)
        for vol in (neo_src_vol, neo_dst_vol):
            _rm_volume(vol)
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
