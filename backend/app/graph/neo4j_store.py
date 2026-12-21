from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import networkx as nx
from neo4j import GraphDatabase

from app.auth.context import TenantContext, resolve_tenant_scope
from app.config import NEO4J_PASSWORD, NEO4J_URI, NEO4J_USERNAME, settings
from app.extraction.models import ExtractionResult
from app.graph.memory_store import LocalGraphStore
from app.graph.schema import (
    LEGACY_GLOBAL_CONSTRAINT_DROPS,
    SCHEMA_STATEMENTS,
    make_canonical_key,
    make_scoped_key,
    validate_entity_label,
    validate_relation_type,
)
from app.ingestion.normalizer import (
    is_within_time_window,
    normalize_bound_timestamp,
    normalize_timestamp,
    try_parse_utc_datetime,
    utc_sort_key,
)
from app.observability import redact_secrets

logger = logging.getLogger(__name__)


class GraphStore:
    """Tenant-partitioned Temporal Knowledge Graph store backed by Neo4j 5 with Demo Graph fallback."""

    def __init__(
        self,
        uri: str | None = None,
        username: str | None = None,
        password: str | None = None,
        storage_dir: str | None = None,
        driver: Any | None = None,
        *,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
    ):
        self.uri = NEO4J_URI if uri is None else uri
        self.username = NEO4J_USERNAME if username is None else username
        self.password = NEO4J_PASSWORD if password is None else password
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        state_root = Path(storage_dir or settings.storage_dir)
        self.local_store = LocalGraphStore(
            state_file=state_root / "graph_state.json",
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        self.driver = driver
        self._injected_driver = driver is not None
        self._driver_lock = threading.RLock()
        self._closed = False
        self._last_connect_attempt = 0.0
        self.connection_error: str | None = None

        if self.driver is None:
            self._connect()
        else:
            try:
                self.ensure_schema()
            except Exception as exc:
                logger.warning("Failed ensuring Neo4j schema on injected driver: %s", exc)

    def _resolve_scope(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> tuple[str, str]:
        return resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )

    def _connect(self) -> None:
        with self._driver_lock:
            if self._closed:
                return
            self._last_connect_attempt = time.monotonic()
            if not (self.uri or "").strip():
                self.driver = None
                self.connection_error = "Neo4j URI is not configured."
                return
            try:
                drv = GraphDatabase.driver(
                    self.uri,
                    auth=(self.username, self.password),
                    connection_timeout=1.2,
                    connection_acquisition_timeout=1.5,
                )
                drv.verify_connectivity()
                self.driver = drv
                self.connection_error = None
                self.ensure_schema()
            except Exception as exc:
                self.driver = None
                self.connection_error = redact_secrets(
                    str(exc),
                    (self.password,) if self.password else (),
                )

    def check_health(
        self,
        *,
        attempt_reconnect: bool = False,
        min_retry_interval: float = 10.0,
    ) -> dict[str, Any]:
        """Verify live Neo4j Bolt connectivity without returning stale status or breaking mocks."""
        with self._driver_lock:
            if self.driver is not None and not self._injected_driver:
                verify_fn = getattr(self.driver, "verify_connectivity", None)
                if callable(verify_fn):
                    try:
                        verify_fn()
                        self.connection_error = None
                    except Exception as exc:
                        msg = redact_secrets(
                            str(exc),
                            (self.password,) if self.password else (),
                        )
                        self._close_driver_only()
                        self.connection_error = msg

            if (
                self.driver is None
                and not self._closed
                and attempt_reconnect
                and not self._injected_driver
                and (min_retry_interval <= 0 or (time.monotonic() - self._last_connect_attempt) >= min_retry_interval)
            ):
                self._connect()

            ok = self.available
            return {
                "available": ok,
                "configured": bool((self.uri or "").strip()),
                "uri": self.uri,
                "mode": "neo4j" if ok else "demo_in_memory",
                "error": None if ok else self.connection_error,
            }

    def reconnect(self) -> bool:
        with self._driver_lock:
            self._close_driver_only()
            self._closed = False
            self._connect()
            return self.available

    @property
    def available(self) -> bool:
        return self.driver is not None

    def _close_driver_only(self) -> None:
        with self._driver_lock:
            drv = self.driver
            self.driver = None
            if drv is not None:
                try:
                    drv.close()
                except Exception as exc:
                    logger.warning(
                        "Error while closing Neo4j driver: %s",
                        type(exc).__name__,
                        extra={"event": "neo4j.close.error", "context": {"error_type": type(exc).__name__}},
                    )

    def close(self) -> None:
        with self._driver_lock:
            if self._closed and self.driver is None:
                return
            self._closed = True
            self._close_driver_only()

    @staticmethod
    def _execute_write(session: Any, work_fn: Any, *args: Any, **kwargs: Any) -> Any:
        exec_fn = getattr(session, "execute_write", None)
        if callable(exec_fn):
            return exec_fn(work_fn, *args, **kwargs)
        return work_fn(session, *args, **kwargs)

    def ensure_schema(self) -> None:
        if not self.available:
            return
        with self.driver.session() as session:
            for drop_stmt in LEGACY_GLOBAL_CONSTRAINT_DROPS:
                session.run(drop_stmt)
        self.migrate_default_workspace_graph()
        with self.driver.session() as session:
            for stmt in SCHEMA_STATEMENTS:
                session.run(stmt)

    def migrate_default_workspace_graph(
        self,
        *,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
    ) -> dict[str, int]:
        """Idempotently backfill untagged legacy graph nodes & relationships into the default workspace."""
        def_org = (default_org_id or self.default_org_id or "default-org").strip()
        def_ws = (default_workspace_id or self.default_workspace_id or "default-workspace").strip()
        if not self.available:
            return {
                "sources_migrated": 0,
                "entities_migrated": 0,
                "relationships_migrated": 0,
                "states_migrated": 0,
                "runs_migrated": 0,
                "investigations_migrated": 0,
                "timestamps_migrated": 0,
            }

        def _tx_backfill(tx: Any) -> dict[str, int]:
            src_row = tx.run(
                """
                MATCH (s:Source)
                WHERE s.org_id IS NULL OR s.workspace_id IS NULL OR s.scoped_id IS NULL
                SET s.org_id = coalesce(s.org_id, $org_id),
                    s.workspace_id = coalesce(s.workspace_id, $workspace_id),
                    s.id = coalesce(nullif(s.id, ''), 'legacy-src-' + elementId(s)),
                    s.scoped_id = coalesce(s.org_id, $org_id) + '::' + coalesce(s.workspace_id, $workspace_id) + '::' + coalesce(nullif(s.id, ''), 'legacy-src-' + elementId(s))
                RETURN count(s) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            ent_row = tx.run(
                """
                MATCH (e:Entity)
                WHERE e.org_id IS NULL OR e.workspace_id IS NULL OR e.scoped_canonical_key IS NULL
                SET e.org_id = coalesce(e.org_id, $org_id),
                    e.workspace_id = coalesce(e.workspace_id, $workspace_id),
                    e.canonical_key = coalesce(nullif(e.canonical_key, ''), 'legacy-ent-' + elementId(e)),
                    e.scoped_canonical_key = coalesce(e.org_id, $org_id) + '::' + coalesce(e.workspace_id, $workspace_id) + '::' + coalesce(nullif(e.canonical_key, ''), 'legacy-ent-' + elementId(e))
                RETURN count(e) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            ts_row = tx.run(
                """
                MATCH (t:Timestamp)
                WHERE t.org_id IS NULL OR t.workspace_id IS NULL OR t.scoped_iso_date IS NULL
                SET t.org_id = coalesce(t.org_id, $org_id),
                    t.workspace_id = coalesce(t.workspace_id, $workspace_id),
                    t.iso_date = coalesce(nullif(t.iso_date, ''), 'legacy-ts-' + elementId(t)),
                    t.scoped_iso_date = coalesce(t.org_id, $org_id) + '::' + coalesce(t.workspace_id, $workspace_id) + '::' + coalesce(nullif(t.iso_date, ''), 'legacy-ts-' + elementId(t))
                RETURN count(t) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            st_row = tx.run(
                """
                MATCH (st:IngestionState)
                WHERE st.org_id IS NULL OR st.workspace_id IS NULL OR st.scoped_source_id IS NULL
                SET st.org_id = coalesce(st.org_id, $org_id),
                    st.workspace_id = coalesce(st.workspace_id, $workspace_id),
                    st.source_id = coalesce(nullif(st.source_id, ''), 'legacy-state-' + elementId(st)),
                    st.scoped_source_id = coalesce(st.org_id, $org_id) + '::' + coalesce(st.workspace_id, $workspace_id) + '::' + coalesce(nullif(st.source_id, ''), 'legacy-state-' + elementId(st))
                RETURN count(st) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            run_row = tx.run(
                """
                MATCH (r:IngestionRun)
                WHERE r.org_id IS NULL OR r.workspace_id IS NULL OR r.scoped_run_id IS NULL
                SET r.org_id = coalesce(r.org_id, $org_id),
                    r.workspace_id = coalesce(r.workspace_id, $workspace_id),
                    r.run_id = coalesce(nullif(r.run_id, ''), 'legacy-run-' + elementId(r)),
                    r.scoped_run_id = coalesce(r.org_id, $org_id) + '::' + coalesce(r.workspace_id, $workspace_id) + '::' + coalesce(nullif(r.run_id, ''), 'legacy-run-' + elementId(r))
                RETURN count(r) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            inv_row = tx.run(
                """
                MATCH (i:Investigation)
                WHERE i.org_id IS NULL OR i.workspace_id IS NULL
                SET i.org_id = coalesce(i.org_id, $org_id),
                    i.workspace_id = coalesce(i.workspace_id, $workspace_id)
                RETURN count(i) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            rel_row = tx.run(
                """
                MATCH (a)-[r]->(b)
                WHERE r.org_id IS NULL OR r.workspace_id IS NULL
                SET r.org_id = coalesce(a.org_id, $org_id),
                    r.workspace_id = coalesce(a.workspace_id, $workspace_id)
                RETURN count(r) AS c
                """,
                org_id=def_org,
                workspace_id=def_ws,
            ).single()
            return {
                "sources_migrated": int(src_row["c"]) if src_row else 0,
                "entities_migrated": int(ent_row["c"]) if ent_row else 0,
                "timestamps_migrated": int(ts_row["c"]) if ts_row else 0,
                "states_migrated": int(st_row["c"]) if st_row else 0,
                "runs_migrated": int(run_row["c"]) if run_row else 0,
                "investigations_migrated": int(inv_row["c"]) if inv_row else 0,
                "relationships_migrated": int(rel_row["c"]) if rel_row else 0,
            }

        with self.driver.session() as session:
            return self._execute_write(session, _tx_backfill)

    def get_seen_id_hashes(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, str]:
        if not self.available:
            return self.local_store.get_seen_id_hashes(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        query = (
            "MATCH (s:Source) "
            "WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id "
            "AND coalesce(s.ingestion_status, 'completed') = 'completed' "
            "RETURN s.id AS id, coalesce(s.content_hash, '') AS content_hash"
        )
        with self.driver.session() as session:
            rows = list(session.run(query, org_id=eff_org, workspace_id=eff_ws))
        return {
            str(r["id"]): str(r.get("content_hash") or "")
            for r in rows
            if r.get("id")
        }

    def get_seen_keys(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> tuple[set[str], set[str]]:
        id_hashes = self.get_seen_id_hashes(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        return set(id_hashes.keys()), {h for h in id_hashes.values() if h}

    @staticmethod
    def _parse_payload_json(payload_json: Any) -> dict[str, Any] | None:
        if isinstance(payload_json, dict):
            return payload_json
        if not isinstance(payload_json, str) or not payload_json.strip():
            return None
        try:
            parsed = json.loads(payload_json)
            return parsed if isinstance(parsed, dict) else None
        except Exception:
            return None

    def _row_to_ingestion_state(self, row: dict[str, Any]) -> dict[str, Any]:
        return {
            "source_id": str(row.get("source_id") or ""),
            "org_id": str(row.get("org_id") or self.default_org_id),
            "workspace_id": str(row.get("workspace_id") or self.default_workspace_id),
            "content_hash": str(row.get("content_hash") or ""),
            "status": str(row.get("status") or "pending"),
            "run_id": str(row.get("run_id") or ""),
            "dataset_name": str(row.get("dataset_name") or ""),
            "runtime_id": str(row.get("runtime_id") or ""),
            "attempt_count": int(row.get("attempt_count") or 0),
            "last_error": row.get("last_error"),
            "payload": self._parse_payload_json(row.get("payload_json")),
            "updated_at": row.get("updated_at"),
            "started_at": row.get("started_at"),
            "completed_at": row.get("completed_at"),
        }

    def get_ingestion_state(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        if not self.available:
            return self.local_store.get_ingestion_state(
                source_id,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        scoped_sid = make_scoped_key(eff_org, eff_ws, source_id)
        query = """
        MATCH (st:IngestionState {scoped_source_id: $scoped_source_id})
        WHERE st.org_id = $org_id AND st.workspace_id = $workspace_id
        RETURN st.source_id AS source_id,
               st.org_id AS org_id,
               st.workspace_id AS workspace_id,
               coalesce(st.content_hash, '') AS content_hash,
               coalesce(st.status, 'pending') AS status,
               coalesce(st.run_id, '') AS run_id,
               coalesce(st.dataset_name, '') AS dataset_name,
               coalesce(st.runtime_id, '') AS runtime_id,
               coalesce(st.attempt_count, 0) AS attempt_count,
               st.last_error AS last_error,
               st.payload_json AS payload_json,
               st.updated_at AS updated_at,
               st.started_at AS started_at,
               st.completed_at AS completed_at
        """
        with self.driver.session() as session:
            result = session.run(
                query,
                scoped_source_id=scoped_sid,
                source_id=source_id,
                org_id=eff_org,
                workspace_id=eff_ws,
            )
            row = result.single() if hasattr(result, "single") else None
        if not row:
            return None
        return self._row_to_ingestion_state(dict(row))

    def stage_pending_records(
        self,
        records: list[dict[str, Any]],
        *,
        run_id: str,
        dataset_name: str,
        runtime_id: str = "",
        allow_overwrite: bool = False,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        if not records:
            return
        if not self.available:
            self.local_store.stage_pending_records(
                records,
                run_id=run_id,
                dataset_name=dataset_name,
                runtime_id=runtime_id,
                allow_overwrite=allow_overwrite,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows = [
            {
                "source_id": str(rec["id"]),
                "scoped_source_id": make_scoped_key(eff_org, eff_ws, str(rec["id"])),
                "content_hash": str(rec.get("content_hash") or ""),
                "payload_json": json.dumps(rec, ensure_ascii=False),
            }
            for rec in records
        ]
        query = """
        UNWIND $rows AS row
        OPTIONAL MATCH (s:Source {scoped_id: row.scoped_source_id})
        WITH row, (
            s IS NOT NULL
            AND s.org_id = $org_id AND s.workspace_id = $workspace_id
            AND coalesce(s.ingestion_status, 'completed') = 'completed'
            AND coalesce(s.content_hash, '') = row.content_hash
        ) AS already_completed
        WHERE NOT already_completed OR $allow_overwrite
        MERGE (st:IngestionState {scoped_source_id: row.scoped_source_id})
        ON CREATE SET st.attempt_count = 0, st.status = 'pending'
        SET st.source_id = row.source_id,
            st.org_id = $org_id,
            st.workspace_id = $workspace_id,
            st.status = CASE
                WHEN st.status = 'processing'
                     AND coalesce(st.content_hash, '') = row.content_hash
                     AND coalesce(st.runtime_id, '') = $runtime_id
                THEN st.status
                ELSE 'pending'
            END,
            st.content_hash = row.content_hash,
            st.run_id = $run_id,
            st.dataset_name = $dataset_name,
            st.runtime_id = CASE
                WHEN st.status = 'processing'
                     AND coalesce(st.content_hash, '') = row.content_hash
                     AND coalesce(st.runtime_id, '') = $runtime_id
                THEN st.runtime_id
                ELSE $runtime_id
            END,
            st.payload_json = row.payload_json,
            st.updated_at = $now
        """
        with self.driver.session() as session:
            self._execute_write(
                session,
                lambda tx: tx.run(
                    query,
                    rows=rows,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    run_id=run_id,
                    dataset_name=dataset_name,
                    runtime_id=runtime_id,
                    allow_overwrite=allow_overwrite,
                    now=now,
                ),
            )

    @staticmethod
    def _tx_begin_record_ingestion(
        tx: Any,
        record: dict[str, Any],
        *,
        org_id: str,
        workspace_id: str,
        run_id: str,
        dataset_name: str,
        runtime_id: str,
        allow_overwrite: bool,
        allow_content_updates: bool,
        now: str,
    ) -> tuple[bool, bool, dict[str, Any] | None]:
        sid = str(record["id"])
        scoped_sid = make_scoped_key(org_id, workspace_id, sid)
        rec_hash = str(record.get("content_hash") or "")
        check_res = tx.run(
            """
            OPTIONAL MATCH (s:Source {scoped_id: $scoped_source_id})
            OPTIONAL MATCH (st:IngestionState {scoped_source_id: $scoped_source_id})
            RETURN s IS NOT NULL
                   AND s.org_id = $org_id AND s.workspace_id = $workspace_id
                   AND coalesce(s.ingestion_status, 'completed') = 'completed' AS src_completed,
                   coalesce(s.content_hash, '') AS prev_hash,
                   st.status AS st_status,
                   coalesce(st.content_hash, '') AS st_hash,
                   coalesce(st.attempt_count, 0) AS attempt_count,
                   st.run_id AS st_run_id,
                   st.dataset_name AS st_dataset_name,
                   st.runtime_id AS st_runtime_id,
                   st.started_at AS started_at,
                   st.completed_at AS completed_at
            """,
            source_id=sid,
            scoped_source_id=scoped_sid,
            org_id=org_id,
            workspace_id=workspace_id,
        )
        row_obj = check_res.single() if hasattr(check_res, "single") else None
        row = dict(row_obj) if row_obj else {}
        src_completed = bool(row.get("src_completed"))
        prev_hash = str(row.get("prev_hash") or "")

        if src_completed and not allow_overwrite:
            if prev_hash == rec_hash or not allow_content_updates:
                st_status = row.get("st_status")
                if st_status is not None and st_status != "completed" and prev_hash == rec_hash:
                    tx.run(
                        """
                        MATCH (st:IngestionState {scoped_source_id: $scoped_source_id})
                        SET st.status = 'completed',
                            st.payload_json = null,
                            st.last_error = null,
                            st.updated_at = $now,
                            st.completed_at = coalesce(st.completed_at, $now)
                        """,
                        source_id=sid,
                        scoped_source_id=scoped_sid,
                        now=now,
                    )
                    st_status = "completed"
                existing_state = (
                    {
                        "source_id": sid,
                        "org_id": org_id,
                        "workspace_id": workspace_id,
                        "content_hash": str(row.get("st_hash") or prev_hash),
                        "status": str(st_status),
                        "run_id": str(row.get("st_run_id") or ""),
                        "dataset_name": str(row.get("st_dataset_name") or ""),
                        "runtime_id": str(row.get("st_runtime_id") or ""),
                        "attempt_count": int(row.get("attempt_count") or 0),
                        "last_error": None,
                        "payload": None,
                        "updated_at": now,
                        "started_at": row.get("started_at"),
                        "completed_at": row.get("completed_at"),
                    }
                    if st_status is not None
                    else None
                )
                return False, False, existing_state

        attempt_count = int(row.get("attempt_count") or 0) + 1
        payload_json = json.dumps(record, ensure_ascii=False)
        tx.run(
            """
            MERGE (st:IngestionState {scoped_source_id: $scoped_source_id})
            SET st.source_id = $source_id,
                st.org_id = $org_id,
                st.workspace_id = $workspace_id,
                st.content_hash = $content_hash,
                st.status = 'processing',
                st.run_id = $run_id,
                st.dataset_name = $dataset_name,
                st.runtime_id = $runtime_id,
                st.attempt_count = $attempt_count,
                st.last_error = null,
                st.payload_json = $payload_json,
                st.updated_at = $now,
                st.started_at = $now,
                st.completed_at = $completed_at
            """,
            source_id=sid,
            scoped_source_id=scoped_sid,
            org_id=org_id,
            workspace_id=workspace_id,
            content_hash=rec_hash,
            run_id=run_id,
            dataset_name=dataset_name,
            runtime_id=runtime_id,
            attempt_count=attempt_count,
            payload_json=payload_json,
            now=now,
            completed_at=row.get("completed_at"),
        )
        new_state = {
            "source_id": sid,
            "org_id": org_id,
            "workspace_id": workspace_id,
            "content_hash": rec_hash,
            "status": "processing",
            "run_id": run_id,
            "dataset_name": dataset_name,
            "runtime_id": runtime_id,
            "attempt_count": attempt_count,
            "last_error": None,
            "payload": dict(record),
            "updated_at": now,
            "started_at": now,
            "completed_at": row.get("completed_at"),
        }
        return True, src_completed, new_state

    def begin_record_ingestion(
        self,
        record: dict[str, Any],
        *,
        run_id: str,
        dataset_name: str,
        runtime_id: str = "",
        allow_overwrite: bool = False,
        allow_content_updates: bool = False,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> tuple[bool, bool, dict[str, Any] | None]:
        if not self.available:
            return self.local_store.begin_record_ingestion(
                record,
                run_id=run_id,
                dataset_name=dataset_name,
                runtime_id=runtime_id,
                allow_overwrite=allow_overwrite,
                allow_content_updates=allow_content_updates,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.driver.session() as session:
            return self._execute_write(
                session,
                self._tx_begin_record_ingestion,
                record,
                org_id=eff_org,
                workspace_id=eff_ws,
                run_id=run_id,
                dataset_name=dataset_name,
                runtime_id=runtime_id,
                allow_overwrite=allow_overwrite,
                allow_content_updates=allow_content_updates,
                now=now,
            )

    def mark_record_failed(
        self,
        source_id: str,
        *,
        content_hash: str,
        run_id: str,
        dataset_name: str,
        error: str,
        payload: dict[str, Any] | None = None,
        runtime_id: str = "",
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.mark_record_failed(
                source_id,
                content_hash=content_hash,
                run_id=run_id,
                dataset_name=dataset_name,
                error=error,
                payload=payload,
                runtime_id=runtime_id,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        scoped_sid = make_scoped_key(eff_org, eff_ws, source_id)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload_json = json.dumps(payload, ensure_ascii=False) if payload is not None else None
        query = """
        MERGE (st:IngestionState {scoped_source_id: $scoped_source_id})
        SET st.source_id = $source_id,
            st.org_id = $org_id,
            st.workspace_id = $workspace_id,
            st.content_hash = CASE WHEN $content_hash <> '' THEN $content_hash ELSE coalesce(st.content_hash, '') END,
            st.status = 'failed',
            st.run_id = $run_id,
            st.dataset_name = CASE WHEN $dataset_name <> '' THEN $dataset_name ELSE coalesce(st.dataset_name, '') END,
            st.runtime_id = $runtime_id,
            st.attempt_count = CASE
                WHEN coalesce(st.attempt_count, 0) < 1 THEN 1
                ELSE st.attempt_count
            END,
            st.last_error = $error,
            st.payload_json = coalesce($payload_json, st.payload_json),
            st.updated_at = $now,
            st.started_at = coalesce(st.started_at, $now)
        RETURN st.source_id AS source_id,
               st.org_id AS org_id,
               st.workspace_id AS workspace_id,
               coalesce(st.content_hash, '') AS content_hash,
               coalesce(st.status, 'failed') AS status,
               coalesce(st.run_id, '') AS run_id,
               coalesce(st.dataset_name, '') AS dataset_name,
               coalesce(st.runtime_id, '') AS runtime_id,
               coalesce(st.attempt_count, 1) AS attempt_count,
               st.last_error AS last_error,
               st.payload_json AS payload_json,
               st.updated_at AS updated_at,
               st.started_at AS started_at,
               st.completed_at AS completed_at
        """

        def _tx_fail(tx: Any) -> dict[str, Any]:
            res = tx.run(
                query,
                source_id=source_id,
                scoped_source_id=scoped_sid,
                org_id=eff_org,
                workspace_id=eff_ws,
                content_hash=content_hash,
                run_id=run_id,
                dataset_name=dataset_name,
                runtime_id=runtime_id,
                error=error[:1000],
                payload_json=payload_json,
                now=now,
            )
            row = res.single() if hasattr(res, "single") else None
            if row:
                return self._row_to_ingestion_state(dict(row))
            return {
                "source_id": source_id,
                "org_id": eff_org,
                "workspace_id": eff_ws,
                "content_hash": content_hash,
                "status": "failed",
                "run_id": run_id,
                "dataset_name": dataset_name,
                "runtime_id": runtime_id,
                "attempt_count": 1,
                "last_error": error[:1000],
                "payload": payload,
                "updated_at": now,
                "started_at": now,
                "completed_at": None,
            }

        with self.driver.session() as session:
            return self._execute_write(session, _tx_fail)

    def list_incomplete_ingestion_states(
        self,
        *,
        exclude_runtime_id: str | None = None,
        include_failed: bool = True,
        max_attempts: int = 3,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
        all_tenants: bool = False,
    ) -> list[dict[str, Any]]:
        if not self.available:
            return self.local_store.list_incomplete_ingestion_states(
                exclude_runtime_id=exclude_runtime_id,
                include_failed=include_failed,
                max_attempts=max_attempts,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
                all_tenants=all_tenants,
            )
        if all_tenants:
            eff_org, eff_ws = None, None
        else:
            eff_org, eff_ws = self._resolve_scope(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        query = """
        MATCH (st:IngestionState)
        WHERE ($org_id IS NULL OR (st.org_id = $org_id AND st.workspace_id = $workspace_id))
          AND coalesce(st.status, 'pending') <> 'completed'
          AND st.payload_json IS NOT NULL
          AND ($include_failed OR st.status <> 'failed')
          AND ($exclude_runtime_id IS NULL OR coalesce(st.status, '') <> 'processing' OR coalesce(st.runtime_id, '') <> $exclude_runtime_id)
          AND coalesce(st.attempt_count, 0) < $max_attempts
        RETURN st.source_id AS source_id,
               coalesce(st.org_id, $default_org_id) AS org_id,
               coalesce(st.workspace_id, $default_workspace_id) AS workspace_id,
               coalesce(st.content_hash, '') AS content_hash,
               coalesce(st.status, 'pending') AS status,
               coalesce(st.run_id, '') AS run_id,
               coalesce(st.dataset_name, '') AS dataset_name,
               coalesce(st.runtime_id, '') AS runtime_id,
               coalesce(st.attempt_count, 0) AS attempt_count,
               st.last_error AS last_error,
               st.payload_json AS payload_json,
               st.updated_at AS updated_at,
               st.started_at AS started_at,
               st.completed_at AS completed_at
        ORDER BY st.updated_at ASC
        """
        with self.driver.session() as session:
            rows = list(
                session.run(
                    query,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    default_org_id=self.default_org_id,
                    default_workspace_id=self.default_workspace_id,
                    include_failed=include_failed,
                    exclude_runtime_id=exclude_runtime_id,
                    max_attempts=max_attempts,
                )
            )
        states: list[dict[str, Any]] = []
        for row in rows:
            parsed = self._row_to_ingestion_state(dict(row))
            if parsed.get("payload"):
                states.append(parsed)
        return states

    def record_ingestion_run(
        self,
        run_summary: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        if not self.available:
            self.local_store.record_ingestion_run(
                run_summary,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        scoped_run_id = make_scoped_key(eff_org, eff_ws, str(run_summary["run_id"]))
        with self.driver.session() as session:
            self._execute_write(
                session,
                lambda tx: tx.run(
                    """
                    MERGE (r:IngestionRun {scoped_run_id: $scoped_run_id})
                    SET r.run_id = $run_id,
                        r.org_id = $org_id,
                        r.workspace_id = $workspace_id,
                        r.dataset_name = $dataset_name,
                        r.records_valid = $records_valid,
                        r.records_updated = $records_updated,
                        r.records_duplicates = $records_duplicates,
                        r.records_failed = $records_failed,
                        r.entities_extracted = $entities_extracted,
                        r.relationships_extracted = $relationships_extracted,
                        r.extraction_mode = $extraction_mode,
                        r.completed_at = $completed_at
                    """,
                    scoped_run_id=scoped_run_id,
                    run_id=run_summary["run_id"],
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    dataset_name=run_summary.get("dataset_name", ""),
                    records_valid=run_summary.get("records_valid", 0),
                    records_updated=run_summary.get("records_updated", 0),
                    records_duplicates=run_summary.get("records_duplicates", 0),
                    records_failed=run_summary.get("records_failed", 0),
                    entities_extracted=run_summary.get("entities_extracted", 0),
                    relationships_extracted=run_summary.get("relationships_extracted", 0),
                    extraction_mode=run_summary.get("extraction_mode", ""),
                    completed_at=run_summary.get("completed_at", ""),
                ),
            )

    def record_investigation(
        self,
        entry: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        if not self.available:
            self.local_store.record_investigation(
                entry,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        with self.driver.session() as session:
            self._execute_write(
                session,
                lambda tx: tx.run(
                    """
                    CREATE (i:Investigation {
                        org_id: $org_id,
                        workspace_id: $workspace_id,
                        session_id: $session_id,
                        question: $question,
                        evidence_count: $evidence_count,
                        synthesis_mode: $synthesis_mode,
                        graph_available: $graph_available,
                        timestamp: $timestamp
                    })
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    session_id=entry.get("session_id", ""),
                    question=entry.get("question", ""),
                    evidence_count=entry.get("evidence_count", 0),
                    synthesis_mode=entry.get("synthesis_mode", ""),
                    graph_available=bool(entry.get("graph_available", True)),
                    timestamp=entry.get("timestamp", ""),
                ),
            )

    def write_source_metadata(
        self,
        record: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        if not self.available:
            self.local_store.write_source_metadata(
                record,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        sid = str(record["id"])
        scoped_sid = make_scoped_key(eff_org, eff_ws, sid)
        raw_ts = record.get("timestamp")
        norm_ts = normalize_timestamp(raw_ts, preserve_precision=True) if raw_ts not in (None, "") else None
        ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        iso_date = norm_ts[:10] if norm_ts else "1970-01-01"
        scoped_iso = make_scoped_key(eff_org, eff_ws, iso_date)
        query = """
        MERGE (s:Source {scoped_id: $scoped_id})
        SET s.id = $id,
            s.org_id = $org_id,
            s.workspace_id = $workspace_id,
            s.type = $source,
            s.source_name = $source_name,
            s.original_ref = $original_ref,
            s.synthetic = $synthetic,
            s.timestamp = CASE WHEN $timestamp IS NOT NULL THEN datetime($timestamp) ELSE null END,
            s.timestamp_str = $timestamp,
            s.text = $text,
            s.author = $author,
            s.team = $team,
            s.title = $title,
            s.content_hash = $content_hash,
            s.ingestion_status = coalesce($ingestion_status, 'completed'),
            s.ingested_at = $ingested_at,
            s.metadata_json = $metadata_json
        FOREACH (_ IN CASE WHEN $timestamp IS NOT NULL THEN [1] ELSE [] END |
            MERGE (t:Timestamp {scoped_iso_date: $scoped_iso_date})
            SET t.iso_date = $iso_date, t.org_id = $org_id, t.workspace_id = $workspace_id
            MERGE (s)-[:OCCURRED_AT]->(t)
        )
        """
        params = {
            "id": sid,
            "scoped_id": scoped_sid,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "source": record.get("source", "document"),
            "source_name": record.get("source_name", str(record.get("source", "document")).upper()),
            "original_ref": record.get("original_ref", sid),
            "synthetic": bool(record.get("synthetic", False)),
            "timestamp": norm_ts,
            "iso_date": iso_date,
            "scoped_iso_date": scoped_iso,
            "text": record.get("text", ""),
            "author": record.get("author"),
            "team": record.get("team"),
            "title": record.get("title"),
            "content_hash": record.get("content_hash", ""),
            "ingestion_status": record.get("ingestion_status", "completed"),
            "ingested_at": ingested_at,
            "metadata_json": json.dumps(record.get("metadata", {})),
        }
        with self.driver.session() as session:
            self._execute_write(session, lambda tx: tx.run(query, **params))

    @staticmethod
    def _tx_write_extraction(
        tx: Any,
        extraction: ExtractionResult,
        ingested_at: str,
        replace_source_edges: bool,
        source_record: dict[str, Any] | None = None,
        mark_completed: bool = True,
        *,
        org_id: str = "default-org",
        workspace_id: str = "default-workspace",
    ) -> None:
        scoped_sid = make_scoped_key(org_id, workspace_id, extraction.source_id)
        iso_date = extraction.timestamp[:10] if extraction.timestamp else "1970-01-01"
        scoped_iso = make_scoped_key(org_id, workspace_id, iso_date)
        tx.run(
            """
            MERGE (s:Source {scoped_id: $scoped_source_id})
            SET s.id = $source_id,
                s.org_id = $org_id,
                s.workspace_id = $workspace_id,
                s.type = $source_type,
                s.source_name = CASE WHEN $has_source_record THEN $source_name ELSE coalesce(s.source_name, $source_type) END,
                s.original_ref = CASE WHEN $has_source_record THEN $original_ref ELSE coalesce(s.original_ref, $source_id) END,
                s.synthetic = CASE WHEN $has_source_record THEN $synthetic ELSE coalesce(s.synthetic, false) END,
                s.timestamp = datetime($timestamp),
                s.timestamp_str = $timestamp,
                s.text = $text,
                s.author = CASE WHEN $has_source_record THEN $author ELSE s.author END,
                s.team = CASE WHEN $has_source_record THEN $team ELSE s.team END,
                s.title = CASE WHEN $has_source_record THEN $title ELSE s.title END,
                s.content_hash = CASE WHEN $has_source_record THEN $content_hash ELSE coalesce(s.content_hash, '') END,
                s.metadata_json = CASE WHEN $has_source_record THEN $metadata_json ELSE coalesce(s.metadata_json, '{}') END,
                s.summary = $summary,
                s.extraction_mode = $extraction_mode,
                s.model_used = $model_used,
                s.ingestion_status = CASE WHEN $mark_completed THEN 'completed' ELSE coalesce(s.ingestion_status, 'pending') END,
                s.ingested_at = CASE WHEN $has_source_record THEN $ingested_at ELSE coalesce(s.ingested_at, $ingested_at) END
            MERGE (ts:Timestamp {scoped_iso_date: $scoped_iso_date})
            SET ts.iso_date = $iso_date, ts.org_id = $org_id, ts.workspace_id = $workspace_id
            MERGE (s)-[:OCCURRED_AT]->(ts)
            """,
            source_id=extraction.source_id,
            scoped_source_id=scoped_sid,
            org_id=org_id,
            workspace_id=workspace_id,
            source_type=extraction.source_type,
            has_source_record=source_record is not None,
            source_name=(
                source_record.get("source_name", str(source_record.get("source", extraction.source_type)).upper())
                if source_record is not None
                else extraction.source_type.upper()
            ),
            original_ref=(
                source_record.get("original_ref", extraction.source_id)
                if source_record is not None
                else extraction.source_id
            ),
            synthetic=bool(source_record.get("synthetic", False)) if source_record is not None else False,
            timestamp=extraction.timestamp,
            iso_date=iso_date,
            scoped_iso_date=scoped_iso,
            text=extraction.text,
            author=source_record.get("author") if source_record is not None else None,
            team=source_record.get("team") if source_record is not None else None,
            title=source_record.get("title") if source_record is not None else None,
            content_hash=str(source_record.get("content_hash") or "") if source_record is not None else "",
            metadata_json=json.dumps(source_record.get("metadata", {})) if source_record is not None else "{}",
            summary=extraction.summary,
            extraction_mode=extraction.extraction_mode,
            model_used=extraction.model_used,
            mark_completed=mark_completed,
            ingested_at=ingested_at,
        )

        if replace_source_edges:
            tx.run(
                """
                MATCH (s:Source {scoped_id: $scoped_source_id})-[m:MENTIONS]->(e:Entity)
                WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
                DELETE m
                """,
                source_id=extraction.source_id,
                scoped_source_id=scoped_sid,
                org_id=org_id,
                workspace_id=workspace_id,
            )
            tx.run(
                """
                MATCH (a:Entity)-[r {source_id: $source_id}]->(b:Entity)
                WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                  AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                  AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                DELETE r
                """,
                source_id=extraction.source_id,
                org_id=org_id,
                workspace_id=workspace_id,
            )

        entities_by_label: dict[str, list[dict[str, Any]]] = {}
        for ent in extraction.entities:
            label = validate_entity_label(ent.type)
            canonical_key = make_canonical_key(ent.type, ent.canonical_name)
            entities_by_label.setdefault(label, []).append(
                {
                    "canonical_key": canonical_key,
                    "scoped_key": make_scoped_key(org_id, workspace_id, canonical_key),
                    "name": ent.canonical_name,
                    "entity_type": ent.type,
                    "confidence": ent.confidence,
                }
            )

        for label, rows in entities_by_label.items():
            tx.run(
                f"""
                UNWIND $rows AS row
                MERGE (e:Entity {{scoped_canonical_key: row.scoped_key}})
                SET e:{label},
                    e.canonical_key = row.canonical_key,
                    e.org_id = $org_id,
                    e.workspace_id = $workspace_id,
                    e.name = row.name,
                    e.entity_type = row.entity_type,
                    e.first_seen = CASE
                        WHEN e.first_seen IS NULL OR datetime($timestamp) < datetime(e.first_seen) THEN $timestamp
                        ELSE e.first_seen
                    END,
                    e.last_seen = CASE
                        WHEN e.last_seen IS NULL OR datetime($timestamp) > datetime(e.last_seen) THEN $timestamp
                        ELSE e.last_seen
                    END,
                    e.confidence = CASE
                        WHEN e.confidence IS NULL OR e.confidence < row.confidence THEN row.confidence
                        ELSE e.confidence
                    END
                WITH e
                MATCH (s:Source {{scoped_id: $scoped_source_id}})
                MERGE (s)-[m:MENTIONS]->(e)
                SET m.timestamp = datetime($timestamp),
                    m.org_id = $org_id,
                    m.workspace_id = $workspace_id
                """,
                rows=rows,
                source_id=extraction.source_id,
                scoped_source_id=scoped_sid,
                org_id=org_id,
                workspace_id=workspace_id,
                timestamp=extraction.timestamp,
            )

        rels_by_signature: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for rel in extraction.relationships:
            sig = (
                validate_entity_label(rel.source_type),
                validate_relation_type(rel.relation),
                validate_entity_label(rel.target_type),
            )
            src_key = make_canonical_key(rel.source_type, rel.source)
            tgt_key = make_canonical_key(rel.target_type, rel.target)
            rels_by_signature.setdefault(sig, []).append(
                {
                    "src_key": src_key,
                    "src_scoped_key": make_scoped_key(org_id, workspace_id, src_key),
                    "src_name": rel.source,
                    "src_type": rel.source_type,
                    "tgt_key": tgt_key,
                    "tgt_scoped_key": make_scoped_key(org_id, workspace_id, tgt_key),
                    "tgt_name": rel.target,
                    "tgt_type": rel.target_type,
                    "source_id": rel.source_id,
                    "timestamp": rel.timestamp,
                    "evidence": rel.evidence,
                    "confidence": rel.confidence,
                    "uncertain": rel.uncertain,
                }
            )

        for (src_label, rel_type, tgt_label), rows in rels_by_signature.items():
            tx.run(
                f"""
                UNWIND $rows AS row
                MERGE (a:Entity {{scoped_canonical_key: row.src_scoped_key}})
                SET a:{src_label},
                    a.canonical_key = row.src_key,
                    a.org_id = $org_id,
                    a.workspace_id = $workspace_id,
                    a.name = row.src_name,
                    a.entity_type = row.src_type
                MERGE (b:Entity {{scoped_canonical_key: row.tgt_scoped_key}})
                SET b:{tgt_label},
                    b.canonical_key = row.tgt_key,
                    b.org_id = $org_id,
                    b.workspace_id = $workspace_id,
                    b.name = row.tgt_name,
                    b.entity_type = row.tgt_type
                MERGE (a)-[r:{rel_type} {{source_id: row.source_id, org_id: $org_id, workspace_id: $workspace_id}}]->(b)
                SET r.timestamp = datetime($timestamp),
                    r.timestamp_str = row.timestamp,
                    r.valid_from = datetime($timestamp),
                    r.provenance = row.source_id,
                    r.source_type = $source_type,
                    r.evidence = row.evidence,
                    r.confidence = row.confidence,
                    r.uncertain = row.uncertain
                """,
                rows=rows,
                source_id=extraction.source_id,
                org_id=org_id,
                workspace_id=workspace_id,
                source_type=extraction.source_type,
                timestamp=extraction.timestamp,
            )

        if mark_completed:
            tx.run(
                """
                OPTIONAL MATCH (st:IngestionState {scoped_source_id: $scoped_source_id})
                WITH st WHERE st IS NOT NULL
                SET st.status = 'completed',
                    st.content_hash = CASE WHEN $content_hash <> '' THEN $content_hash ELSE coalesce(st.content_hash, '') END,
                    st.last_error = null,
                    st.payload_json = null,
                    st.updated_at = $ingested_at,
                    st.completed_at = $ingested_at
                """,
                source_id=extraction.source_id,
                scoped_source_id=scoped_sid,
                content_hash=(
                    str(source_record.get("content_hash") or "")
                    if source_record is not None
                    else ""
                ),
                ingested_at=ingested_at,
            )

    def write_extraction(
        self,
        extraction: ExtractionResult,
        *,
        source_record: dict[str, Any] | None = None,
        replace_source_edges: bool = False,
        mark_completed: bool = True,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> bool:
        if not self.available:
            self.local_store.write_extraction(
                extraction,
                source_record=source_record,
                replace_source_edges=replace_source_edges,
                mark_completed=mark_completed,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return False

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.driver.session() as session:
            self._execute_write(
                session,
                self._tx_write_extraction,
                extraction,
                ingested_at,
                replace_source_edges,
                source_record,
                mark_completed,
                org_id=eff_org,
                workspace_id=eff_ws,
            )
        return True

    def write_fact(
        self,
        fact: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> bool:
        if "structured" in fact:
            extraction = ExtractionResult.model_validate(fact["structured"])
            return self.write_extraction(
                extraction,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        if not self.available:
            self.local_store.write_legacy_fact(
                fact,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return False

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        sid = str(fact["source_id"])
        raw_ts = fact.get("timestamp")
        norm_ts = normalize_timestamp(raw_ts, preserve_precision=True) if raw_ts not in (None, "") else None
        entities_rows = [
            {
                "name": name,
                "canonical_key": make_canonical_key("Technology", name),
                "scoped_key": make_scoped_key(eff_org, eff_ws, make_canonical_key("Technology", name)),
            }
            for name in fact.get("entities", [])
        ]
        payload = {
            **fact,
            "timestamp": norm_ts,
            "org_id": eff_org,
            "workspace_id": eff_ws,
            "scoped_source_id": make_scoped_key(eff_org, eff_ws, sid),
            "entity_rows": entities_rows,
        }
        query = """
        MERGE (s:Source {scoped_id: $scoped_source_id})
        SET s.id = $source_id,
            s.org_id = $org_id,
            s.workspace_id = $workspace_id,
            s.type = $source_type,
            s.timestamp = CASE WHEN $timestamp IS NOT NULL THEN datetime($timestamp) ELSE null END,
            s.timestamp_str = $timestamp,
            s.text = $text
        WITH s
        UNWIND $entity_rows AS erow
        MERGE (e:Entity {scoped_canonical_key: erow.scoped_key})
        SET e.canonical_key = erow.canonical_key,
            e.org_id = $org_id,
            e.workspace_id = $workspace_id,
            e.name = erow.name,
            e.entity_type = coalesce(e.entity_type, 'Technology')
        MERGE (s)-[m:MENTIONS]->(e)
        SET m.org_id = $org_id, m.workspace_id = $workspace_id
        """
        with self.driver.session() as session:
            self._execute_write(session, lambda tx: tx.run(query, **payload))
        return True

    def get_decision_anchors(
        self,
        *,
        as_of: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, str]]:
        if not self.available:
            return self.local_store.get_decision_anchors(
                as_of=as_of,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        eff_as_of = normalize_bound_timestamp(as_of, end_of_day=True) if as_of else None
        with self.driver.session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (a:Entity)-[r:DECIDED]->(b:Entity)
                    WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                      AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                      AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                      AND ($as_of IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($as_of))
                    RETURN b.name AS label,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id
                    ORDER BY r.timestamp ASC
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    as_of=eff_as_of,
                )
            ]
            if not rows:
                rows = [
                    dict(r)
                    for r in session.run(
                        """
                        MATCH (s:Source)-[:MENTIONS]->(d:Entity {entity_type: 'Decision'})
                        WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                          AND d.org_id = $org_id AND d.workspace_id = $workspace_id
                          AND ($as_of IS NULL OR s.timestamp <= datetime($as_of))
                        RETURN d.name AS label,
                               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                               s.id AS source_id
                        ORDER BY s.timestamp ASC
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        as_of=eff_as_of,
                    )
                ]
        rows.sort(key=lambda item: utc_sort_key(item.get("timestamp")))
        return rows

    def search_sources(
        self,
        terms: list[str],
        limit: int = 10,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        if not self.available:
            res = self.local_store.search_temporal(
                terms=terms,
                limit=limit,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return res["evidence"]

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        query = """
        MATCH (s:Source)
        WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
          AND (size($terms) = 0
               OR any(term IN $terms WHERE toLower(coalesce(s.text, '')) CONTAINS toLower(term)))
        OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
        WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
        RETURN s.id AS source_id,
               s.type AS source_type,
               coalesce(s.source_name, s.type) AS source_name,
               coalesce(s.original_ref, s.id) AS original_ref,
               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
               s.text AS text,
               s.author AS author,
               s.team AS team,
               collect(DISTINCT e.name) AS entities
        ORDER BY s.timestamp ASC
        LIMIT $limit
        """
        with self.driver.session() as session:
            return [
                dict(row)
                for row in session.run(
                    query,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    terms=terms,
                    limit=limit,
                )
            ]

    def query_temporal(
        self,
        entities: list[str] | None = None,
        relation_types: list[str] | None = None,
        terms: list[str] | None = None,
        topic_terms: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        source_types: list[str] | None = None,
        limit: int = 20,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.search_temporal(
                entities=entities,
                relation_types=relation_types,
                terms=terms,
                topic_terms=topic_terms,
                start_date=start_date,
                end_date=end_date,
                source_types=source_types,
                limit=limit,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, eff_start, eff_end = LocalGraphStore._resolve_window(start_date, end_date)
        has_time_filter = start_dt is not None or end_dt is not None

        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        ent_terms = [e.lower() for e in (entities or []) if e]
        kw_terms = [t.lower() for t in (terms or []) if t]
        topic_low = [t.lower() for t in (topic_terms or []) if t]
        active_terms = topic_low if topic_terms is not None else kw_terms
        src_types = [s.lower() for s in (source_types or []) if s]

        cypher = """
        MATCH (s:Source)
        WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
          AND ($start_date IS NULL OR s.timestamp >= datetime($start_date))
          AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
          AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
        OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
        WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
        WITH s, collect(DISTINCT e) AS mentioned
        OPTIONAL MATCH (a:Entity)-[rel]->(b:Entity)
        WHERE rel.source_id = s.id
          AND rel.org_id = $org_id AND rel.workspace_id = $workspace_id
          AND a.org_id = $org_id AND a.workspace_id = $workspace_id
          AND b.org_id = $org_id AND b.workspace_id = $workspace_id
          AND size($valid_rels) > 0 AND type(rel) IN $valid_rels
          AND ($start_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) >= datetime($start_date))
          AND ($end_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) <= datetime($end_date))
          AND ($start_date IS NULL OR rel.valid_to IS NULL OR rel.valid_to >= datetime($start_date))
        WITH s, mentioned, count(DISTINCT rel) AS rel_hits,
             toLower(coalesce(s.id, '') + ' ' + coalesce(s.type, '') + ' ' + coalesce(s.source_name, '') + ' ' + coalesce(s.original_ref, '') + ' ' + coalesce(s.text, '') + ' ' + coalesce(s.metadata_json, '')) AS search_blob
        WITH s, mentioned, rel_hits,
             size([m IN mentioned WHERE any(et IN $ent_terms WHERE toLower(coalesce(m.name, '')) CONTAINS et)]) AS ent_hits,
             size([tt IN $topic_terms WHERE search_blob CONTAINS tt]) AS topic_hits,
             size([kt IN $kw_terms WHERE search_blob CONTAINS kt]) AS kw_hits
        WHERE (size($ent_terms) = 0 AND size($active_terms) = 0)
           OR ent_hits > 0
           OR topic_hits > 0
           OR kw_hits > 0
           OR rel_hits > 0
        WITH s, mentioned, ent_hits, topic_hits, (ent_hits * 5 + topic_hits * 4 + rel_hits * 2 + kw_hits) AS score
        ORDER BY score DESC, s.timestamp ASC
        LIMIT $limit
        WITH collect({s: s, mentioned: mentioned, score: score, ent_hits: ent_hits, topic_hits: topic_hits}) AS top_rows
        UNWIND top_rows AS row
        WITH row.s AS s, row.mentioned AS mentioned, row.score AS score, row.ent_hits AS ent_hits, row.topic_hits AS topic_hits
        ORDER BY s.timestamp ASC
        RETURN s.id AS source_id,
               s.type AS source_type,
               coalesce(s.source_name, s.type) AS source_name,
               coalesce(s.original_ref, s.id) AS original_ref,
               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
               s.text AS text,
               s.author AS author,
               s.team AS team,
               s.metadata_json AS metadata_json,
               [m IN mentioned WHERE m.entity_type <> 'Date' | m.name] AS entities,
               [m IN mentioned WHERE m.entity_type <> 'Date' | {id: m.canonical_key, label: m.name, type: m.entity_type, first_seen: m.first_seen, last_seen: m.last_seen}] AS mentioned_nodes,
               ent_hits AS ent_hits,
               topic_hits AS topic_hits,
               score AS score
        """
        with self.driver.session() as session:
            src_rows = [
                dict(r)
                for r in session.run(
                    cypher,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    src_types=src_types,
                    valid_rels=valid_rels,
                    ent_terms=ent_terms,
                    topic_terms=topic_low,
                    active_terms=active_terms,
                    kw_terms=kw_terms,
                    limit=limit,
                )
            ]
            if (ent_terms or topic_low) and not any(
                (r.get("ent_hits", 0) > 0 or r.get("topic_hits", 0) > 0) for r in src_rows
            ):
                src_rows = []
            if has_time_filter:
                src_rows = [
                    r for r in src_rows if is_within_time_window(r.get("timestamp"), start_dt, end_dt)
                ]
            src_rows.sort(
                key=lambda item: (utc_sort_key(item.get("timestamp")), str(item.get("source_id") or ""))
            )
            source_ids = [r["source_id"] for r in src_rows]
            rel_rows: list[dict[str, Any]] = []
            if source_ids:
                rel_query = """
                MATCH (a:Entity)-[r]->(b:Entity)
                WHERE r.source_id IN $source_ids
                  AND a.org_id = $org_id AND a.workspace_id = $workspace_id
                  AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                  AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                  AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                  AND (size($valid_rels) = 0 OR type(r) IN $valid_rels)
                  AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
                  AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
                  AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
                RETURN a.canonical_key AS source_key,
                       a.name AS source,
                       a.entity_type AS source_type,
                       type(r) AS relation,
                       b.canonical_key AS target_key,
                       b.name AS target,
                       b.entity_type AS target_type,
                       coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                       coalesce(r.valid_to_str, toString(r.valid_to)) AS valid_to,
                       r.source_id AS source_id,
                       coalesce(r.evidence, '') AS evidence,
                       coalesce(r.confidence, 0.8) AS confidence,
                       coalesce(r.uncertain, false) AS uncertain
                ORDER BY r.timestamp ASC
                """
                rel_rows = [
                    dict(r)
                    for r in session.run(
                        rel_query,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        source_ids=source_ids,
                        valid_rels=valid_rels,
                        start_date=eff_start,
                        end_date=eff_end,
                    )
                ]
                if has_time_filter:
                    rel_rows = [
                        r
                        for r in rel_rows
                        if is_within_time_window(
                            r.get("timestamp"), start_dt, end_dt, valid_to=r.get("valid_to")
                        )
                    ]
                rel_rows.sort(key=lambda r: utc_sort_key(r.get("timestamp")))

        rels_by_sid: dict[str, list[dict[str, Any]]] = {}
        nodes_map: dict[str, dict[str, Any]] = {}
        edges_list: list[dict[str, Any]] = []

        for rel in rel_rows:
            sid = rel["source_id"]
            rels_by_sid.setdefault(sid, []).append(
                {
                    "source": rel["source"],
                    "source_type": rel["source_type"],
                    "relation": rel["relation"],
                    "target": rel["target"],
                    "target_type": rel["target_type"],
                    "timestamp": rel["timestamp"],
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                }
            )
            nodes_map.setdefault(
                rel["source_key"],
                {"id": rel["source_key"], "label": rel["source"], "type": rel["source_type"], "highlighted": True},
            )
            nodes_map.setdefault(
                rel["target_key"],
                {"id": rel["target_key"], "label": rel["target"], "type": rel["target_type"], "highlighted": True},
            )
            edge_id = f"{rel['source_key']}|{rel['relation']}|{rel['target_key']}|{sid}"
            edges_list.append(
                {
                    "id": edge_id,
                    "source": rel["source_key"],
                    "target": rel["target_key"],
                    "relation": rel["relation"],
                    "timestamp": rel["timestamp"],
                    "valid_from": rel["timestamp"],
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                    "highlighted": True,
                }
            )

        for row in src_rows:
            for mn in row.get("mentioned_nodes") or []:
                nid = mn.get("id")
                if not nid or nid in nodes_map:
                    continue
                if end_dt is not None:
                    fs = try_parse_utc_datetime(mn.get("first_seen"))
                    if fs is not None and fs > end_dt:
                        continue
                nodes_map[nid] = {
                    "id": nid,
                    "label": mn.get("label") or nid,
                    "type": mn.get("type") or "Entity",
                    "properties": {
                        "first_seen": mn.get("first_seen"),
                        "last_seen": mn.get("last_seen"),
                    },
                    "highlighted": True,
                }

        evidence_rows = []
        for row in src_rows:
            meta = {}
            if row.get("metadata_json"):
                try:
                    meta = json.loads(row["metadata_json"])
                except Exception:
                    meta = {}
            evidence_rows.append(
                {
                    "source_id": row["source_id"],
                    "source_type": row["source_type"],
                    "source_name": row.get("source_name") or row["source_type"],
                    "original_ref": row.get("original_ref") or row["source_id"],
                    "timestamp": row["timestamp"],
                    "text": row["text"],
                    "author": row.get("author"),
                    "team": row.get("team"),
                    "entities": row.get("entities") or [],
                    "relationships": rels_by_sid.get(row["source_id"], []),
                    "relevance_reason": "Neo4j temporal graph & entity traversal",
                    "metadata": meta,
                }
            )

        return {
            "evidence": evidence_rows,
            "subgraph": {
                "nodes": list(nodes_map.values()),
                "edges": edges_list,
                "highlighted_node_ids": list(nodes_map.keys()),
                "highlighted_edge_ids": [e["id"] for e in edges_list],
            },
        }

    def get_graph_view(
        self,
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        search: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 120,
        as_of: str | None = None,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.get_graph_view(
                entity_types=entity_types,
                relation_types=relation_types,
                search=search,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
                as_of=as_of,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, eff_start, eff_end = LocalGraphStore._resolve_window(start_date, end_date, as_of)
        has_time_filter = start_dt is not None or end_dt is not None

        valid_types = [validate_entity_label(t) for t in (entity_types or []) if t]
        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        search_str = search.strip().lower() if search else None

        with self.driver.session() as session:
            node_rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
                      AND ((size($valid_types) = 0 AND e.entity_type <> 'Date') OR e.entity_type IN $valid_types)
                      AND ($search IS NULL OR toLower(coalesce(e.name, '')) CONTAINS $search)
                    OPTIONAL MATCH (s:Source)-[:MENTIONS]->(e)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($start_date IS NULL OR s.timestamp >= datetime($start_date))
                      AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
                    WITH e, count(DISTINCT s) AS src_cnt,
                         min(coalesce(s.timestamp_str, toString(s.timestamp))) AS first_seen,
                         max(coalesce(s.timestamp_str, toString(s.timestamp))) AS last_seen
                    RETURN e.canonical_key AS id,
                           e.name AS label,
                           e.entity_type AS type,
                           coalesce(e.confidence, 0.85) AS confidence,
                           src_cnt AS source_count,
                           first_seen AS first_seen,
                           last_seen AS last_seen
                    LIMIT $limit
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    valid_types=valid_types,
                    search=search_str,
                    start_date=eff_start,
                    end_date=eff_end,
                    limit=limit,
                )
            ]
            node_ids = [r["id"] for r in node_rows]
            edge_rows = []
            if node_ids:
                edge_rows = [
                    dict(r)
                    for r in session.run(
                        """
                        MATCH (a:Entity)-[r]->(b:Entity)
                        WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                          AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                          AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                          AND a.canonical_key IN $node_ids AND b.canonical_key IN $node_ids
                          AND (size($valid_rels) = 0 OR type(r) IN $valid_rels)
                          AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
                          AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
                          AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
                        RETURN a.canonical_key AS source,
                               b.canonical_key AS target,
                               type(r) AS relation,
                               coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                               r.source_id AS source_id,
                               r.evidence AS evidence,
                               coalesce(r.confidence, 0.8) AS confidence,
                               coalesce(r.uncertain, false) AS uncertain
                        ORDER BY r.timestamp ASC
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        node_ids=node_ids,
                        valid_rels=valid_rels,
                        start_date=eff_start,
                        end_date=eff_end,
                    )
                ]

        edge_endpoints = {nid for e in edge_rows for nid in (e.get("source"), e.get("target")) if nid}
        if has_time_filter or valid_rels:
            filtered_nodes = [
                n
                for n in node_rows
                if n["id"] in edge_endpoints or (not valid_rels and has_time_filter and (n.get("source_count") or 0) > 0)
            ]
        else:
            filtered_nodes = node_rows
        kept_ids = {n["id"] for n in filtered_nodes}
        edge_rows = [e for e in edge_rows if e["source"] in kept_ids and e["target"] in kept_ids]

        g = nx.Graph()
        for n in filtered_nodes:
            g.add_node(n["id"])
        for e in edge_rows:
            if e["source"] != e["target"]:
                g.add_edge(e["source"], e["target"])
        communities: dict[str, int] = {}
        if g.number_of_nodes() > 0:
            try:
                comms = list(nx.community.greedy_modularity_communities(g))
            except Exception:
                comms = list(nx.connected_components(g))
            for idx, comp in enumerate(comms):
                for nid in comp:
                    communities[nid] = idx

        nodes = [
            {
                "id": n["id"],
                "label": n["label"],
                "type": n["type"],
                "properties": {
                    "confidence": n["confidence"],
                    "source_count": n["source_count"],
                    "first_seen": n["first_seen"],
                    "last_seen": n["last_seen"],
                },
                "community": communities.get(n["id"], 0),
                "degree": g.degree(n["id"]) if n["id"] in g else 0,
            }
            for n in filtered_nodes
        ]
        edges = [
            {
                "id": f"{e['source']}|{e['relation']}|{e['target']}|{e['source_id']}",
                "source": e["source"],
                "target": e["target"],
                "relation": e["relation"],
                "timestamp": e["timestamp"],
                "valid_from": e["timestamp"],
                "source_id": e["source_id"],
                "evidence": e["evidence"],
                "confidence": e["confidence"],
                "uncertain": e["uncertain"],
            }
            for e in edge_rows
        ]
        return {"nodes": nodes, "edges": edges}

    def get_node_neighborhood(
        self,
        node_id: str,
        limit: int = 40,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        hops: int = 1,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        if not self.available:
            return self.local_store.get_node_neighborhood(
                node_id=node_id,
                limit=limit,
                start_date=start_date,
                end_date=end_date,
                as_of=as_of,
                hops=hops,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, eff_start, eff_end = LocalGraphStore._resolve_window(start_date, end_date, as_of)
        has_time_filter = start_dt is not None or end_dt is not None
        max_hops = max(1, min(3, int(hops)))

        with self.driver.session() as session:
            node_rec = session.run(
                """
                MATCH (e:Entity)
                WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
                  AND (e.canonical_key = $node_id OR toLower(coalesce(e.name, '')) = toLower($node_id))
                RETURN e.canonical_key AS id, e.name AS name, e.entity_type AS type,
                       coalesce(e.confidence, 0.85) AS confidence,
                       e.first_seen AS first_seen, e.last_seen AS last_seen
                LIMIT 1
                """,
                org_id=eff_org,
                workspace_id=eff_ws,
                node_id=node_id,
            ).single()
            if not node_rec:
                return None
            node_dict = dict(node_rec)
            resolved_id = node_dict["id"]

            if max_hops == 1 and not has_time_filter:
                rels = [
                    dict(r)
                    for r in session.run(
                        """
                        MATCH (a:Entity)-[r]->(b:Entity)
                        WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                          AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                          AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                          AND (a.canonical_key = $id OR b.canonical_key = $id)
                          AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                        RETURN a.canonical_key AS source, a.name AS source_name, a.entity_type AS source_type,
                               type(r) AS relation,
                               b.canonical_key AS target, b.name AS target_name, b.entity_type AS target_type,
                               coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                               r.source_id AS source_id, r.evidence AS evidence,
                               coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                        ORDER BY r.timestamp ASC
                        LIMIT $limit
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        id=resolved_id,
                        limit=limit,
                    )
                ]
            else:
                frontier = [resolved_id]
                visited = {resolved_id}
                seen_rel_ids: set[str] = set()
                rels = []
                for _depth in range(max_hops):
                    if not frontier:
                        break
                    hop_rows = [
                        dict(r)
                        for r in session.run(
                            """
                            MATCH (a:Entity)-[r]->(b:Entity)
                            WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                              AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                              AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                              AND (a.canonical_key IN $frontier OR b.canonical_key IN $frontier)
                              AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                              AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
                              AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
                              AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
                            RETURN a.canonical_key AS source, a.name AS source_name, a.entity_type AS source_type,
                                   type(r) AS relation,
                                   b.canonical_key AS target, b.name AS target_name, b.entity_type AS target_type,
                                   coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                                   r.source_id AS source_id, r.evidence AS evidence,
                                   coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                            ORDER BY r.timestamp ASC
                            LIMIT $limit
                            """,
                            org_id=eff_org,
                            workspace_id=eff_ws,
                            frontier=frontier,
                            start_date=eff_start,
                            end_date=eff_end,
                            limit=limit,
                        )
                    ]
                    next_frontier: list[str] = []
                    for rel in hop_rows:
                        if has_time_filter and not is_within_time_window(rel.get("timestamp"), start_dt, end_dt):
                            continue
                        rk = f"{rel['source']}|{rel['relation']}|{rel['target']}|{rel.get('source_id')}"
                        if rk not in seen_rel_ids:
                            seen_rel_ids.add(rk)
                            rels.append(rel)
                        for endp in (rel.get("source"), rel.get("target")):
                            if endp and endp not in visited:
                                visited.add(endp)
                                next_frontier.append(endp)
                    frontier = next_frontier
                rels.sort(key=lambda r: utc_sort_key(r.get("timestamp")))
                rels = rels[:limit]

            scoped_target_key = make_scoped_key(eff_org, eff_ws, resolved_id)
            sources = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)-[:MENTIONS]->(e:Entity {scoped_canonical_key: $scoped_id})
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND e.org_id = $org_id AND e.workspace_id = $workspace_id
                      AND ($start_date IS NULL OR s.timestamp >= datetime($start_date))
                      AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
                    RETURN s.id AS source_id, s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           s.text AS text, s.author AS author, s.team AS team
                    ORDER BY s.timestamp ASC
                    """,
                    id=resolved_id,
                    scoped_id=scoped_target_key,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                )
            ]
            if has_time_filter:
                sources = [s for s in sources if is_within_time_window(s.get("timestamp"), start_dt, end_dt)]

            neighbor_ids = sorted(
                {
                    nid
                    for rel in rels
                    for nid in (rel.get("source"), rel.get("target"))
                    if nid
                }
            )
            if (not has_time_filter or sources) and resolved_id not in neighbor_ids:
                neighbor_ids.insert(0, resolved_id)
            neighbors: list[dict[str, Any]] = []
            if neighbor_ids:
                neighbors = [
                    dict(r)
                    for r in session.run(
                        """
                        MATCH (e:Entity)
                        WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
                          AND e.canonical_key IN $neighbor_ids AND e.entity_type <> 'Date'
                        RETURN e.canonical_key AS id,
                               e.name AS name,
                               e.entity_type AS type,
                               coalesce(e.confidence, 0.85) AS confidence,
                               e.first_seen AS first_seen,
                               e.last_seen AS last_seen
                        ORDER BY e.name ASC
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        neighbor_ids=neighbor_ids,
                    )
                ]
        return {
            "node": node_dict,
            "relationships": rels,
            "neighbors": neighbors,
            "sources": sources,
        }

    def get_timeline(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        person: str | None = None,
        technology: str | None = None,
        event_type: str | None = None,
        source_type: str | None = None,
        search: str | None = None,
        limit: int = 100,
        as_of: str | None = None,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        if not self.available:
            return self.local_store.get_timeline(
                start_date=start_date,
                end_date=end_date,
                person=person,
                technology=technology,
                event_type=event_type,
                source_type=source_type,
                search=search,
                limit=limit,
                as_of=as_of,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, eff_start, eff_end = LocalGraphStore._resolve_window(start_date, end_date, as_of)
        has_time_filter = start_dt is not None or end_dt is not None

        with self.driver.session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($start_date IS NULL OR s.timestamp >= datetime($start_date))
                      AND ($end_date IS NULL OR s.timestamp <= datetime($end_date))
                      AND ($source_type IS NULL OR toLower(coalesce(s.type, '')) = toLower($source_type))
                      AND ($search IS NULL OR toLower(coalesce(s.text, '')) CONTAINS toLower($search) OR toLower(coalesce(s.id, '')) CONTAINS toLower($search))
                    OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
                    WITH s, collect(DISTINCT {name: e.name, type: e.entity_type}) AS entities
                    RETURN s.id AS source_id, s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.synthetic, false) AS synthetic,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           s.title AS title, s.text AS text, s.author AS author, s.team AS team,
                           s.metadata_json AS metadata_json, entities AS entities
                    ORDER BY s.timestamp ASC
                    LIMIT $limit
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    source_type=source_type,
                    search=search,
                    limit=limit * 2,
                )
            ]
            if has_time_filter:
                rows = [r for r in rows if is_within_time_window(r.get("timestamp"), start_dt, end_dt)]
            sids = [r["source_id"] for r in rows]
            rel_map: dict[str, list[dict[str, Any]]] = {}
            if sids:
                for rr in session.run(
                    """
                    MATCH (a:Entity)-[r]->(b:Entity)
                    WHERE r.source_id IN $sids
                      AND a.org_id = $org_id AND a.workspace_id = $workspace_id
                      AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                      AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                      AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                      AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
                      AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
                      AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
                    RETURN a.name AS source_name, a.entity_type AS source_type, type(r) AS relation,
                           b.name AS target_name, b.entity_type AS target_type,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id, r.evidence AS evidence,
                           coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    sids=sids,
                    start_date=eff_start,
                    end_date=eff_end,
                ):
                    d = dict(rr)
                    rel_map.setdefault(d["source_id"], []).append(d)

        timeline = []
        for row in rows:
            ent_objs = row.get("entities") or []
            people = sorted(
                {e["name"] for e in ent_objs if e.get("type") == "Person" and e.get("name")}
                | ({row["author"]} if row.get("author") else set())
            )
            techs = sorted({e["name"] for e in ent_objs if e.get("type") == "Technology" and e.get("name")})
            decisions = sorted({e["name"] for e in ent_objs if e.get("type") == "Decision" and e.get("name")})
            events = sorted({e["name"] for e in ent_objs if e.get("type") == "Event" and e.get("name")})
            all_ents = [e["name"] for e in ent_objs if e.get("name")]
            rels = rel_map.get(row["source_id"], [])
            ev_type = rels[0]["relation"] if rels else ("DECISION" if decisions else "DISCUSSION")

            if person and not any(person.lower() in p.lower() for p in people):
                continue
            if technology and not any(technology.lower() in t.lower() for t in techs + all_ents):
                continue
            if event_type and event_type.lower() not in ev_type.lower() and not any(
                event_type.lower() in ev.lower() for ev in events
            ):
                continue

            timeline.append(
                {
                    "source_id": row["source_id"],
                    "source_type": row["source_type"],
                    "source_name": row.get("source_name") or row["source_type"],
                    "original_ref": row.get("original_ref") or row["source_id"],
                    "synthetic": bool(row.get("synthetic", False)),
                    "timestamp": row["timestamp"],
                    "title": row.get("title") or f"{row['source_type'].upper()} · {row['source_id']}",
                    "text": row["text"],
                    "author": row.get("author"),
                    "team": row.get("team"),
                    "event_type": ev_type,
                    "people": people,
                    "technologies": techs,
                    "decisions": decisions,
                    "events": events,
                    "entities": all_ents,
                    "relationships": rels,
                    "metadata": json.loads(row["metadata_json"]) if row.get("metadata_json") else {},
                }
            )
        timeline.sort(key=lambda item: (utc_sort_key(item.get("timestamp")), str(item.get("source_id") or "")))
        return timeline[:limit]

    def get_sources(
        self,
        source_type: str | None = None,
        search: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
        as_of: str | None = None,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        return self.get_timeline(
            start_date=start_date,
            end_date=end_date,
            as_of=as_of,
            source_type=source_type,
            search=search,
            limit=limit,
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )

    def get_source_by_id(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        if not self.available:
            return self.local_store.get_source_by_id(
                source_id,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        scoped_sid = make_scoped_key(eff_org, eff_ws, source_id)
        with self.driver.session() as session:
            row = session.run(
                """
                MATCH (s:Source {scoped_id: $scoped_source_id})
                WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
                RETURN s.id AS source_id, s.type AS source_type,
                       coalesce(s.source_name, s.type) AS source_name,
                       coalesce(s.original_ref, s.id) AS original_ref,
                       coalesce(s.synthetic, false) AS synthetic,
                       coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                       s.title AS title, s.text AS text, s.author AS author, s.team AS team,
                       s.metadata_json AS metadata_json,
                       collect(DISTINCT {name: e.name, type: e.entity_type}) AS entities
                LIMIT 1
                """,
                source_id=source_id,
                scoped_source_id=scoped_sid,
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()
            if not row:
                return None
            d = dict(row)
            rels = [
                dict(rr)
                for rr in session.run(
                    """
                    MATCH (a:Entity)-[r]->(b:Entity)
                    WHERE r.source_id = $source_id
                      AND a.org_id = $org_id AND a.workspace_id = $workspace_id
                      AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                      AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                      AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                    RETURN a.name AS source_name, a.entity_type AS source_type, type(r) AS relation,
                           b.name AS target_name, b.entity_type AS target_type,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id, r.evidence AS evidence,
                           coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                    """,
                    source_id=source_id,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
            ]

        ent_objs = d.get("entities") or []
        return {
            "source_id": d["source_id"],
            "source_type": d["source_type"],
            "source_name": d.get("source_name") or d["source_type"],
            "original_ref": d.get("original_ref") or d["source_id"],
            "synthetic": bool(d.get("synthetic", False)),
            "timestamp": d["timestamp"],
            "title": d.get("title") or f"{d['source_type'].upper()} · {d['source_id']}",
            "text": d["text"],
            "author": d.get("author"),
            "team": d.get("team"),
            "event_type": rels[0]["relation"] if rels else "RECORD",
            "people": sorted({e["name"] for e in ent_objs if e.get("type") == "Person" and e.get("name")}),
            "technologies": sorted({e["name"] for e in ent_objs if e.get("type") == "Technology" and e.get("name")}),
            "decisions": sorted({e["name"] for e in ent_objs if e.get("type") == "Decision" and e.get("name")}),
            "events": sorted({e["name"] for e in ent_objs if e.get("type") == "Event" and e.get("name")}),
            "entities": [e["name"] for e in ent_objs if e.get("name")],
            "relationships": rels,
            "metadata": json.loads(d["metadata_json"]) if d.get("metadata_json") else {},
        }

    def get_health_totals(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, int]:
        """Return lightweight tenant-scoped graph counts for /api/health without expensive analytics."""
        if not self.available:
            return self.local_store.get_health_totals(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        with self.driver.session() as session:
            src_cnt = session.run(
                "MATCH (s:Source) WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id RETURN count(s) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            syn_cnt = session.run(
                "MATCH (s:Source) WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id AND coalesce(s.synthetic, false) = true RETURN count(s) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            ent_cnt = session.run(
                "MATCH (e:Entity) WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id RETURN count(e) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            rel_cnt = session.run(
                "MATCH (a:Entity)-[r]->(b:Entity) WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id AND b.org_id = $org_id AND b.workspace_id = $workspace_id AND r.org_id = $org_id AND r.workspace_id = $workspace_id RETURN count(r) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            evt_cnt = session.run(
                "MATCH (e:Entity) WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type IN ['Event', 'Decision'] RETURN count(e) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
        return {
            "source_records": src_cnt,
            "synthetic_records": syn_cnt,
            "extracted_entities": ent_cnt,
            "graph_relationships": rel_cnt,
            "historical_events": evt_cnt or src_cnt,
            "communities": 0,
        }

    def get_analytics(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        if not self.available:
            return self.local_store.get_analytics(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        with self.driver.session() as session:
            src_cnt = session.run(
                "MATCH (s:Source) WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id RETURN count(s) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            ent_cnt = session.run(
                "MATCH (e:Entity) WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id RETURN count(e) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            rel_cnt = session.run(
                "MATCH (a:Entity)-[r]->(b:Entity) WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id AND b.org_id = $org_id AND b.workspace_id = $workspace_id AND r.org_id = $org_id AND r.workspace_id = $workspace_id RETURN count(r) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            evt_cnt = session.run(
                "MATCH (e:Entity) WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type IN ['Event', 'Decision'] RETURN count(e) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]
            syn_cnt = session.run(
                "MATCH (s:Source) WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id AND coalesce(s.synthetic, false) = true RETURN count(s) AS c",
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()["c"]

            ent_types = {
                r["t"]: r["c"]
                for r in session.run(
                    "MATCH (e:Entity) WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id RETURN e.entity_type AS t, count(e) AS c",
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
                if r["t"]
            }
            rel_types = {
                r["t"]: r["c"]
                for r in session.run(
                    "MATCH (a:Entity)-[r]->(b:Entity) WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id AND b.org_id = $org_id AND b.workspace_id = $workspace_id AND r.org_id = $org_id AND r.workspace_id = $workspace_id RETURN type(r) AS t, count(r) AS c",
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
                if r["t"]
            }
            src_types = {
                r["t"]: r["c"]
                for r in session.run(
                    "MATCH (s:Source) WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id RETURN s.type AS t, count(s) AS c",
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
                if r["t"]
            }
            months = [
                {"month": r["m"], "count": r["c"]}
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                    WITH substring(coalesce(s.timestamp_str, toString(s.timestamp)), 0, 7) AS m
                    RETURN m, count(*) AS c ORDER BY m ASC
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
                if r["m"]
            ]
            neo4j_runs = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (r:IngestionRun)
                    WHERE r.org_id = $org_id AND r.workspace_id = $workspace_id
                    RETURN r.run_id AS run_id,
                           r.dataset_name AS dataset_name,
                           r.records_valid AS records_valid,
                           r.records_duplicates AS records_duplicates,
                           r.records_failed AS records_failed,
                           r.entities_extracted AS entities_extracted,
                           r.relationships_extracted AS relationships_extracted,
                           r.extraction_mode AS extraction_mode,
                           r.completed_at AS completed_at
                    ORDER BY r.completed_at DESC
                    LIMIT 10
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
            ]
            neo4j_invs = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (i:Investigation)
                    WHERE i.org_id = $org_id AND i.workspace_id = $workspace_id
                    RETURN i.session_id AS session_id,
                           i.question AS question,
                           i.evidence_count AS evidence_count,
                           i.synthesis_mode AS synthesis_mode,
                           i.graph_available AS graph_available,
                           i.timestamp AS timestamp
                    ORDER BY i.timestamp DESC
                    LIMIT 10
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
            ]

        graph_view = self.get_graph_view(
            limit=150,
            org_id=eff_org,
            workspace_id=eff_ws,
            tenant_context=tenant_context,
        )
        comm_groups: dict[int, list[str]] = {}
        for node in graph_view["nodes"]:
            comm_groups.setdefault(node.get("community", 0), []).append(node["label"])

        return {
            "totals": {
                "source_records": src_cnt,
                "synthetic_records": syn_cnt,
                "extracted_entities": ent_cnt,
                "graph_relationships": rel_cnt,
                "historical_events": evt_cnt or src_cnt,
                "communities": len(comm_groups),
            },
            "entities_by_type": ent_types,
            "relationships_by_type": rel_types,
            "sources_by_type": src_types,
            "monthly_activity": months,
            "communities": [
                {"community_id": cid, "size": len(members), "members": sorted(members)[:10]}
                for cid, members in sorted(comm_groups.items(), key=lambda x: len(x[1]), reverse=True)
            ],
            "recent_ingestions": neo4j_runs,
            "latest_investigations": neo4j_invs,
        }
