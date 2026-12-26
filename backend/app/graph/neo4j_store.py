from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import networkx as nx
from neo4j import GraphDatabase, Query, unit_of_work

from app.auth.context import TenantContext, resolve_tenant_scope
from app.config import NEO4J_PASSWORD, NEO4J_URI, NEO4J_USERNAME, settings
from app.extraction.models import ExtractionResult
from app.graph.memory_store import LocalGraphStore
from app.graph.schema import (
    LEGACY_GLOBAL_CONSTRAINT_DROPS,
    OPTIONAL_HYBRID_INDEX_STATEMENTS,
    SCHEMA_STATEMENTS,
    make_canonical_key,
    make_scoped_key,
    validate_entity_label,
    validate_relation_type,
)
from app.ingestion.normalizer import (
    format_utc_timestamp,
    is_bitemporally_visible,
    next_transaction_timestamp,
    normalize_bound_timestamp,
    normalize_timestamp,
    try_parse_utc_datetime,
    utc_sort_key,
)
from app.observability import redact_secrets

logger = logging.getLogger(__name__)


class _TimedNeo4jSession:
    """Thin session proxy enforcing bounded server-side Cypher and transaction timeouts."""

    def __init__(self, inner: Any, *, timeout_seconds: float, wrap_query: bool | None = None) -> None:
        self._inner = inner
        self._active = inner
        self._explicit_wrap_query = wrap_query
        self.timeout_seconds = max(0.5, float(timeout_seconds))
        self._wrap_query = (
            bool(wrap_query)
            if wrap_query is not None
            else type(inner).__module__.startswith("neo4j.")
        )

    def __enter__(self) -> "_TimedNeo4jSession":
        entered = self._inner.__enter__()
        if entered is not None:
            self._active = entered
            if self._explicit_wrap_query is None:
                self._wrap_query = type(entered).__module__.startswith("neo4j.")
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return self._inner.__exit__(exc_type, exc, tb)

    def run(self, query: Any, *args: Any, **kwargs: Any) -> Any:
        stmt = (
            Query(query, timeout=self.timeout_seconds)
            if self._wrap_query and isinstance(query, str) and self.timeout_seconds > 0
            else query
        )
        return self._active.run(stmt, *args, **kwargs)

    def execute_write(self, work_fn: Any, *args: Any, **kwargs: Any) -> Any:
        target_fn = (
            unit_of_work(timeout=self.timeout_seconds)(work_fn)
            if self._wrap_query and self.timeout_seconds > 0 and getattr(work_fn, "timeout", None) is None
            else work_fn
        )
        return self._active.execute_write(target_fn, *args, **kwargs)

    def execute_read(self, work_fn: Any, *args: Any, **kwargs: Any) -> Any:
        target_fn = (
            unit_of_work(timeout=self.timeout_seconds)(work_fn)
            if self._wrap_query and self.timeout_seconds > 0 and getattr(work_fn, "timeout", None) is None
            else work_fn
        )
        return self._active.execute_read(target_fn, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._active, name)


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
        max_connection_pool_size: int | None = None,
        connection_timeout: float | None = None,
        connection_acquisition_timeout: float | None = None,
        max_connection_lifetime: int | None = None,
        max_transaction_retry_time: float | None = None,
        query_timeout_seconds: float | None = None,
        enforce_query_timeouts: bool | None = None,
    ):
        self.uri = NEO4J_URI if uri is None else uri
        self.username = NEO4J_USERNAME if username is None else username
        self.password = NEO4J_PASSWORD if password is None else password
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self.max_connection_pool_size = max(
            1,
            int(
                max_connection_pool_size
                if max_connection_pool_size is not None
                else settings.neo4j_max_connection_pool_size
            ),
        )
        self.connection_timeout = max(
            0.5,
            float(
                connection_timeout
                if connection_timeout is not None
                else settings.neo4j_connection_timeout_seconds
            ),
        )
        self.connection_acquisition_timeout = max(
            0.5,
            float(
                connection_acquisition_timeout
                if connection_acquisition_timeout is not None
                else settings.neo4j_connection_acquisition_timeout_seconds
            ),
        )
        self.max_connection_lifetime = max(
            60,
            int(
                max_connection_lifetime
                if max_connection_lifetime is not None
                else settings.neo4j_max_connection_lifetime_seconds
            ),
        )
        self.max_transaction_retry_time = max(
            1.0,
            float(
                max_transaction_retry_time
                if max_transaction_retry_time is not None
                else settings.neo4j_max_transaction_retry_time_seconds
            ),
        )
        self.query_timeout_seconds = max(
            0.5,
            float(
                query_timeout_seconds
                if query_timeout_seconds is not None
                else settings.neo4j_query_timeout_seconds
            ),
        )
        self._enforce_query_timeouts = enforce_query_timeouts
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
                logger.warning(
                    "Failed ensuring Neo4j schema on injected driver: %s",
                    redact_secrets(str(exc), (self.password,) if self.password else ()),
                )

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
                    max_connection_pool_size=self.max_connection_pool_size,
                    connection_timeout=self.connection_timeout,
                    connection_acquisition_timeout=self.connection_acquisition_timeout,
                    max_connection_lifetime=self.max_connection_lifetime,
                    max_transaction_retry_time=self.max_transaction_retry_time,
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

    def _open_session(self, *, timeout_seconds: float | None = None) -> _TimedNeo4jSession:
        if self.driver is None:
            raise RuntimeError("Neo4j driver is not initialized.")
        eff_timeout = (
            max(0.5, float(timeout_seconds))
            if timeout_seconds is not None
            else self.query_timeout_seconds
        )
        return _TimedNeo4jSession(
            self.driver.session(),
            timeout_seconds=eff_timeout,
            wrap_query=self._enforce_query_timeouts,
        )

    @staticmethod
    def _execute_write(session: Any, work_fn: Any, *args: Any, **kwargs: Any) -> Any:
        inner = getattr(session, "_inner", session)
        exec_fn = getattr(inner, "execute_write", None)
        if callable(exec_fn):
            return session.execute_write(work_fn, *args, **kwargs)
        return work_fn(session, *args, **kwargs)

    def ensure_schema(self) -> None:
        if not self.available:
            return
        ddl_timeout = max(self.query_timeout_seconds, 30.0)
        with self._open_session(timeout_seconds=ddl_timeout) as session:
            for drop_stmt in LEGACY_GLOBAL_CONSTRAINT_DROPS:
                session.run(drop_stmt)
        self.migrate_default_workspace_graph()
        with self._open_session(timeout_seconds=ddl_timeout) as session:
            for stmt in SCHEMA_STATEMENTS:
                session.run(stmt)
            for opt_stmt in OPTIONAL_HYBRID_INDEX_STATEMENTS:
                try:
                    session.run(opt_stmt)
                except Exception as exc:
                    logger.warning("Optional hybrid index statement skipped: %s", type(exc).__name__)
        self.migrate_bitemporal_graph()

    def migrate_bitemporal_graph(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, int]:
        """Idempotently backfill valid_from/tx_from/version and initial SourceVersion nodes."""
        if not self.available:
            return self.local_store.migrate_bitemporal_graph(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        tx_default = next_transaction_timestamp()

        def _tx_migrate(tx: Any) -> dict[str, int]:
            s_row = tx.run(
                """
                MATCH (s:Source)
                WHERE s.valid_from IS NULL OR s.tx_from IS NULL OR s.version IS NULL OR s.is_current IS NULL
                SET s.valid_from = coalesce(s.valid_from, s.timestamp),
                    s.valid_from_str = coalesce(s.valid_from_str, s.timestamp_str, toString(s.timestamp)),
                    s.tx_from = coalesce(s.tx_from, CASE WHEN s.ingested_at IS NOT NULL AND s.ingested_at <> '' THEN datetime(s.ingested_at) ELSE coalesce(s.timestamp, datetime($tx_default)) END),
                    s.tx_from_str = coalesce(s.tx_from_str, s.ingested_at, s.timestamp_str, $tx_default),
                    s.version = coalesce(s.version, 1),
                    s.is_current = coalesce(s.is_current, s.tx_to IS NULL)
                RETURN count(s) AS c
                """,
                tx_default=tx_default,
            ).single()
            r_row = tx.run(
                """
                MATCH (a:Entity)-[r]->(b:Entity)
                WHERE r.valid_from IS NULL OR r.tx_from IS NULL OR r.is_current IS NULL
                SET r.valid_from = coalesce(r.valid_from, r.timestamp),
                    r.valid_from_str = coalesce(r.valid_from_str, r.timestamp_str, toString(r.timestamp)),
                    r.tx_from = coalesce(r.tx_from, coalesce(r.timestamp, datetime($tx_default))),
                    r.tx_from_str = coalesce(r.tx_from_str, r.timestamp_str, $tx_default),
                    r.is_current = coalesce(r.is_current, r.tx_to IS NULL)
                RETURN count(r) AS c
                """,
                tx_default=tx_default,
            ).single()
            v_row = tx.run(
                """
                MATCH (s:Source)
                WHERE NOT (s)-[:HAS_VERSION]->(:SourceVersion)
                  AND s.org_id IS NOT NULL AND s.workspace_id IS NOT NULL AND s.id IS NOT NULL AND s.scoped_id IS NOT NULL
                WITH s, coalesce(s.version, 1) AS ver, s.scoped_id + '::v' + toString(coalesce(s.version, 1)) AS sv_id
                MERGE (sv:SourceVersion {scoped_version_id: sv_id})
                SET sv.version_id = s.id + '::v' + toString(ver),
                    sv.version = ver,
                    sv.org_id = s.org_id,
                    sv.workspace_id = s.workspace_id,
                    sv.source_id = s.id,
                    sv.source_type = s.type,
                    sv.text = coalesce(s.text, ''),
                    sv.content_hash = coalesce(s.content_hash, ''),
                    sv.valid_from = coalesce(s.valid_from, s.timestamp),
                    sv.valid_from_str = coalesce(s.valid_from_str, s.timestamp_str, toString(s.timestamp)),
                    sv.valid_to = s.valid_to,
                    sv.valid_to_str = s.valid_to_str,
                    sv.tx_from = coalesce(s.tx_from, datetime($tx_default)),
                    sv.tx_from_str = coalesce(s.tx_from_str, $tx_default),
                    sv.tx_to = s.tx_to,
                    sv.tx_to_str = s.tx_to_str,
                    sv.is_current = coalesce(s.is_current, s.tx_to IS NULL),
                    sv.change_reason = coalesce(sv.change_reason, 'Bitemporal schema backfill')
                MERGE (s)-[:HAS_VERSION]->(sv)
                RETURN count(sv) AS c
                """,
                tx_default=tx_default,
            ).single()
            return {
                "sources_updated": int(dict(s_row).get("c", 0)) if s_row else 0,
                "relationships_updated": int(dict(r_row).get("c", 0)) if r_row else 0,
                "versions_created": int(dict(v_row).get("c", 0)) if v_row else 0,
            }

        with self._open_session() as session:
            return self._execute_write(session, _tx_migrate)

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

        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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

        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
        eff_vf = (
            str(source_record.get("valid_from"))
            if source_record is not None and source_record.get("valid_from")
            else extraction.timestamp
        )
        eff_vt = (
            str(source_record.get("valid_to"))
            if source_record is not None and source_record.get("valid_to")
            else None
        )
        eff_tx = (
            str(source_record.get("transaction_time"))
            if source_record is not None and source_record.get("transaction_time")
            else next_transaction_timestamp()
        )
        embedding = source_record.get("embedding") if source_record is not None else None
        embedding_model = source_record.get("embedding_model") if source_record is not None else None
        supersedes_sid = source_record.get("supersedes_source_id") if source_record is not None else None
        rels_snapshot_json = json.dumps(
            [
                {
                    "id": f"{make_canonical_key(r.source_type, r.source)}|{r.relation}|{make_canonical_key(r.target_type, r.target)}|{r.source_id}",
                    "source": make_canonical_key(r.source_type, r.source),
                    "source_name": r.source,
                    "source_type": r.source_type,
                    "relation": r.relation,
                    "target": make_canonical_key(r.target_type, r.target),
                    "target_name": r.target,
                    "target_type": r.target_type,
                    "timestamp": r.timestamp,
                    "valid_from": r.valid_from or eff_vf or r.timestamp,
                    "valid_to": r.valid_to if r.valid_to is not None else eff_vt,
                    "tx_from": eff_tx,
                    "tx_to": None,
                    "source_id": r.source_id,
                    "evidence": r.evidence,
                    "confidence": r.confidence,
                    "uncertain": r.uncertain,
                }
                for r in extraction.relationships
            ]
        )
        entities_snapshot_json = json.dumps(
            [e.canonical_name for e in extraction.entities if e.type != "Date"]
        )
        tx.run(
            """
            MERGE (s:Source {scoped_id: $scoped_source_id})
            WITH s, coalesce(s.version, 0) AS prev_ver,
                 (s.id IS NOT NULL AND (coalesce(s.content_hash, '') <> $content_hash OR $replace_edges = true OR coalesce(s.version, 0) = 0)) AS create_new_version
            WITH s, prev_ver, create_new_version,
                 CASE
                     WHEN prev_ver = 0 THEN 1
                     WHEN create_new_version THEN prev_ver + 1
                     ELSE prev_ver
                 END AS next_ver
            SET s.id = $source_id,
                s.org_id = $org_id,
                s.workspace_id = $workspace_id,
                s.type = $source_type,
                s.source_name = CASE WHEN $has_source_record THEN $source_name ELSE coalesce(s.source_name, $source_type) END,
                s.original_ref = CASE WHEN $has_source_record THEN $original_ref ELSE coalesce(s.original_ref, $source_id) END,
                s.synthetic = CASE WHEN $has_source_record THEN $synthetic ELSE coalesce(s.synthetic, false) END,
                s.timestamp = datetime($timestamp),
                s.timestamp_str = $timestamp,
                s.valid_from = datetime($valid_from),
                s.valid_from_str = $valid_from,
                s.valid_to = CASE WHEN $valid_to IS NOT NULL THEN datetime($valid_to) ELSE s.valid_to END,
                s.valid_to_str = CASE WHEN $valid_to IS NOT NULL THEN $valid_to ELSE s.valid_to_str END,
                s.tx_from = CASE WHEN prev_ver = 0 OR create_new_version THEN datetime($tx_from) ELSE coalesce(s.tx_from, datetime($tx_from)) END,
                s.tx_from_str = CASE WHEN prev_ver = 0 OR create_new_version THEN $tx_from ELSE coalesce(s.tx_from_str, $tx_from) END,
                s.tx_to = null,
                s.tx_to_str = null,
                s.version = next_ver,
                s.is_current = true,
                s.supersedes_source_id = coalesce($supersedes_source_id, s.supersedes_source_id),
                s.text = $text,
                s.author = CASE WHEN $has_source_record THEN $author ELSE s.author END,
                s.team = CASE WHEN $has_source_record THEN $team ELSE s.team END,
                s.title = CASE WHEN $has_source_record THEN $title ELSE s.title END,
                s.content_hash = CASE WHEN $has_source_record THEN $content_hash ELSE coalesce(s.content_hash, '') END,
                s.metadata_json = CASE WHEN $has_source_record THEN $metadata_json ELSE coalesce(s.metadata_json, '{}') END,
                s.summary = $summary,
                s.extraction_mode = $extraction_mode,
                s.model_used = $model_used,
                s.embedding = CASE WHEN $embedding IS NOT NULL THEN $embedding ELSE s.embedding END,
                s.embedding_model = CASE WHEN $embedding_model IS NOT NULL THEN $embedding_model ELSE s.embedding_model END,
                s.ingestion_status = CASE WHEN $mark_completed THEN 'completed' ELSE coalesce(s.ingestion_status, 'pending') END,
                s.ingested_at = CASE WHEN $has_source_record THEN $ingested_at ELSE coalesce(s.ingested_at, $ingested_at) END
            MERGE (ts:Timestamp {scoped_iso_date: $scoped_iso_date})
            SET ts.iso_date = $iso_date, ts.org_id = $org_id, ts.workspace_id = $workspace_id
            MERGE (s)-[:OCCURRED_AT]->(ts)
            WITH s, prev_ver, next_ver, create_new_version
            OPTIONAL MATCH (s)-[:HAS_VERSION]->(open_sv:SourceVersion)
            WHERE create_new_version AND open_sv.tx_to IS NULL AND open_sv.version < next_ver
            SET open_sv.tx_to = datetime($tx_from),
                open_sv.tx_to_str = $tx_from,
                open_sv.is_current = false,
                open_sv.superseded_by = $source_id + '::v' + toString(next_ver)
            WITH s, prev_ver, next_ver, create_new_version, collect(open_sv) AS prev_svs
            FOREACH (_ IN CASE WHEN create_new_version OR prev_ver = 0 THEN [1] ELSE [] END |
                MERGE (new_sv:SourceVersion {scoped_version_id: $scoped_source_id + '::v' + toString(next_ver)})
                SET new_sv.version_id = $source_id + '::v' + toString(next_ver),
                    new_sv.version = next_ver,
                    new_sv.org_id = $org_id,
                    new_sv.workspace_id = $workspace_id,
                    new_sv.source_id = $source_id,
                    new_sv.source_type = $source_type,
                    new_sv.text = $text,
                    new_sv.content_hash = $content_hash,
                    new_sv.valid_from = datetime($valid_from),
                    new_sv.valid_from_str = $valid_from,
                    new_sv.valid_to = CASE WHEN $valid_to IS NOT NULL THEN datetime($valid_to) ELSE null END,
                    new_sv.valid_to_str = $valid_to,
                    new_sv.tx_from = datetime($tx_from),
                    new_sv.tx_from_str = $tx_from,
                    new_sv.tx_to = null,
                    new_sv.tx_to_str = null,
                    new_sv.is_current = true,
                    new_sv.entities_json = $entities_snapshot_json,
                    new_sv.relationships_json = $rels_snapshot_json,
                    new_sv.change_reason = CASE WHEN next_ver > 1 THEN 'Record updated' ELSE 'Initial ingestion' END
                MERGE (s)-[:HAS_VERSION]->(new_sv)
                FOREACH (psv IN prev_svs | MERGE (psv)-[:SUPERSEDED_BY]->(new_sv))
            )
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
            valid_from=eff_vf,
            valid_to=eff_vt,
            tx_from=eff_tx,
            supersedes_source_id=supersedes_sid,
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
            embedding=embedding,
            embedding_model=embedding_model,
            mark_completed=mark_completed,
            ingested_at=ingested_at,
            replace_edges=replace_source_edges,
            entities_snapshot_json=entities_snapshot_json,
            rels_snapshot_json=rels_snapshot_json,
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
                    "valid_from": rel.valid_from or eff_vf or rel.timestamp,
                    "valid_to": rel.valid_to if rel.valid_to is not None else eff_vt,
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
                    r.valid_from_str = row.valid_from,
                    r.valid_to = CASE WHEN row.valid_to IS NOT NULL THEN datetime(row.valid_to) ELSE null END,
                    r.valid_to_str = row.valid_to,
                    r.tx_from = datetime($tx_from),
                    r.tx_from_str = $tx_from,
                    r.tx_to = null,
                    r.tx_to_str = null,
                    r.is_current = true,
                    r.provenance = row.source_id,
                    r.source_type = $source_type,
                    r.evidence = row.evidence,
                    r.confidence = row.confidence,
                    r.uncertain = row.uncertain
                FOREACH (_ IN CASE WHEN row.valid_from IS NOT NULL AND row.valid_from <> $timestamp THEN [1] ELSE [] END |
                    SET r.valid_from = datetime(row.valid_from)
                )
                """,
                rows=rows,
                source_id=extraction.source_id,
                org_id=org_id,
                workspace_id=workspace_id,
                source_type=extraction.source_type,
                timestamp=extraction.timestamp,
                tx_from=eff_tx,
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
        with self._open_session() as session:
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
        with self._open_session() as session:
            self._execute_write(session, lambda tx: tx.run(query, **payload))
        return True

    def apply_bitemporal_correction(
        self,
        *,
        target_source_id: str,
        correction_extraction: ExtractionResult,
        correction_record: dict[str, Any],
        correction_type: str = "amendment",
        close_valid_to: str | None = None,
        reason: str = "Historical correction",
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        """Non-destructively retire or close valid window on an existing record and write a superseding record."""
        if not self.available:
            return self.local_store.apply_bitemporal_correction(
                target_source_id=target_source_id,
                correction_extraction=correction_extraction,
                correction_record=correction_record,
                correction_type=correction_type,
                close_valid_to=close_valid_to,
                reason=reason,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        scoped_target = make_scoped_key(eff_org, eff_ws, target_source_id)
        corr_sid = correction_extraction.source_id
        scoped_corr = make_scoped_key(eff_org, eff_ws, corr_sid)
        tx_now = str(correction_record.get("transaction_time") or next_transaction_timestamp())
        ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        corr_record_enriched = {
            **correction_record,
            "transaction_time": tx_now,
            "supersedes_source_id": target_source_id,
            "correction_type": correction_type,
        }
        eff_close_vt = (
            close_valid_to
            or (corr_record_enriched.get("valid_from") if correction_type == "state_transition" else None)
        )

        def _tx_correct(tx: Any) -> dict[str, Any]:
            found = tx.run(
                """
                MATCH (t:Source {scoped_id: $scoped_target})
                WHERE t.org_id = $org_id AND t.workspace_id = $workspace_id
                RETURN coalesce(t.version, 1) AS ver,
                       t.valid_to_str AS cur_vt,
                       t.text AS cur_text,
                       coalesce(t.valid_from_str, coalesce(t.timestamp_str, toString(t.timestamp))) AS cur_vf,
                       coalesce(t.tx_from_str, t.ingested_at, $tx_now) AS cur_txf
                LIMIT 1
                """,
                scoped_target=scoped_target,
                org_id=eff_org,
                workspace_id=eff_ws,
                tx_now=tx_now,
            ).single()
            if found is None:
                raise KeyError(f"Source record {target_source_id!r} not found.")

            next_target_ver = int(found["ver"]) + 1
            final_vt = eff_close_vt or found["cur_vt"]

            # 1. Write superseding correction node + extraction inside the SAME transaction
            self._tx_write_extraction(
                tx,
                correction_extraction,
                ingested_at,
                False,
                corr_record_enriched,
                True,
                org_id=eff_org,
                workspace_id=eff_ws,
            )

            # 2. Close target Source / SourceVersion / relationships non-destructively
            if correction_type == "state_transition":
                tx.run(
                    """
                    MATCH (t:Source {scoped_id: $scoped_target})
                    MATCH (c:Source {scoped_id: $scoped_corr})
                    SET t.valid_to = CASE WHEN $close_vt IS NOT NULL THEN datetime($close_vt) ELSE t.valid_to END,
                        t.valid_to_str = coalesce($close_vt, t.valid_to_str),
                        t.superseded_by = $corr_sid,
                        t.version = $next_ver
                    MERGE (t)-[sb:SUPERSEDED_BY]->(c)
                    SET sb.org_id = $org_id, sb.workspace_id = $workspace_id,
                        sb.tx_time = $tx_now, sb.reason = $reason
                    WITH t
                    OPTIONAL MATCH (t)-[:HAS_VERSION]->(open_sv:SourceVersion)
                    WHERE open_sv.tx_to IS NULL
                    SET open_sv.valid_to = CASE WHEN $close_vt IS NOT NULL THEN datetime($close_vt) ELSE open_sv.valid_to END,
                        open_sv.valid_to_str = coalesce($close_vt, open_sv.valid_to_str),
                        open_sv.superseded_by = $corr_sid,
                        open_sv.tx_to = datetime($tx_now),
                        open_sv.tx_to_str = $tx_now,
                        open_sv.is_current = false
                    WITH t, collect(open_sv) AS prev_svs
                    MERGE (sv_new:SourceVersion {scoped_version_id: $scoped_target + '::v' + toString($next_ver)})
                    SET sv_new.version_id = $target_sid + '::v' + toString($next_ver),
                        sv_new.version = $next_ver,
                        sv_new.org_id = $org_id,
                        sv_new.workspace_id = $workspace_id,
                        sv_new.source_id = $target_sid,
                        sv_new.source_type = t.type,
                        sv_new.text = coalesce(t.text, ''),
                        sv_new.content_hash = coalesce(t.content_hash, ''),
                        sv_new.valid_from = t.valid_from,
                        sv_new.valid_from_str = t.valid_from_str,
                        sv_new.valid_to = CASE WHEN $close_vt IS NOT NULL THEN datetime($close_vt) ELSE t.valid_to END,
                        sv_new.valid_to_str = coalesce($close_vt, t.valid_to_str),
                        sv_new.tx_from = datetime($tx_now),
                        sv_new.tx_from_str = $tx_now,
                        sv_new.tx_to = null,
                        sv_new.tx_to_str = null,
                        sv_new.is_current = true,
                        sv_new.superseded_by = $corr_sid,
                        sv_new.change_reason = $reason
                    MERGE (t)-[:HAS_VERSION]->(sv_new)
                    FOREACH (psv IN prev_svs | MERGE (psv)-[:SUPERSEDED_BY]->(sv_new))
                    """,
                    scoped_target=scoped_target,
                    scoped_corr=scoped_corr,
                    target_sid=target_source_id,
                    corr_sid=corr_sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    close_vt=final_vt,
                    next_ver=next_target_ver,
                    tx_now=tx_now,
                    reason=reason,
                )
                if final_vt is not None:
                    tx.run(
                        """
                        MATCH (a:Entity)-[r {source_id: $target_sid}]->(b:Entity)
                        WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                          AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                          AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                        SET r.valid_to = datetime($close_vt), r.valid_to_str = $close_vt
                        """,
                        target_sid=target_source_id,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        close_vt=final_vt,
                    )
            else:
                tx.run(
                    """
                    MATCH (t:Source {scoped_id: $scoped_target})
                    MATCH (c:Source {scoped_id: $scoped_corr})
                    SET t.tx_to = datetime($tx_now),
                        t.tx_to_str = $tx_now,
                        t.is_current = false,
                        t.superseded_by = $corr_sid,
                        t.version = $next_ver,
                        t.valid_to = CASE WHEN $close_vt IS NOT NULL THEN datetime($close_vt) ELSE t.valid_to END,
                        t.valid_to_str = coalesce($close_vt, t.valid_to_str)
                    MERGE (t)-[sb:SUPERSEDED_BY]->(c)
                    SET sb.org_id = $org_id, sb.workspace_id = $workspace_id,
                        sb.tx_time = $tx_now, sb.reason = $reason
                    WITH t
                    OPTIONAL MATCH (t)-[:HAS_VERSION]->(open_sv:SourceVersion)
                    WHERE open_sv.tx_to IS NULL
                    SET open_sv.tx_to = datetime($tx_now),
                        open_sv.tx_to_str = $tx_now,
                        open_sv.is_current = false,
                        open_sv.superseded_by = $corr_sid
                    """,
                    scoped_target=scoped_target,
                    scoped_corr=scoped_corr,
                    corr_sid=corr_sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    close_vt=final_vt,
                    next_ver=next_target_ver,
                    tx_now=tx_now,
                    reason=reason,
                )
                tx.run(
                    """
                    MATCH (a:Entity)-[r {source_id: $target_sid}]->(b:Entity)
                    WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                      AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                      AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                      AND r.tx_to IS NULL
                    SET r.tx_to = datetime($tx_now),
                        r.tx_to_str = $tx_now,
                        r.is_current = false,
                        r.valid_to = CASE WHEN $close_vt IS NOT NULL THEN datetime($close_vt) ELSE r.valid_to END,
                        r.valid_to_str = coalesce($close_vt, r.valid_to_str)
                    """,
                    target_sid=target_source_id,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    tx_now=tx_now,
                    close_vt=final_vt,
                )

            ver_cnt_row = tx.run(
                """
                MATCH (t:Source {scoped_id: $scoped_target})-[:HAS_VERSION]->(sv:SourceVersion)
                RETURN count(sv) AS cnt
                """,
                scoped_target=scoped_target,
            ).single()
            return {
                "target_source_id": target_source_id,
                "correction_source_id": corr_sid,
                "correction_type": correction_type,
                "target_version": next_target_ver,
                "tx_time": tx_now,
                "preserved_previous_versions": int(ver_cnt_row["cnt"]) if ver_cnt_row else next_target_ver,
            }

        with self._open_session() as session:
            return self._execute_write(session, _tx_correct)

    def get_source_history(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        if not self.available:
            return self.local_store.get_source_history(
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
        with self._open_session() as session:
            head = session.run(
                """
                MATCH (s:Source {scoped_id: $scoped_id})
                WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                RETURN s.id AS source_id,
                       coalesce(s.version, 1) AS current_version,
                       coalesce(s.is_current, s.tx_to IS NULL) AS is_current,
                       s.superseded_by AS superseded_by,
                       s.supersedes_source_id AS supersedes,
                       s.text AS text,
                       coalesce(s.content_hash, '') AS content_hash,
                       coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                       s.valid_to_str AS valid_to,
                       coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                       s.tx_to_str AS tx_to
                LIMIT 1
                """,
                scoped_id=scoped_sid,
                org_id=eff_org,
                workspace_id=eff_ws,
            ).single()
            if not head:
                return None
            head_d = dict(head)
            sv_rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source {scoped_id: $scoped_id})-[:HAS_VERSION]->(sv:SourceVersion)
                    WHERE sv.org_id = $org_id AND sv.workspace_id = $workspace_id
                    RETURN sv.version_id AS version_id,
                           sv.version AS version,
                           sv.source_id AS source_id,
                           coalesce(sv.text, '') AS text,
                           coalesce(sv.content_hash, '') AS content_hash,
                           coalesce(sv.valid_from_str, toString(sv.valid_from)) AS valid_from,
                           coalesce(sv.valid_to_str, toString(sv.valid_to)) AS valid_to,
                           coalesce(sv.tx_from_str, toString(sv.tx_from)) AS tx_from,
                           coalesce(sv.tx_to_str, toString(sv.tx_to)) AS tx_to,
                           coalesce(sv.is_current, sv.tx_to IS NULL) AS is_current,
                           sv.change_reason AS change_reason,
                           sv.superseded_by AS superseded_by
                    ORDER BY sv.version ASC
                    """,
                    scoped_id=scoped_sid,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                )
            ]
        if not sv_rows:
            sv_rows = [
                {
                    "version_id": f"{source_id}::v1",
                    "version": int(head_d.get("current_version") or 1),
                    "source_id": source_id,
                    "text": head_d.get("text", ""),
                    "content_hash": head_d.get("content_hash", ""),
                    "valid_from": head_d.get("valid_from"),
                    "valid_to": head_d.get("valid_to"),
                    "tx_from": head_d.get("tx_from"),
                    "tx_to": head_d.get("tx_to"),
                    "is_current": bool(head_d.get("is_current", True)),
                    "change_reason": "Initial ingestion",
                    "superseded_by": head_d.get("superseded_by"),
                }
            ]
        return {
            "source_id": source_id,
            "current_version": int(head_d.get("current_version") or len(sv_rows)),
            "is_current": bool(head_d.get("is_current", True)),
            "superseded_by": head_d.get("superseded_by"),
            "supersedes": head_d.get("supersedes"),
            "versions": sv_rows,
        }

    def resolve_entities(
        self,
        question: str,
        *,
        as_of: str | None = None,
        tx_as_of: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[str]:
        if not self.available:
            return self.local_store.resolve_entities(
                question,
                as_of=as_of,
                tx_as_of=tx_as_of,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        import re as _re

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        eff_as_of = normalize_bound_timestamp(as_of, end_of_day=True) if as_of else None
        eff_tx = normalize_bound_timestamp(tx_as_of, end_of_day=True) if tx_as_of else None
        with self._open_session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
                      AND coalesce(e.entity_type, 'Entity') <> 'Date'
                      AND ($as_of IS NULL OR e.first_seen IS NULL OR datetime(e.first_seen) <= datetime($as_of))
                    OPTIONAL MATCH (s:Source)-[:MENTIONS]->(e)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($as_of IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($as_of))
                      AND (
                          ($tx_as_of IS NULL AND s.tx_to IS NULL)
                          OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of))
                      )
                    WITH e, count(DISTINCT s) AS vis_count
                    WHERE vis_count > 0 OR ($as_of IS NULL AND $tx_as_of IS NULL)
                    RETURN DISTINCT e.name AS name
                    LIMIT 300
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    as_of=eff_as_of,
                    tx_as_of=eff_tx,
                )
            ]
        q_low = question.lower()
        matched: list[str] = []
        for row in rows:
            name = str(row.get("name") or "").strip()
            if len(name) >= 2 and _re.search(rf"\b{_re.escape(name.lower())}\b", q_low):
                matched.append(name)
        return list(dict.fromkeys(matched))

    def update_source_embeddings(
        self,
        embeddings_by_source_id: dict[str, tuple[list[float], str]],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> int:
        """Persist source embeddings cleanly onto Neo4j :Source nodes (or LocalGraphStore)."""
        if not embeddings_by_source_id:
            return 0
        if not self.available:
            with self.local_store._lock:
                _, _, part = self.local_store._resolve_partition_unlocked(
                    org_id=org_id,
                    workspace_id=workspace_id,
                    tenant_context=tenant_context,
                )
                updated = 0
                for sid, (vec, model_tag) in embeddings_by_source_id.items():
                    if sid in part["sources"]:
                        part["sources"][sid]["embedding"] = list(vec)
                        part["sources"][sid]["embedding_model"] = model_tag
                        updated += 1
                if updated:
                    self.local_store.save_state()
                return updated

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        rows = [
            {
                "scoped_id": make_scoped_key(eff_org, eff_ws, sid),
                "embedding": list(vec),
                "embedding_model": model_tag,
            }
            for sid, (vec, model_tag) in embeddings_by_source_id.items()
        ]
        with self._open_session() as session:
            def _tx_emb(tx: Any) -> int:
                rec = tx.run(
                    """
                    UNWIND $rows AS row
                    MATCH (s:Source {scoped_id: row.scoped_id})
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                    SET s.embedding = row.embedding,
                        s.embedding_model = row.embedding_model
                    RETURN count(s) AS updated
                    """,
                    rows=rows,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                ).single()
                return int(rec["updated"]) if rec else len(rows)

            return self._execute_write(session, _tx_emb)

    def vector_search_sources(
        self,
        query_vector: list[float],
        *,
        limit: int = 20,
        start_date: str | None = None,
        end_date: str | None = None,
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
        source_types: list[str] | None = None,
        min_score: float = 0.14,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        """Query dense embeddings on Neo4j (vector index with safe fallback) or LocalGraphStore inside bitemporal bounds."""
        from app.retrieval.embeddings import cosine_similarity

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = LocalGraphStore._resolve_bitemporal_window(
            start_date, end_date, None, valid_at, tx_as_of
        )
        src_type_set = {s.lower() for s in (source_types or []) if s}

        if not self.available:
            with self.local_store._lock:
                part = self.local_store._get_partition_unlocked(eff_org, eff_ws)
                eff_sources, _ = self.local_store._effective_bitemporal_maps_unlocked(
                    part, tx_as_of_dt=tx_as_of_dt, include_history=include_history
                )
                scored: list[tuple[float, dict[str, Any]]] = []
                for sid, src in eff_sources.items():
                    emb = src.get("embedding")
                    if not isinstance(emb, list) or not emb:
                        continue
                    if src_type_set and str(src.get("source_type", "")).lower() not in src_type_set:
                        continue
                    if not is_bitemporally_visible(
                        valid_from=src.get("valid_from") or src.get("timestamp"),
                        valid_to=src.get("valid_to"),
                        tx_from=src.get("tx_from") or src.get("ingested_at"),
                        tx_to=src.get("tx_to"),
                        start_dt=start_dt,
                        end_dt=end_dt,
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    ):
                        continue
                    sim = cosine_similarity(query_vector, emb)
                    if sim >= min_score:
                        scored.append((sim, {"source_id": sid, "score": sim, **src}))
                scored.sort(key=lambda pair: (-pair[0], utc_sort_key(pair[1].get("timestamp"))))
                return [item for _, item in scored[:limit]]

        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        eff_vat = format_utc_timestamp(valid_at_dt) if valid_at_dt else None
        eff_tx = format_utc_timestamp(tx_as_of_dt) if tx_as_of_dt else None
        candidates: list[dict[str, Any]] = []
        with self._open_session() as session:
            try:
                rows = session.run(
                    """
                    CALL db.index.vector.queryNodes('source_embedding_idx', $top_k, $qvec)
                    YIELD node AS s, score
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
                      AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
                    OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
                    RETURN s.id AS source_id,
                           s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                           s.valid_to_str AS valid_to,
                           coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                           s.tx_to_str AS tx_to,
                           coalesce(s.version, 1) AS version,
                           (s.tx_to IS NOT NULL OR s.superseded_by IS NOT NULL) AS superseded,
                           s.superseded_by AS superseded_by,
                           s.text AS text,
                           s.author AS author,
                           s.team AS team,
                           s.metadata_json AS metadata_json,
                           collect(DISTINCT e.name) AS entities,
                           score AS score
                    """,
                    top_k=max(limit * 5, 50),
                    qvec=list(query_vector),
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    tx_as_of=eff_tx,
                    include_history=include_history,
                    src_types=list(src_type_set),
                )
                candidates = [dict(r) for r in rows]
            except Exception:
                candidates = []

            if not candidates:
                # Fallback to tenant-filtered cosine scan over :Source.embedding
                # (handles both unindexed/legacy Neo4j instances and async vector-index lag right after ingest)
                rows = session.run(
                    """
                    MATCH (s:Source)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND s.embedding IS NOT NULL
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
                      AND ($start_date IS NULL OR coalesce(s.valid_from, s.timestamp) >= datetime($start_date))
                      AND ($end_date IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($end_date))
                      AND ($valid_at IS NULL OR (coalesce(s.valid_from, s.timestamp) <= datetime($valid_at) AND (s.valid_to IS NULL OR datetime($valid_at) < s.valid_to)))
                      AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
                    OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
                    RETURN s.id AS source_id,
                           s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                           s.valid_to_str AS valid_to,
                           coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                           s.tx_to_str AS tx_to,
                           coalesce(s.version, 1) AS version,
                           (s.tx_to IS NOT NULL OR s.superseded_by IS NOT NULL) AS superseded,
                           s.superseded_by AS superseded_by,
                           s.text AS text,
                           s.author AS author,
                           s.team AS team,
                           s.metadata_json AS metadata_json,
                           s.embedding AS embedding,
                           collect(DISTINCT e.name) AS entities
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    valid_at=eff_vat,
                    tx_as_of=eff_tx,
                    include_history=include_history,
                    src_types=list(src_type_set),
                )
                for row in rows:
                    d = dict(row)
                    emb = d.pop("embedding", None)
                    if isinstance(emb, list) and emb:
                        d["score"] = cosine_similarity(query_vector, emb)
                        candidates.append(d)

        filtered: list[dict[str, Any]] = []
        for cand in candidates:
            sim = float(cand.get("score") or 0.0)
            if sim < min_score:
                continue
            if not is_bitemporally_visible(
                valid_from=cand.get("valid_from") or cand.get("timestamp"),
                valid_to=cand.get("valid_to"),
                tx_from=cand.get("tx_from"),
                tx_to=cand.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            ):
                continue
            filtered.append(cand)
        filtered.sort(key=lambda c: (-float(c.get("score") or 0.0), utc_sort_key(c.get("timestamp"))))
        return filtered[:limit]

    def get_decision_anchors(
        self,
        *,
        as_of: str | None = None,
        tx_as_of: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, str]]:
        if not self.available:
            return self.local_store.get_decision_anchors(
                as_of=as_of,
                tx_as_of=tx_as_of,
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
        eff_tx = normalize_bound_timestamp(tx_as_of, end_of_day=True) if tx_as_of else None
        with self._open_session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (a:Entity)-[r:DECIDED]->(b:Entity)
                    WHERE a.org_id = $org_id AND a.workspace_id = $workspace_id
                      AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                      AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                      AND ($as_of IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($as_of))
                      AND (
                          ($tx_as_of IS NULL AND r.tx_to IS NULL)
                          OR ($tx_as_of IS NOT NULL AND coalesce(r.tx_from, r.timestamp) <= datetime($tx_as_of) AND (r.tx_to IS NULL OR datetime($tx_as_of) < r.tx_to))
                      )
                    RETURN b.name AS label,
                           coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                           r.source_id AS source_id
                    ORDER BY r.timestamp ASC
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    as_of=eff_as_of,
                    tx_as_of=eff_tx,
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
                          AND (
                              ($tx_as_of IS NULL AND s.tx_to IS NULL)
                              OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to))
                          )
                        RETURN d.name AS label,
                               coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                               s.id AS source_id
                        ORDER BY s.timestamp ASC
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        as_of=eff_as_of,
                        tx_as_of=eff_tx,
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
        with self._open_session() as session:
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
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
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
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = LocalGraphStore._resolve_bitemporal_window(
            start_date, end_date, None, valid_at, tx_as_of
        )
        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        eff_vat = format_utc_timestamp(valid_at_dt) if valid_at_dt else None
        eff_tx = format_utc_timestamp(tx_as_of_dt) if tx_as_of_dt else None
        has_time_filter = start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None

        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        ent_terms = [e.lower() for e in (entities or []) if e]
        kw_terms = [t.lower() for t in (terms or []) if t]
        topic_low = [t.lower() for t in (topic_terms or []) if t]
        active_terms = topic_low if topic_terms is not None else kw_terms
        src_types = [s.lower() for s in (source_types or []) if s]

        if tx_as_of_dt is not None:
            return self._query_temporal_tx_snapshot(
                eff_org=eff_org,
                eff_ws=eff_ws,
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                eff_tx=eff_tx or "",
                include_history=include_history,
                valid_rels=valid_rels,
                ent_terms=ent_terms,
                topic_low=topic_low,
                kw_terms=kw_terms,
                active_terms=active_terms,
                src_types=src_types,
                limit=limit,
            )

        cypher = """
        MATCH (s:Source)
        WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
          AND ($include_history = true OR s.tx_to IS NULL)
          AND ($start_date IS NULL OR coalesce(s.valid_from, s.timestamp) >= datetime($start_date))
          AND ($end_date IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($end_date))
          AND ($start_date IS NULL OR s.valid_to IS NULL OR s.valid_to >= datetime($start_date))
          AND ($valid_at IS NULL OR (coalesce(s.valid_from, s.timestamp) <= datetime($valid_at) AND (s.valid_to IS NULL OR datetime($valid_at) < s.valid_to)))
          AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
        OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
        WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id
        WITH s, collect(DISTINCT e) AS mentioned
        OPTIONAL MATCH (a:Entity)-[rel]->(b:Entity)
        WHERE rel.source_id = s.id
          AND ($include_history = true OR rel.tx_to IS NULL)
          AND rel.org_id = $org_id AND rel.workspace_id = $workspace_id
          AND a.org_id = $org_id AND a.workspace_id = $workspace_id
          AND b.org_id = $org_id AND b.workspace_id = $workspace_id
          AND size($valid_rels) > 0 AND type(rel) IN $valid_rels
          AND ($start_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) >= datetime($start_date))
          AND ($end_date IS NULL OR coalesce(rel.valid_from, rel.timestamp) <= datetime($end_date))
          AND ($start_date IS NULL OR rel.valid_to IS NULL OR rel.valid_to >= datetime($start_date))
          AND ($valid_at IS NULL OR (coalesce(rel.valid_from, rel.timestamp) <= datetime($valid_at) AND (rel.valid_to IS NULL OR datetime($valid_at) < rel.valid_to)))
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
               coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
               s.valid_to_str AS valid_to,
               coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
               s.tx_to_str AS tx_to,
               coalesce(s.version, 1) AS version,
               (s.tx_to IS NOT NULL OR s.superseded_by IS NOT NULL) AS superseded,
               s.superseded_by AS superseded_by,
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
        with self._open_session() as session:
            src_rows = [
                dict(r)
                for r in session.run(
                    cypher,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    valid_at=eff_vat,
                    include_history=include_history,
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
            if has_time_filter or not include_history:
                src_rows = [
                    r
                    for r in src_rows
                    if is_bitemporally_visible(
                        valid_from=r.get("valid_from") or r.get("timestamp"),
                        valid_to=r.get("valid_to"),
                        tx_from=r.get("tx_from"),
                        tx_to=r.get("tx_to"),
                        start_dt=start_dt,
                        end_dt=end_dt,
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    )
                ]
            src_rows.sort(
                key=lambda item: (
                    utc_sort_key(item.get("valid_from") or item.get("timestamp")),
                    utc_sort_key(item.get("tx_from")),
                    int(item.get("version") or 1),
                    str(item.get("source_id") or ""),
                )
            )
            source_ids = [r["source_id"] for r in src_rows]
            rel_rows: list[dict[str, Any]] = []
            if source_ids:
                rel_query = """
                MATCH (a:Entity)-[r]->(b:Entity)
                WHERE r.source_id IN $source_ids
                  AND ($include_history = true OR r.tx_to IS NULL)
                  AND a.org_id = $org_id AND a.workspace_id = $workspace_id
                  AND b.org_id = $org_id AND b.workspace_id = $workspace_id
                  AND r.org_id = $org_id AND r.workspace_id = $workspace_id
                  AND a.entity_type <> 'Date' AND b.entity_type <> 'Date'
                  AND (size($valid_rels) = 0 OR type(r) IN $valid_rels)
                  AND ($start_date IS NULL OR coalesce(r.valid_from, r.timestamp) >= datetime($start_date))
                  AND ($end_date IS NULL OR coalesce(r.valid_from, r.timestamp) <= datetime($end_date))
                  AND ($start_date IS NULL OR r.valid_to IS NULL OR r.valid_to >= datetime($start_date))
                  AND ($valid_at IS NULL OR (coalesce(r.valid_from, r.timestamp) <= datetime($valid_at) AND (r.valid_to IS NULL OR datetime($valid_at) < r.valid_to)))
                RETURN a.canonical_key AS source_key,
                       a.name AS source,
                       a.entity_type AS source_type,
                       type(r) AS relation,
                       b.canonical_key AS target_key,
                       b.name AS target,
                       b.entity_type AS target_type,
                       coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                       coalesce(r.valid_from_str, coalesce(r.timestamp_str, toString(r.timestamp))) AS valid_from,
                       coalesce(r.valid_to_str, toString(r.valid_to)) AS valid_to,
                       r.tx_from_str AS tx_from,
                       r.tx_to_str AS tx_to,
                       coalesce(r.is_current, r.tx_to IS NULL) AS is_current,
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
                        valid_at=eff_vat,
                        include_history=include_history,
                    )
                ]
                if has_time_filter or not include_history:
                    rel_rows = [
                        r
                        for r in rel_rows
                        if is_bitemporally_visible(
                            valid_from=r.get("valid_from") or r.get("timestamp"),
                            valid_to=r.get("valid_to"),
                            tx_from=r.get("tx_from"),
                            tx_to=r.get("tx_to"),
                            start_dt=start_dt,
                            end_dt=end_dt,
                            valid_at_dt=valid_at_dt,
                            tx_as_of_dt=tx_as_of_dt,
                            include_history=include_history,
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
                    "valid_from": rel.get("valid_from") or rel["timestamp"],
                    "valid_to": rel.get("valid_to"),
                    "tx_from": rel.get("tx_from"),
                    "tx_to": rel.get("tx_to"),
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                    "is_current": bool(rel.get("is_current", True)),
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
                    "valid_from": rel.get("valid_from") or rel["timestamp"],
                    "valid_to": rel.get("valid_to"),
                    "tx_from": rel.get("tx_from"),
                    "tx_to": rel.get("tx_to"),
                    "source_id": sid,
                    "evidence": rel["evidence"],
                    "confidence": rel["confidence"],
                    "uncertain": rel["uncertain"],
                    "is_current": bool(rel.get("is_current", True)),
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
                    "valid_from": row.get("valid_from") or row["timestamp"],
                    "valid_to": row.get("valid_to"),
                    "tx_from": row.get("tx_from"),
                    "tx_to": row.get("tx_to"),
                    "version": int(row.get("version") or 1),
                    "superseded": bool(row.get("superseded", False)),
                    "superseded_by": row.get("superseded_by"),
                    "text": row["text"],
                    "author": row.get("author"),
                    "team": row.get("team"),
                    "entities": row.get("entities") or [],
                    "relationships": rels_by_sid.get(row["source_id"], []),
                    "relevance_reason": "Neo4j temporal graph & entity traversal",
                    "retrieval_channels": ["graph"],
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

    def _query_temporal_tx_snapshot(
        self,
        *,
        eff_org: str,
        eff_ws: str,
        start_dt: Any,
        end_dt: Any,
        valid_at_dt: Any,
        tx_as_of_dt: Any,
        eff_tx: str,
        include_history: bool,
        valid_rels: list[str],
        ent_terms: list[str],
        topic_low: list[str],
        kw_terms: list[str],
        active_terms: list[str],
        src_types: list[str],
        limit: int,
    ) -> dict[str, Any]:
        """Reconstruct exact Neo4j knowledge graph state at transaction-time instant `tx_as_of`."""
        has_subject_terms = bool(ent_terms or active_terms)
        rel_set = set(valid_rels)
        with self._open_session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
                      AND (size($src_types) = 0 OR toLower(coalesce(s.type, '')) IN $src_types)
                    OPTIONAL MATCH (s)-[:HAS_VERSION]->(sv:SourceVersion)
                    WHERE sv.org_id = $org_id AND sv.workspace_id = $workspace_id
                      AND sv.tx_from <= datetime($tx_as_of)
                      AND ($include_history = true OR sv.tx_to IS NULL OR datetime($tx_as_of) < sv.tx_to)
                    WITH s, sv
                    ORDER BY sv.version DESC
                    WITH s, collect(sv)[0] AS chosen_sv
                    OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity)
                    WHERE e.org_id = $org_id AND e.workspace_id = $workspace_id AND e.entity_type <> 'Date'
                    RETURN s.id AS source_id,
                           s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           s.author AS author,
                           s.team AS team,
                           s.metadata_json AS metadata_json,
                           coalesce(chosen_sv.text, s.text) AS text,
                           coalesce(chosen_sv.valid_from_str, coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp)))) AS valid_from,
                           CASE WHEN chosen_sv IS NOT NULL THEN chosen_sv.valid_to_str ELSE s.valid_to_str END AS valid_to,
                           coalesce(chosen_sv.tx_from_str, coalesce(s.tx_from_str, s.ingested_at)) AS tx_from,
                           CASE WHEN chosen_sv IS NOT NULL THEN chosen_sv.tx_to_str ELSE s.tx_to_str END AS tx_to,
                           coalesce(chosen_sv.version, coalesce(s.version, 1)) AS version,
                           CASE WHEN chosen_sv IS NOT NULL THEN chosen_sv.superseded_by ELSE s.superseded_by END AS superseded_by,
                           chosen_sv.entities_json AS sv_entities_json,
                           chosen_sv.relationships_json AS sv_rels_json,
                           collect(DISTINCT e.name) AS graph_entities
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    tx_as_of=eff_tx,
                    include_history=include_history,
                    src_types=src_types,
                )
            ]

        evidence_candidates: list[tuple[int, dict[str, Any], list[dict[str, Any]]]] = []
        subject_hit = False
        for row in rows:
            if not is_bitemporally_visible(
                valid_from=row.get("valid_from") or row.get("timestamp"),
                valid_to=row.get("valid_to"),
                tx_from=row.get("tx_from"),
                tx_to=row.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            ):
                continue
            ents = row.get("graph_entities") or []
            if row.get("sv_entities_json"):
                try:
                    ents = json.loads(row["sv_entities_json"]) or ents
                except Exception:
                    pass
            rels: list[dict[str, Any]] = []
            if row.get("sv_rels_json"):
                try:
                    rels = json.loads(row["sv_rels_json"]) or []
                except Exception:
                    rels = []
            blob = " ".join(
                [
                    str(row.get("source_id") or ""),
                    str(row.get("source_type") or ""),
                    str(row.get("text") or ""),
                    " ".join(str(x) for x in ents),
                    str(row.get("metadata_json") or ""),
                ]
            ).lower()
            ent_hits = sum(1 for e in ent_terms if any(e in str(en).lower() for en in ents) or e in blob)
            topic_hits = sum(1 for t in topic_low if t in blob)
            kw_hits = sum(1 for k in kw_terms if k in blob)
            rel_hits = sum(1 for r in rels if (rel_set and r.get("relation") in rel_set))
            if has_subject_terms and ent_hits == 0 and topic_hits == 0 and kw_hits == 0 and rel_hits == 0:
                continue
            if not has_subject_terms and rel_set and rel_hits == 0:
                continue
            if ent_hits > 0 or topic_hits > 0:
                subject_hit = True
            score = ent_hits * 5 + topic_hits * 4 + rel_hits * 2 + kw_hits
            meta = {}
            if row.get("metadata_json"):
                try:
                    meta = json.loads(row["metadata_json"])
                except Exception:
                    meta = {}
            ev = {
                "source_id": row["source_id"],
                "source_type": row["source_type"],
                "source_name": row.get("source_name") or row["source_type"],
                "original_ref": row.get("original_ref") or row["source_id"],
                "timestamp": row["timestamp"],
                "valid_from": row.get("valid_from") or row["timestamp"],
                "valid_to": row.get("valid_to"),
                "tx_from": row.get("tx_from"),
                "tx_to": row.get("tx_to"),
                "version": int(row.get("version") or 1),
                "superseded": bool(row.get("tx_to") or row.get("superseded_by")),
                "superseded_by": row.get("superseded_by"),
                "text": row.get("text") or "",
                "author": row.get("author"),
                "team": row.get("team"),
                "entities": ents,
                "relationships": rels,
                "relevance_reason": "Neo4j bitemporal tx_as_of snapshot",
                "retrieval_channels": ["graph"],
                "metadata": meta,
            }
            evidence_candidates.append((score, ev, rels))

        if (ent_terms or topic_low) and not subject_hit:
            evidence_candidates = []

        evidence_candidates.sort(key=lambda t: (-t[0], utc_sort_key(t[1].get("timestamp"))))
        chosen = evidence_candidates[:limit]
        chosen.sort(key=lambda t: (utc_sort_key(t[1].get("valid_from") or t[1].get("timestamp")), str(t[1]["source_id"])))
        nodes_map: dict[str, dict[str, Any]] = {}
        edges_list: list[dict[str, Any]] = []
        evidence_rows = []
        for _, ev, rels in chosen:
            evidence_rows.append(ev)
            for rel in rels:
                sk = rel.get("source") or make_canonical_key(rel.get("source_type", "Entity"), rel.get("source_name", ""))
                tk = rel.get("target") or make_canonical_key(rel.get("target_type", "Entity"), rel.get("target_name", ""))
                nodes_map.setdefault(sk, {"id": sk, "label": rel.get("source_name", sk), "type": rel.get("source_type", "Entity"), "highlighted": True})
                nodes_map.setdefault(tk, {"id": tk, "label": rel.get("target_name", tk), "type": rel.get("target_type", "Entity"), "highlighted": True})
                edges_list.append(
                    {
                        "id": rel.get("id") or f"{sk}|{rel['relation']}|{tk}|{ev['source_id']}",
                        "source": sk,
                        "target": tk,
                        "relation": rel["relation"],
                        "timestamp": rel.get("timestamp") or ev["timestamp"],
                        "valid_from": rel.get("valid_from") or ev["valid_from"],
                        "valid_to": rel.get("valid_to"),
                        "tx_from": ev.get("tx_from"),
                        "tx_to": ev.get("tx_to"),
                        "source_id": ev["source_id"],
                        "evidence": rel.get("evidence") or "",
                        "confidence": rel.get("confidence", 0.8),
                        "uncertain": rel.get("uncertain", False),
                        "is_current": not ev["superseded"],
                        "highlighted": True,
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
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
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
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = LocalGraphStore._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        eff_vat = format_utc_timestamp(valid_at_dt) if valid_at_dt else None
        eff_tx = format_utc_timestamp(tx_as_of_dt) if tx_as_of_dt else None
        has_time_filter = start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None

        valid_types = [validate_entity_label(t) for t in (entity_types or []) if t]
        valid_rels = [validate_relation_type(r) for r in (relation_types or []) if r]
        search_str = search.strip().lower() if search else None

        with self._open_session() as session:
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
                      AND ($start_date IS NULL OR coalesce(s.valid_from, s.timestamp) >= datetime($start_date))
                      AND ($end_date IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($end_date))
                      AND ($valid_at IS NULL OR (coalesce(s.valid_from, s.timestamp) <= datetime($valid_at) AND (s.valid_to IS NULL OR datetime($valid_at) < s.valid_to)))
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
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
                    valid_at=eff_vat,
                    tx_as_of=eff_tx,
                    include_history=include_history,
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
                          AND ($valid_at IS NULL OR (coalesce(r.valid_from, r.timestamp) <= datetime($valid_at) AND (r.valid_to IS NULL OR datetime($valid_at) < r.valid_to)))
                          AND ($include_history = true OR ($tx_as_of IS NULL AND r.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(r.tx_from, r.timestamp) <= datetime($tx_as_of) AND (r.tx_to IS NULL OR datetime($tx_as_of) < r.tx_to)))
                        RETURN a.canonical_key AS source,
                               b.canonical_key AS target,
                               type(r) AS relation,
                               coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                               coalesce(r.valid_from_str, coalesce(r.timestamp_str, toString(r.timestamp))) AS valid_from,
                               r.valid_to_str AS valid_to,
                               r.tx_from_str AS tx_from,
                               r.tx_to_str AS tx_to,
                               coalesce(r.is_current, r.tx_to IS NULL) AS is_current,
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
                        valid_at=eff_vat,
                        tx_as_of=eff_tx,
                        include_history=include_history,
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
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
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
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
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
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = LocalGraphStore._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        eff_vat = format_utc_timestamp(valid_at_dt) if valid_at_dt else None
        eff_tx = format_utc_timestamp(tx_as_of_dt) if tx_as_of_dt else None
        has_time_filter = (
            start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None
        )
        max_hops = max(1, min(3, int(hops)))

        with self._open_session() as session:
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
                          AND ($include_history = true OR r.tx_to IS NULL)
                        RETURN a.canonical_key AS source, a.name AS source_name, a.entity_type AS source_type,
                               type(r) AS relation,
                               b.canonical_key AS target, b.name AS target_name, b.entity_type AS target_type,
                               coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                               coalesce(r.valid_from_str, coalesce(r.timestamp_str, toString(r.timestamp))) AS valid_from,
                               r.valid_to_str AS valid_to,
                               r.tx_from_str AS tx_from,
                               r.tx_to_str AS tx_to,
                               r.source_id AS source_id, r.evidence AS evidence,
                               coalesce(r.confidence, 0.8) AS confidence, coalesce(r.uncertain, false) AS uncertain
                        ORDER BY r.timestamp ASC
                        LIMIT $limit
                        """,
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        id=resolved_id,
                        include_history=include_history,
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
                              AND ($valid_at IS NULL OR (coalesce(r.valid_from, r.timestamp) <= datetime($valid_at) AND (r.valid_to IS NULL OR datetime($valid_at) < r.valid_to)))
                              AND ($include_history = true OR ($tx_as_of IS NULL AND r.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(r.tx_from, r.timestamp) <= datetime($tx_as_of) AND (r.tx_to IS NULL OR datetime($tx_as_of) < r.tx_to)))
                            RETURN a.canonical_key AS source, a.name AS source_name, a.entity_type AS source_type,
                                   type(r) AS relation,
                                   b.canonical_key AS target, b.name AS target_name, b.entity_type AS target_type,
                                   coalesce(r.timestamp_str, toString(r.timestamp)) AS timestamp,
                                   coalesce(r.valid_from_str, coalesce(r.timestamp_str, toString(r.timestamp))) AS valid_from,
                                   r.valid_to_str AS valid_to,
                                   r.tx_from_str AS tx_from,
                                   r.tx_to_str AS tx_to,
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
                            valid_at=eff_vat,
                            tx_as_of=eff_tx,
                            include_history=include_history,
                            limit=limit,
                        )
                    ]
                    next_frontier: list[str] = []
                    for rel in hop_rows:
                        if (has_time_filter or not include_history) and not is_bitemporally_visible(
                            valid_from=rel.get("valid_from") or rel.get("timestamp"),
                            valid_to=rel.get("valid_to"),
                            tx_from=rel.get("tx_from"),
                            tx_to=rel.get("tx_to"),
                            start_dt=start_dt,
                            end_dt=end_dt,
                            valid_at_dt=valid_at_dt,
                            tx_as_of_dt=tx_as_of_dt,
                            include_history=include_history,
                        ):
                            continue
                        rk = f"{rel['source']}|{rel['relation']}|{rel['target']}|{rel.get('source_id')}|{rel.get('valid_from')}"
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
                      AND ($start_date IS NULL OR coalesce(s.valid_from, s.timestamp) >= datetime($start_date))
                      AND ($end_date IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($end_date))
                      AND ($start_date IS NULL OR s.valid_to IS NULL OR s.valid_to >= datetime($start_date))
                      AND ($valid_at IS NULL OR (coalesce(s.valid_from, s.timestamp) <= datetime($valid_at) AND (s.valid_to IS NULL OR datetime($valid_at) < s.valid_to)))
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
                    RETURN s.id AS source_id, s.type AS source_type,
                           coalesce(s.source_name, s.type) AS source_name,
                           coalesce(s.original_ref, s.id) AS original_ref,
                           coalesce(s.timestamp_str, toString(s.timestamp)) AS timestamp,
                           coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                           s.valid_to_str AS valid_to,
                           coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                           s.tx_to_str AS tx_to,
                           s.text AS text, s.author AS author, s.team AS team
                    ORDER BY s.timestamp ASC
                    """,
                    id=resolved_id,
                    scoped_id=scoped_target_key,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    valid_at=eff_vat,
                    tx_as_of=eff_tx,
                    include_history=include_history,
                )
            ]
            if has_time_filter or not include_history:
                sources = [
                    s
                    for s in sources
                    if is_bitemporally_visible(
                        valid_from=s.get("valid_from") or s.get("timestamp"),
                        valid_to=s.get("valid_to"),
                        tx_from=s.get("tx_from"),
                        tx_to=s.get("tx_to"),
                        start_dt=start_dt,
                        end_dt=end_dt,
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    )
                ]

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
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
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
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )

        eff_org, eff_ws = self._resolve_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
        )
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = LocalGraphStore._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        eff_vat = format_utc_timestamp(valid_at_dt) if valid_at_dt else None
        eff_tx = format_utc_timestamp(tx_as_of_dt) if tx_as_of_dt else None
        has_time_filter = start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None

        with self._open_session() as session:
            rows = [
                dict(r)
                for r in session.run(
                    """
                    MATCH (s:Source)
                    WHERE s.org_id = $org_id AND s.workspace_id = $workspace_id
                      AND ($start_date IS NULL OR coalesce(s.valid_from, s.timestamp) >= datetime($start_date))
                      AND ($end_date IS NULL OR coalesce(s.valid_from, s.timestamp) <= datetime($end_date))
                      AND ($start_date IS NULL OR s.valid_to IS NULL OR s.valid_to >= datetime($start_date))
                      AND ($valid_at IS NULL OR (coalesce(s.valid_from, s.timestamp) <= datetime($valid_at) AND (s.valid_to IS NULL OR datetime($valid_at) < s.valid_to)))
                      AND ($include_history = true OR ($tx_as_of IS NULL AND s.tx_to IS NULL) OR ($tx_as_of IS NOT NULL AND coalesce(s.tx_from, s.timestamp) <= datetime($tx_as_of) AND (s.tx_to IS NULL OR datetime($tx_as_of) < s.tx_to)))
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
                           coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                           s.valid_to_str AS valid_to,
                           coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                           s.tx_to_str AS tx_to,
                           coalesce(s.version, 1) AS version,
                           (s.tx_to IS NOT NULL OR s.superseded_by IS NOT NULL) AS superseded,
                           s.superseded_by AS superseded_by,
                           s.title AS title, s.text AS text, s.author AS author, s.team AS team,
                           s.metadata_json AS metadata_json, entities AS entities
                    ORDER BY s.timestamp ASC
                    LIMIT $limit
                    """,
                    org_id=eff_org,
                    workspace_id=eff_ws,
                    start_date=eff_start,
                    end_date=eff_end,
                    valid_at=eff_vat,
                    tx_as_of=eff_tx,
                    include_history=include_history,
                    source_type=source_type,
                    search=search,
                    limit=limit * 2,
                )
            ]
            if has_time_filter or not include_history:
                rows = [
                    r
                    for r in rows
                    if is_bitemporally_visible(
                        valid_from=r.get("valid_from") or r.get("timestamp"),
                        valid_to=r.get("valid_to"),
                        tx_from=r.get("tx_from"),
                        tx_to=r.get("tx_to"),
                        start_dt=start_dt,
                        end_dt=end_dt,
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    )
                ]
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
        valid_at: str | None = None,
        tx_as_of: str | None = None,
        include_history: bool = False,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        return self.get_timeline(
            start_date=start_date,
            end_date=end_date,
            as_of=as_of,
            valid_at=valid_at,
            tx_as_of=tx_as_of,
            include_history=include_history,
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
        with self._open_session() as session:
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
                       coalesce(s.valid_from_str, coalesce(s.timestamp_str, toString(s.timestamp))) AS valid_from,
                       s.valid_to_str AS valid_to,
                       coalesce(s.tx_from_str, s.ingested_at) AS tx_from,
                       s.tx_to_str AS tx_to,
                       coalesce(s.version, 1) AS version,
                       (s.tx_to IS NOT NULL OR s.superseded_by IS NOT NULL) AS superseded,
                       s.superseded_by AS superseded_by,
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
            "valid_from": d.get("valid_from") or d["timestamp"],
            "valid_to": d.get("valid_to"),
            "tx_from": d.get("tx_from"),
            "tx_to": d.get("tx_to"),
            "version": int(d.get("version") or 1),
            "superseded": bool(d.get("superseded", False)),
            "superseded_by": d.get("superseded_by"),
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
        with self._open_session() as session:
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
        with self._open_session() as session:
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
