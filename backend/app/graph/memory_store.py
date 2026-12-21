from __future__ import annotations

import copy
import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import networkx as nx

from app.auth.context import TenantContext, resolve_tenant_scope
from app.config import settings
from app.extraction.models import ExtractionResult
from app.graph.schema import make_canonical_key
from app.ingestion.normalizer import (
    format_utc_timestamp,
    is_bitemporally_visible,
    is_within_time_window,
    next_transaction_timestamp,
    normalize_bound_timestamp,
    try_parse_utc_datetime,
    utc_sort_key,
)
from app.observability import write_json_atomic


def _empty_partition() -> dict[str, Any]:
    return {
        "sources": {},
        "entities": {},
        "relationships": {},
        "source_versions": {},
        "historical_relationships": {},
        "ingestion_runs": [],
        "recent_investigations": [],
        "ingestion_states": {},
    }


class LocalGraphStore:
    """Tenant-partitioned in-memory & JSON-persisted NetworkX temporal graph store for demo mode."""

    def __init__(
        self,
        state_file: Path | None = None,
        *,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
    ):
        self.state_file = state_file
        self._lock = threading.RLock()
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self._partitions: dict[tuple[str, str], dict[str, Any]] = {}
        default_part = self._get_partition_unlocked(self.default_org_id, self.default_workspace_id)
        # Backwards-compatible aliases referencing the default tenant partition directly.
        self.sources: dict[str, dict[str, Any]] = default_part["sources"]
        self.entities: dict[str, dict[str, Any]] = default_part["entities"]
        self.relationships: dict[str, dict[str, Any]] = default_part["relationships"]
        self.ingestion_runs: list[dict[str, Any]] = default_part["ingestion_runs"]
        self.recent_investigations: list[dict[str, Any]] = default_part["recent_investigations"]
        self.ingestion_states: dict[str, dict[str, Any]] = default_part["ingestion_states"]
        self.source_versions: dict[str, list[dict[str, Any]]] = default_part["source_versions"]
        self.historical_relationships: dict[str, dict[str, Any]] = default_part["historical_relationships"]
        self._load_state()

    def _get_partition_unlocked(self, org_id: str, workspace_id: str) -> dict[str, Any]:
        key = (org_id, workspace_id)
        part = self._partitions.get(key)
        if part is None:
            part = _empty_partition()
            self._partitions[key] = part
        return part

    def _resolve_partition_unlocked(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> tuple[str, str, dict[str, Any]]:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        return eff_org, eff_ws, self._get_partition_unlocked(eff_org, eff_ws)

    @staticmethod
    def _populate_partition_in_place(part: dict[str, Any], raw: dict[str, Any], org_id: str, workspace_id: str) -> None:
        sources = raw.get("sources") if isinstance(raw.get("sources"), dict) else {}
        entities = raw.get("entities") if isinstance(raw.get("entities"), dict) else {}
        relationships = raw.get("relationships") if isinstance(raw.get("relationships"), dict) else {}
        runs = raw.get("ingestion_runs") if isinstance(raw.get("ingestion_runs"), list) else []
        invs = raw.get("recent_investigations") if isinstance(raw.get("recent_investigations"), list) else []
        states = raw.get("ingestion_states") if isinstance(raw.get("ingestion_states"), dict) else {}
        src_versions = raw.get("source_versions") if isinstance(raw.get("source_versions"), dict) else {}
        hist_rels = raw.get("historical_relationships") if isinstance(raw.get("historical_relationships"), dict) else {}

        for src in sources.values():
            if isinstance(src, dict):
                src.setdefault("org_id", org_id)
                src.setdefault("workspace_id", workspace_id)
        for ent in entities.values():
            if isinstance(ent, dict):
                ent.setdefault("org_id", org_id)
                ent.setdefault("workspace_id", workspace_id)
        for rel in relationships.values():
            if isinstance(rel, dict):
                rel.setdefault("org_id", org_id)
                rel.setdefault("workspace_id", workspace_id)
        for st in states.values():
            if isinstance(st, dict):
                st.setdefault("org_id", org_id)
                st.setdefault("workspace_id", workspace_id)

        part["sources"].clear()
        part["sources"].update(sources)
        part["entities"].clear()
        part["entities"].update(entities)
        part["relationships"].clear()
        part["relationships"].update(relationships)
        part["ingestion_runs"][:] = list(runs)
        part["recent_investigations"][:] = list(invs)
        part["ingestion_states"].clear()
        part["ingestion_states"].update(states)
        part["source_versions"].clear()
        part["source_versions"].update(src_versions)
        part["historical_relationships"].clear()
        part["historical_relationships"].update(hist_rels)

    def _load_state(self) -> None:
        with self._lock:
            if not self.state_file or not self.state_file.exists():
                return
            try:
                data = json.loads(self.state_file.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    return
                if data.get("schema_version") == 2 and isinstance(data.get("partitions"), dict):
                    for raw_key, part_raw in data["partitions"].items():
                        if not isinstance(part_raw, dict) or "::" not in str(raw_key):
                            continue
                        p_org, p_ws = str(raw_key).split("::", 1)
                        part = self._get_partition_unlocked(p_org, p_ws)
                        self._populate_partition_in_place(part, part_raw, p_org, p_ws)
                else:
                    default_part = self._get_partition_unlocked(
                        self.default_org_id,
                        self.default_workspace_id,
                    )
                    self._populate_partition_in_place(
                        default_part,
                        data,
                        self.default_org_id,
                        self.default_workspace_id,
                    )
            except Exception:
                pass

    def migrate_legacy_state(self) -> dict[str, Any]:
        """Idempotently upgrade v1 single-tenant graph_state.json to v2 partitioned storage."""
        with self._lock:
            if not self.state_file or not self.state_file.exists():
                return {"migrated": False, "sources": 0, "entities": 0, "relationships": 0}
            try:
                raw = json.loads(self.state_file.read_text(encoding="utf-8"))
            except Exception:
                return {"migrated": False, "sources": 0, "entities": 0, "relationships": 0}
            if not isinstance(raw, dict) or raw.get("schema_version") == 2:
                return {"migrated": False, "sources": 0, "entities": 0, "relationships": 0}
            default_part = self._get_partition_unlocked(
                self.default_org_id,
                self.default_workspace_id,
            )
            self._populate_partition_in_place(
                default_part,
                raw,
                self.default_org_id,
                self.default_workspace_id,
            )
            self.save_state()
            return {
                "migrated": True,
                "sources": len(default_part["sources"]),
                "entities": len(default_part["entities"]),
                "relationships": len(default_part["relationships"]),
            }

    def save_state(self) -> None:
        if not self.state_file:
            return
        with self._lock:
            payload = {
                "schema_version": 2,
                "default_org_id": self.default_org_id,
                "default_workspace_id": self.default_workspace_id,
                "partitions": {
                    f"{p_org}::{p_ws}": {
                        "sources": part["sources"],
                        "entities": part["entities"],
                        "relationships": part["relationships"],
                        "ingestion_runs": part["ingestion_runs"][-50:],
                        "recent_investigations": part["recent_investigations"][-50:],
                        "ingestion_states": part["ingestion_states"],
                        "source_versions": part.get("source_versions", {}),
                        "historical_relationships": part.get("historical_relationships", {}),
                    }
                    for (p_org, p_ws), part in self._partitions.items()
                },
            }
            write_json_atomic(self.state_file, payload, indent=2)

    def clear(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
        all_tenants: bool = False,
    ) -> None:
        with self._lock:
            if all_tenants:
                for part in self._partitions.values():
                    part["sources"].clear()
                    part["entities"].clear()
                    part["relationships"].clear()
                    part["source_versions"].clear()
                    part["historical_relationships"].clear()
                    part["ingestion_runs"].clear()
                    part["recent_investigations"].clear()
                    part["ingestion_states"].clear()
            else:
                _, _, part = self._resolve_partition_unlocked(
                    org_id=org_id,
                    workspace_id=workspace_id,
                    tenant_context=tenant_context,
                )
                part["sources"].clear()
                part["entities"].clear()
                part["relationships"].clear()
                part["source_versions"].clear()
                part["historical_relationships"].clear()
                part["ingestion_runs"].clear()
                part["recent_investigations"].clear()
                part["ingestion_states"].clear()
            self.save_state()

    def get_seen_id_hashes(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, str]:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return {
                sid: str(src.get("content_hash") or "")
                for sid, src in part["sources"].items()
                if sid and str(src.get("ingestion_status") or "completed") == "completed"
            }

    def get_ingestion_state(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            entry = part["ingestion_states"].get(source_id)
            return copy.deepcopy(entry) if entry is not None else None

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
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            changed = False
            for rec in records:
                sid = str(rec["id"])
                rec_hash = str(rec.get("content_hash") or "")
                existing_src = part["sources"].get(sid)
                src_completed = bool(
                    existing_src
                    and str(existing_src.get("ingestion_status") or "completed") == "completed"
                )
                if (
                    src_completed
                    and str(existing_src.get("content_hash") or "") == rec_hash
                    and not allow_overwrite
                ):
                    continue
                prev = part["ingestion_states"].get(sid, {})
                if (
                    prev.get("status") == "processing"
                    and str(prev.get("content_hash") or "") == rec_hash
                    and str(prev.get("runtime_id") or "") == runtime_id
                ):
                    continue
                part["ingestion_states"][sid] = {
                    "source_id": sid,
                    "org_id": eff_org,
                    "workspace_id": eff_ws,
                    "content_hash": rec_hash,
                    "status": "pending",
                    "run_id": run_id,
                    "dataset_name": dataset_name,
                    "runtime_id": runtime_id,
                    "attempt_count": int(prev.get("attempt_count", 0)),
                    "last_error": prev.get("last_error"),
                    "payload": copy.deepcopy(rec),
                    "updated_at": now,
                    "started_at": prev.get("started_at"),
                    "completed_at": prev.get("completed_at"),
                }
                changed = True
            if changed:
                self.save_state()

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
        sid = str(record["id"])
        rec_hash = str(record.get("content_hash") or "")
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            existing_src = part["sources"].get(sid)
            src_completed = bool(
                existing_src
                and str(existing_src.get("ingestion_status") or "completed") == "completed"
            )
            if src_completed and not allow_overwrite:
                prev_hash = str(existing_src.get("content_hash") or "")
                if prev_hash == rec_hash:
                    return False, False, copy.deepcopy(part["ingestion_states"].get(sid))
                if not allow_content_updates:
                    return False, False, copy.deepcopy(part["ingestion_states"].get(sid))

            prev_state = part["ingestion_states"].get(sid, {})
            new_state = {
                "source_id": sid,
                "org_id": eff_org,
                "workspace_id": eff_ws,
                "content_hash": rec_hash,
                "status": "processing",
                "run_id": run_id,
                "dataset_name": dataset_name,
                "runtime_id": runtime_id,
                "attempt_count": int(prev_state.get("attempt_count", 0)) + 1,
                "last_error": None,
                "payload": copy.deepcopy(record),
                "updated_at": now,
                "started_at": now,
                "completed_at": prev_state.get("completed_at"),
            }
            part["ingestion_states"][sid] = new_state
            self.save_state()
            return True, bool(src_completed), copy.deepcopy(new_state)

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
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            prev_state = part["ingestion_states"].get(source_id, {})
            state = {
                "source_id": source_id,
                "org_id": eff_org,
                "workspace_id": eff_ws,
                "content_hash": content_hash or prev_state.get("content_hash", ""),
                "status": "failed",
                "run_id": run_id,
                "dataset_name": dataset_name or prev_state.get("dataset_name", ""),
                "runtime_id": runtime_id,
                "attempt_count": max(1, int(prev_state.get("attempt_count", 0))),
                "last_error": error[:1000],
                "payload": copy.deepcopy(payload) if payload is not None else prev_state.get("payload"),
                "updated_at": now,
                "started_at": prev_state.get("started_at") or now,
                "completed_at": prev_state.get("completed_at"),
            }
            part["ingestion_states"][source_id] = state
            self.save_state()
            return copy.deepcopy(state)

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
        with self._lock:
            results: list[dict[str, Any]] = []
            if all_tenants:
                scope_items = list(self._partitions.items())
            else:
                eff_org, eff_ws, part = self._resolve_partition_unlocked(
                    org_id=org_id,
                    workspace_id=workspace_id,
                    tenant_context=tenant_context,
                )
                scope_items = [((eff_org, eff_ws), part)]

            for (p_org, p_ws), part in scope_items:
                for st in part["ingestion_states"].values():
                    status = st.get("status")
                    if status == "completed" or not st.get("payload"):
                        continue
                    if status == "failed" and not include_failed:
                        continue
                    if status == "processing" and exclude_runtime_id and st.get("runtime_id") == exclude_runtime_id:
                        continue
                    if int(st.get("attempt_count", 0)) >= max_attempts:
                        continue
                    copied = copy.deepcopy(st)
                    copied.setdefault("org_id", p_org)
                    copied.setdefault("workspace_id", p_ws)
                    results.append(copied)
            results.sort(key=lambda item: item.get("updated_at") or "")
            return results

    def record_ingestion_run(
        self,
        run_summary: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            stamped = {**run_summary, "org_id": eff_org, "workspace_id": eff_ws}
            part["ingestion_runs"].append(stamped)
            if len(part["ingestion_runs"]) > 50:
                del part["ingestion_runs"][:-50]
            self.save_state()

    def record_investigation(
        self,
        entry: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            stamped = {**entry, "org_id": eff_org, "workspace_id": eff_ws}
            part["recent_investigations"].append(stamped)
            if len(part["recent_investigations"]) > 50:
                del part["recent_investigations"][:-50]
            self.save_state()

    def write_source_metadata(
        self,
        record: dict[str, Any],
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            sid = str(record["id"])
            existing = dict(part["sources"].get(sid, {}))
            vf = record.get("valid_from") or record.get("timestamp") or ""
            vt = record.get("valid_to")
            tx_now = record.get("transaction_time") or next_transaction_timestamp()
            existing.update(
                {
                    "source_id": sid,
                    "org_id": eff_org,
                    "workspace_id": eff_ws,
                    "source_type": record.get("source", "document"),
                    "source_name": record.get("source_name", str(record.get("source", "document")).upper()),
                    "original_ref": record.get("original_ref", sid),
                    "timestamp": record.get("timestamp", ""),
                    "valid_from": vf,
                    "valid_to": vt,
                    "tx_from": existing.get("tx_from") or tx_now,
                    "tx_to": existing.get("tx_to"),
                    "version": int(existing.get("version") or 1),
                    "is_current": existing.get("tx_to") is None,
                    "supersedes_source_id": record.get("supersedes_source_id") or existing.get("supersedes_source_id"),
                    "superseded_by": existing.get("superseded_by"),
                    "text": record.get("text", ""),
                    "author": record.get("author"),
                    "team": record.get("team"),
                    "title": record.get("title"),
                    "synthetic": bool(record.get("synthetic", False)),
                    "references": record.get("references", []),
                    "metadata": record.get("metadata", {}),
                    "content_hash": record.get("content_hash", ""),
                    "ingestion_status": record.get("ingestion_status", "completed"),
                    "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
            )
            part["sources"][sid] = existing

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
        sid = extraction.source_id
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            sources = part["sources"]
            entities = part["entities"]
            relationships = part["relationships"]
            ingestion_states = part["ingestion_states"]
            source_versions = part.setdefault("source_versions", {})
            historical_rels = part.setdefault("historical_relationships", {})

            prev_sources = copy.deepcopy(sources)
            prev_entities = copy.deepcopy(entities)
            prev_rels = copy.deepcopy(relationships)
            prev_states = copy.deepcopy(ingestion_states)
            prev_versions = copy.deepcopy(source_versions)
            prev_hist_rels = copy.deepcopy(historical_rels)
            try:
                tx_now = (
                    str(source_record.get("transaction_time"))
                    if source_record is not None and source_record.get("transaction_time")
                    else next_transaction_timestamp()
                )
                prior_src = copy.deepcopy(sources.get(sid))
                prior_rels_snapshot = [
                    copy.deepcopy(rel)
                    for rel in relationships.values()
                    if rel.get("source_id") == sid
                ]
                ver_list = source_versions.setdefault(sid, [])
                if prior_src is not None and not ver_list:
                    # Backfill v1 snapshot for pre-Phase-3.4 records before closing it cleanly.
                    seed_ver = {
                        "version_id": f"{sid}::v1",
                        "version": 1,
                        "source_id": sid,
                        "source_type": prior_src.get("source_type", "document"),
                        "source_name": prior_src.get("source_name") or "DOCUMENT",
                        "original_ref": prior_src.get("original_ref") or sid,
                        "timestamp": prior_src.get("timestamp", ""),
                        "valid_from": prior_src.get("valid_from") or prior_src.get("timestamp", ""),
                        "valid_to": prior_src.get("valid_to"),
                        "tx_from": prior_src.get("tx_from") or prior_src.get("ingested_at") or tx_now,
                        "tx_to": None,
                        "is_current": True,
                        "text": prior_src.get("text", ""),
                        "author": prior_src.get("author"),
                        "team": prior_src.get("team"),
                        "content_hash": prior_src.get("content_hash", ""),
                        "entities": list(prior_src.get("entities") or []),
                        "relationships": prior_rels_snapshot,
                        "metadata": dict(prior_src.get("metadata") or {}),
                        "change_reason": "Initial version backfill",
                        "superseded_by": None,
                    }
                    ver_list.append(seed_ver)

                is_same_content = (
                    prior_src is not None
                    and not replace_source_edges
                    and source_record is not None
                    and prior_src.get("content_hash")
                    and prior_src.get("content_hash") == source_record.get("content_hash")
                )
                next_version_num = (
                    int(ver_list[-1]["version"])
                    if is_same_content and ver_list
                    else ((int(ver_list[-1]["version"]) + 1) if ver_list else 1)
                )

                if ver_list and not is_same_content:
                    prev_v = ver_list[-1]
                    if prev_v.get("tx_to") is None:
                        prev_v["tx_to"] = tx_now
                        prev_v["is_current"] = False
                        prev_v["superseded_by"] = f"{sid}::v{next_version_num}"
                    for r_snap in prior_rels_snapshot:
                        hk = f"{r_snap['id']}::v{prev_v['version']}"
                        r_copy = dict(r_snap)
                        r_copy["tx_to"] = tx_now
                        r_copy["is_current"] = False
                        r_copy["version"] = int(prev_v["version"])
                        historical_rels[hk] = r_copy

                if replace_source_edges:
                    stale_ids = [
                        rel_id
                        for rel_id, rel in relationships.items()
                        if rel.get("source_id") == sid
                    ]
                    for rel_id in stale_ids:
                        del relationships[rel_id]
                    for ent in entities.values():
                        sids = ent.get("source_ids") or []
                        if sid in sids:
                            ent["source_ids"] = [s for s in sids if s != sid]

                src_entry = dict(sources.get(sid, {}))
                eff_vf = (
                    source_record.get("valid_from")
                    if source_record is not None and source_record.get("valid_from")
                    else (src_entry.get("valid_from") or extraction.timestamp)
                )
                eff_vt = (
                    source_record.get("valid_to")
                    if source_record is not None and "valid_to" in source_record
                    else src_entry.get("valid_to")
                )
                if source_record is not None:
                    src_entry.update(
                        {
                            "source_id": sid,
                            "org_id": eff_org,
                            "workspace_id": eff_ws,
                            "source_type": source_record.get("source", extraction.source_type),
                            "source_name": source_record.get(
                                "source_name",
                                str(source_record.get("source", extraction.source_type)).upper(),
                            ),
                            "original_ref": source_record.get("original_ref", sid),
                            "timestamp": source_record.get("timestamp", extraction.timestamp),
                            "valid_from": eff_vf,
                            "valid_to": eff_vt,
                            "tx_from": tx_now,
                            "tx_to": None,
                            "version": next_version_num,
                            "is_current": True,
                            "supersedes_source_id": source_record.get("supersedes_source_id") or src_entry.get("supersedes_source_id"),
                            "superseded_by": src_entry.get("superseded_by"),
                            "text": source_record.get("text", extraction.text),
                            "author": source_record.get("author"),
                            "team": source_record.get("team"),
                            "title": source_record.get("title"),
                            "synthetic": bool(source_record.get("synthetic", False)),
                            "references": source_record.get("references", []),
                            "metadata": source_record.get("metadata", {}),
                            "content_hash": source_record.get("content_hash", ""),
                            "embedding": source_record.get("embedding") or src_entry.get("embedding"),
                            "embedding_model": source_record.get("embedding_model") or src_entry.get("embedding_model"),
                            "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        }
                    )
                src_entry.update(
                    {
                        "source_id": sid,
                        "org_id": eff_org,
                        "workspace_id": eff_ws,
                        "source_type": extraction.source_type,
                        "source_name": src_entry.get("source_name") or extraction.source_type.upper(),
                        "original_ref": src_entry.get("original_ref") or sid,
                        "timestamp": extraction.timestamp,
                        "valid_from": eff_vf,
                        "valid_to": eff_vt,
                        "tx_from": src_entry.get("tx_from") or tx_now,
                        "tx_to": None,
                        "version": next_version_num,
                        "is_current": True,
                        "text": extraction.text,
                        "entities": [e.canonical_name for e in extraction.entities if e.type != "Date"],
                        "events": extraction.events,
                        "decisions": extraction.decisions,
                        "summary": extraction.summary,
                        "extraction_mode": extraction.extraction_mode,
                        "model_used": extraction.model_used,
                        "ingestion_status": "completed" if mark_completed else src_entry.get("ingestion_status", "completed"),
                    }
                )
                sources[sid] = src_entry

                for ent in extraction.entities:
                    key = make_canonical_key(ent.type, ent.canonical_name)
                    existing = entities.get(key)
                    if existing:
                        aliases = set(existing.get("aliases", []))
                        aliases.update(ent.aliases)
                        source_ids = set(existing.get("source_ids", []))
                        source_ids.add(sid)
                        existing["aliases"] = sorted(aliases)
                        existing["source_ids"] = sorted(source_ids)
                        existing["confidence"] = max(existing.get("confidence", 0.0), ent.confidence)
                        existing["org_id"] = eff_org
                        existing["workspace_id"] = eff_ws
                    else:
                        entities[key] = {
                            "id": key,
                            "org_id": eff_org,
                            "workspace_id": eff_ws,
                            "name": ent.canonical_name,
                            "type": ent.type,
                            "aliases": sorted(set(ent.aliases)),
                            "confidence": ent.confidence,
                            "source_ids": [sid],
                            "first_seen": extraction.timestamp,
                            "last_seen": extraction.timestamp,
                        }
                    if extraction.timestamp and try_parse_utc_datetime(extraction.timestamp) is not None:
                        cur = entities[key]
                        if not cur.get("first_seen") or utc_sort_key(extraction.timestamp) < utc_sort_key(cur.get("first_seen")):
                            cur["first_seen"] = extraction.timestamp
                        if not cur.get("last_seen") or utc_sort_key(extraction.timestamp) > utc_sort_key(cur.get("last_seen")):
                            cur["last_seen"] = extraction.timestamp

                new_rels_for_version: list[dict[str, Any]] = []
                for rel in extraction.relationships:
                    src_key = make_canonical_key(rel.source_type, rel.source)
                    tgt_key = make_canonical_key(rel.target_type, rel.target)
                    rel_id = f"{src_key}|{rel.relation}|{tgt_key}|{rel.source_id}"
                    rel_dict = {
                        "id": rel_id,
                        "org_id": eff_org,
                        "workspace_id": eff_ws,
                        "source": src_key,
                        "source_name": rel.source,
                        "source_type": rel.source_type,
                        "relation": rel.relation,
                        "target": tgt_key,
                        "target_name": rel.target,
                        "target_type": rel.target_type,
                        "timestamp": rel.timestamp,
                        "valid_from": rel.valid_from or eff_vf or rel.timestamp,
                        "valid_to": rel.valid_to if rel.valid_to is not None else eff_vt,
                        "tx_from": tx_now,
                        "tx_to": None,
                        "version": next_version_num,
                        "is_current": True,
                        "source_id": rel.source_id,
                        "evidence": rel.evidence,
                        "confidence": rel.confidence,
                        "uncertain": rel.uncertain,
                    }
                    relationships[rel_id] = rel_dict
                    new_rels_for_version.append(copy.deepcopy(rel_dict))

                if not is_same_content or not ver_list:
                    ver_list.append(
                        {
                            "version_id": f"{sid}::v{next_version_num}",
                            "version": next_version_num,
                            "source_id": sid,
                            "source_type": src_entry["source_type"],
                            "source_name": src_entry["source_name"],
                            "original_ref": src_entry["original_ref"],
                            "timestamp": src_entry["timestamp"],
                            "valid_from": src_entry["valid_from"],
                            "valid_to": src_entry["valid_to"],
                            "tx_from": tx_now,
                            "tx_to": None,
                            "is_current": True,
                            "text": src_entry["text"],
                            "author": src_entry.get("author"),
                            "team": src_entry.get("team"),
                            "content_hash": src_entry.get("content_hash", ""),
                            "entities": list(src_entry.get("entities") or []),
                            "relationships": new_rels_for_version,
                            "metadata": dict(src_entry.get("metadata") or {}),
                            "change_reason": "Record updated" if next_version_num > 1 else "Initial ingestion",
                            "superseded_by": None,
                        }
                    )

                if mark_completed:
                    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    prev_st = ingestion_states.get(sid, {})
                    ingestion_states[sid] = {
                        "source_id": sid,
                        "org_id": eff_org,
                        "workspace_id": eff_ws,
                        "content_hash": src_entry.get("content_hash") or prev_st.get("content_hash", ""),
                        "status": "completed",
                        "run_id": prev_st.get("run_id", ""),
                        "dataset_name": prev_st.get("dataset_name", ""),
                        "runtime_id": prev_st.get("runtime_id", ""),
                        "attempt_count": max(1, int(prev_st.get("attempt_count", 0))),
                        "last_error": None,
                        "payload": None,
                        "updated_at": now,
                        "started_at": prev_st.get("started_at") or now,
                        "completed_at": now,
                    }

                self.save_state()
                return True
            except Exception:
                sources.clear()
                sources.update(prev_sources)
                entities.clear()
                entities.update(prev_entities)
                relationships.clear()
                relationships.update(prev_rels)
                ingestion_states.clear()
                ingestion_states.update(prev_states)
                source_versions.clear()
                source_versions.update(prev_versions)
                historical_rels.clear()
                historical_rels.update(prev_hist_rels)
                raise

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
        """Non-destructively retire or close valid window on an existing record and record a superseding version."""
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            sources = part["sources"]
            target_src = sources.get(target_source_id)
            if target_src is None:
                raise KeyError(f"Source record {target_source_id!r} not found.")

            corr_sid = correction_extraction.source_id
            tx_now = correction_record.get("transaction_time") or next_transaction_timestamp()
            corr_record_enriched = {
                **correction_record,
                "transaction_time": tx_now,
                "supersedes_source_id": target_source_id,
                "correction_type": correction_type,
            }
            self.write_extraction(
                correction_extraction,
                source_record=corr_record_enriched,
                replace_source_edges=False,
                org_id=eff_org,
                workspace_id=eff_ws,
                tenant_context=tenant_context,
            )
            sources[corr_sid]["supersedes_source_id"] = target_source_id
            sources[corr_sid]["tx_from"] = tx_now

            source_versions = part.setdefault("source_versions", {})
            t_versions = source_versions.setdefault(target_source_id, [])
            if not t_versions:
                t_rels = [copy.deepcopy(r) for r in part["relationships"].values() if r.get("source_id") == target_source_id]
                t_versions.append(
                    {
                        "version_id": f"{target_source_id}::v1",
                        "version": 1,
                        "source_id": target_source_id,
                        "source_type": target_src.get("source_type", "document"),
                        "source_name": target_src.get("source_name") or "DOCUMENT",
                        "original_ref": target_src.get("original_ref") or target_source_id,
                        "timestamp": target_src.get("timestamp", ""),
                        "valid_from": target_src.get("valid_from") or target_src.get("timestamp", ""),
                        "valid_to": target_src.get("valid_to"),
                        "tx_from": target_src.get("tx_from") or target_src.get("ingested_at") or tx_now,
                        "tx_to": None,
                        "is_current": True,
                        "text": target_src.get("text", ""),
                        "author": target_src.get("author"),
                        "team": target_src.get("team"),
                        "content_hash": target_src.get("content_hash", ""),
                        "entities": list(target_src.get("entities") or []),
                        "relationships": t_rels,
                        "metadata": dict(target_src.get("metadata") or {}),
                        "change_reason": "Initial version",
                        "superseded_by": None,
                    }
                )

            latest_target_v = t_versions[-1]
            target_next_ver = int(latest_target_v["version"]) + 1
            eff_close_vt = (
                close_valid_to
                or (corr_record_enriched.get("valid_from") if correction_type == "state_transition" else None)
                or target_src.get("valid_to")
            )

            if correction_type == "state_transition":
                # Real-world state transition keeps target record believed up to close_valid_to, never deleted.
                latest_target_v["valid_to"] = eff_close_vt
                latest_target_v["superseded_by"] = corr_sid
                target_src["valid_to"] = eff_close_vt
                target_src["superseded_by"] = corr_sid
                target_src["version"] = target_next_ver
                for rel in part["relationships"].values():
                    if rel.get("source_id") == target_source_id:
                        rel["valid_to"] = eff_close_vt
                t_versions.append(
                    {
                        **copy.deepcopy(latest_target_v),
                        "version_id": f"{target_source_id}::v{target_next_ver}",
                        "version": target_next_ver,
                        "valid_to": eff_close_vt,
                        "tx_from": tx_now,
                        "tx_to": None,
                        "is_current": True,
                        "change_reason": reason,
                        "superseded_by": corr_sid,
                    }
                )
            else:
                # Amendment / retraction: close transaction window [tx_from, tx_to) on target without deletion.
                if latest_target_v.get("tx_to") is None:
                    latest_target_v["tx_to"] = tx_now
                    latest_target_v["is_current"] = False
                    latest_target_v["superseded_by"] = corr_sid
                if eff_close_vt is not None:
                    target_src["valid_to"] = eff_close_vt
                target_src["tx_to"] = tx_now
                target_src["is_current"] = False
                target_src["superseded_by"] = corr_sid
                target_src["version"] = target_next_ver
                for rel in part["relationships"].values():
                    if rel.get("source_id") == target_source_id and rel.get("tx_to") is None:
                        rel["tx_to"] = tx_now
                        rel["is_current"] = False
                        if eff_close_vt is not None:
                            rel["valid_to"] = eff_close_vt

            self.save_state()
            return {
                "target_source_id": target_source_id,
                "correction_source_id": corr_sid,
                "correction_type": correction_type,
                "target_version": target_next_ver,
                "tx_time": tx_now,
                "preserved_previous_versions": len(t_versions),
            }

    def get_source_history(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            src = part["sources"].get(source_id)
            versions = list(part.get("source_versions", {}).get(source_id) or [])
            if src is None and not versions:
                return None
            if not versions and src is not None:
                versions = [
                    {
                        "version_id": f"{source_id}::v1",
                        "version": int(src.get("version") or 1),
                        "source_id": source_id,
                        "text": src.get("text", ""),
                        "content_hash": src.get("content_hash", ""),
                        "valid_from": src.get("valid_from") or src.get("timestamp"),
                        "valid_to": src.get("valid_to"),
                        "tx_from": src.get("tx_from") or src.get("ingested_at"),
                        "tx_to": src.get("tx_to"),
                        "is_current": src.get("tx_to") is None,
                        "change_reason": "Initial ingestion",
                        "superseded_by": src.get("superseded_by"),
                    }
                ]
            return {
                "source_id": source_id,
                "current_version": int((src or {}).get("version") or len(versions)),
                "is_current": bool((src or {}).get("is_current", True) and (src or {}).get("tx_to") is None),
                "superseded_by": (src or {}).get("superseded_by"),
                "supersedes": (src or {}).get("supersedes_source_id"),
                "versions": [
                    {
                        "version_id": v["version_id"],
                        "version": int(v["version"]),
                        "source_id": source_id,
                        "text": v.get("text", ""),
                        "content_hash": v.get("content_hash", ""),
                        "valid_from": v.get("valid_from"),
                        "valid_to": v.get("valid_to"),
                        "tx_from": v.get("tx_from"),
                        "tx_to": v.get("tx_to"),
                        "is_current": bool(v.get("is_current", v.get("tx_to") is None)),
                        "change_reason": v.get("change_reason"),
                        "superseded_by": v.get("superseded_by"),
                    }
                    for v in versions
                ],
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
        """Resolve known entities and aliases dynamically from the workspace graph within temporal visibility."""
        import re as _re

        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            norm_as_of = normalize_bound_timestamp(as_of, end_of_day=True) if as_of else None
            as_of_dt = try_parse_utc_datetime(norm_as_of) if norm_as_of else None
            norm_tx = normalize_bound_timestamp(tx_as_of, end_of_day=True) if tx_as_of else None
            tx_dt = try_parse_utc_datetime(norm_tx) if norm_tx else None
            sources_map, _ = self._effective_bitemporal_maps_unlocked(
                part,
                tx_as_of_dt=tx_dt,
                include_history=False,
            )
            visible_sids = {
                sid
                for sid, src in sources_map.items()
                if is_bitemporally_visible(
                    valid_from=src.get("valid_from") or src.get("timestamp"),
                    valid_to=src.get("valid_to"),
                    tx_from=src.get("tx_from") or src.get("ingested_at"),
                    tx_to=src.get("tx_to"),
                    end_dt=as_of_dt,
                    tx_as_of_dt=tx_dt,
                )
            }
            matched: list[str] = []
            q_low = question.lower()
            for ent in part["entities"].values():
                if ent.get("type") == "Date":
                    continue
                if visible_sids and not (set(ent.get("source_ids") or []) & visible_sids):
                    if as_of_dt is not None or tx_dt is not None:
                        continue
                if as_of_dt is not None:
                    fs_dt = try_parse_utc_datetime(ent.get("first_seen"))
                    if fs_dt is not None and fs_dt > as_of_dt:
                        continue
                candidates = [ent.get("name", ""), *(ent.get("aliases") or [])]
                for cand in candidates:
                    c_clean = str(cand or "").strip()
                    if len(c_clean) < 2:
                        continue
                    if _re.search(rf"\b{_re.escape(c_clean.lower())}\b", q_low):
                        matched.append(str(ent["name"]))
                        break
            return list(dict.fromkeys(matched))

    def migrate_bitemporal_graph(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, int]:
        """Idempotently backfill bitemporal fields and initial SourceVersion snapshots in demo store."""
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            versions_created = 0
            rels_updated = 0
            source_versions = part.setdefault("source_versions", {})
            for sid, src in part["sources"].items():
                vf = src.get("valid_from") or src.get("timestamp")
                txf = src.get("tx_from") or src.get("ingested_at") or next_transaction_timestamp()
                src.setdefault("valid_from", vf)
                src.setdefault("tx_from", txf)
                src.setdefault("version", 1)
                src.setdefault("is_current", src.get("tx_to") is None)
                if sid not in source_versions:
                    rels_for_sid = [copy.deepcopy(r) for r in part["relationships"].values() if r.get("source_id") == sid]
                    source_versions[sid] = [
                        {
                            "version_id": f"{sid}::v{src['version']}",
                            "version": int(src["version"]),
                            "source_id": sid,
                            "source_type": src.get("source_type", "document"),
                            "source_name": src.get("source_name") or "DOCUMENT",
                            "original_ref": src.get("original_ref") or sid,
                            "timestamp": src.get("timestamp", ""),
                            "valid_from": vf,
                            "valid_to": src.get("valid_to"),
                            "tx_from": txf,
                            "tx_to": src.get("tx_to"),
                            "is_current": src.get("is_current", True),
                            "text": src.get("text", ""),
                            "author": src.get("author"),
                            "team": src.get("team"),
                            "content_hash": src.get("content_hash", ""),
                            "entities": list(src.get("entities") or []),
                            "relationships": rels_for_sid,
                            "metadata": dict(src.get("metadata") or {}),
                            "change_reason": "Bitemporal schema backfill",
                            "superseded_by": src.get("superseded_by"),
                        }
                    ]
                    versions_created += 1
            for rel in part["relationships"].values():
                if not rel.get("tx_from"):
                    src = part["sources"].get(rel.get("source_id") or "", {})
                    rel["valid_from"] = rel.get("valid_from") or rel.get("timestamp")
                    rel["tx_from"] = src.get("tx_from") or rel.get("timestamp") or next_transaction_timestamp()
                    rel.setdefault("is_current", rel.get("tx_to") is None)
                    rels_updated += 1
            self.save_state()
            return {"versions_created": versions_created, "relationships_updated": rels_updated}

    def write_legacy_fact(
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
        with self._lock:
            eff_org, eff_ws, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            sid = fact["source_id"]
            part["sources"][sid] = {
                "source_id": sid,
                "org_id": eff_org,
                "workspace_id": eff_ws,
                "source_type": fact["source_type"],
                "source_name": fact.get("source_name", fact["source_type"].upper()),
                "original_ref": fact.get("original_ref", sid),
                "timestamp": fact["timestamp"],
                "text": fact["text"],
                "entities": fact.get("entities", []),
            }
            for name in fact.get("entities", []):
                key = make_canonical_key("Technology", name)
                part["entities"].setdefault(
                    key,
                    {
                        "id": key,
                        "org_id": eff_org,
                        "workspace_id": eff_ws,
                        "name": name,
                        "type": "Technology",
                        "aliases": [],
                        "confidence": 0.8,
                        "source_ids": [sid],
                        "first_seen": fact["timestamp"],
                        "last_seen": fact["timestamp"],
                    },
                )
            self.save_state()
            return True

    @staticmethod
    def _resolve_window(
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
    ) -> tuple[datetime | None, datetime | None, str | None, str | None]:
        norm_start = normalize_bound_timestamp(start_date, end_of_day=False)
        norm_end = normalize_bound_timestamp(end_date, end_of_day=True)
        norm_as_of = normalize_bound_timestamp(as_of, end_of_day=True)
        start_dt = try_parse_utc_datetime(norm_start) if norm_start else None
        end_dt = try_parse_utc_datetime(norm_end) if norm_end else None
        as_of_dt = try_parse_utc_datetime(norm_as_of) if norm_as_of else None
        if as_of_dt is not None:
            end_dt = as_of_dt if end_dt is None else min(end_dt, as_of_dt)
        if start_dt is not None and end_dt is not None and start_dt > end_dt:
            raise ValueError(
                f"Contradictory temporal range: start_date ({norm_start}) is after end_date/as_of ({format_utc_timestamp(end_dt)})."
            )
        eff_start = format_utc_timestamp(start_dt) if start_dt else None
        eff_end = format_utc_timestamp(end_dt) if end_dt else None
        return start_dt, end_dt, eff_start, eff_end

    @staticmethod
    def _resolve_bitemporal_window(
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        valid_at: str | None = None,
        tx_as_of: str | None = None,
    ) -> tuple[datetime | None, datetime | None, datetime | None, datetime | None]:
        start_dt, end_dt, _, _ = LocalGraphStore._resolve_window(start_date, end_date, as_of)
        norm_vat = normalize_bound_timestamp(valid_at, end_of_day=True) if valid_at else None
        norm_tx = normalize_bound_timestamp(tx_as_of, end_of_day=True) if tx_as_of else None
        valid_at_dt = try_parse_utc_datetime(norm_vat) if norm_vat else None
        tx_as_of_dt = try_parse_utc_datetime(norm_tx) if norm_tx else None
        return start_dt, end_dt, valid_at_dt, tx_as_of_dt

    @staticmethod
    def _effective_bitemporal_maps_unlocked(
        part: dict[str, Any],
        *,
        tx_as_of_dt: datetime | None = None,
        include_history: bool = False,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        """Reconstruct active or tx_as_of historical view over partition sources and relationships."""
        raw_sources = part["sources"]
        raw_rels = part["relationships"]
        if tx_as_of_dt is None and include_history:
            combined_rels = {**part.get("historical_relationships", {}), **raw_rels}
            return raw_sources, combined_rels

        if tx_as_of_dt is None:
            active_sources = {
                sid: src
                for sid, src in raw_sources.items()
                if not src.get("tx_to")
            }
            active_rels = {
                rid: rel
                for rid, rel in raw_rels.items()
                if not rel.get("tx_to") and rel.get("source_id") in active_sources
            }
            return active_sources, active_rels

        # Point-in-time transaction overlay reconstructs exact versions believed at tx_as_of_dt
        src_versions = part.get("source_versions", {})
        eff_sources: dict[str, dict[str, Any]] = {}
        eff_rels: dict[str, dict[str, Any]] = {}

        for sid, head_src in raw_sources.items():
            ver_list = src_versions.get(sid) or []
            chosen_v: dict[str, Any] | None = None
            for ver in ver_list:
                if is_bitemporally_visible(
                    valid_from=ver.get("valid_from") or ver.get("timestamp"),
                    valid_to=ver.get("valid_to"),
                    tx_from=ver.get("tx_from"),
                    tx_to=ver.get("tx_to"),
                    tx_as_of_dt=tx_as_of_dt,
                    include_history=include_history,
                ):
                    chosen_v = ver
            if chosen_v is not None:
                eff_sources[sid] = {
                    **head_src,
                    "text": chosen_v.get("text", head_src.get("text", "")),
                    "valid_from": chosen_v.get("valid_from", head_src.get("valid_from")),
                    "valid_to": chosen_v.get("valid_to"),
                    "tx_from": chosen_v.get("tx_from"),
                    "tx_to": chosen_v.get("tx_to"),
                    "version": chosen_v.get("version", 1),
                    "is_current": chosen_v.get("is_current", False),
                    "entities": chosen_v.get("entities", head_src.get("entities", [])),
                    "superseded_by": chosen_v.get("superseded_by"),
                }
                for rel in chosen_v.get("relationships") or []:
                    eff_rels[rel["id"]] = rel
            elif not ver_list and is_bitemporally_visible(
                valid_from=head_src.get("valid_from") or head_src.get("timestamp"),
                valid_to=head_src.get("valid_to"),
                tx_from=head_src.get("tx_from") or head_src.get("ingested_at"),
                tx_to=head_src.get("tx_to"),
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            ):
                eff_sources[sid] = head_src
                for rid, rel in raw_rels.items():
                    if rel.get("source_id") == sid:
                        eff_rels[rid] = rel

        return eff_sources, eff_rels

    def get_decision_anchors(
        self,
        *,
        as_of: str | None = None,
        tx_as_of: str | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, str]]:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._get_decision_anchors_unlocked(part, as_of=as_of, tx_as_of=tx_as_of)

    def _get_decision_anchors_unlocked(
        self,
        part: dict[str, Any],
        *,
        as_of: str | None = None,
        tx_as_of: str | None = None,
    ) -> list[dict[str, str]]:
        norm_as_of = normalize_bound_timestamp(as_of, end_of_day=True) if as_of else None
        cutoff_dt = try_parse_utc_datetime(norm_as_of) if norm_as_of else None
        norm_tx = normalize_bound_timestamp(tx_as_of, end_of_day=True) if tx_as_of else None
        tx_dt = try_parse_utc_datetime(norm_tx) if norm_tx else None
        _, rels_map = self._effective_bitemporal_maps_unlocked(part, tx_as_of_dt=tx_dt)
        anchors: list[dict[str, str]] = []
        for rel in rels_map.values():
            if rel["relation"] == "DECIDED":
                ts = rel.get("valid_from") or rel.get("timestamp")
                if try_parse_utc_datetime(ts) is None:
                    continue
                if cutoff_dt is not None and not is_within_time_window(ts, None, cutoff_dt):
                    continue
                anchors.append(
                    {
                        "label": rel["target_name"],
                        "timestamp": rel["timestamp"],
                        "source_id": rel["source_id"],
                    }
                )
        if not anchors:
            for ent in part["entities"].values():
                if ent["type"] == "Decision":
                    ts = ent.get("first_seen")
                    if try_parse_utc_datetime(ts) is None:
                        continue
                    if cutoff_dt is not None and not is_within_time_window(ts, None, cutoff_dt):
                        continue
                    anchors.append(
                        {
                            "label": ent["name"],
                            "timestamp": ts,
                            "source_id": (ent.get("source_ids") or [""])[0],
                        }
                    )
        anchors.sort(key=lambda item: utc_sort_key(item.get("timestamp")))
        return anchors

    def _in_window_entity_stats(
        self,
        part: dict[str, Any],
        start_dt: datetime | None,
        end_dt: datetime | None,
    ) -> dict[str, dict[str, Any]]:
        """Compute entity first_seen, last_seen, and source_ids strictly within [start_dt, end_dt]."""
        in_window_sources: dict[str, str] = {}
        in_window_names_by_sid: dict[str, set[str]] = {}
        for sid, src in part["sources"].items():
            src_ts = src.get("timestamp")
            if is_within_time_window(src_ts, start_dt, end_dt):
                in_window_sources[sid] = str(src_ts or "")
                in_window_names_by_sid[sid] = {
                    str(n).strip().lower() for n in (src.get("entities") or []) if n
                }

        stats: dict[str, dict[str, Any]] = {}
        for key, ent in part["entities"].items():
            if ent.get("type") == "Date":
                continue
            ent_name_low = str(ent.get("name") or "").strip().lower()
            ent_sids = set(ent.get("source_ids") or [])
            matched_sids = {
                sid
                for sid in in_window_sources
                if sid in ent_sids or (ent_name_low and ent_name_low in in_window_names_by_sid[sid])
            }
            if not matched_sids:
                continue
            ordered_ts = sorted(
                (in_window_sources[sid] for sid in matched_sids if try_parse_utc_datetime(in_window_sources[sid]) is not None),
                key=utc_sort_key,
            )
            stats[key] = {
                "source_ids": matched_sids,
                "first_seen": ordered_ts[0] if ordered_ts else None,
                "last_seen": ordered_ts[-1] if ordered_ts else None,
            }
        return stats

    def build_networkx_graph(
        self,
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        search: str | None = None,
        as_of: str | None = None,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> nx.MultiDiGraph:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._build_networkx_graph_unlocked(
                part,
                entity_types=entity_types,
                relation_types=relation_types,
                start_date=start_date,
                end_date=end_date,
                search=search,
                as_of=as_of,
            )

    def _build_networkx_graph_unlocked(
        self,
        part: dict[str, Any],
        entity_types: list[str] | None = None,
        relation_types: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        search: str | None = None,
        as_of: str | None = None,
    ) -> nx.MultiDiGraph:
        start_dt, end_dt, _, _ = self._resolve_window(start_date, end_date, as_of)
        has_time_filter = start_dt is not None or end_dt is not None
        graph = nx.MultiDiGraph()
        allowed_types = set(entity_types) if entity_types else None
        allowed_rels = set(relation_types) if relation_types else None
        search_low = search.lower().strip() if search else None

        in_window_stats = self._in_window_entity_stats(part, start_dt, end_dt) if has_time_filter else {}

        for key, ent in part["entities"].items():
            if ent["type"] == "Date" and (not allowed_types or "Date" not in allowed_types):
                continue
            if allowed_types and ent["type"] not in allowed_types:
                continue
            node_data = dict(ent)
            if has_time_filter:
                st = in_window_stats.get(key)
                if st:
                    node_data["source_ids"] = sorted(st["source_ids"])
                    node_data["first_seen"] = st["first_seen"]
                    node_data["last_seen"] = st["last_seen"]
                elif is_within_time_window(ent.get("first_seen"), start_dt, end_dt):
                    node_data["source_ids"] = []
                else:
                    node_data["source_ids"] = []
            graph.add_node(key, **node_data)

        for rel_id, rel in part["relationships"].items():
            if allowed_rels and rel["relation"] not in allowed_rels:
                continue
            rel_ts = rel.get("valid_from") or rel.get("timestamp")
            if has_time_filter and not is_within_time_window(
                rel_ts, start_dt, end_dt, valid_to=rel.get("valid_to")
            ):
                continue
            if rel["source"] not in graph or rel["target"] not in graph:
                continue
            if search_low:
                haystack = f"{rel['source_name']} {rel['relation']} {rel['target_name']} {rel['evidence']}".lower()
                if search_low not in haystack and search_low not in rel["source_name"].lower() and search_low not in rel["target_name"].lower():
                    continue
            graph.add_edge(rel["source"], rel["target"], key=rel_id, **rel)

        if search_low:
            to_keep = set()
            for u, v in graph.edges():
                to_keep.add(u)
                to_keep.add(v)
            for key, data in list(graph.nodes(data=True)):
                if search_low in data.get("name", "").lower():
                    if not has_time_filter or key in in_window_stats or key in to_keep:
                        to_keep.add(key)
            graph = graph.subgraph(to_keep).copy()

        if has_time_filter or allowed_rels:
            to_keep = {n for n, deg in graph.degree() if deg > 0}
            if not allowed_rels and has_time_filter:
                for key in list(graph.nodes()):
                    if key in in_window_stats and in_window_stats[key]["source_ids"]:
                        to_keep.add(key)
            graph = graph.subgraph(to_keep).copy()

        return graph

    def compute_communities(self, graph: nx.MultiDiGraph) -> dict[str, int]:
        if graph.number_of_nodes() == 0:
            return {}
        undirected = nx.Graph()
        for n in graph.nodes():
            undirected.add_node(n)
        for u, v in graph.edges():
            if u != v:
                undirected.add_edge(u, v)
        communities: dict[str, int] = {}
        try:
            comms = list(nx.community.greedy_modularity_communities(undirected))
        except Exception:
            comms = list(nx.connected_components(undirected))
        for idx, comp in enumerate(comms):
            for node_id in comp:
                communities[node_id] = idx
        return communities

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
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._get_graph_view_unlocked(
                part,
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
            )

    def _get_graph_view_unlocked(
        self,
        part: dict[str, Any],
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
    ) -> dict[str, Any]:
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = self._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        eff_sources, eff_rels = self._effective_bitemporal_maps_unlocked(
            part, tx_as_of_dt=tx_as_of_dt, include_history=include_history
        )
        bitemp_part = part
        if valid_at_dt is not None or tx_as_of_dt is not None or include_history or len(eff_sources) != len(part["sources"]):
            bitemp_part = {
                **part,
                "sources": {
                    sid: src
                    for sid, src in eff_sources.items()
                    if is_bitemporally_visible(
                        valid_from=src.get("valid_from") or src.get("timestamp"),
                        valid_to=src.get("valid_to"),
                        tx_from=src.get("tx_from") or src.get("ingested_at"),
                        tx_to=src.get("tx_to"),
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    )
                },
                "relationships": {
                    rid: rel
                    for rid, rel in eff_rels.items()
                    if is_bitemporally_visible(
                        valid_from=rel.get("valid_from") or rel.get("timestamp"),
                        valid_to=rel.get("valid_to"),
                        tx_from=rel.get("tx_from"),
                        tx_to=rel.get("tx_to"),
                        valid_at_dt=valid_at_dt,
                        tx_as_of_dt=tx_as_of_dt,
                        include_history=include_history,
                    )
                },
            }
        graph = self._build_networkx_graph_unlocked(
            bitemp_part,
            entity_types,
            relation_types,
            start_date,
            end_date,
            search,
            as_of=as_of,
        )
        communities = self.compute_communities(graph)

        sorted_nodes = sorted(
            graph.nodes(data=True),
            key=lambda item: graph.degree(item[0]),
            reverse=True,
        )[:limit]
        kept_ids = {node_id for node_id, _ in sorted_nodes}

        nodes = []
        for node_id, data in sorted_nodes:
            nodes.append(
                {
                    "id": node_id,
                    "label": data["name"],
                    "type": data["type"],
                    "properties": {
                        "aliases": data.get("aliases", []),
                        "confidence": data.get("confidence", 0.85),
                        "source_count": len(data.get("source_ids", [])),
                        "first_seen": data.get("first_seen"),
                        "last_seen": data.get("last_seen"),
                    },
                    "community": communities.get(node_id, 0),
                    "degree": graph.degree(node_id),
                }
            )

        edges = []
        for u, v, _, data in graph.edges(keys=True, data=True):
            if u in kept_ids and v in kept_ids:
                edges.append(
                    {
                        "id": data["id"],
                        "source": u,
                        "target": v,
                        "relation": data["relation"],
                        "timestamp": data.get("timestamp"),
                        "valid_from": data.get("valid_from") or data.get("timestamp"),
                        "valid_to": data.get("valid_to"),
                        "tx_from": data.get("tx_from"),
                        "tx_to": data.get("tx_to"),
                        "source_id": data.get("source_id"),
                        "evidence": data.get("evidence"),
                        "confidence": data.get("confidence", 0.8),
                        "uncertain": data.get("uncertain", False),
                        "is_current": data.get("is_current", data.get("tx_to") is None),
                    }
                )

        edges.sort(key=lambda e: utc_sort_key(e.get("timestamp")))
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
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._get_node_neighborhood_unlocked(
                part,
                node_id=node_id,
                limit=limit,
                start_date=start_date,
                end_date=end_date,
                as_of=as_of,
                valid_at=valid_at,
                tx_as_of=tx_as_of,
                include_history=include_history,
                hops=hops,
            )

    def _get_node_neighborhood_unlocked(
        self,
        part: dict[str, Any],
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
    ) -> dict[str, Any] | None:
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = self._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        has_time_filter = (
            start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None
        )
        max_hops = max(1, min(3, int(hops)))

        entities = part["entities"]
        sources_map, relationships = self._effective_bitemporal_maps_unlocked(
            part, tx_as_of_dt=tx_as_of_dt, include_history=include_history
        )

        ent = entities.get(node_id)
        if not ent:
            for key, candidate in entities.items():
                if candidate["name"].lower() == node_id.lower():
                    node_id = key
                    ent = candidate
                    break
        if not ent:
            return None

        frontier = {node_id}
        visited_nodes = {node_id}
        collected_rel_ids: set[str] = set()
        connected_rels: list[dict[str, Any]] = []

        for _depth in range(max_hops):
            next_frontier: set[str] = set()
            for rel in relationships.values():
                if rel.get("target_type") == "Date" or rel.get("source_type") == "Date":
                    continue
                if rel["source"] not in frontier and rel["target"] not in frontier:
                    continue
                rel_ts = rel.get("valid_from") or rel.get("timestamp")
                if not is_bitemporally_visible(
                    valid_from=rel_ts,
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
                rel_id = rel["id"]
                if rel_id not in collected_rel_ids:
                    collected_rel_ids.add(rel_id)
                    connected_rels.append(rel)
                if rel["source"] in frontier and rel["target"] not in visited_nodes:
                    next_frontier.add(rel["target"])
                if rel["target"] in frontier and rel["source"] not in visited_nodes:
                    next_frontier.add(rel["source"])
            visited_nodes.update(next_frontier)
            frontier = next_frontier
            if not frontier:
                break

        connected_rels.sort(key=lambda r: utc_sort_key(r.get("timestamp")))
        connected_rels = connected_rels[:limit]

        source_ids = set(ent.get("source_ids", []))
        for rel in connected_rels:
            if rel.get("source_id"):
                source_ids.add(rel["source_id"])

        sources = [
            sources_map[sid]
            for sid in source_ids
            if sid in sources_map
            and (not has_time_filter or is_within_time_window(sources_map[sid].get("timestamp"), start_dt, end_dt))
        ]
        sources.sort(key=lambda s: utc_sort_key(s.get("timestamp")))

        neighbor_ids: set[str] = set()
        for rel in connected_rels:
            neighbor_ids.add(rel["source"])
            neighbor_ids.add(rel["target"])
        if not has_time_filter or sources:
            neighbor_ids.add(node_id)

        neighbors = []
        for nid in sorted(neighbor_ids):
            cand = entities.get(nid)
            if not cand or cand.get("type") == "Date":
                continue
            if end_dt is not None:
                fs = try_parse_utc_datetime(cand.get("first_seen"))
                if fs is not None and fs > end_dt and nid not in {
                    e_nid for rel in connected_rels for e_nid in (rel["source"], rel["target"])
                }:
                    continue
            neighbors.append(cand)

        return {
            "node": ent,
            "relationships": connected_rels,
            "neighbors": neighbors,
            "sources": sources,
        }

    def search_temporal(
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
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._search_temporal_unlocked(
                part,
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
            )

    def _search_temporal_unlocked(
        self,
        part: dict[str, Any],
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
    ) -> dict[str, Any]:
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = self._resolve_bitemporal_window(
            start_date, end_date, None, valid_at, tx_as_of
        )
        has_time_filter = start_dt is not None or end_dt is not None or valid_at_dt is not None or tx_as_of_dt is not None
        ent_low = [e.lower() for e in (entities or []) if e]
        rel_set = set(relation_types or [])
        term_low = [t.lower() for t in (terms or []) if t]
        topic_low = [t.lower() for t in (topic_terms or []) if t]
        has_subject_terms = bool(ent_low or (topic_low if topic_terms is not None else term_low))
        src_type_set = {s.lower() for s in (source_types or []) if s}

        sources_map, relationships_map = self._effective_bitemporal_maps_unlocked(
            part, tx_as_of_dt=tx_as_of_dt, include_history=include_history
        )
        entities_map = part["entities"]

        matched_source_scores: dict[str, tuple[int, list[str]]] = {}
        subject_hit_sids: set[str] = set()

        for rel in relationships_map.values():
            rel_vf = rel.get("valid_from") or rel.get("timestamp")
            if not is_bitemporally_visible(
                valid_from=rel_vf,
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
            sid = rel.get("source_id")
            src_record = sources_map.get(sid or "")
            if src_record is None or not is_bitemporally_visible(
                valid_from=src_record.get("valid_from") or src_record.get("timestamp"),
                valid_to=src_record.get("valid_to"),
                tx_from=src_record.get("tx_from") or src_record.get("ingested_at"),
                tx_to=src_record.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            ):
                continue
            if src_type_set and str(src_record.get("source_type", "")).lower() not in src_type_set:
                continue

            src_name = rel["source_name"].lower()
            tgt_name = rel["target_name"].lower()
            score = 0
            reasons = []

            if ent_low and any(e in src_name or e in tgt_name or src_name in e or tgt_name in e for e in ent_low):
                score += 5
                reasons.append(f"Graph match: {rel['source_name']} -[{rel['relation']}]-> {rel['target_name']}")
                if sid:
                    subject_hit_sids.add(sid)
            if rel_set and rel["relation"] in rel_set:
                score += 2
                reasons.append(f"Relation intent: {rel['relation']}")

            if not has_subject_terms and (has_time_filter or rel_set):
                if not rel_set or rel["relation"] in rel_set:
                    score += 2
                    reasons.append(f"Temporal match: {rel['relation']} @ {str(rel_vf or '')[:10]}")

            if score > 0 and sid:
                prev_score, prev_reasons = matched_source_scores.get(sid, (0, []))
                matched_source_scores[sid] = (prev_score + score, prev_reasons + reasons)

        for sid, src in sources_map.items():
            ts = src.get("timestamp") or ""
            if not is_bitemporally_visible(
                valid_from=src.get("valid_from") or ts,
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
            if src_type_set and str(src.get("source_type", "")).lower() not in src_type_set:
                continue

            text_low = " ".join(
                [
                    str(src.get("source_id") or ""),
                    str(src.get("source_type") or ""),
                    str(src.get("source_name") or ""),
                    str(src.get("original_ref") or ""),
                    str(src.get("text") or ""),
                ]
            ).lower()
            meta_str = json.dumps(src.get("metadata", {})).lower()
            ent_names = [e.lower() for e in src.get("entities", [])]
            score = 0
            reasons: list[str] = []

            for e in ent_low:
                if e in ent_names or e in text_low:
                    score += 3
                    reasons.append(f"Entity match: {e}")
                    subject_hit_sids.add(sid)

            for tt in topic_low:
                if tt in text_low or tt in meta_str or any(tt in en for en in ent_names):
                    score += 4
                    reasons.append(f"Topic match: {tt}")
                    subject_hit_sids.add(sid)

            for t in term_low:
                if t in text_low or t in meta_str or any(t in en for en in ent_names):
                    score += 1
                    reasons.append(f"Keyword match: {t}")

            if not has_subject_terms and has_time_filter and not rel_set:
                score += 1
                reasons.append(f"Time-window record ({str(ts)[:10]})")

            if score > 0:
                prev_score, prev_reasons = matched_source_scores.get(sid, (0, []))
                matched_source_scores[sid] = (prev_score + score, list(dict.fromkeys(prev_reasons + reasons)))

        if (ent_low or topic_low) and not subject_hit_sids:
            matched_source_scores.clear()

        ranked_sids = sorted(
            matched_source_scores.keys(),
            key=lambda sid: (-matched_source_scores[sid][0], utc_sort_key(sources_map[sid].get("timestamp"))),
        )[:limit]

        evidence_rows = []
        kept_sid_set = set(ranked_sids)
        for sid in ranked_sids:
            src = sources_map[sid]
            rels_for_sid = [
                r
                for r in relationships_map.values()
                if r.get("source_id") == sid
                and r["target_type"] != "Date"
                and (
                    not has_time_filter
                    or is_within_time_window(
                        r.get("valid_from") or r.get("timestamp"),
                        start_dt,
                        end_dt,
                        valid_to=r.get("valid_to"),
                    )
                )
            ]
            rels_for_sid.sort(key=lambda r: utc_sort_key(r.get("timestamp")))
            _, reasons = matched_source_scores[sid]
            evidence_rows.append(
                {
                    "source_id": sid,
                    "source_type": src.get("source_type", "document"),
                    "source_name": src.get("source_name") or str(src.get("source_type", "document")).upper(),
                    "original_ref": src.get("original_ref") or sid,
                    "timestamp": src.get("timestamp", ""),
                    "valid_from": src.get("valid_from") or src.get("timestamp", ""),
                    "valid_to": src.get("valid_to"),
                    "tx_from": src.get("tx_from") or src.get("ingested_at"),
                    "tx_to": src.get("tx_to"),
                    "version": int(src.get("version") or 1),
                    "superseded": bool(src.get("tx_to") or src.get("superseded_by")),
                    "superseded_by": src.get("superseded_by"),
                    "text": src.get("text", ""),
                    "author": src.get("author"),
                    "team": src.get("team"),
                    "entities": src.get("entities", []),
                    "relationships": rels_for_sid,
                    "relevance_reason": "; ".join(dict.fromkeys(reasons[:3])),
                    "retrieval_channels": ["graph"] if any("Graph match" in r or "Relation intent" in r for r in reasons) else ["lexical"],
                    "metadata": src.get("metadata", {}),
                }
            )

        evidence_rows.sort(
            key=lambda item: (
                utc_sort_key(item.get("valid_from") or item.get("timestamp")),
                utc_sort_key(item.get("tx_from")),
                int(item.get("version") or 1),
                str(item.get("source_id") or ""),
            )
        )

        sub_edges = [
            r
            for r in relationships_map.values()
            if r.get("source_id") in kept_sid_set
            and r["target_type"] != "Date"
            and (
                not has_time_filter
                or is_within_time_window(
                    r.get("valid_from") or r.get("timestamp"),
                    start_dt,
                    end_dt,
                    valid_to=r.get("valid_to"),
                )
            )
        ]
        sub_edges.sort(key=lambda r: utc_sort_key(r.get("timestamp")))
        sub_node_ids: set[str] = set()
        for r in sub_edges:
            sub_node_ids.add(r["source"])
            sub_node_ids.add(r["target"])

        mentioned_names_low = {
            str(en).strip().lower()
            for row in evidence_rows
            for en in (row.get("entities") or [])
            if en
        }
        for key, ent in entities_map.items():
            if ent.get("type") == "Date":
                continue
            if (
                str(ent.get("name") or "").strip().lower() in mentioned_names_low
                and (set(ent.get("source_ids") or []) & kept_sid_set)
            ):
                if end_dt is None or is_within_time_window(ent.get("first_seen") or evidence_rows[0]["timestamp"], None, end_dt):
                    sub_node_ids.add(key)

        in_window_stats = self._in_window_entity_stats(part, start_dt, end_dt) if has_time_filter else {}
        sub_nodes = []
        for nid in sorted(sub_node_ids):
            ent = entities_map.get(nid)
            if not ent:
                continue
            if has_time_filter:
                st = in_window_stats.get(nid)
                sc_count = len(st["source_ids"]) if st else sum(1 for sid in (ent.get("source_ids") or []) if sid in kept_sid_set)
                fs = st["first_seen"] if st else ent.get("first_seen")
                ls = st["last_seen"] if st else ent.get("last_seen")
            else:
                sc_count = len(ent.get("source_ids", []))
                fs = ent.get("first_seen")
                ls = ent.get("last_seen")
            sub_nodes.append(
                {
                    "id": nid,
                    "label": ent["name"],
                    "type": ent["type"],
                    "properties": {
                        "source_count": sc_count,
                        "first_seen": fs,
                        "last_seen": ls,
                    },
                    "highlighted": True,
                }
            )
        formatted_edges = [
            {
                "id": r["id"],
                "source": r["source"],
                "target": r["target"],
                "relation": r["relation"],
                "timestamp": r.get("timestamp"),
                "valid_from": r.get("valid_from") or r.get("timestamp"),
                "valid_to": r.get("valid_to"),
                "tx_from": r.get("tx_from"),
                "tx_to": r.get("tx_to"),
                "source_id": r.get("source_id"),
                "evidence": r.get("evidence"),
                "confidence": r.get("confidence", 0.8),
                "uncertain": r.get("uncertain", False),
                "is_current": r.get("is_current", r.get("tx_to") is None),
                "highlighted": True,
            }
            for r in sub_edges
        ]
        return {
            "evidence": evidence_rows,
            "subgraph": {
                "nodes": sub_nodes,
                "edges": formatted_edges,
                "highlighted_node_ids": [n["id"] for n in sub_nodes],
                "highlighted_edge_ids": [e["id"] for e in formatted_edges],
            },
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
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._get_timeline_unlocked(
                part,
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
            )

    def _get_timeline_unlocked(
        self,
        part: dict[str, Any],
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
    ) -> list[dict[str, Any]]:
        start_dt, end_dt, valid_at_dt, tx_as_of_dt = self._resolve_bitemporal_window(
            start_date, end_date, as_of, valid_at, tx_as_of
        )
        items: list[dict[str, Any]] = []
        person_low = person.lower().strip() if person else None
        tech_low = technology.lower().strip() if technology else None
        event_low = event_type.lower().strip() if event_type else None
        src_low = source_type.lower().strip() if source_type else None
        search_low = search.lower().strip() if search else None

        eff_sources, eff_rels = self._effective_bitemporal_maps_unlocked(
            part, tx_as_of_dt=tx_as_of_dt, include_history=include_history
        )
        rels_by_source: dict[str, list[dict[str, Any]]] = {}
        for rel in eff_rels.values():
            rels_by_source.setdefault(rel["source_id"], []).append(rel)

        for sid, src in eff_sources.items():
            ts = src.get("timestamp") or ""
            if not is_bitemporally_visible(
                valid_from=src.get("valid_from") or ts,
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
            if src_low and str(src.get("source_type", "")).lower() != src_low:
                continue

            src_rels = [
                r
                for r in rels_by_source.get(sid, [])
                if r["target_type"] != "Date"
                and is_bitemporally_visible(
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
            ent_names = src.get("entities", [])
            people_involved = sorted(
                {r["source_name"] for r in src_rels if r["source_type"] == "Person"}
                | ({src["author"]} if src.get("author") else set())
            )
            techs_involved = sorted(
                {r["target_name"] for r in src_rels if r["target_type"] == "Technology"}
                | {r["source_name"] for r in src_rels if r["source_type"] == "Technology"}
            )
            decisions_involved = src.get("decisions", [])
            events_involved = src.get("events", [])
            inferred_event_type = (
                src_rels[0]["relation"] if src_rels else ("DECISION" if decisions_involved else "DISCUSSION")
            )

            if person_low and not any(person_low in p.lower() for p in people_involved):
                continue
            if tech_low and not any(tech_low in t.lower() for t in techs_involved + ent_names):
                continue
            if event_low and event_low not in inferred_event_type.lower() and not any(
                event_low in ev.lower() for ev in events_involved
            ):
                continue
            if search_low:
                blob = f"{src.get('text', '')} {' '.join(ent_names)} {sid} {src.get('original_ref', '')}".lower()
                if search_low not in blob:
                    continue

            items.append(
                {
                    "source_id": sid,
                    "source_type": src.get("source_type", "document"),
                    "source_name": src.get("source_name") or str(src.get("source_type", "document")).upper(),
                    "original_ref": src.get("original_ref") or sid,
                    "synthetic": bool(src.get("synthetic", False)),
                    "timestamp": ts,
                    "valid_from": src.get("valid_from") or ts,
                    "valid_to": src.get("valid_to"),
                    "tx_from": src.get("tx_from") or src.get("ingested_at"),
                    "tx_to": src.get("tx_to"),
                    "version": int(src.get("version") or 1),
                    "superseded": bool(src.get("tx_to") or src.get("superseded_by")),
                    "superseded_by": src.get("superseded_by"),
                    "title": src.get("title") or f"{src.get('source_type', '').upper()} · {sid}",
                    "text": src.get("text", ""),
                    "author": src.get("author"),
                    "team": src.get("team"),
                    "event_type": inferred_event_type,
                    "people": people_involved,
                    "technologies": techs_involved,
                    "decisions": decisions_involved,
                    "events": events_involved,
                    "entities": ent_names,
                    "relationships": src_rels,
                    "metadata": src.get("metadata", {}),
                }
            )

        items.sort(key=lambda item: (utc_sort_key(item.get("timestamp")), str(item.get("source_id") or "")))
        return items[:limit]

    def get_source_by_id(
        self,
        source_id: str,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            if source_id not in part["sources"]:
                return None
            items = self._get_timeline_unlocked(
                part,
                limit=max(500, len(part["sources"]) + 10),
                include_history=True,
            )
            return next((item for item in items if item["source_id"] == source_id), None)

    def get_health_totals(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, int]:
        """Return lightweight store counts without computing community detection or histograms."""
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            event_count = sum(
                1
                for ent in part["entities"].values()
                if ent.get("type") in {"Event", "Decision"}
            )
            synthetic_count = sum(1 for src in part["sources"].values() if src.get("synthetic"))
            return {
                "source_records": len(part["sources"]),
                "synthetic_records": synthetic_count,
                "extracted_entities": len(part["entities"]),
                "graph_relationships": len(part["relationships"]),
                "historical_events": event_count or len(part["sources"]),
                "communities": 0,
            }

    def get_analytics(
        self,
        *,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            _, _, part = self._resolve_partition_unlocked(
                org_id=org_id,
                workspace_id=workspace_id,
                tenant_context=tenant_context,
            )
            return self._get_analytics_unlocked(part)

    def _get_analytics_unlocked(self, part: dict[str, Any]) -> dict[str, Any]:
        entity_by_type: dict[str, int] = {}
        for ent in part["entities"].values():
            t = ent["type"]
            entity_by_type[t] = entity_by_type.get(t, 0) + 1

        rel_by_type: dict[str, int] = {}
        for rel in part["relationships"].values():
            rt = rel["relation"]
            rel_by_type[rt] = rel_by_type.get(rt, 0) + 1

        source_by_type: dict[str, int] = {}
        monthly_counts: dict[str, int] = {}
        event_count = entity_by_type.get("Event", 0) + entity_by_type.get("Decision", 0)

        for src in part["sources"].values():
            st = src.get("source_type", "document")
            source_by_type[st] = source_by_type.get(st, 0) + 1
            ts = src.get("timestamp") or ""
            if len(ts) >= 7:
                month = ts[:7]
                monthly_counts[month] = monthly_counts.get(month, 0) + 1

        graph = self._build_networkx_graph_unlocked(part)
        communities = self.compute_communities(graph)
        community_groups: dict[int, list[str]] = {}
        for nid, cid in communities.items():
            if nid in part["entities"]:
                community_groups.setdefault(cid, []).append(part["entities"][nid]["name"])

        synthetic_count = sum(1 for src in part["sources"].values() if src.get("synthetic"))
        return {
            "totals": {
                "source_records": len(part["sources"]),
                "synthetic_records": synthetic_count,
                "extracted_entities": len(part["entities"]),
                "graph_relationships": len(part["relationships"]),
                "historical_events": event_count or len(part["sources"]),
                "communities": len(community_groups),
            },
            "entities_by_type": entity_by_type,
            "relationships_by_type": rel_types_sorted(rel_by_type),
            "sources_by_type": source_by_type,
            "monthly_activity": [
                {"month": m, "count": monthly_counts[m]} for m in sorted(monthly_counts.keys())
            ],
            "communities": [
                {"community_id": cid, "size": len(members), "members": sorted(members)[:10]}
                for cid, members in sorted(community_groups.items(), key=lambda x: len(x[1]), reverse=True)
            ],
            "recent_ingestions": list(reversed(part["ingestion_runs"][-10:])),
            "latest_investigations": list(reversed(part["recent_investigations"][-10:])),
        }


def rel_types_sorted(rel_by_type: dict[str, int]) -> dict[str, int]:
    return dict(rel_by_type)
