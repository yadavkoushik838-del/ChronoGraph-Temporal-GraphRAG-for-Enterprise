from __future__ import annotations

import hashlib
import json
import math
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import and_, select, update
from sqlalchemy.engine import Connection, Engine

from app.auth.context import TenantContext, resolve_tenant_scope
from app.config import settings
from app.db.database import (
    SQLITE_ALLOWED_ENVS,
    _dialect_insert,
    create_control_plane_engine,
    ensure_default_workspace_rows,
    resolve_control_plane_database_url,
    run_db_write_tx,
    sqlite_lock_scope,
)
from app.db.schema import build_control_plane_metadata
from app.ingestion.normalizer import (
    is_bitemporally_visible,
    next_transaction_timestamp,
    utc_sort_key,
)

EMBEDDING_DIM = 256
LOCAL_EMBEDDING_MODEL = "local-ngram-256"

_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{1,63}")

# Semantic concept clusters used only to enrich deterministic local dense vectors for conceptual recall.
_CONCEPT_CLUSTERS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("concept:cost_spend", ("cost", "costs", "spend", "spending", "expense", "expenses", "egress", "bill", "billing", "pricing")),
    ("concept:migration", ("migrate", "migrated", "migration", "cutover", "switch", "switched", "move", "moved", "replace", "replaced", "transition")),
    ("concept:database", ("database", "databases", "sql", "postgres", "postgresql", "rds", "pgbouncer", "cloudsql", "replication", "pool")),
    ("concept:incident_latency", ("incident", "incidents", "outage", "throttling", "latency", "saturation", "exhaustion", "timeout", "slowdown", "degradation")),
    ("concept:security_compliance", ("security", "iam", "kms", "soc2", "audit", "compliance", "encryption", "rbac", "oidc", "access")),
    ("concept:proposal_decision", ("propose", "proposed", "proposal", "advocate", "advocated", "recommend", "recommended", "decide", "decided", "approve", "approved", "endorsed")),
    ("concept:concern_risk", ("concern", "concerns", "risk", "risks", "against", "oppose", "opposed", "object", "objection", "warning", "caution")),
    ("concept:kubernetes_infra", ("kubernetes", "k8s", "gke", "eks", "cluster", "container", "terraform", "docker", "vpc")),
)


def _hashed_bucket(feature: str, dim: int = EMBEDDING_DIM) -> tuple[int, float]:
    digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
    raw = int.from_bytes(digest, "little")
    idx = raw % dim
    sign = 1.0 if ((raw >> 16) & 1) == 0 else -1.0
    return idx, sign


def normalize_vector(vec: list[float]) -> list[float]:
    norm = math.sqrt(sum(v * v for v in vec))
    if norm <= 1e-12:
        return list(vec)
    return [round(v / norm, 6) for v in vec]


def cosine_similarity(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na <= 1e-12 or nb <= 1e-12:
        return 0.0
    return max(-1.0, min(1.0, dot / (na * nb)))


class SemanticVectorEmbedder:
    """Deterministic 256-dim dense semantic embedder with optional Ollama neural model integration."""

    def __init__(
        self,
        *,
        dimensions: int = EMBEDDING_DIM,
        model_tag: str = LOCAL_EMBEDDING_MODEL,
        ollama_manager: Any | None = None,
        ai_gateway: Any | None = None,
    ) -> None:
        self.dimensions = dimensions
        self.model_tag = model_tag
        self.ollama_manager = ollama_manager
        self.ai_gateway = ai_gateway

    def embed_local(self, text: str, *, entities: list[str] | None = None) -> list[float]:
        vec = [0.0] * self.dimensions
        raw = (text or "").strip()
        if not raw and not entities:
            return vec

        tokens = [t.lower() for t in _TOKEN_RE.findall(raw)]
        for tok in tokens:
            idx, sign = _hashed_bucket(f"w:{tok}", self.dimensions)
            vec[idx] += sign * 1.4
            if len(tok) >= 4:
                for ch_i in range(len(tok) - 2):
                    idx_c, sign_c = _hashed_bucket(f"c3:{tok[ch_i : ch_i + 3]}", self.dimensions)
                    vec[idx_c] += sign_c * 0.35
                # Lightweight morphological stem signal
                stem = tok[: max(4, len(tok) - 3)]
                idx_s, sign_s = _hashed_bucket(f"stem:{stem}", self.dimensions)
                vec[idx_s] += sign_s * 0.8

        for i in range(len(tokens) - 1):
            idx_bg, sign_bg = _hashed_bucket(f"bg:{tokens[i]}_{tokens[i + 1]}", self.dimensions)
            vec[idx_bg] += sign_bg * 0.7

        tok_set = set(tokens)
        for cluster_name, words in _CONCEPT_CLUSTERS:
            if any(w in tok_set for w in words):
                idx_cl, sign_cl = _hashed_bucket(cluster_name, self.dimensions)
                vec[idx_cl] += sign_cl * 1.3

        for ent in entities or []:
            e_clean = str(ent or "").strip().lower()
            if e_clean:
                idx_e, sign_e = _hashed_bucket(f"ent:{e_clean}", self.dimensions)
                vec[idx_e] += sign_e * 1.8

        return normalize_vector(vec)

    def embed_texts(
        self,
        items: list[tuple[str, list[str] | None]],
        *,
        prefer_ollama: bool = False,
        embedding_model: str | None = None,
        provider: str | None = None,
    ) -> tuple[list[list[float]], str]:
        if prefer_ollama and items:
            if self.ai_gateway is not None:
                from app.ai_gateway.models import GatewayEmbedRequest

                gw_res = self.ai_gateway.embed_texts(
                    GatewayEmbedRequest(
                        texts=[txt for txt, _ in items],
                        provider=provider,
                        model=embedding_model,
                    )
                )
                if gw_res and gw_res.embeddings and len(gw_res.embeddings) == len(items):
                    vecs = gw_res.embeddings
                    if all(len(v) == len(vecs[0]) and len(v) > 0 for v in vecs):
                        tag = f"{gw_res.provider}:{gw_res.model}"
                        return [normalize_vector(v) for v in vecs], tag
            if self.ollama_manager is not None:
                fn = getattr(self.ollama_manager, "embed_texts", None)
                if callable(fn):
                    vecs = fn([txt for txt, _ in items], model=embedding_model)
                    if vecs and all(len(v) == len(vecs[0]) and len(v) > 0 for v in vecs):
                        tag = f"ollama:{(embedding_model or settings.embedding_model).strip()}"
                        return [normalize_vector(v) for v in vecs], tag
        return [self.embed_local(txt, entities=ents) for txt, ents in items], self.model_tag


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class VectorIndexStore:
    """Tenant-partitioned, bitemporal vector embedding store backed by SQLAlchemy (PostgreSQL/SQLite)."""

    def __init__(
        self,
        storage_dir: str | Path | None = None,
        *,
        engine: Engine | None = None,
        database_url: str | None = None,
        default_org_id: str | None = None,
        default_workspace_id: str | None = None,
        app_env: str | None = None,
        embedder: SemanticVectorEmbedder | None = None,
    ) -> None:
        self.default_org_id = (default_org_id or settings.default_org_id or "default-org").strip()
        self.default_workspace_id = (
            default_workspace_id or settings.default_workspace_id or "default-workspace"
        ).strip()
        self._owns_engine = engine is None
        self._lock = threading.RLock()
        if engine is not None:
            self.engine = engine
            self.database_url = str(engine.url)
        else:
            url = resolve_control_plane_database_url(
                database_url=database_url,
                storage_dir=storage_dir,
                app_env=app_env,
            )
            self.database_url = url
            self.engine = create_control_plane_engine(url)
        self.metadata, self.tables = build_control_plane_metadata()
        self.embedder = embedder or SemanticVectorEmbedder()
        env = (app_env if app_env is not None else settings.app_env or "development").strip().lower()
        if self._owns_engine and env in SQLITE_ALLOWED_ENVS:
            self.metadata.create_all(self.engine)
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )

    def close(self) -> None:
        if self._owns_engine:
            self.engine.dispose()

    def upsert_record_embeddings(
        self,
        records: list[dict[str, Any]],
        *,
        entities_by_source_id: dict[str, list[str]] | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> dict[str, tuple[list[float], str]]:
        """Generate and durably store 256-dim bitemporal vector embeddings for normalized records."""
        if not records:
            return {}
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        ent_map = entities_by_source_id or {}
        inputs = [
            (
                f"{r.get('title') or ''} {r.get('text') or ''}".strip(),
                ent_map.get(str(r.get("id") or r.get("source_id") or "")),
            )
            for r in records
        ]
        vectors, model_tag = self.embedder.embed_texts(inputs, prefer_ollama=False)
        now = _now_iso()
        tbl = self.tables["source_embeddings"]
        out: dict[str, tuple[list[float], str]] = {}

        with sqlite_lock_scope(self._lock, self.engine):
            ensure_default_workspace_rows(
                self.engine,
                default_org_id=self.default_org_id,
                default_workspace_id=self.default_workspace_id,
            )

            def _tx(conn: Connection) -> None:
                for rec, vec in zip(records, vectors, strict=True):
                    sid = str(rec.get("id") or rec.get("source_id") or "")[:128]
                    if not sid:
                        continue
                    vf = str(rec.get("valid_from") or rec.get("timestamp") or "")[:40] or None
                    vt = str(rec.get("valid_to"))[:40] if rec.get("valid_to") else None
                    txf = str(rec.get("transaction_time") or rec.get("tx_from") or next_transaction_timestamp())[:40]
                    txt = str(rec.get("text") or "")
                    c_hash = str(rec.get("content_hash") or hashlib.sha256(txt.encode("utf-8")).hexdigest())[:128]
                    stmt = _dialect_insert(conn, tbl).values(
                        org_id=eff_org,
                        workspace_id=eff_ws,
                        source_id=sid,
                        embedding_model=model_tag[:128],
                        dimensions=len(vec),
                        content_hash=c_hash,
                        vector_json=json.dumps(vec),
                        valid_from=vf,
                        valid_to=vt,
                        tx_from=txf,
                        tx_to=None,
                        is_current=1,
                        updated_at=now,
                    )
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["org_id", "workspace_id", "source_id"],
                        set_={
                            "embedding_model": model_tag[:128],
                            "dimensions": len(vec),
                            "content_hash": c_hash,
                            "vector_json": json.dumps(vec),
                            "valid_from": vf,
                            "valid_to": vt,
                            "tx_from": txf,
                            "tx_to": None,
                            "is_current": 1,
                            "updated_at": now,
                        },
                    )
                    conn.execute(stmt)
                    out[sid] = (vec, model_tag)

            run_db_write_tx(self.engine, _tx)
        return out

    def mark_bitemporal_state(
        self,
        source_id: str,
        *,
        valid_to: str | None = None,
        tx_to: str | None = None,
        is_current: bool | None = None,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> None:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        tbl = self.tables["source_embeddings"]
        updates: dict[str, Any] = {"updated_at": _now_iso()}
        if valid_to is not None:
            updates["valid_to"] = str(valid_to)[:40]
        if tx_to is not None:
            updates["tx_to"] = str(tx_to)[:40]
        if is_current is not None:
            updates["is_current"] = 1 if is_current else 0
        with sqlite_lock_scope(self._lock, self.engine):
            run_db_write_tx(
                self.engine,
                lambda conn: conn.execute(
                    update(tbl)
                    .where(
                        and_(
                            tbl.c.org_id == eff_org,
                            tbl.c.workspace_id == eff_ws,
                            tbl.c.source_id == source_id[:128],
                        )
                    )
                    .values(**updates)
                ),
            )

    def search_similar(
        self,
        query_text: str,
        *,
        query_entities: list[str] | None = None,
        limit: int = 20,
        start_dt: datetime | None = None,
        end_dt: datetime | None = None,
        valid_at_dt: datetime | None = None,
        tx_as_of_dt: datetime | None = None,
        include_history: bool = False,
        min_score: float = 0.14,
        org_id: str | None = None,
        workspace_id: str | None = None,
        tenant_context: TenantContext | None = None,
    ) -> list[dict[str, Any]]:
        eff_org, eff_ws = resolve_tenant_scope(
            org_id=org_id,
            workspace_id=workspace_id,
            tenant_context=tenant_context,
            default_org_id=self.default_org_id,
            default_workspace_id=self.default_workspace_id,
        )
        q_vec = self.embedder.embed_local(query_text, entities=query_entities)
        tbl = self.tables["source_embeddings"]
        with self.engine.connect() as conn:
            stmt = select(tbl).where(
                and_(
                    tbl.c.org_id == eff_org,
                    tbl.c.workspace_id == eff_ws,
                    tbl.c.embedding_model == self.embedder.model_tag,
                )
            )
            if tx_as_of_dt is None and not include_history:
                stmt = stmt.where(tbl.c.is_current == 1)
            rows = conn.execute(stmt).all()

        hits: list[tuple[float, dict[str, Any]]] = []
        for row in rows:
            m = dict(row._mapping)
            if not is_bitemporally_visible(
                valid_from=m.get("valid_from"),
                valid_to=m.get("valid_to"),
                tx_from=m.get("tx_from"),
                tx_to=m.get("tx_to"),
                start_dt=start_dt,
                end_dt=end_dt,
                valid_at_dt=valid_at_dt,
                tx_as_of_dt=tx_as_of_dt,
                include_history=include_history,
            ):
                continue
            try:
                vec = json.loads(m["vector_json"])
            except Exception:
                continue
            sim = cosine_similarity(q_vec, vec)
            if sim >= min_score:
                hits.append(
                    (
                        sim,
                        {
                            "source_id": m["source_id"],
                            "score": round(sim, 6),
                            "valid_from": m.get("valid_from"),
                            "valid_to": m.get("valid_to"),
                            "tx_from": m.get("tx_from"),
                            "tx_to": m.get("tx_to"),
                            "is_current": bool(m.get("is_current", 1)),
                        },
                    )
                )
        hits.sort(
            key=lambda item: (
                -item[0],
                utc_sort_key(item[1].get("valid_from")),
                str(item[1].get("source_id") or ""),
            )
        )
        return [item for _, item in hits[:limit]]
