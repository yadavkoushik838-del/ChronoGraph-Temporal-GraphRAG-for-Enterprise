from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from app.auth import (
    IdentityStore,
    JWKSCache,
    OIDCAuthenticator,
    OIDCProviderConfig,
    TokenRevocationStore,
)
from app.ai_gateway import AIGateway, AIUsageMeterStore
from app.auth.rbac import set_audit_event_sink
from app.config import settings
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.db.database import resolve_control_plane_database_url
from app.db.tenant_stores import AuditLogStore, WorkspaceSettingsStore
from app.evaluation import EvaluationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.investigations import InvestigationWorkspaceStore
from app.observability import BackgroundTaskManager, MetricsRegistry
from app.retrieval.embeddings import SemanticVectorEmbedder, VectorIndexStore
from app.security import is_production_env, validate_cors_origins
from app.workers.runner import WorkerRunner
from app.workers.store import BackgroundJobStore

logger = logging.getLogger("chronograph.lifecycle")

_WEAK_API_KEY_PLACEHOLDERS = frozenset(
    {"changeme", "change_me", "default", "secret", "password", "chronograph_dev_password", "test"}
)
_WEAK_NEO4J_PASSWORDS = frozenset(
    {"", "chronograph_dev_password", "neo4j", "password", "changeme", "admin"}
)


@dataclass
class ServiceContainer:
    """Explicit runtime service container held on FastAPI app.state."""

    graph_store: GraphStore
    conversations: ConversationStore
    ollama_manager: OllamaClientManager
    connector_manager: ConnectorManager
    identity_store: IdentityStore | None = None
    oidc_authenticator: OIDCAuthenticator | None = None
    revocation_store: TokenRevocationStore | None = None
    workspace_settings: WorkspaceSettingsStore | None = None
    audit_log_store: AuditLogStore | None = None
    vector_store: VectorIndexStore | None = None
    job_store: BackgroundJobStore | None = None
    worker_runner: WorkerRunner | None = None
    ai_usage_store: AIUsageMeterStore | None = None
    ai_gateway: AIGateway | None = None
    evaluation_store: EvaluationStore | None = None
    investigation_store: InvestigationWorkspaceStore | None = None
    metrics: MetricsRegistry = field(default_factory=MetricsRegistry)
    task_manager: BackgroundTaskManager | None = None

    def __post_init__(self) -> None:
        if self.task_manager is None:
            self.task_manager = BackgroundTaskManager(metrics=self.metrics)
        if self.identity_store is None:
            self.identity_store = IdentityStore(
                storage_dir=settings.storage_dir,
                database_url=settings.identity_database_url,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        if self.workspace_settings is None:
            self.workspace_settings = WorkspaceSettingsStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        if self.audit_log_store is None:
            self.audit_log_store = AuditLogStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        set_audit_event_sink(lambda payload: self.audit_log_store.record_event(**payload))
        if self.revocation_store is None:
            self.revocation_store = TokenRevocationStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
            )
        if self.ai_usage_store is None:
            self.ai_usage_store = AIUsageMeterStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
                metrics=self.metrics,
            )
        if self.ai_gateway is None:
            self.ai_gateway = AIGateway(
                ollama_manager=self.ollama_manager,
                usage_store=self.ai_usage_store,
                metrics=self.metrics,
            )
        if self.evaluation_store is None:
            self.evaluation_store = EvaluationStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        if self.investigation_store is None:
            self.investigation_store = InvestigationWorkspaceStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        if self.vector_store is None:
            self.vector_store = VectorIndexStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
                embedder=SemanticVectorEmbedder(
                    ollama_manager=self.ollama_manager,
                    ai_gateway=self.ai_gateway,
                ),
            )
        if self.job_store is None:
            self.job_store = BackgroundJobStore(
                storage_dir=settings.storage_dir,
                engine=self.identity_store.engine,
                default_org_id=settings.default_org_id,
                default_workspace_id=settings.default_workspace_id,
            )
        if self.worker_runner is None:
            self.worker_runner = WorkerRunner(
                job_store=self.job_store,
                graph_store=self.graph_store,
                ollama_manager=self.ollama_manager,
                connector_manager=self.connector_manager,
                vector_store=self.vector_store,
                identity_store=self.identity_store,
                workspace_settings=self.workspace_settings,
                ai_gateway=self.ai_gateway,
                evaluation_store=self.evaluation_store,
                metrics=self.metrics,
            )
        if self.oidc_authenticator is None:
            self.oidc_authenticator = _build_oidc_authenticator(self.revocation_store)
        self._lifecycle_lock = threading.Lock()
        self._inflight_cond = threading.Condition()
        self._inflight_count = 0
        self._shutting_down = False
        self._closed = False
        self._close_errors: list[str] = []

    @property
    def is_shutting_down(self) -> bool:
        return self._shutting_down

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def inflight_requests(self) -> int:
        with self._inflight_cond:
            return self._inflight_count

    @property
    def close_errors(self) -> list[str]:
        with self._lifecycle_lock:
            return list(self._close_errors)

    def try_begin_operation(self) -> bool:
        """Reserve an active operation slot unless shutdown has already started."""
        with self._inflight_cond:
            if self._shutting_down or self._closed:
                return False
            self._inflight_count += 1
            return True

    def end_operation(self) -> None:
        with self._inflight_cond:
            if self._inflight_count > 0:
                self._inflight_count -= 1
            if self._inflight_count == 0:
                self._inflight_cond.notify_all()

    def begin_shutdown(self, drain_timeout: float = 2.0) -> int:
        """Prevent new operational work and wait up to drain_timeout for active work to complete."""
        with self._inflight_cond:
            self._shutting_down = True
            deadline = time.monotonic() + max(0.0, float(drain_timeout))
            while self._inflight_count > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._inflight_cond.wait(timeout=remaining)
            return self._inflight_count

    def close(self, timeout_seconds: float | None = None) -> dict[str, Any]:
        """Gracefully drain active requests, stop background tasks, and close clients idempotently."""
        total_budget = (
            float(settings.shutdown_timeout_seconds)
            if timeout_seconds is None
            else max(0.1, float(timeout_seconds))
        )
        with self._lifecycle_lock:
            if self._closed:
                return {
                    "already_closed": True,
                    "remaining_inflight": self.inflight_requests,
                    "errors": list(self._close_errors),
                }

            drain_budget = min(total_budget * 0.5, 3.0)
            start = time.monotonic()
            remaining_inflight = self.begin_shutdown(drain_timeout=drain_budget)
            step_timeout = max(0.1, (total_budget - (time.monotonic() - start)) / 2.0)
            errors: list[str] = []

            if hasattr(self.ollama_manager, "shutdown"):
                try:
                    self.ollama_manager.shutdown(timeout=step_timeout)
                except Exception as exc:
                    err = f"ollama_manager.shutdown:{type(exc).__name__}"
                    errors.append(err)
                    logger.warning(
                        "Error during Ollama manager shutdown: %s",
                        type(exc).__name__,
                        extra={"event": "shutdown.resource.error", "context": {"resource": "ollama_manager"}},
                    )

            if self.worker_runner is not None:
                try:
                    self.worker_runner.stop(timeout_seconds=step_timeout)
                except Exception as exc:
                    err = f"worker_runner.stop:{type(exc).__name__}"
                    errors.append(err)
                    logger.warning(
                        "Error during worker runner shutdown: %s",
                        type(exc).__name__,
                        extra={"event": "shutdown.resource.error", "context": {"resource": "worker_runner"}},
                    )

            task_summary: dict[str, int] = {"tracked": 0, "joined": 0, "timed_out": 0}
            if self.task_manager is not None:
                try:
                    task_summary = self.task_manager.shutdown(timeout=step_timeout)
                except Exception as exc:
                    err = f"task_manager.shutdown:{type(exc).__name__}"
                    errors.append(err)
                    logger.warning(
                        "Error during background task shutdown: %s",
                        type(exc).__name__,
                        extra={"event": "shutdown.resource.error", "context": {"resource": "task_manager"}},
                    )

            try:
                self.graph_store.close()
            except Exception as exc:
                err = f"graph_store.close:{type(exc).__name__}"
                errors.append(err)
                logger.warning(
                    "Error during graph store shutdown: %s",
                    type(exc).__name__,
                    extra={"event": "shutdown.resource.error", "context": {"resource": "graph_store"}},
                )

            set_audit_event_sink(None)
            try:
                self.conversations.close()
            except Exception as exc:
                errors.append(f"conversations.close:{type(exc).__name__}")
            try:
                self.connector_manager.close()
            except Exception as exc:
                errors.append(f"connector_manager.close:{type(exc).__name__}")
            if self.vector_store is not None:
                try:
                    self.vector_store.close()
                except Exception as exc:
                    errors.append(f"vector_store.close:{type(exc).__name__}")
            if self.job_store is not None:
                try:
                    self.job_store.close()
                except Exception as exc:
                    errors.append(f"job_store.close:{type(exc).__name__}")
            if self.evaluation_store is not None:
                try:
                    self.evaluation_store.close()
                except Exception as exc:
                    errors.append(f"evaluation_store.close:{type(exc).__name__}")
            if self.investigation_store is not None:
                try:
                    self.investigation_store.close()
                except Exception as exc:
                    errors.append(f"investigation_store.close:{type(exc).__name__}")
            if self.ai_usage_store is not None:
                try:
                    self.ai_usage_store.close()
                except Exception as exc:
                    errors.append(f"ai_usage_store.close:{type(exc).__name__}")
            if self.revocation_store is not None:
                try:
                    self.revocation_store.close()
                except Exception as exc:
                    errors.append(f"revocation_store.close:{type(exc).__name__}")
            if self.identity_store is not None:
                try:
                    self.identity_store.close()
                except Exception as exc:
                    err = f"identity_store.close:{type(exc).__name__}"
                    errors.append(err)
                    logger.warning(
                        "Error during identity store shutdown: %s",
                        type(exc).__name__,
                        extra={"event": "shutdown.resource.error", "context": {"resource": "identity_store"}},
                    )

            self._closed = True
            self._close_errors = list(errors)
            summary = {
                "already_closed": False,
                "remaining_inflight": remaining_inflight,
                "tasks": task_summary,
                "errors": errors,
            }
            logger.info(
                "ChronoGraph service container closed cleanly.",
                extra={"event": "shutdown.completed", "context": summary},
            )
            return summary


def _build_oidc_authenticator(revocation_store: TokenRevocationStore) -> OIDCAuthenticator:
    jwks_cache = JWKSCache(
        ttl_seconds=settings.oidc_jwks_cache_ttl_seconds,
        refresh_cooldown_seconds=settings.oidc_jwks_refresh_cooldown_seconds,
        require_https=is_production_env(),
    )
    providers: list[OIDCProviderConfig] = []
    if settings.oidc_issuer_url.strip():
        providers.append(
            OIDCProviderConfig(
                issuer=settings.oidc_issuer_url.strip(),
                audience=settings.oidc_audience.strip() or "chronograph-api",
                jwks_uri=settings.oidc_jwks_url.strip() or None,
                allowed_algorithms=settings.oidc_allowed_algs,
                entra_tenant_id=settings.oidc_entra_tenant_id.strip() or None,
            )
        )
    return OIDCAuthenticator(
        providers=providers,
        jwks_cache=jwks_cache,
        revocation_store=revocation_store,
    )


def validate_runtime_security() -> None:
    """Fail closed when CORS or production credentials/auth configuration is insecure."""
    validate_cors_origins(settings.cors_origins, allow_credentials=True)
    if not is_production_env():
        return

    auth_mode = (settings.auth_mode or "auto").strip().lower()
    if auth_mode == "dev_bypass":
        raise RuntimeError(
            "AUTH_MODE=dev_bypass is strictly prohibited when APP_ENV=production."
        )

    api_key = (settings.chronograph_api_key or "").strip()
    legacy_enabled = bool(api_key and settings.legacy_api_key_migration)
    oidc_issuer = (settings.oidc_issuer_url or "").strip()
    oidc_jwks = (settings.oidc_jwks_url or "").strip()

    if oidc_issuer and not oidc_issuer.lower().startswith("https://"):
        raise RuntimeError("OIDC_ISSUER_URL must use HTTPS when APP_ENV=production.")
    if oidc_jwks and not oidc_jwks.lower().startswith("https://"):
        raise RuntimeError("OIDC_JWKS_URL must use HTTPS when APP_ENV=production.")

    if auth_mode == "oidc":
        if not oidc_issuer:
            raise RuntimeError("OIDC_ISSUER_URL authentication must be configured when AUTH_MODE=oidc in production.")
    elif auth_mode == "legacy_api_key":
        if not legacy_enabled:
            raise RuntimeError(
                "CHRONOGRAPH_API_KEY and LEGACY_API_KEY_MIGRATION=true must be configured when AUTH_MODE=legacy_api_key in production."
            )
    elif not legacy_enabled and not oidc_issuer:
        raise RuntimeError(
            "CHRONOGRAPH_API_KEY or OIDC_ISSUER_URL authentication must be configured when APP_ENV=production."
        )

    if auth_mode in {"auto", "hybrid", "legacy_api_key"} and api_key and (
        len(api_key) < 12 or api_key.lower() in _WEAK_API_KEY_PLACEHOLDERS
    ):
        raise RuntimeError(
            "CHRONOGRAPH_API_KEY must be a non-placeholder secret of at least 12 characters in production."
        )
    neo4j_pw = (settings.neo4j_password or "").strip()
    if neo4j_pw.lower() in _WEAK_NEO4J_PASSWORDS:
        raise RuntimeError(
            "Default or weak NEO4J_PASSWORD is not allowed when APP_ENV=production."
        )
    resolve_control_plane_database_url(
        database_url=settings.identity_database_url,
        storage_dir=settings.storage_dir,
        app_env=settings.app_env,
    )


def build_services(storage_dir: str | None = None) -> ServiceContainer:
    """Instantiate runtime stores and managers without module-level import side effects."""
    resolved_storage = storage_dir or settings.storage_dir
    identity_store = IdentityStore(
        storage_dir=resolved_storage,
        database_url=settings.identity_database_url,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    shared_engine = identity_store.engine
    revocation_store = TokenRevocationStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
    )
    graph_store = GraphStore(storage_dir=resolved_storage)
    ollama_manager = OllamaClientManager()
    connector_manager = ConnectorManager(
        storage_dir=resolved_storage,
        state_engine=shared_engine,
    )
    workspace_settings = WorkspaceSettingsStore(
        resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    audit_log_store = AuditLogStore(
        resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    metrics = MetricsRegistry()
    ai_usage_store = AIUsageMeterStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
        metrics=metrics,
    )
    ai_gateway = AIGateway(
        ollama_manager=ollama_manager,
        usage_store=ai_usage_store,
        metrics=metrics,
    )
    evaluation_store = EvaluationStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    investigation_store = InvestigationWorkspaceStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    vector_store = VectorIndexStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
        embedder=SemanticVectorEmbedder(
            ollama_manager=ollama_manager,
            ai_gateway=ai_gateway,
        ),
    )
    job_store = BackgroundJobStore(
        storage_dir=resolved_storage,
        engine=shared_engine,
        default_org_id=settings.default_org_id,
        default_workspace_id=settings.default_workspace_id,
    )
    worker_runner = WorkerRunner(
        job_store=job_store,
        graph_store=graph_store,
        ollama_manager=ollama_manager,
        connector_manager=connector_manager,
        vector_store=vector_store,
        identity_store=identity_store,
        workspace_settings=workspace_settings,
        ai_gateway=ai_gateway,
        evaluation_store=evaluation_store,
        metrics=metrics,
    )
    return ServiceContainer(
        graph_store=graph_store,
        conversations=ConversationStore(
            resolved_storage,
            engine=shared_engine,
            default_org_id=settings.default_org_id,
            default_workspace_id=settings.default_workspace_id,
        ),
        ollama_manager=ollama_manager,
        connector_manager=connector_manager,
        identity_store=identity_store,
        oidc_authenticator=_build_oidc_authenticator(revocation_store),
        revocation_store=revocation_store,
        workspace_settings=workspace_settings,
        audit_log_store=audit_log_store,
        vector_store=vector_store,
        job_store=job_store,
        worker_runner=worker_runner,
        ai_usage_store=ai_usage_store,
        ai_gateway=ai_gateway,
        evaluation_store=evaluation_store,
        investigation_store=investigation_store,
        metrics=metrics,
    )
