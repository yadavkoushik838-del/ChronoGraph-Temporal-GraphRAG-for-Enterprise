from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_APP_DIR = Path(__file__).resolve().parent
_BACKEND_DIR = _APP_DIR.parent
_PROJECT_DIR = _BACKEND_DIR.parent

for _env_candidate in (_PROJECT_DIR / ".env", _BACKEND_DIR / ".env"):
    if _env_candidate.exists():
        load_dotenv(_env_candidate, override=False)


def _resolve_default_data_dir() -> str:
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        return os.path.abspath(env_dir)
    for candidate in (_PROJECT_DIR / "data", _BACKEND_DIR / "data", Path("/app/data")):
        if candidate.exists():
            return str(candidate.resolve())
    return str((_PROJECT_DIR / "data").resolve())


def _resolve_default_storage_dir() -> str:
    env_dir = os.getenv("CHRONOGRAPH_STORAGE_DIR")
    if env_dir:
        path = Path(env_dir)
        if not path.is_absolute():
            path = _BACKEND_DIR / path
        return str(path.resolve())
    return str((_BACKEND_DIR / ".chronograph_state").resolve())


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    app_name: str = "ChronoGraph API"
    app_version: str = "1.0.0"
    app_env: str = Field(default="development")

    neo4j_uri: str = Field(default="bolt://localhost:7687")
    neo4j_username: str = Field(default="neo4j")
    neo4j_password: str = Field(default="chronograph_dev_password")
    neo4j_max_connection_pool_size: int = Field(default=50, ge=1, le=500)
    neo4j_connection_timeout_seconds: float = Field(default=3.0, ge=0.5, le=60.0)
    neo4j_connection_acquisition_timeout_seconds: float = Field(default=5.0, ge=0.5, le=60.0)
    neo4j_max_connection_lifetime_seconds: int = Field(default=1800, ge=60, le=86400)
    neo4j_max_transaction_retry_time_seconds: float = Field(default=15.0, ge=1.0, le=120.0)
    neo4j_query_timeout_seconds: float = Field(default=15.0, ge=0.5, le=300.0)

    ollama_base_url: str = Field(default="http://localhost:11434")
    ollama_model: str = Field(default="llama3.2:3b")
    ollama_timeout_seconds: float = Field(default=120.0)

    extraction_mode: Literal["auto", "ollama", "heuristic"] = Field(default="auto")
    synthesis_mode: Literal["auto", "ollama", "heuristic"] = Field(default="auto")
    embedding_model: str = Field(default="nomic-embed-text")
    hybrid_retrieval_enabled: bool = Field(default=True)

    # Phase 3.5 AI Gateway & Quota Settings
    ai_default_provider: Literal["ollama", "openai_compatible", "heuristic"] = Field(default="ollama")
    ai_fallback_providers_raw: str = Field(
        default="ollama,openai_compatible,heuristic",
        validation_alias="AI_FALLBACK_PROVIDERS",
    )
    ai_request_timeout_seconds: float = Field(default=60.0, ge=0.5, le=300.0)
    ai_max_retries: int = Field(default=2, ge=0, le=6)
    ai_retry_backoff_seconds: float = Field(default=0.25, ge=0.01, le=10.0)
    ai_circuit_failure_threshold: int = Field(default=3, ge=1, le=20)
    ai_circuit_recovery_seconds: float = Field(default=30.0, ge=1.0, le=600.0)
    ai_openai_compat_base_url: str = Field(default="", validation_alias="AI_OPENAI_COMPAT_BASE_URL")
    ai_openai_compat_api_key: str = Field(default="", validation_alias="AI_OPENAI_COMPAT_API_KEY")
    ai_openai_compat_model: str = Field(default="gpt-4o-mini", validation_alias="AI_OPENAI_COMPAT_MODEL")
    ai_default_daily_request_limit: int = Field(default=1000, ge=1, le=1000000)
    ai_default_daily_token_limit: int = Field(default=500000, ge=100, le=100000000)
    ai_default_monthly_token_limit: int = Field(default=10000000, ge=1000, le=1000000000)

    worker_embedded_enabled: bool = Field(default=True)
    worker_concurrency: int = Field(default=2, ge=1, le=16)
    worker_poll_interval_seconds: float = Field(default=0.25, ge=0.05, le=10.0)
    worker_lease_seconds: float = Field(default=60.0, ge=5.0, le=3600.0)
    worker_default_max_attempts: int = Field(default=3, ge=1, le=20)
    worker_backoff_base_seconds: float = Field(default=1.0, ge=0.05, le=60.0)

    log_level: str = Field(default="INFO")
    log_format: Literal["json", "text"] = Field(default="json")
    readiness_probe_timeout_seconds: float = Field(default=2.5, ge=0.2, le=30.0)
    shutdown_timeout_seconds: float = Field(default=5.0, ge=0.5, le=60.0)

    cors_origins_raw: str = Field(
        default="http://localhost:3000,http://127.0.0.1:3000",
        validation_alias="CORS_ORIGINS",
    )

    chronograph_api_key: str = Field(default="")
    auth_mode: Literal["auto", "dev_bypass", "legacy_api_key", "oidc", "hybrid"] = Field(default="auto")
    oidc_issuer_url: str = Field(default="")
    oidc_audience: str = Field(default="chronograph-api")
    oidc_jwks_url: str = Field(default="")
    oidc_allowed_algs_raw: str = Field(
        default="RS256,ES256,EdDSA",
        validation_alias="OIDC_ALLOWED_ALGS",
    )
    oidc_entra_tenant_id: str = Field(default="")
    oidc_jwks_cache_ttl_seconds: int = Field(default=3600, ge=10, le=86400)
    oidc_jwks_refresh_cooldown_seconds: float = Field(default=30.0, ge=0.0, le=600.0)
    oidc_auto_provision_users: bool = Field(default=False)
    default_org_id: str = Field(default="default-org")
    default_workspace_id: str = Field(default="default-workspace")
    multi_tenant_data_plane_enabled: bool = Field(default=True)
    legacy_api_key_migration: bool = Field(default=True)
    identity_database_url: str = Field(default="")
    db_pool_size: int = Field(default=5, ge=1, le=100)
    db_max_overflow: int = Field(default=10, ge=0, le=200)
    db_pool_timeout_seconds: float = Field(default=15.0, ge=1.0, le=120.0)
    db_pool_recycle_seconds: int = Field(default=1800, ge=60, le=86400)
    db_connect_timeout_seconds: int = Field(default=5, ge=1, le=60)
    db_statement_timeout_ms: int = Field(default=30000, ge=0, le=600000)
    rate_limit_requests_per_minute: int = Field(default=120, ge=10, le=5000)

    # Optional live SaaS connector configuration (never exposed raw in public_summary)
    slack_bot_token: str = Field(default="")
    slack_workspace_name: str = Field(default="")
    slack_channel_ids: str = Field(default="")

    github_token: str = Field(default="")
    github_repos: str = Field(default="")
    github_api_url: str = Field(default="https://api.github.com")

    jira_base_url: str = Field(default="")
    jira_email: str = Field(default="")
    jira_api_token: str = Field(default="")
    jira_project_keys: str = Field(default="")

    data_dir: str = Field(default_factory=_resolve_default_data_dir)
    storage_dir: str = Field(default_factory=_resolve_default_storage_dir)

    @property
    def cors_origins(self) -> list[str]:
        origins = [item.strip() for item in self.cors_origins_raw.split(",") if item.strip()]
        return origins or ["http://localhost:3000"]

    @property
    def oidc_allowed_algs(self) -> tuple[str, ...]:
        algs = [item.strip() for item in self.oidc_allowed_algs_raw.split(",") if item.strip()]
        return tuple(algs) or ("RS256", "ES256", "EdDSA")

    @property
    def ai_fallback_providers(self) -> list[str]:
        providers = [item.strip().lower() for item in self.ai_fallback_providers_raw.split(",") if item.strip()]
        return providers or ["ollama", "heuristic"]

    def public_summary(self) -> dict:
        with settings_lock:
            return {
                "app_name": self.app_name,
                "app_version": self.app_version,
                "app_env": self.app_env,
                "neo4j_uri": self.neo4j_uri,
                "neo4j_username": self.neo4j_username,
                "neo4j_password_configured": bool(self.neo4j_password),
                "ollama_base_url": self.ollama_base_url,
                "ollama_model": self.ollama_model,
                "ollama_timeout_seconds": self.ollama_timeout_seconds,
                "extraction_mode": self.extraction_mode,
                "synthesis_mode": self.synthesis_mode,
                "ai_default_provider": self.ai_default_provider,
                "ai_fallback_providers": self.ai_fallback_providers,
                "openai_compat_configured": bool(
                    self.ai_openai_compat_base_url.strip() or self.ai_openai_compat_api_key.strip()
                ),
                "log_level": self.log_level,
                "log_format": self.log_format,
                "readiness_probe_timeout_seconds": self.readiness_probe_timeout_seconds,
                "shutdown_timeout_seconds": self.shutdown_timeout_seconds,
                "cors_origins": self.cors_origins,
                "api_auth_enabled": bool(self.chronograph_api_key.strip() or self.oidc_issuer_url.strip()),
                "auth_mode": self.auth_mode,
                "oidc_configured": bool(self.oidc_issuer_url.strip()),
                "legacy_api_key_enabled": bool(self.chronograph_api_key.strip()),
                "rate_limit_requests_per_minute": self.rate_limit_requests_per_minute,
                "connectors": {
                    "slack_configured": bool(self.slack_bot_token.strip()),
                    "github_configured": bool(self.github_token.strip()),
                    "jira_configured": bool(self.jira_base_url.strip() and self.jira_api_token.strip()),
                },
                "data_dir": self.data_dir,
            }


settings_lock = threading.RLock()
settings = Settings()


def update_runtime_settings(
    *,
    ollama_model: str | None = None,
    extraction_mode: Literal["auto", "ollama", "heuristic"] | None = None,
    synthesis_mode: Literal["auto", "ollama", "heuristic"] | None = None,
) -> Settings:
    """Thread-safe atomic update for mutable runtime AI settings."""
    with settings_lock:
        if ollama_model:
            settings.ollama_model = ollama_model
        if extraction_mode:
            settings.extraction_mode = extraction_mode
        if synthesis_mode:
            settings.synthesis_mode = synthesis_mode
        return settings

# Backwards-compatible module exports
NEO4J_URI = settings.neo4j_uri
NEO4J_USERNAME = settings.neo4j_username
NEO4J_PASSWORD = settings.neo4j_password
DATA_DIR = settings.data_dir
