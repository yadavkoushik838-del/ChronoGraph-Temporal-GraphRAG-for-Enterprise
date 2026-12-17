from __future__ import annotations

from dataclasses import dataclass

from app.config import settings
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.security import is_production_env, validate_cors_origins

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

    def close(self) -> None:
        self.graph_store.close()


def validate_runtime_security() -> None:
    """Fail closed when CORS or production credentials/auth configuration is insecure."""
    validate_cors_origins(settings.cors_origins, allow_credentials=True)
    if not is_production_env():
        return

    api_key = (settings.chronograph_api_key or "").strip()
    if not api_key:
        raise RuntimeError(
            "CHRONOGRAPH_API_KEY must be configured when APP_ENV=production."
        )
    if len(api_key) < 12 or api_key.lower() in _WEAK_API_KEY_PLACEHOLDERS:
        raise RuntimeError(
            "CHRONOGRAPH_API_KEY must be a non-placeholder secret of at least 12 characters in production."
        )
    neo4j_pw = (settings.neo4j_password or "").strip()
    if neo4j_pw.lower() in _WEAK_NEO4J_PASSWORDS:
        raise RuntimeError(
            "Default or weak NEO4J_PASSWORD is not allowed when APP_ENV=production."
        )


def build_services(storage_dir: str | None = None) -> ServiceContainer:
    """Instantiate runtime stores and managers without module-level import side effects."""
    resolved_storage = storage_dir or settings.storage_dir
    return ServiceContainer(
        graph_store=GraphStore(storage_dir=resolved_storage),
        conversations=ConversationStore(resolved_storage),
        ollama_manager=OllamaClientManager(),
        connector_manager=ConnectorManager(storage_dir=resolved_storage),
    )
