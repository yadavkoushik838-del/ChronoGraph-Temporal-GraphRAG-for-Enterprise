from __future__ import annotations

from dataclasses import dataclass

from app.config import settings
from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore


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
    """Fail closed when production mode is launched with unsafe default secrets or open auth."""
    env = (settings.app_env or "development").strip().lower()
    if env not in {"prod", "production"}:
        return
    if not settings.chronograph_api_key.strip():
        raise RuntimeError(
            "CHRONOGRAPH_API_KEY must be configured when APP_ENV=production."
        )
    if (settings.neo4j_password or "").strip() in {"", "chronograph_dev_password"}:
        raise RuntimeError(
            "Default or empty NEO4J_PASSWORD is not allowed when APP_ENV=production."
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
