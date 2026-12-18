from __future__ import annotations

from fastapi import Depends, Request

from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.observability import MetricsRegistry
from app.services.container import ServiceContainer, build_services, validate_runtime_security


def get_services(request: Request) -> ServiceContainer:
    """Resolve the app-scoped ServiceContainer from FastAPI app.state."""
    validate_runtime_security()
    services = getattr(request.app.state, "services", None)
    if services is None:
        services = build_services()
        request.app.state.services = services
    return services


def get_graph_store(services: ServiceContainer = Depends(get_services)) -> GraphStore:
    return services.graph_store


def get_conversation_store(
    services: ServiceContainer = Depends(get_services),
) -> ConversationStore:
    return services.conversations


def get_ollama_manager(
    services: ServiceContainer = Depends(get_services),
) -> OllamaClientManager:
    return services.ollama_manager


def get_connector_manager(
    services: ServiceContainer = Depends(get_services),
) -> ConnectorManager:
    return services.connector_manager


def get_metrics(
    services: ServiceContainer = Depends(get_services),
) -> MetricsRegistry:
    return services.metrics
