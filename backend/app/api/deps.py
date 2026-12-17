from __future__ import annotations

from fastapi import Request

from app.connectors.manager import ConnectorManager
from app.conversations.store import ConversationStore
from app.extraction.ollama_client import OllamaClientManager
from app.graph.neo4j_store import GraphStore
from app.services.container import ServiceContainer, build_services


def get_services(request: Request) -> ServiceContainer:
    """Resolve the app-scoped ServiceContainer from FastAPI app.state."""
    services = getattr(request.app.state, "services", None)
    if services is None:
        services = build_services()
        request.app.state.services = services
    return services


def get_graph_store(request: Request) -> GraphStore:
    return get_services(request).graph_store


def get_conversation_store(request: Request) -> ConversationStore:
    return get_services(request).conversations


def get_ollama_manager(request: Request) -> OllamaClientManager:
    return get_services(request).ollama_manager


def get_connector_manager(request: Request) -> ConnectorManager:
    return get_services(request).connector_manager
