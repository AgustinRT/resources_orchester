"""Helpers to build the real FastAPI application (create_app) with injected test settings."""
import tempfile
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI

from resources_orchester.infrastructure.bootstrap.app_factory import create_app
from resources_orchester.infrastructure.bootstrap.settings import (
    ApiSettings,
    DatabaseSettings,
    EmbeddingSettings,
    HealthSettings,
    KafkaSettings,
    PendingMessageSettings,
    PendingResourceSettings,
    ResourceAccessSettings,
    Settings,
)

# Placeholder for tests that never reach the database (providers overridden / lifespan not run).
UNUSED_DATABASE = DatabaseSettings(host="db.invalid", port=5432, user="unused", password="unused", db="unused")


# Tests never write pending resources into the source tree (src/temp_resource/persist_pending).
TEST_PENDING_RESOURCES = PendingResourceSettings(dir=Path(tempfile.mkdtemp(prefix="pending_resources_")))
# Nor pending messages (src/temp_resource/message_pending): every app built for a test without Kafka writes them.
TEST_PENDING_MESSAGES = PendingMessageSettings(dir=Path(tempfile.mkdtemp(prefix="pending_messages_")))


# Real provider settings, never called: tests replace the embedding client (see fake_embedding_client).
UNUSED_EMBEDDING = EmbeddingSettings(provider="ollama", model="unused", base_url="http://embedding.invalid")


def build_test_app(database: Optional[DatabaseSettings] = None, kafka: Optional[KafkaSettings] = None,
                   api: Optional[ApiSettings] = None, embedding: Optional[EmbeddingSettings] = None,
                   resource_access: Optional[ResourceAccessSettings] = None,
                   health: Optional[HealthSettings] = None,
                   pending_resources: Optional[PendingResourceSettings] = None,
                   pending_messages: Optional[PendingMessageSettings] = None) -> FastAPI:
    return create_app(Settings(database=database or UNUSED_DATABASE,
                               kafka=kafka or KafkaSettings(),
                               api=api or ApiSettings(),
                               embedding=embedding or UNUSED_EMBEDDING,
                               resource_access=resource_access or ResourceAccessSettings(),
                               health=health or HealthSettings(),
                               pending_resources=pending_resources or TEST_PENDING_RESOURCES,
                               pending_messages=pending_messages or TEST_PENDING_MESSAGES))


def client_for(app: FastAPI) -> httpx.AsyncClient:
    """
    In-process HTTP client. ASGITransport does NOT run the lifespan: tests that need the real
    app-scoped resources wrap the calls in ``app.router.lifespan_context(app)``.
    """
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
