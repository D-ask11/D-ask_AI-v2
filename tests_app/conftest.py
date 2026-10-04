from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.composition_root import Settings
from dask.composition_root.wiring import build_conversation_service
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

TEST_ADMIN_SECRET = "A" * 43
TEST_ADMIN_HEADER = {"Authorization": f"Bearer {TEST_ADMIN_SECRET}"}


@pytest.fixture
def settings() -> Settings:
    return Settings(
        app_name="d-ask-test",
        environment="test",
        log_level="WARNING",
        admin_bearer_secret=TEST_ADMIN_SECRET,
    )


@pytest.fixture
def repository() -> InMemoryConversationRepository:
    return InMemoryConversationRepository()


@pytest.fixture
def conversations(
    repository: InMemoryConversationRepository,
) -> ConversationService:
    return build_conversation_service(repository=repository)


@pytest.fixture
def client(settings: Settings, conversations: ConversationService) -> TestClient:
    """The application **without** generation configured.

    That is the default composition: §42 leaves the LLM provider open, so
    `create_app` takes no `chat` by default. Conversation endpoints are fully
    usable in that state; `POST /api/v1/chat` reports a system error.
    """
    # raise_server_exceptions=False so the installed handlers produce the real
    # HTTP response instead of the exception propagating into the test.
    result = TestClient(
        create_app(settings, conversations=conversations),
        raise_server_exceptions=False,
    )
    result.headers.update(TEST_ADMIN_HEADER)
    return result
