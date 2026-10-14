from __future__ import annotations

import os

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


@pytest.fixture(scope="session")
def _conversation_pg_engine():
    """Only built when `DASK_TEST_CONVERSATION_BACKEND=postgres` (see `repository`)."""
    from tests_app import pg_support

    yield from pg_support.migrated_engine()


@pytest.fixture
def repository(request: pytest.FixtureRequest):
    """The Conversation store every service/API test runs on.

    In-memory by default. `DASK_TEST_CONVERSATION_BACKEND=postgres` (with
    `DASK_TEST_DATABASE_URL` naming a disposable `*_test` database) runs the same
    tests on `PostgresConversationRepository`, so the service layer is exercised
    on both stores without a second copy of those tests (ADR-016, M8-4).
    """
    if os.environ.get("DASK_TEST_CONVERSATION_BACKEND", "").strip().lower() != "postgres":
        return InMemoryConversationRepository()
    from tests_app import pg_support

    if not pg_support.URL:
        pytest.fail("DASK_TEST_CONVERSATION_BACKEND=postgres needs DASK_TEST_DATABASE_URL")
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
    )

    engine = request.getfixturevalue("_conversation_pg_engine")
    pg_support.ensure_head(engine)
    pg_support.truncate(engine)
    return PostgresConversationRepository(engine)


@pytest.fixture
def conversations(
    repository,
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
