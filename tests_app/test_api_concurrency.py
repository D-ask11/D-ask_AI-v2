"""Chat and DELETE over the real HTTP path — `api-specification.md` §4.7.

The use-case tests in `test_conversation_concurrency.py` fix the ordering
model. This file checks the production path can actually *exhibit* it: that a
DELETE sent while a Chat is waiting on its provider reaches the repository
before the Chat finishes. If the Chat handler ran its blocking use case on the
event loop, the DELETE would queue behind it and §4.7's "delete ordered first"
branch would be unreachable over HTTP.

`with TestClient(app)` matters: inside the context manager every request is
served by **one** event loop (one anyio portal), as in a single-worker server.
Outside it, each request gets a private loop and a blocked loop would go
unnoticed. Waits are Events with a ceiling; nothing sleeps.
"""

from __future__ import annotations

import threading

from tests_app.turns import new_turn_id
from dask.api.schemas import ErrorCode
from dask.api.middleware import REQUEST_ID_HEADER
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

from tests_app.test_api_v1 import ScriptedLLM, build_client, new_conversation, owner
from tests_app.test_conversation_concurrency import WAIT, Gate, Worker


class DeleteObservingRepository(InMemoryConversationRepository):
    """The real store, signalling when a delete has been applied to it."""

    def __init__(self) -> None:
        super().__init__()
        self.deleted = threading.Event()

    def delete(self, conversation_id: str) -> bool:
        removed = super().delete(conversation_id)
        self.deleted.set()
        return removed


class PausingLLM(ScriptedLLM):
    """Stops inside its first provider call until released."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = Gate()

    def generate(self, prompt: str) -> str:
        self.gate.hit()
        return super().generate(prompt)


def test_a_delete_during_a_chats_llm_call_is_served_and_wins(settings) -> None:
    repository = DeleteObservingRepository()
    conversations = ConversationService(repository)
    llm = PausingLLM()
    client = build_client(settings, conversations, llm=llm)

    with client:  # one event loop for every request below
        conversation_id = new_conversation(client)
        chat = Worker(
            "chat",
            lambda: client.post(
                "/api/v1/chat",
                headers=owner(),
                json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
            ),
        ).start()
        try:
            # The Chat stored its question and is inside the provider call.
            llm.gate.wait_reached()

            delete = Worker(
                "delete",
                lambda: client.delete(
                    f"/api/v1/conversations/{conversation_id}", headers=owner()
                ),
            ).start()
            # The DELETE reaches the repository *while the Chat is still
            # blocked* — impossible if the Chat were holding the event loop.
            assert repository.deleted.wait(WAIT), "DELETE never reached the store"
            delete.join()
            assert delete.error is None
            assert delete.result.status_code == 204
        finally:
            llm.gate.release.set()
        chat.join()

    # The delete was ordered before the Assistant append: 404, no answer.
    assert chat.error is None
    response = chat.result
    assert response.status_code == 404
    body = response.json()
    assert body["error"]["code"] == ErrorCode.CONVERSATION_NOT_FOUND
    assert body["error"]["request_id"] == response.headers[REQUEST_ID_HEADER]
    assert "answer" not in body
    # Nothing was written back into the deleted conversation.
    assert repository.get(conversation_id) is None
    assert len(repository) == 0
