"""In-process Conversation store — §19, provisional service baseline.

Implements `ConversationRepositoryPort` over a plain dict.

**This is not a database decision.** §42 leaves the Relational Database open and
ADR-003 §2.2 warns that picking Postgres would couple the search-store decision,
so M2-5 does what M2-3 did for search: run the path on the null-hypothesis
implementation and record it as provisional (`docs/m2-service-baseline.md` §2.8).
Adding an ORM or a driver here would settle an Open Decision by installing a
dependency, which is exactly the shortcut the decision procedure exists to
prevent.

Concurrency (NFR-P03).
    Writes serialize on one lock, and a conversation is published by a single
    dict assignment of an immutable `Conversation`. A concurrent reader
    therefore sees either the whole previous state or the whole next one, never
    a conversation whose message tuple is half-rebuilt. This mirrors the
    snapshot discipline in `infrastructure/search/in_memory_exact.py`.

Ordering (§6).
    `Conversation` validates that messages are ordered oldest-first, so an
    append that would violate the order is rejected by the domain type rather
    than by a check written twice.

Known limitation, recorded rather than hidden: the store lives in the process.
Restarting the service empties it and every conversation is gone. The search
index already has this property, so the deployment model does not change — but
"the conversation was saved" means "for the lifetime of this process" until the
RDB decision lands.
"""

from __future__ import annotations

import threading
from dataclasses import replace

from dask.conversation.models import Conversation, Message
from dask.conversation.repository import ConversationRepositoryPort
from dask.errors import FailedComponent, SystemFailure

__all__ = ["InMemoryConversationRepository"]


def _store_failure(message: str) -> SystemFailure:
    """§31 / §32: a store fault is a System Failure attributed to the database."""
    return SystemFailure(FailedComponent.DATABASE, message)


class InMemoryConversationRepository(ConversationRepositoryPort):
    """`ConversationRepositoryPort` over one in-process dict."""

    def __init__(self) -> None:
        self._conversations: dict[str, Conversation] = {}
        self._write_lock = threading.Lock()

    def __len__(self) -> int:
        return len(self._conversations)

    # ---------------------------------------------------------------- write

    def create(self, conversation: Conversation) -> None:
        with self._write_lock:
            if conversation.conversation_id in self._conversations:
                # Ids are server-generated, so a collision is a fault in the
                # generator or the store — never something a caller did.
                raise _store_failure(
                    f"conversation already exists: {conversation.conversation_id}"
                )
            self._conversations[conversation.conversation_id] = conversation

    def append_message(self, conversation_id: str, message: Message) -> None:
        with self._write_lock:
            conversation = self._conversations.get(conversation_id)
            if conversation is None:
                # The caller checked existence before storing (§33), so reaching
                # here means the row vanished underneath a live use case. That
                # is a store inconsistency, not a caller error.
                raise _store_failure(f"conversation is not stored: {conversation_id}")
            if any(
                existing.message_id == message.message_id
                for existing in conversation.messages
            ):
                raise _store_failure(f"duplicate message_id: {message.message_id}")
            try:
                updated = replace(
                    conversation, messages=(*conversation.messages, message)
                )
            except ValueError as exc:
                # §6 message ordering is validated by the domain type. A
                # violation means a clock went backwards; it must not be stored.
                raise _store_failure(f"message ordering violated: {exc}") from exc
            self._conversations[conversation_id] = updated

    # ----------------------------------------------------------------- read

    def get(self, conversation_id: str) -> Conversation | None:
        # Absence is a normal answer, not a failure (see the port docstring).
        return self._conversations.get(conversation_id)
