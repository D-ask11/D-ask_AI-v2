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
    The next `sequence` is assigned under the write lock, in the same critical
    section that publishes the message, so store order and sequence cannot
    disagree however callers' clocks interleave. `Conversation` validates the
    1..n sequence and the reply links, so a violation is rejected by the domain
    type rather than by a check written twice.

Linearization (NFR-P03, api-specification.md §4.7).
    `append_message` and `delete` each take the write lock once, so every pair
    of them is totally ordered: an append after a delete finds nothing and
    returns `None` (no resurrection, no orphan), and of two deletes exactly one
    removes the conversation. Readers see a published snapshot on either side.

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

    def append_message(self, conversation_id: str, message: Message) -> Message | None:
        if message.sequence is not None:
            # Positions are the store's to assign; a caller-chosen one would
            # reintroduce ordering decided outside the critical section.
            raise ValueError("append_message takes an unsequenced message")
        with self._write_lock:
            conversation = self._conversations.get(conversation_id)
            if conversation is None:
                # Deleted after the use case looked it up: a normal answer, not
                # a store fault (see the port docstring).
                return None
            if any(
                existing.message_id == message.message_id
                for existing in conversation.messages
            ):
                raise _store_failure(f"duplicate message_id: {message.message_id}")
            stored = replace(message, sequence=len(conversation.messages) + 1)
            try:
                updated = replace(
                    conversation, messages=(*conversation.messages, stored)
                )
            except ValueError as exc:
                # The domain type validates the reply link. A reply that names
                # no earlier question, or answers one twice, must not be stored.
                raise _store_failure(f"message integrity violated: {exc}") from exc
            self._conversations[conversation_id] = updated
            return stored

    def delete(self, conversation_id: str) -> bool:
        with self._write_lock:
            # One `pop`: the conversation and its messages leave together.
            return self._conversations.pop(conversation_id, None) is not None

    # ----------------------------------------------------------------- read

    def get(self, conversation_id: str) -> Conversation | None:
        # Absence is a normal answer, not a failure (see the port docstring).
        return self._conversations.get(conversation_id)

    def list_by_owner(self, owner_id: str) -> tuple[Conversation, ...]:
        # One read of the dict's values: each is an immutable snapshot.
        return tuple(
            conversation
            for conversation in list(self._conversations.values())
            if conversation.owned_by(owner_id)
        )
