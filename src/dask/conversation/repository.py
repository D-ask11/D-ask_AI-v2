"""ConversationRepositoryPort — §18 / §19.

The port Conversation persistence sits behind. §42 leaves the Relational
Database open and ADR-003 §2.2 warns that choosing Postgres couples the
search-store decision, so the Conversation domain has to work before a storage
technology is picked. That is what this port is for: the decision becomes a
Composition Root change rather than a rewrite.

Read and write are **not** split the way `SearchPort` / `SearchIndexPort` are.
§18 splits those because "사용 주체와 변경 이유가 다르다" — Knowledge writes,
AI Retrieval reads. Conversation storage and lookup are used by the same use
case, by the same caller, and change for the same reason, so the same split
would be a shape copied without its justification.

Failure attribution (§31 / §32): a store fault is
`SystemFailure(FailedComponent.DATABASE, ...)`. "Not found" is **not** a store
fault — it is a normal answer, returned as `None`, and turning it into an
exception here would let a working store look broken. Deciding what absence
means is `ConversationService`'s job.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from dask.conversation.models import Conversation, Message

__all__ = ["ConversationRepositoryPort"]


@runtime_checkable
class ConversationRepositoryPort(Protocol):
    def create(self, conversation: Conversation) -> None:
        """Persist a new conversation.

        An already-present `conversation_id` is a store-level integrity
        violation, not a caller error: ids are server-generated, so a collision
        means the generator or the store is wrong. Implementations raise
        `SystemFailure(FailedComponent.DATABASE, ...)`.
        """
        ...

    def get(self, conversation_id: str) -> Conversation | None:
        """Return the conversation, or `None` if there is none with that id.

        Ownership is **not** filtered here. §6 gives Conversation the ownership
        concept, and the service applies it — a repository that silently hid
        other owners' rows would make "does not exist" and "is not yours"
        indistinguishable, which `api-specification.md` §7 requires to be two
        different answers.
        """
        ...

    def append_message(self, conversation_id: str, message: Message) -> None:
        """Append one message to an existing conversation (§6 message ordering).

        Appending rather than saving a whole `Conversation` is deliberate: the
        domain object is frozen, so a read-modify-write would race two concurrent
        turns against each other and silently drop one (NFR-P03).
        """
        ...
