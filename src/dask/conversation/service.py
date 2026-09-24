"""Conversation use-case operations — §6, F-001 / F-002, FR-C02.

    create(owner_id)                       → Conversation      (F-001)
    get_owned(conversation_id, owner_id)   → Conversation      (FR-C02)
    list_owned(owner_id)                   → Conversation[]    (F-001, FR-C02)
    delete_owned(conversation_id, owner_id)                    (F-001, FR-C02)
    record_user_message / record_assistant_message              (§33)

This is the only place the ownership rule is applied, and the only place a
`conversation_id` or a `message_id` is minted. Both matter for the same reason:
a rule or an identifier format that exists in two places will eventually differ
in one of them.

§6 keeps this module ignorant of retrieval, embedding, vector search, LLM,
prompt, citation and evidence sufficiency. Nothing here imports `dask.ai`.

§33 Message Persistence Rule is **not** implemented here. This module offers the
two storage operations; the order in which they happen, and the rule that an
assistant message is only stored once a normal `AIExecutionResult` exists
(Invariants 21 and 22), belong to the Application use case that sequences them.
Putting the ordering here would hide it inside a method nobody reads while §33
describes it as a visible flow.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from dask.conversation.errors import ConversationAccessDenied, ConversationNotFound
from dask.conversation.models import Conversation, Message, MessageRole
from dask.conversation.repository import ConversationRepositoryPort
from dask.errors import RequestError

__all__ = ["CONVERSATION_ID_PREFIX", "MESSAGE_ID_PREFIX", "ConversationService"]

# Prefixed rather than bare UUIDs so that an id in a log line or a bug report
# says what kind of thing it identifies. The prefix is part of the value, not a
# parsed field — nothing derives meaning from it.
CONVERSATION_ID_PREFIX = "conv_"
MESSAGE_ID_PREFIX = "msg_"


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_id(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex}"


class ConversationService:
    """Conversation creation, lookup and message storage (§6)."""

    def __init__(
        self,
        repository: ConversationRepositoryPort,
        *,
        clock: Callable[[], datetime] = _utc_now,
        id_factory: Callable[[str], str] = _new_id,
    ) -> None:
        # `clock` and `id_factory` are injectable so a test can make a whole
        # conversation reproducible. They are not configuration: no `Settings`
        # field selects them, because a deployment has no reason to change how
        # time is read or how an id is generated.
        self._repository = repository
        self._clock = clock
        self._id_factory = id_factory

    # ------------------------------------------------------------ F-001

    def create(self, owner_id: str) -> Conversation:
        """Create a conversation owned by `owner_id` (F-001, FR-C02)."""
        conversation = Conversation(
            conversation_id=self._id_factory(CONVERSATION_ID_PREFIX),
            owner_id=_require_owner_id(owner_id),
            created_at=self._clock(),
        )
        self._repository.create(conversation)
        return conversation

    # ------------------------------------------------------------ FR-C02

    def get_owned(self, conversation_id: str, owner_id: str) -> Conversation:
        """Look up a conversation and apply the FR-C02 ownership rule.

        The two failures stay distinct on purpose. `api-specification.md` §7
        gives them different codes because they ask the caller to do different
        things, and collapsing them here would make that impossible to recover
        later.
        """
        owner = _require_owner_id(owner_id)
        requested = _require_conversation_id(conversation_id)
        conversation = self._repository.get(requested)
        if conversation is None:
            raise ConversationNotFound(requested)
        if not conversation.owned_by(owner):
            # NFR-S02: Phase 1 ownership is logical isolation, so this refusal
            # is not an authenticated authorization decision. It is still the
            # refusal NFR-S02's AC requires.
            raise ConversationAccessDenied(requested)
        return conversation

    def list_owned(self, owner_id: str) -> tuple[Conversation, ...]:
        """The owner's conversations, newest first (`api-specification.md` §4.6).

        The order is fixed here rather than left to the store: `created_at`
        descending, then `conversation_id` ascending so that two conversations
        created in the same instant still list the same way every time.
        """
        owner = _require_owner_id(owner_id)
        by_id = sorted(
            self._repository.list_by_owner(owner),
            key=lambda conversation: conversation.conversation_id,
        )
        # Stable sort: equal timestamps keep the ascending id order above.
        return tuple(
            sorted(by_id, key=lambda conversation: conversation.created_at, reverse=True)
        )

    def delete_owned(self, conversation_id: str, owner_id: str) -> None:
        """Delete a conversation and its messages (`api-specification.md` §4.7).

        The ownership rule is the one `get_owned` applies, so an unknown id and
        a foreign one stay distinguishable. Deletion is permanent: a deleted
        conversation is afterwards indistinguishable from one that never
        existed, so deleting it again is `ConversationNotFound`, not a success.
        """
        conversation = self.get_owned(conversation_id, owner_id)
        if not self._repository.delete(conversation.conversation_id):
            # A concurrent delete won the race; the outcome for this caller is
            # the one a second, sequential delete would get.
            raise ConversationNotFound(conversation.conversation_id)

    # ------------------------------------------------------------- §33

    def record_user_message(self, conversation_id: str, content: str) -> Message:
        return self._append(
            conversation_id,
            Message(
                message_id=self._id_factory(MESSAGE_ID_PREFIX),
                role=MessageRole.USER,
                content=content,
                created_at=self._clock(),
            ),
        )

    def record_assistant_message(
        self, conversation_id: str, content: str, *, reply_to: str
    ) -> Message:
        """Store the answer to the user message `reply_to` (§33, Invariant 22)."""
        return self._append(
            conversation_id,
            Message(
                message_id=self._id_factory(MESSAGE_ID_PREFIX),
                role=MessageRole.ASSISTANT,
                content=content,
                created_at=self._clock(),
                reply_to=reply_to,
            ),
        )

    def _append(self, conversation_id: str, message: Message) -> Message:
        # `created_at` above is when the message was produced; where it sits in
        # the conversation is decided by the store, atomically (§6, models.py).
        stored = self._repository.append_message(conversation_id, message)
        if stored is None:
            # Deleted after this use case looked it up. The caller is told what
            # it would be told had it arrived a moment later.
            raise ConversationNotFound(conversation_id)
        return stored


def _require_owner_id(owner_id: str) -> str:
    # NFR-S01: external input is refused at the boundary. An empty owner id is
    # not "no owner" — `Conversation` rejects it outright — so it is caught here
    # with a message a caller can act on rather than as a bare ValueError.
    if not isinstance(owner_id, str) or not owner_id.strip():
        raise RequestError("owner 식별자가 필요합니다.")
    return owner_id


def _require_conversation_id(conversation_id: str) -> str:
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        raise RequestError("conversation_id가 필요합니다.")
    return conversation_id
