"""Conversation use-case operations — §6, F-001 / F-002, FR-C02.

    create(owner_id)                       → Conversation      (F-001)
    get_owned(conversation_id, owner_id)   → Conversation      (FR-C02)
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

    # ------------------------------------------------------------- §33

    def record_user_message(self, conversation_id: str, content: str) -> Message:
        return self._append(conversation_id, MessageRole.USER, content)

    def record_assistant_message(self, conversation_id: str, content: str) -> Message:
        return self._append(conversation_id, MessageRole.ASSISTANT, content)

    def _append(self, conversation_id: str, role: MessageRole, content: str) -> Message:
        message = Message(
            message_id=self._id_factory(MESSAGE_ID_PREFIX),
            role=role,
            content=content,
            created_at=self._clock(),
        )
        self._repository.append_message(conversation_id, message)
        return message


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
