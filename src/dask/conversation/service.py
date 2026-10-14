"""Conversation use-case operations — §6, F-001 / F-002, FR-C02.

    create(owner_id)                       → Conversation      (F-001)
    get_owned(conversation_id, owner_id)   → Conversation      (FR-C02)
    list_owned(owner_id)                   → Conversation[]    (F-001, FR-C02)
    delete_owned(conversation_id, owner_id)                    (F-001, FR-C02)
    begin_turn / complete_turn / fail_turn                     (§33, NFR-R03)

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

from dask.conversation.errors import (
    ConversationAccessDenied,
    ConversationNotFound,
    TurnIdConflict,
    TurnInProgress,
)
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Message,
    MessageRole,
    TurnClaim,
)
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.text import UNSTORABLE_TEXT_MESSAGE, has_unstorable_character
from dask.errors import RequestError

__all__ = [
    "CLAIM_TOKEN_PREFIX",
    "CONVERSATION_ID_PREFIX",
    "MESSAGE_ID_PREFIX",
    "ConversationService",
]

# Prefixed rather than bare UUIDs so that an id in a log line or a bug report
# says what kind of thing it identifies. The prefix is part of the value, not a
# parsed field — nothing derives meaning from it.
CONVERSATION_ID_PREFIX = "conv_"
MESSAGE_ID_PREFIX = "msg_"
# NFR-R03 execution ownership. Internal only: never a client value, never in a
# response or a log line.
CLAIM_TOKEN_PREFIX = "claim_"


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

    # ------------------------------------------------- §33 / NFR-R03 turns

    def new_claim_token(self) -> str:
        """A fresh execution-attempt identity for `begin_turn` (NFR-R03).

        Minted by the caller *before* it claims, so that an attempt whose
        `begin_turn` raised still knows the token its claim would carry and can
        release exactly that claim with `fail_turn`.
        """
        return self._id_factory(CLAIM_TOKEN_PREFIX)

    def begin_turn(
        self, conversation_id: str, turn_id: str, query: str, *, claim_token: str
    ) -> TurnClaim:
        """Claim the logical request `turn_id` for `query` as `claim_token` (NFR-R03).

        Returns a claim the caller may act on:

            STARTED    the question was stored now; run the AI
            RESUMED    the earlier question of a FAILED turn is reused; run the AI
            COMPLETED  already answered; replay `claim.answer`, run nothing

        Raises `TurnInProgress` when another request holds the turn, and
        `TurnIdConflict` when `turn_id` already names a different query — in
        both cases nothing is stored. `ConversationNotFound` when the
        conversation is gone.
        """
        requested_turn = _require_turn_id(turn_id)
        claim = self._repository.begin_turn(
            conversation_id,
            requested_turn,
            Message(
                message_id=self._id_factory(MESSAGE_ID_PREFIX),
                role=MessageRole.USER,
                content=query,
                created_at=self._clock(),
            ),
            claim_token,
        )
        if claim is None:
            # Deleted after this use case looked it up. The caller is told what
            # it would be told had it arrived a moment later.
            raise ConversationNotFound(conversation_id)
        if claim.outcome is ClaimOutcome.CONFLICT:
            raise TurnIdConflict(conversation_id, requested_turn)
        if claim.outcome is ClaimOutcome.IN_PROGRESS:
            raise TurnInProgress(conversation_id, requested_turn)
        return claim

    def complete_turn(
        self,
        conversation_id: str,
        turn_id: str,
        content: str,
        *,
        reply_to: str,
        result: AssistantResult,
        claim_token: str,
    ) -> Message:
        """Store the answer with what it returned and complete the turn (§33).

        The answer text and its `AssistantResult` go into the store as one
        message, and the turn becomes COMPLETED, in one atomic write — never as
        separate writes, since a failure between them would leave a
        `GROUNDED_ANSWER` in history with no source (§30), or an answered turn
        that a retry would run again. The result is kept as given; this module
        does not interpret it (§6). Only the attempt holding `claim_token` can
        complete the turn (`TurnClaimLost` otherwise, nothing written).
        """
        stored = self._repository.complete_turn(
            conversation_id,
            turn_id,
            Message(
                message_id=self._id_factory(MESSAGE_ID_PREFIX),
                role=MessageRole.ASSISTANT,
                content=content,
                created_at=self._clock(),
                reply_to=reply_to,
                result=result,
            ),
            claim_token,
        )
        if stored is None:
            raise ConversationNotFound(conversation_id)
        return stored

    def fail_turn(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        """Release the claim `claim_token` holds: PROCESSING → FAILED, else nothing.

        Safe for an attempt that does not know whether it obtained the claim:
        another attempt's claim, a completed turn and a deleted conversation
        are all left as they are. The question stays (§33); a retry with the
        same `turn_id` reuses it.
        """
        self._repository.fail_turn(conversation_id, turn_id, claim_token)


def _require_owner_id(owner_id: str) -> str:
    # NFR-S01: external input is refused at the boundary. An empty owner id is
    # not "no owner" — `Conversation` rejects it outright — so it is caught here
    # with a message a caller can act on rather than as a bare ValueError.
    if not isinstance(owner_id, str) or not owner_id.strip():
        raise RequestError("owner 식별자가 필요합니다.")
    return _require_storable(owner_id)


def _require_conversation_id(conversation_id: str) -> str:
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        raise RequestError("conversation_id가 필요합니다.")
    return _require_storable(conversation_id)


def _require_turn_id(turn_id: str) -> str:
    if not isinstance(turn_id, str) or not turn_id.strip():
        raise RequestError("turn_id가 필요합니다.")
    return _require_storable(turn_id)


def _require_storable(value: str) -> str:
    # ADR-016 §9.4: a NUL or lone surrogate cannot be stored by PostgreSQL. Refused
    # for every store so the contract does not depend on which one is configured.
    # Server-generated ids never contain either, so this can only reject a caller.
    if has_unstorable_character(value):
        raise RequestError(UNSTORABLE_TEXT_MESSAGE)
    return value
