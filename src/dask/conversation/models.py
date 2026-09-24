"""Conversation domain model — §6, F-001 / F-002, FR-C02.

    Conversation
    ├─ conversation_id
    ├─ owner_id
    └─ Message[]

Ownership is *logical isolation only*: Phase 1 implements no authentication, so
`owner_id` carries no authenticated trust (§6, FR-C02 Phase 1 제약, NFR-S02).
Nothing here may be read as a security boundary.

§33 Message Persistence Rule (Invariants 21 and 22) is behavioural and belongs
to the Application use case, not to these types: the user message is stored
before AI execution, and the assistant message only once a normal
`AIExecutionResult` exists. A conversation may therefore legitimately end with a
user message that has no assistant reply — a state distinct from
`INSUFFICIENT_EVIDENCE`.

An assistant message names the user message it answers (`reply_to`). Adjacency
cannot stand in for that link: two turns in flight in one conversation store
`U1, U2, A1, A2` (NFR-P03), and pairing neighbours would attach A1 to U2. The
link is what makes a *completed exchange* — the unit F-003 Context Selection
counts (System-Architecture §42.2) — a fact of the stored conversation rather
than a guess about arrival order.

§6 message order is **store order**, carried as `sequence`: the 1-based
position the repository assigns inside its atomic append. It is not derived
from `created_at`. A wall-clock timestamp is read before the append, so two
concurrent turns can stamp T1 < T2 and still be stored B-then-A; ordering on
the timestamp would reject that legitimate interleaving as corruption. Clocks
can also step backwards. `created_at` is therefore recorded as metadata — when
the message was produced — and the ordering invariant is stated on `sequence`,
where the store makes it true by construction (service baseline §2.8).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

__all__ = ["Conversation", "Exchange", "Message", "MessageRole"]


class MessageRole(StrEnum):
    USER = "USER"
    ASSISTANT = "ASSISTANT"


@dataclass(frozen=True, slots=True)
class Message:
    message_id: str
    role: MessageRole
    content: str
    created_at: datetime
    # The `message_id` of the USER message this ASSISTANT message answers.
    # Required on an assistant message and absent on a user message.
    reply_to: str | None = None
    # 1-based position in the conversation, assigned by the repository when the
    # message is appended. `None` only on a message not yet stored.
    sequence: int | None = None

    def __post_init__(self) -> None:
        if not self.message_id.strip() or not self.content.strip():
            raise ValueError("message_id and content must be non-empty")
        if (self.role is MessageRole.ASSISTANT) != (self.reply_to is not None):
            raise ValueError("reply_to is required on an assistant message only")
        if self.sequence is not None and self.sequence < 1:
            raise ValueError("sequence is 1-based")


@dataclass(frozen=True, slots=True)
class Exchange:
    """A user message together with the assistant message that answered it.

    Only a stored assistant message completes an exchange, and §33 stores one
    only for a normal `AIExecutionResult`. A user message whose execution failed
    therefore never appears here — which is what keeps a failed turn out of
    Conversation Context (System-Architecture §42.2).
    """

    user: Message
    assistant: Message


@dataclass(frozen=True, slots=True)
class Conversation:
    conversation_id: str
    owner_id: str
    created_at: datetime
    messages: tuple[Message, ...] = field(default=())

    def __post_init__(self) -> None:
        if not self.conversation_id.strip() or not self.owner_id.strip():
            raise ValueError("conversation_id and owner_id must be non-empty")
        ids = [message.message_id for message in self.messages]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate message_id")
        # §6: message order is part of the contract, so it is kept explicit
        # rather than left to whatever a future store returns. A stored
        # conversation holds exactly positions 1..n, in that order.
        sequences = [message.sequence for message in self.messages]
        if sequences != list(range(1, len(self.messages) + 1)):
            raise ValueError("messages must carry store sequence 1..n in order")
        # `reply_to` must name an earlier user message of this conversation, and
        # a user message is answered at most once.
        seen_users: set[str] = set()
        answered: set[str] = set()
        for message in self.messages:
            if message.role is MessageRole.USER:
                seen_users.add(message.message_id)
                continue
            if message.reply_to not in seen_users:
                raise ValueError("reply_to must name an earlier user message")
            if message.reply_to in answered:
                raise ValueError("a user message is answered at most once")
            answered.add(message.reply_to)

    def owned_by(self, owner_id: str) -> bool:
        """FR-C02 / NFR-S02 logical isolation check."""
        return self.owner_id == owner_id

    def completed_exchanges(self) -> tuple[Exchange, ...]:
        """Every answered user message with its answer, in user-message order.

        Ordered by the position of the user message — the order the questions
        were asked — so the result reads as the conversation did even when two
        answers were stored out of order. Unanswered user messages are left out.
        """
        answers = {
            message.reply_to: message
            for message in self.messages
            if message.role is MessageRole.ASSISTANT
        }
        return tuple(
            Exchange(user=message, assistant=answers[message.message_id])
            for message in self.messages
            if message.role is MessageRole.USER and message.message_id in answers
        )
