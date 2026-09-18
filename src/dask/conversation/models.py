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
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

__all__ = ["Conversation", "Message", "MessageRole"]


class MessageRole(StrEnum):
    USER = "USER"
    ASSISTANT = "ASSISTANT"


@dataclass(frozen=True, slots=True)
class Message:
    message_id: str
    role: MessageRole
    content: str
    created_at: datetime

    def __post_init__(self) -> None:
        if not self.message_id.strip() or not self.content.strip():
            raise ValueError("message_id and content must be non-empty")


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
        # rather than left to whatever a future store returns.
        timestamps = [message.created_at for message in self.messages]
        if timestamps != sorted(timestamps):
            raise ValueError("messages must be ordered oldest first")

    def owned_by(self, owner_id: str) -> bool:
        """FR-C02 / NFR-S02 logical isolation check."""
        return self.owner_id == owner_id
