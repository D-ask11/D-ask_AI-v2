"""Conversation → AI boundary DTO — §7 / §8.

§7: AI receives `original_query` and conversation context only; it must not see
`conversation_id`, `owner_id`, DB primary keys, ORM models, `created_at` or
pagination. These types therefore live on the AI side of the boundary and
carry no conversation identity — Application builds them (§9 Context Selection).

§8 keeps raw turns and summary apart on purpose: they differ in nature and
trustworthiness, and the Architecture Rule forbids resolving a reference from
`summary` alone.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

__all__ = ["AIInput", "ConversationContext", "Turn", "TurnRole"]


class TurnRole(StrEnum):
    """The two speakers a Phase 1 turn can have (§33 User/Assistant Message)."""

    USER = "USER"
    ASSISTANT = "ASSISTANT"


@dataclass(frozen=True, slots=True)
class Turn:
    """One raw conversation turn (§8)."""

    role: TurnRole
    content: str


@dataclass(frozen=True, slots=True)
class ConversationContext:
    """Selected conversation context (§8).

    `recent_turns` is ordered oldest-first. Which turns are selected is F-003's
    strategy, decided in System-Architecture §42.2 and applied by Application
    (`dask.application.context_selection`); this type only carries the
    outcome. `summary` keeps its §8 place but is not produced in Phase 1.
    """

    recent_turns: tuple[Turn, ...] = ()
    summary: str | None = None

    def __post_init__(self) -> None:
        if self.summary is not None and not self.summary.strip():
            raise ValueError("summary must be null or non-empty")

    @property
    def is_empty(self) -> bool:
        return not self.recent_turns and self.summary is None


@dataclass(frozen=True, slots=True)
class AIInput:
    """What Application hands to AI (§7)."""

    original_query: str
    conversation_context: ConversationContext = field(default_factory=ConversationContext)

    def __post_init__(self) -> None:
        if not self.original_query.strip():
            raise ValueError("original_query must be non-empty")
