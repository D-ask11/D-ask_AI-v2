"""Context Selection — System-Architecture §9, F-003, decided in §42.2.

    Conversation (stored, before the current question) → ConversationContext

§9 splits Context Selection ("what conversation information does AI get?") from
Context Interpretation ("how does retrieval use it?"). This module is the first
half and nothing else: it decides *which* turns cross the §7 boundary, never
whether they are relevant — that is `dask.ai.retrieval.contextualization`.

The strategy is the one §42.2 records:

    the most recent `max_exchanges` completed exchanges,
    raw User/Assistant text, oldest first, no summary

Four properties hold:

  - The current question is never in the context, and neither is any
    question stored after it. The caller passes a conversation read *after*
    the current User Message was stored — so turns that completed meanwhile
    are seen — together with that message, and only exchanges whose question
    precedes it in store order (`sequence`) are eligible.
  - A failed turn is never in the context. An exchange needs a stored assistant
    message, and §33 stores one only for a normal `AIExecutionResult`.
  - Another owner's turns are never in the context. The caller passes a
    conversation that already passed `ConversationService.get_owned`.
  - No identity crosses. A `Turn` has a role and content only (§7): no
    `conversation_id`, `owner_id`, `message_id` or `created_at`.
"""

from __future__ import annotations

from dask.ai.input import ConversationContext, Turn, TurnRole
from dask.conversation.models import Conversation, Message

__all__ = ["select_conversation_context"]


def select_conversation_context(
    conversation: Conversation, *, max_exchanges: int, asked_before: Message
) -> ConversationContext:
    """The §42.2 selection over the exchanges asked before `asked_before`."""
    if max_exchanges < 1:
        # Zero would switch F-003 off by configuration; §42.2 does not offer
        # that, so it is refused rather than honoured.
        raise ValueError("max_exchanges must be positive")
    if asked_before.sequence is None:
        # An unstored message has no position to bound the selection with.
        raise ValueError("asked_before must be a stored message")
    eligible = tuple(
        exchange
        for exchange in conversation.completed_exchanges()
        if exchange.user.sequence < asked_before.sequence
    )
    selected = eligible[-max_exchanges:]
    return ConversationContext(
        recent_turns=tuple(
            turn
            for exchange in selected
            for turn in (
                Turn(TurnRole.USER, exchange.user.content),
                Turn(TurnRole.ASSISTANT, exchange.assistant.content),
            )
        )
    )
