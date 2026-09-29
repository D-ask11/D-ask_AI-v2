"""Turn records for conversations a test builds by hand.

A stored `Conversation` pairs every USER message with exactly one `Turn`
(NFR-R03). Tests about ordering, titles or mapping that construct a
conversation directly need consistent turns without caring about them: an
answered question gets a COMPLETED turn, an unanswered one a FAILED turn.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable

from dask.conversation.models import Message, MessageRole, Turn, TurnStatus


def turns_for(messages: Iterable[Message]) -> tuple[Turn, ...]:
    messages = tuple(messages)
    answered = {m.reply_to for m in messages if m.role is MessageRole.ASSISTANT}
    return tuple(
        Turn(
            turn_id=f"turn-{message.message_id}",
            user_message_id=message.message_id,
            status=TurnStatus.COMPLETED if message.message_id in answered else TurnStatus.FAILED,
        )
        for message in messages
        if message.role is MessageRole.USER
    )


def new_turn_id() -> str:
    """A fresh client turn id — what a client sends for each new question."""
    return f"turn_{uuid.uuid4().hex}"
