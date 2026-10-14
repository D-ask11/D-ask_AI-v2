"""Text a Conversation store can hold — the input rule behind ADR-016 §9.4 item 2.

PostgreSQL cannot store a NUL character in a `TEXT` value, and a lone UTF-16
surrogate (U+D800–U+DFFF) is not a character that exists in UTF-8 at all. The
in-memory store holds both without complaint, so before M8-5 these inputs worked
on one store and became a 500-class `SystemFailure` on the other.

The rule is applied at the **boundary**, to client-supplied strings that reach
persistence — `X-Owner-Id`, `conversation_id`, `turn_id` and the chat `query`
(`ConversationService._require_*`, `ChatUseCase.ask`, `ChatRequest`) — and is
therefore the same for every store. It is a request error (`INVALID_REQUEST`,
400, `api-specification.md` §7.4), not a domain-model rule: `Message` and
`Conversation` are unchanged, and an assistant answer or a citation excerpt that
somehow contains such a character is not rewritten here — see the "known
differences" in ADR-016 §10.

Nothing is stripped or replaced. Silently removing a character would store text
the user did not send, which is a different fault from refusing it.
"""

from __future__ import annotations

import re

__all__ = ["UNSTORABLE_TEXT_MESSAGE", "has_unstorable_character"]

_UNSTORABLE = re.compile("[\x00\ud800-\udfff]")

# User-facing (NFR-U03): says what to change, names no field value and no store.
UNSTORABLE_TEXT_MESSAGE = "요청에 사용할 수 없는 제어 문자 또는 잘못된 유니코드 문자가 포함되어 있습니다."


def has_unstorable_character(value: str) -> bool:
    """True when `value` holds a NUL or a lone surrogate."""
    return _UNSTORABLE.search(value) is not None
