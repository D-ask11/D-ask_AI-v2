"""Conversation-level Request Errors — §31, FR-C02 / NFR-S02.

Both errors below are **Request Errors** in the §31 sense: the caller asked for
something that is not theirs or does not exist. Neither is a new fourth failure
kind, and neither is a System Failure — the store answered correctly, the
request was simply not satisfiable.

They exist as distinct types rather than as one `RequestError` with a string
because the API layer has to tell them apart: `api-specification.md` §7 gives
them different external codes and different HTTP statuses, and a transport layer
must not have to parse a message to decide that.

What they deliberately do **not** carry into `message`: the owner id, the stored
owner id, or anything about what the conversation contains (NFR-U03). The
`conversation_id` is kept as an attribute so the operator log can name it (§32,
NFR-O02) without the response body doing so.
"""

from __future__ import annotations

from dask.errors import RequestError

__all__ = ["ConversationAccessDenied", "ConversationNotFound"]


class ConversationNotFound(RequestError):
    """The requested `conversation_id` does not exist."""

    def __init__(self, conversation_id: str) -> None:
        super().__init__("Conversation을 찾을 수 없습니다.")
        self.conversation_id = conversation_id


class ConversationAccessDenied(RequestError):
    """The conversation exists but belongs to a different `owner_id`.

    FR-C02 / NFR-S02 logical isolation. Phase 1 implements no authentication, so
    this is **not** an authorization decision about a verified identity; it is
    the refusal NFR-S02's Acceptance Criteria asks for when the requesting
    identifier does not match the stored one.
    """

    def __init__(self, conversation_id: str) -> None:
        super().__init__("해당 Conversation에 접근할 수 없습니다.")
        self.conversation_id = conversation_id
