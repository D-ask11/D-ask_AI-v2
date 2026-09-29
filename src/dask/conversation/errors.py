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

from dask.errors import DaskError, RequestError

__all__ = [
    "ConversationAccessDenied",
    "ConversationNotFound",
    "TurnClaimLost",
    "TurnIdConflict",
    "TurnInProgress",
]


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


class TurnInProgress(RequestError):
    """Another request is producing the answer for this `turn_id` (NFR-R03).

    Not a failure of anything: the same logical request is already running, and
    running the AI a second time is exactly what idempotency forbids. The
    caller retries the same `turn_id` later and gets the stored answer.
    """

    def __init__(self, conversation_id: str, turn_id: str) -> None:
        super().__init__("같은 요청을 처리하고 있습니다. 잠시 후 같은 turn_id로 다시 시도해 주세요.")
        self.conversation_id = conversation_id
        self.turn_id = turn_id


class TurnIdConflict(RequestError):
    """The `turn_id` already names a different query in this conversation.

    A `turn_id` binds one query for good (`api-specification.md` §4.3). Reusing
    it for another question is a caller error — a new question needs a new
    `turn_id` — and nothing is stored or run for it.
    """

    def __init__(self, conversation_id: str, turn_id: str) -> None:
        super().__init__("이 turn_id는 이미 다른 질문에 사용되었습니다. 새 질문에는 새 turn_id를 사용해 주세요.")
        self.conversation_id = conversation_id
        self.turn_id = turn_id


class TurnClaimLost(DaskError):
    """This execution attempt does not hold the turn it tried to finish.

    Completing a turn requires the `claim_token` it was claimed with. A stale
    attempt is refused and changes nothing; the turn stays with its current
    claimant, or completed. Not reachable through the Chat use case today — an
    attempt releases its claim only when it stops — so it surfaces as an
    internal error if it ever is.
    """
