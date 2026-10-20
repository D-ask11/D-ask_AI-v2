"""Conversation domain model — §6, F-001 / F-002, FR-C02, NFR-R03.

    Conversation
    ├─ conversation_id
    ├─ owner_id
    ├─ Message[]
    └─ Turn[]          one per USER message — the logical request that asked it

Ownership is *logical isolation only*: Phase 1 implements no authentication, so
`owner_id` carries no authenticated trust (§6, FR-C02 Phase 1 제약, NFR-S02).
Nothing here may be read as a security boundary.

§33 Message Persistence Rule (Invariants 21 and 22) is behavioural and belongs
to the Application use case, not to these types: the user message is stored
before AI execution, and the assistant message only once a normal
`AIExecutionResult` exists. A conversation may therefore legitimately hold a
user message that has no assistant reply — a state distinct from
`INSUFFICIENT_EVIDENCE`.

An assistant message names the user message it answers (`reply_to`). Adjacency
cannot stand in for that link: two turns in flight in one conversation store
`U1, U2, A1, A2` (NFR-P03), and pairing neighbours would attach A1 to U2. The
link is what makes a *completed exchange* — the unit F-003 Context Selection
counts (System-Architecture §42.2) — a fact of the stored conversation rather
than a guess about arrival order.

§6 message order is **store order**, carried as `sequence`: the 1-based
position assigned inside the store's atomic write. It is not derived from
`created_at`. A wall-clock timestamp is read before the write, so two
concurrent turns can stamp T1 < T2 and still be stored B-then-A; ordering on
the timestamp would reject that legitimate interleaving as corruption. Clocks
can also step backwards. `created_at` is therefore recorded as metadata — when
the message was produced — and the ordering invariant is stated on `sequence`.

An assistant message also keeps the result it returned (`AssistantResult`,
§6 / §26 / §33). That is a transport-independent historical record — what the
user was given — and this module stores it without interpreting it. It is not a
view into retrieval: it holds no score, ranking state, vector-store detail,
execution-scoped id, chunk/document identifier or display formatting. Building
it is Application's job; its external meaning is `api-specification.md` §6's.

Turns (NFR-R03, `api-specification.md` §4.3). A `Turn` is one logical Chat
request, named by the client's `turn_id` and unique within the conversation. It
binds that id to exactly one USER message — so to one query — and records
whether the answer is being produced (`PROCESSING`), could not be produced
(`FAILED`) or was stored (`COMPLETED`). The transitions are the methods
`claim_turn`, `complete_turn` and `fail_turn` below: pure functions from one
conversation to the next. A store applies each one as a single atomic write, so
the rules live here once and every store gets the same ones.

Claim ownership. A PROCESSING turn records the `claim_token` of the execution
attempt that claimed it, and only a call presenting that token can complete or
fail it. The token is minted by the caller *before* it asks for the claim, so
an attempt that cannot tell whether its claim was published — the store wrote
it and then the call raised — still knows the token it would own, and can
release exactly its own claim without touching anyone else's. It is an
internal execution identity: never a client value, never in the API.

Every value here is deeply immutable. Collections are canonicalized to tuples
when a value is built, so a caller that later mutates the list it passed in
cannot change a stored conversation or a stored result.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum

from dask.conversation.errors import TurnClaimLost
from dask.conversation.structured import StructuredResult

__all__ = [
    "TITLE_MAX_CODE_POINTS",
    "AssistantResult",
    "ClaimOutcome",
    "Conversation",
    "Exchange",
    "Message",
    "MessageRole",
    "ResultSource",
    "ResultType",
    "StructuredResult",
    "Turn",
    "TurnClaim",
    "TurnStatus",
]

# `api-specification.md` §4.9. Part of what the title *is*, not a display
# truncation: every consumer reads the same bounded value from here.
TITLE_MAX_CODE_POINTS = 40


def _frozen_tuple(owner: object, name: str, value: Iterable[object], kind: type) -> None:
    """Replace a collection field with a tuple copy whose items are all `kind`.

    Accepting any iterable and copying it is the defensive copy: the stored
    value no longer shares a mutable object with the caller. A string is an
    iterable too, and is refused rather than exploded into characters.
    """
    if isinstance(value, (str, bytes)):
        raise TypeError(f"{name} must be a collection of {kind.__name__}")
    items = tuple(value)
    for item in items:
        if not isinstance(item, kind):
            raise TypeError(f"{name} must contain only {kind.__name__}")
    object.__setattr__(owner, name, items)


def _require_str(owner: object, *names: str) -> None:
    for name in names:
        value = getattr(owner, name)
        if not isinstance(value, str):
            raise TypeError(f"{name} must be a str")
        if not value.strip():
            raise ValueError(f"{name} must be non-empty")


def _require_optional_str(owner: object, *names: str) -> None:
    for name in names:
        if getattr(owner, name) is not None:
            _require_str(owner, name)


def _require_instant(owner: object, name: str) -> None:
    """A timezone-aware `datetime` — immutable, and carrying the offset the
    external contract publishes (`api-specification.md` §4.1)."""
    value = getattr(owner, name)
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime")
    if value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")


def _require_enum(owner: object, name: str, kind: type) -> None:
    if not isinstance(getattr(owner, name), kind):
        raise TypeError(f"{name} must be a {kind.__name__}")


def _require_position(value: object, name: str) -> None:
    # `bool` is an `int`; a position of `True` is a bug, not position 1.
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an int")
    if value < 1:
        raise ValueError(f"{name} is 1-based")


class MessageRole(StrEnum):
    USER = "USER"
    ASSISTANT = "ASSISTANT"


class ResultType(StrEnum):
    """The result types, as this module records them (§30 and the structured lookup).

    `STRUCTURED_ANSWER` is not a §30 AI result: it records an answer read from
    structured data rather than retrieved from documents. It is stored and
    restored here; nothing in the AI pipeline produces it.

    Its own vocabulary rather than an import of `dask.ai`'s `ResponseType`: §6
    keeps Conversation ignorant of AI, and a stored historical fact must not
    change meaning because an AI enum was renamed. Application translates.
    """

    GROUNDED_ANSWER = "GROUNDED_ANSWER"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"
    STRUCTURED_ANSWER = "STRUCTURED_ANSWER"


class TurnStatus(StrEnum):
    """Where one logical Chat request stands (NFR-R03)."""

    PROCESSING = "PROCESSING"
    FAILED = "FAILED"
    COMPLETED = "COMPLETED"


@dataclass(frozen=True, slots=True)
class ResultSource:
    """One source the user was shown with an answer (§26 semantics, stored as given).

    `page` is the user-facing location — a PDF's physical page, 1-based — or
    `None` when no user-facing location is known. It is a number, never a
    formatted label. `evidence_text` is the cited evidence's source-derived text,
    verbatim: normalizing it for display is the API mapper's job, so it is not
    done here.

    Every field is an immutable scalar and its type is checked at runtime: a
    frozen dataclass does not enforce its annotations, and a list smuggled into
    a `str` field would make the "immutable" snapshot mutable again.
    """

    title: str
    source_name: str
    source_type: str
    source_uri: str | None
    page: int | None
    evidence_text: str

    def __post_init__(self) -> None:
        _require_str(self, "title", "source_name", "source_type", "evidence_text")
        if self.source_uri is not None and not isinstance(self.source_uri, str):
            raise TypeError("source_uri must be a string or None")
        if self.page is not None:
            _require_position(self.page, "page")


@dataclass(frozen=True, slots=True)
class AssistantResult:
    """The immutable result an assistant message returned (§6, §33).

    `sources` is in presentation order. Any iterable of `ResultSource` is
    accepted and copied into a tuple. The cardinality is checked here as well as
    in the AI's `ResponseResult`, because this is the copy that outlives the
    execution: a history that restored a `GROUNDED_ANSWER` with no source
    would break the rule where nothing else would notice.

        GROUNDED_ANSWER        sources >= 1   structured absent
        INSUFFICIENT_EVIDENCE  sources = 0    structured absent
        STRUCTURED_ANSWER      sources = 0    structured present

    A structured answer names its provenance in `structured`, never as a
    `ResultSource`: it was not retrieved from a document, and a source standing
    in for a non-document would be a citation of something that does not exist.

    `result_type` must be a `ResultType`. A plain string is refused rather than
    coerced: `"GROUNDED_ANSWER" is ResultType.GROUNDED_ANSWER` is false, so a
    string would silently skip the cardinality check below.
    """

    result_type: ResultType
    sources: tuple[ResultSource, ...] = ()
    structured: StructuredResult | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.result_type, ResultType):
            raise TypeError("result_type must be a ResultType")
        _frozen_tuple(self, "sources", self.sources, ResultSource)
        if self.structured is not None and not isinstance(self.structured, StructuredResult):
            raise TypeError("structured must be a StructuredResult or None")
        if self.result_type is ResultType.GROUNDED_ANSWER and not self.sources:
            raise ValueError("GROUNDED_ANSWER must keep at least one source")
        if self.result_type is ResultType.INSUFFICIENT_EVIDENCE and self.sources:
            raise ValueError("INSUFFICIENT_EVIDENCE keeps no sources")
        if self.result_type is ResultType.STRUCTURED_ANSWER:
            if self.sources:
                raise ValueError("STRUCTURED_ANSWER keeps no sources")
            if self.structured is None:
                raise ValueError("STRUCTURED_ANSWER must keep its structured result")
        elif self.structured is not None:
            raise ValueError(f"{self.result_type.value} keeps no structured result")


@dataclass(frozen=True, slots=True)
class Message:
    message_id: str
    role: MessageRole
    content: str
    created_at: datetime
    # The `message_id` of the USER message this ASSISTANT message answers.
    # Required on an assistant message and absent on a user message.
    reply_to: str | None = None
    # 1-based position in the conversation, assigned when the message is
    # stored. `None` only on a message not yet stored.
    sequence: int | None = None
    # What an ASSISTANT message returned. Required on an assistant message and
    # absent on a user message, for the reason `reply_to` is: an assistant
    # message without it could not be restored as the user saw it.
    result: AssistantResult | None = None

    def __post_init__(self) -> None:
        # Annotations are not enforced by a dataclass. Every field is checked
        # to be the immutable type it claims, so a stored message cannot share
        # a mutable object with whoever built it.
        _require_str(self, "message_id", "content")
        _require_enum(self, "role", MessageRole)
        _require_instant(self, "created_at")
        _require_optional_str(self, "reply_to")
        if self.sequence is not None:
            _require_position(self.sequence, "sequence")
        if self.result is not None and not isinstance(self.result, AssistantResult):
            raise TypeError("result must be an AssistantResult")
        if (self.role is MessageRole.ASSISTANT) != (self.reply_to is not None):
            raise ValueError("reply_to is required on an assistant message only")
        if (self.role is MessageRole.ASSISTANT) != (self.result is not None):
            raise ValueError("result is required on an assistant message only")


@dataclass(frozen=True, slots=True)
class Turn:
    """One logical Chat request (NFR-R03): a client `turn_id` bound to one question.

    The query the turn is bound to is its question's content. `claim_token`
    names the execution attempt that holds a PROCESSING turn; a turn in any
    other state is held by no one.
    """

    turn_id: str
    user_message_id: str
    status: TurnStatus
    claim_token: str | None = None

    def __post_init__(self) -> None:
        _require_str(self, "turn_id", "user_message_id")
        _require_enum(self, "status", TurnStatus)
        _require_optional_str(self, "claim_token")
        if (self.status is TurnStatus.PROCESSING) != (self.claim_token is not None):
            raise ValueError("a turn has a claim token exactly while it is PROCESSING")

    def held_by(self, claim_token: str) -> bool:
        return self.status is TurnStatus.PROCESSING and self.claim_token == claim_token


class ClaimOutcome(StrEnum):
    """What `claim_turn` found, and therefore what the caller may do next."""

    STARTED = "STARTED"          # new turn; question stored; caller runs the AI
    RESUMED = "RESUMED"          # FAILED turn re-claimed; caller runs the AI again
    IN_PROGRESS = "IN_PROGRESS"  # another request holds it; caller must not run the AI
    COMPLETED = "COMPLETED"      # answered already; caller replays `answer`
    CONFLICT = "CONFLICT"        # same turn_id, different query; nothing may happen


@dataclass(frozen=True, slots=True)
class TurnClaim:
    """The result of claiming a turn. `answer` is set only for COMPLETED."""

    outcome: ClaimOutcome
    user_message: Message
    answer: Message | None = None

    @property
    def may_execute(self) -> bool:
        return self.outcome in (ClaimOutcome.STARTED, ClaimOutcome.RESUMED)


@dataclass(frozen=True, slots=True)
class Exchange:
    """A user message together with the assistant message that answered it.

    Only a stored assistant message completes an exchange, and §33 stores one
    only for a normal `AIExecutionResult`. A user message whose execution failed
    therefore never appears here — which is what keeps a failed turn out of
    Conversation Context (System-Architecture §42.2). Once a retry of that turn
    stores its answer, the same question and that answer form an exchange like
    any other.
    """

    user: Message
    assistant: Message


@dataclass(frozen=True, slots=True)
class Conversation:
    conversation_id: str
    owner_id: str
    created_at: datetime
    messages: tuple[Message, ...] = field(default=())
    turns: tuple[Turn, ...] = field(default=())

    def __post_init__(self) -> None:
        _require_str(self, "conversation_id", "owner_id")
        _require_instant(self, "created_at")
        _frozen_tuple(self, "messages", self.messages, Message)
        _frozen_tuple(self, "turns", self.turns, Turn)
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
        # NFR-R03: every question belongs to exactly one turn and every turn to
        # exactly one question; a turn is COMPLETED exactly when its question
        # has an answer.
        turn_ids = [turn.turn_id for turn in self.turns]
        if len(set(turn_ids)) != len(turn_ids):
            raise ValueError("duplicate turn_id")
        asked = [turn.user_message_id for turn in self.turns]
        if len(set(asked)) != len(asked) or set(asked) != seen_users:
            raise ValueError("every user message belongs to exactly one turn")
        for turn in self.turns:
            if (turn.status is TurnStatus.COMPLETED) != (turn.user_message_id in answered):
                raise ValueError("a turn is COMPLETED exactly when its question is answered")

    def owned_by(self, owner_id: str) -> bool:
        """FR-C02 / NFR-S02 logical isolation check."""
        return self.owner_id == owner_id

    @property
    def title(self) -> str | None:
        """The conversation's title (`api-specification.md` §4.9), or `None`.

        Derived, never stored: the first USER message by store order, whitespace
        runs folded to one space, trimmed, cut to `TITLE_MAX_CODE_POINTS`.
        Messages are immutable and a conversation is deleted whole, so once a
        first question exists the title can never change. No model call is
        involved. A USER message is stored even when the AI execution then
        fails (§33), so such a conversation still has a title.

        It lives here, not in a transport mapper, because it is a property of
        the conversation: any consumer — API, log, export — must read the same
        value. Shortening it further for a narrow UI is presentation.
        """
        for message in self.messages:
            if message.role is MessageRole.USER:
                # `str.split()` folds every Unicode whitespace run, the same
                # definition `Message` uses to reject a blank content — so the
                # result is never empty.
                return " ".join(message.content.split())[:TITLE_MAX_CODE_POINTS]
        return None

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

    # ------------------------------------------------------------ NFR-R03

    def turn(self, turn_id: str) -> Turn | None:
        return next((turn for turn in self.turns if turn.turn_id == turn_id), None)

    def _message(self, message_id: str) -> Message:
        return next(message for message in self.messages if message.message_id == message_id)

    def _answer_to(self, user_message_id: str) -> Message:
        return next(
            message
            for message in self.messages
            if message.role is MessageRole.ASSISTANT and message.reply_to == user_message_id
        )

    def _with_turn(
        self, turn_id: str, status: TurnStatus, claim_token: str | None = None
    ) -> tuple[Turn, ...]:
        return tuple(
            replace(turn, status=status, claim_token=claim_token)
            if turn.turn_id == turn_id
            else turn
            for turn in self.turns
        )

    def claim_turn(
        self, turn_id: str, question: Message, claim_token: str
    ) -> tuple[Conversation, TurnClaim]:
        """Start `turn_id` with `question` for the attempt `claim_token`, or report why not.

        `question` is an unsequenced USER message. The query binding is its
        content: a `turn_id` names one query for good, compared exactly.

            new turn_id               question stored, PROCESSING(claim_token) → STARTED
            same query,  FAILED       same question reused, PROCESSING(claim_token) → RESUMED
            same query,  PROCESSING   unchanged                                → IN_PROGRESS
            same query,  COMPLETED    unchanged, stored answer returned        → COMPLETED
            different query           unchanged                                → CONFLICT

        Returns the next conversation (the same object when nothing changed)
        together with the claim. A store applies both in one atomic step.
        """
        if not isinstance(claim_token, str) or not claim_token.strip():
            raise ValueError("a claim needs a non-empty claim token")
        if question.role is not MessageRole.USER or question.sequence is not None:
            raise ValueError("a turn is claimed with an unsequenced USER message")
        existing = self.turn(turn_id)
        if existing is None:
            stored = replace(question, sequence=len(self.messages) + 1)
            turn = Turn(turn_id, stored.message_id, TurnStatus.PROCESSING, claim_token)
            return (
                replace(self, messages=(*self.messages, stored), turns=(*self.turns, turn)),
                TurnClaim(ClaimOutcome.STARTED, stored),
            )
        asked = self._message(existing.user_message_id)
        if asked.content != question.content:
            return self, TurnClaim(ClaimOutcome.CONFLICT, asked)
        if existing.status is TurnStatus.PROCESSING:
            return self, TurnClaim(ClaimOutcome.IN_PROGRESS, asked)
        if existing.status is TurnStatus.COMPLETED:
            return self, TurnClaim(ClaimOutcome.COMPLETED, asked, self._answer_to(asked.message_id))
        return (
            replace(self, turns=self._with_turn(turn_id, TurnStatus.PROCESSING, claim_token)),
            TurnClaim(ClaimOutcome.RESUMED, asked),
        )

    def complete_turn(
        self, turn_id: str, answer: Message, claim_token: str
    ) -> tuple[Conversation, Message]:
        """Store `answer` and mark the turn COMPLETED — only for its current claimant.

        Raises `TurnClaimLost`, changing nothing, when the turn is not PROCESSING
        under `claim_token`: another attempt holds it, or it already completed
        or failed. An answer that does not reply to the turn's question is an
        integrity fault.
        """
        existing = self.turn(turn_id)
        if existing is None or not existing.held_by(claim_token):
            raise TurnClaimLost("this attempt does not hold the turn")
        if answer.role is not MessageRole.ASSISTANT or answer.sequence is not None:
            raise ValueError("a turn is completed with an unsequenced ASSISTANT message")
        if answer.reply_to != existing.user_message_id:
            raise ValueError("the answer must reply to the turn's question")
        stored = replace(answer, sequence=len(self.messages) + 1)
        return (
            replace(
                self,
                messages=(*self.messages, stored),
                turns=self._with_turn(turn_id, TurnStatus.COMPLETED),
            ),
            stored,
        )

    def fail_turn(self, turn_id: str, claim_token: str) -> Conversation:
        """Release the claim `claim_token` holds: PROCESSING → FAILED. Otherwise nothing.

        An attempt that is unsure whether it ever claimed the turn may call this
        safely. If another attempt holds the turn, or the turn is COMPLETED or
        already FAILED, or there is no such turn, the conversation is returned
        unchanged — a stale attempt cannot release someone else's claim, and a
        stored answer is never undone.
        """
        existing = self.turn(turn_id)
        if existing is None or not existing.held_by(claim_token):
            return self
        return replace(self, turns=self._with_turn(turn_id, TurnStatus.FAILED))
