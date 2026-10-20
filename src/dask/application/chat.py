"""UC-001 / UC-002 chat use case — §5, §33, §34, F-002, F-003, NFR-R03.

    conversation 확인 → ownership 확인 → turn claim (User Message 저장 또는 재사용)
      → Conversation Context 선택 → AI 실행 → AssistantResult projection
      → Assistant Message + AssistantResult 저장, turn COMPLETED → 결과 반환

This module exists to make §33's Message Persistence Rule a visible sequence in
one place. The rule is behavioural, so it cannot live in the Conversation domain
types, and it must not live in the API layer — a second transport would then
have to re-implement it and could get it wrong differently.

NFR-R03. One Chat request is one logical *turn*, named by the caller's
`turn_id` (`api-specification.md` §4.3). Sending it again never duplicates
anything:

    new turn_id              store the question, run the AI
    FAILED turn, same query  reuse the stored question, run the AI again
    PROCESSING               refused (`TurnInProgress`) — the AI never runs twice
    COMPLETED                replay the stored answer — nothing runs, nothing is stored
    different query          refused (`TurnIdConflict`) — nothing runs, nothing is stored

The claim, and the completion, are single atomic writes in the store; this
module only sequences them.

Execution ownership. Each attempt mints a claim token before it asks for the
claim, and only the attempt whose token the turn records may complete or fail
it. That is what makes the failure path safe to take even when the attempt
cannot tell whether it ever held the turn — `begin_turn` may have published the
claim and then raised: releasing with its own token either fails its own claim
or changes nothing.

§5 boundaries held here:

  - it calls meaningful module-level operations (`conversations.begin_turn(...)`,
    `pipeline.answer_question(...)`) and never drives another module's
    internals. There is no `retrieval()`, no `check_evidence()`, no `generate()`
    call in this file.
  - it knows no vector store, LLM SDK, embedding model, retrieval algorithm,
    chunking internal, DB driver or ORM.

R3. With a `StructuredAnswerPort` (the structured-lookup flag on), a question that port is certain
about — today only school meals — is answered from structured data *instead of* the AI pipeline, at
the same point of the §33 sequence: after the claim, before anything is stored for the answer. It
completes the turn exactly as an AI answer does; with the port absent the use case is unchanged.

§7 / Invariant 4: the `Conversation` domain object never reaches `dask.ai`. What
crosses is `AIInput`, which carries the query and the selected conversation
context and nothing else — no `conversation_id`, no `owner_id`, no timestamps.
The selection itself is `context_selection.select_conversation_context` (§9,
§42.2); whether the selected turns matter to this question is decided inside
AI (§34), not here.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Protocol

from dask.ai.execution import AIExecutionResult
from dask.ai.input import AIInput
from dask.ai.pipeline import AIPipeline
from dask.application.assistant_result import project_assistant_result
from dask.application.context_selection import select_conversation_context
from dask.application.structured_meal import StructuredAnswer
from dask.conversation.models import ClaimOutcome, Message, TurnClaim
from dask.conversation.service import ConversationService
from dask.conversation.text import UNSTORABLE_TEXT_MESSAGE, has_unstorable_character
from dask.errors import FailedComponent, RequestError, SystemFailure

__all__ = ["ChatResult", "ChatUseCase", "ExecutedTurn", "ReplayedTurn", "StructuredAnswerPort"]

_logger = logging.getLogger("dask.application.chat")


@dataclass(frozen=True, slots=True)
class ExecutedTurn:
    """A turn this request answered: the AI ran and the answer was stored now.

    The conversation and the AI result are joined **here** rather than inside
    `dask.ai`: §7 keeps conversation identity out of the AI boundary entirely,
    so Application is the layer that knows both halves.

    `assistant_message` is the stored message, with its `AssistantResult`. The
    response is built from it — not from `execution` — so a live answer, a
    replay and the same answer read back from history go through one mapping of
    one value (§26). `execution` is the AI run itself, for callers that inspect
    it; only an executed turn has one.
    """

    conversation_id: str
    assistant_message: Message
    # `None` for a structured answer (api-specification §5.4): no retrieval and no generation ran,
    # so there is no execution to report — and none is fabricated.
    execution: AIExecutionResult | None


@dataclass(frozen=True, slots=True)
class ReplayedTurn:
    """A turn answered by an earlier request (NFR-R03).

    Nothing ran for this request: the stored answer is returned as it was. There
    is deliberately no `execution` — none happened, and a fabricated one would
    claim a retrieval and a generation that never took place.
    """

    conversation_id: str
    assistant_message: Message


# Both carry the conversation id the store resolved and the stored answer; the
# external response depends on nothing else, so it is the same for both.
ChatResult = ExecutedTurn | ReplayedTurn


class StructuredAnswerPort(Protocol):
    """A path that answers certain questions from structured data instead of retrieval (R3).

    `answer` returns `None` when the question is not one it is certain about — the use case then
    runs the unchanged AI pipeline. It raises `SystemFailure` when it recognises the question but
    cannot serve it; that is never turned into an answer or into INSUFFICIENT_EVIDENCE. It may also
    answer a question it recognises but deliberately does not read (an unsupported meal date) with
    fixed guidance, so that retrieval is never asked about a topic whose data it does not hold; that
    answer is stored and returned like any other, and is not a failure.
    """

    def answer(self, query: str) -> StructuredAnswer | None: ...


class ChatUseCase:
    """One question in one conversation (F-002)."""

    def __init__(
        self,
        conversations: ConversationService,
        pipeline: AIPipeline | None,
        *,
        max_context_exchanges: int,
        structured: StructuredAnswerPort | None = None,
    ) -> None:
        # §42 leaves the LLM provider open, so the default composition has no
        # pipeline. The use case still exists because the published chat route
        # must validate ownership and preserve the User Message before that
        # deployment state surfaces as a System Failure (§33).
        #
        # `max_context_exchanges` is §42.2's N. It is required rather than
        # defaulted here so that the value in force is the one `Settings`
        # records (service baseline §2.9), not a second default in this file.
        if max_context_exchanges < 1:
            raise ValueError("max_context_exchanges must be positive")
        self._conversations = conversations
        self._pipeline = pipeline
        self._max_context_exchanges = max_context_exchanges
        # `None` (the default and the flag-off state): the chat path is exactly what it was.
        self._structured = structured

    @property
    def generation_configured(self) -> bool:
        return self._pipeline is not None

    def ask(
        self, *, conversation_id: str, owner_id: str, turn_id: str, query: str
    ) -> ChatResult:
        """Answer the logical request `turn_id` — `query` in `conversation_id`.

        Raises before storing anything when the request is not satisfiable:
        a blank query or turn id, an unknown conversation, an owner mismatch, a
        turn already being processed (`TurnInProgress`) or a `turn_id` bound to
        another query (`TurnIdConflict`). A rejected request must not leave a
        user message behind, because §33 uses exactly that trace to mean "the
        user really asked and the AI execution failed".

        A failure after the claim — a `SystemFailure` during AI execution, a
        projection refusal, anything — marks the turn FAILED and propagates.
        The question stays, no answer is stored (Invariants 21 and 22), and the
        turn is not a completed exchange, so no later question sees it as
        context. Retrying the same `turn_id` reuses that question.

        Against a concurrent delete (`api-specification.md` §4.7) this turn
        completes at `complete_turn` — the store's atomic step. A delete ordered
        before it makes that write (or the claim) find nothing, and
        `ConversationNotFound` is raised with no answer returned and nothing
        stored. A delete ordered after it finds an already-completed turn; the
        answer is returned and the delete removes it with the rest.
        """
        # NFR-S01: refuse malformed input before the core pipeline — and, here,
        # before any write.
        if not isinstance(query, str) or not query.strip():
            raise RequestError("query가 비어 있습니다.")
        # ADR-016 §9.4: the same input rule as the identifiers (see
        # `dask.conversation.text`), checked before anything is stored.
        if has_unstorable_character(query):
            raise RequestError(UNSTORABLE_TEXT_MESSAGE)

        conversation = self._conversations.get_owned(conversation_id, owner_id)
        resolved_id = conversation.conversation_id

        # Minted before the claim, so this attempt knows its own identity even
        # if `begin_turn` publishes the claim and then raises (NFR-R03).
        claim_token = self._conversations.new_claim_token()
        try:
            # §33 / Invariant 21 / NFR-R03 — before AI execution. One atomic
            # claim: a new turn stores its question here; a FAILED turn reuses
            # its own.
            claim = self._conversations.begin_turn(
                resolved_id, turn_id, query, claim_token=claim_token
            )
            if claim.outcome is ClaimOutcome.COMPLETED:
                # Response lost, or a duplicate after completion: return what
                # was stored. No AI, no new message.
                _logger.info("chat turn replayed", extra={"conversation_id": resolved_id})
                return ReplayedTurn(
                    conversation_id=resolved_id, assistant_message=_answer(claim)
                )
            return self._execute(resolved_id, owner_id, turn_id, query, claim, claim_token)
        except BaseException:
            # Whatever went wrong — before the claim, after it was published,
            # or during execution — release what *this attempt* holds. The
            # store fails the turn only if it is PROCESSING under this token:
            # another attempt's claim, a completed turn (including a replay)
            # and a deleted conversation are all left as they are.
            self._release(resolved_id, turn_id, claim_token)
            raise

    def _execute(
        self,
        conversation_id: str,
        owner_id: str,
        turn_id: str,
        query: str,
        claim: TurnClaim,
        claim_token: str,
    ) -> ExecutedTurn:
        question = claim.user_message

        # §34 order: store, then look the conversation up again, then select.
        # The lookup before the claim predates this question, so a turn that
        # completed while this one waited would be missing from it. The fresh
        # read is owner-checked like the first; if a delete landed in between
        # it raises `ConversationNotFound` (§4.7: the delete was ordered first).
        # Selection is bounded by this question's store position — for a
        # resumed turn, the position it was first asked at — so neither it nor
        # any later question enters its context (§42.2). No lock is held past
        # this read — the AI call runs unlocked.
        current = self._conversations.get_owned(conversation_id, owner_id)
        ai_input = AIInput(
            original_query=query,
            conversation_context=select_conversation_context(
                current,
                max_exchanges=self._max_context_exchanges,
                asked_before=question,
            ),
        )

        if self._structured is not None:
            # R3: a question the structured path is certain about is answered from structured data,
            # without retrieval or a model. It is decided here, after the claim, so that the same
            # §33 rules apply to it as to the AI path: a failure fails the turn and keeps the
            # question, and the same turn_id replays the stored answer instead of asking again.
            structured = self._structured.answer(query)
            if structured is not None:
                return self._complete_structured(
                    conversation_id, turn_id, claim, claim_token, structured
                )

        if self._pipeline is None:
            # A missing provider is an operator/deployment state, not a caller
            # error and not INSUFFICIENT_EVIDENCE. This check intentionally
            # follows the claim so the same §33 rule applies to this generation
            # failure as to a provider timeout.
            raise SystemFailure(
                FailedComponent.LLM,
                "generation is not configured: no LLMPort was supplied to the "
                "composition root (System-Architecture §42)",
            )

        execution = self._pipeline.answer_question(ai_input)

        # §26 / §33 — decide what the user is given before anything is stored.
        # A projection failure raises here, so no assistant message is written.
        result = project_assistant_result(execution)

        # §33 / Invariant 22 — only now, with a normal AIExecutionResult in hand.
        # Answer text, result and the COMPLETED transition are one write.
        # `reply_to` is what later makes this turn a completed exchange (§42.2).
        answer = self._conversations.complete_turn(
            conversation_id,
            turn_id,
            execution.response.content,
            reply_to=question.message_id,
            result=result,
            claim_token=claim_token,
        )

        # NFR-O02 / NFR-S05: outcome and identity only. Neither the query, the
        # answer, the turn id nor any evidence content is written to the log.
        _logger.info(
            "chat turn completed",
            extra={
                "conversation_id": conversation_id,
                "turn_resumed": claim.outcome is ClaimOutcome.RESUMED,
                "response_type": execution.response.response_type.value,
                "evidence_status": execution.evidence_decision.status.value,
                "context_usage": execution.query_context.context_usage.reason.value,
                "citation_count": len(execution.response.citations),
            },
        )
        return ExecutedTurn(
            conversation_id=conversation_id,
            assistant_message=answer,
            execution=execution,
        )


    def _complete_structured(
        self,
        conversation_id: str,
        turn_id: str,
        claim: TurnClaim,
        claim_token: str,
        structured: StructuredAnswer,
    ) -> ExecutedTurn:
        answer = self._conversations.complete_turn(
            conversation_id,
            turn_id,
            structured.content,
            reply_to=claim.user_message.message_id,
            result=structured.result,
            claim_token=claim_token,
        )
        detail = structured.result.structured  # present for STRUCTURED_ANSWER, absent for the unsupported-meal guidance
        # NFR-O02 / NFR-S05: outcome and identity only — neither the query nor the menu.
        _logger.info(
            "chat turn completed",
            extra={
                "conversation_id": conversation_id,
                "turn_resumed": claim.outcome is ClaimOutcome.RESUMED,
                "response_type": structured.result.result_type.value,
                "structured_unsupported_reason": (
                    None if structured.unsupported_reason is None else structured.unsupported_reason.value
                ),
                "structured_kind": None if detail is None else detail.kind,
                "structured_status": None if detail is None else detail.status,
                "structured_freshness": None if detail is None else detail.freshness,
            },
        )
        return ExecutedTurn(conversation_id=conversation_id, assistant_message=answer, execution=None)

    def _release(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        # Best effort: the original failure is what the caller must see. A
        # release that fails leaves the turn PROCESSING. For the in-process
        # store that cannot outlive the process, so nothing more is needed. A
        # durable store keeps the committed claim: if it is unreachable here (or
        # the process is killed), the turn stays PROCESSING until something
        # releases it. ADR-017 (Accepted) decides who: the next start-up, which
        # fails every orphaned turn under the single-instance lock, or the
        # operator tool for a turn stranded in a live process
        # (tests_app/test_postgres_crash_recovery.py). No retry or expiry is
        # invented here; this use case never reclaims a claim.
        try:
            self._conversations.fail_turn(conversation_id, turn_id, claim_token)
        except Exception:
            _logger.exception(
                "chat turn release failed", extra={"conversation_id": conversation_id}
            )


def _answer(claim: TurnClaim) -> Message:
    if claim.answer is None:  # pragma: no cover - a COMPLETED claim carries it
        raise ValueError("a completed turn must carry its answer")
    return claim.answer
