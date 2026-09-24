"""UC-001 / UC-002 chat use case — §5, §33, §34, F-002, F-003.

    conversation 확인 → ownership 확인 → User Message 저장
      → Conversation Context 선택 → AI 실행 → Assistant Message 저장 → 결과 반환

This module exists to make §33's Message Persistence Rule a visible sequence in
one place. The rule is behavioural, so it cannot live in the Conversation domain
types, and it must not live in the API layer — a second transport would then
have to re-implement it and could get it wrong differently.

§5 boundaries held here:

  - it calls meaningful module-level operations (`conversations.get_owned(...)`,
    `pipeline.answer_question(...)`) and never drives another module's
    internals. There is no `retrieval()`, no `check_evidence()`, no `generate()`
    call in this file.
  - it knows no vector store, LLM SDK, embedding model, retrieval algorithm,
    chunking internal, DB driver or ORM.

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

from dask.ai.execution import AIExecutionResult
from dask.ai.input import AIInput
from dask.ai.pipeline import AIPipeline
from dask.application.context_selection import select_conversation_context
from dask.conversation.service import ConversationService
from dask.errors import FailedComponent, RequestError, SystemFailure

__all__ = ["ChatResult", "ChatUseCase"]

_logger = logging.getLogger("dask.application.chat")


@dataclass(frozen=True, slots=True)
class ChatResult:
    """One completed turn: which conversation it belonged to, and what the AI produced.

    The two are joined **here** rather than inside `dask.ai`. §7 keeps
    conversation identity out of the AI boundary entirely — `AIInput` carries no
    `conversation_id` and `AIExecutionResult` has nowhere to put one — so
    Application is the layer that knows both halves.

    It carries the id the repository returned, not the one the caller sent. They
    are equal today; keeping the resolved one means the response still states the
    stored identity if id handling ever normalizes.
    """

    conversation_id: str
    execution: AIExecutionResult


class ChatUseCase:
    """One question in one conversation (F-002)."""

    def __init__(
        self,
        conversations: ConversationService,
        pipeline: AIPipeline | None,
        *,
        max_context_exchanges: int,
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

    @property
    def generation_configured(self) -> bool:
        return self._pipeline is not None

    def ask(self, *, conversation_id: str, owner_id: str, query: str) -> ChatResult:
        """Answer `query` inside `conversation_id` on behalf of `owner_id`.

        Raises before storing anything when the request is not satisfiable:
        a blank query, an unknown conversation, or an owner mismatch. This
        matters — a rejected request must not leave a user message behind,
        because §33 uses exactly that trace to mean "the user really asked and
        the AI execution failed".

        A `SystemFailure` during AI execution propagates. The user message
        stays, the assistant message is never written (Invariants 21 and 22),
        and the conversation is left in the state §33 describes: a user turn
        with no reply, which is **not** `INSUFFICIENT_EVIDENCE`. That turn is
        never a completed exchange, so no later question sees it as context.

        Against a concurrent delete (`api-specification.md` §4.7) this turn
        completes at the Assistant Message append — the repository's atomic
        step. A delete ordered before it makes that write (or the earlier User
        Message write) find nothing, and `ConversationNotFound` is raised with
        no answer returned and nothing stored. A delete ordered after it finds
        an already-completed turn; the answer is returned and the delete
        removes it with the rest.
        """
        # NFR-S01: refuse malformed input before the core pipeline — and, here,
        # before any write.
        if not isinstance(query, str) or not query.strip():
            raise RequestError("query가 비어 있습니다.")

        conversation = self._conversations.get_owned(conversation_id, owner_id)

        # §33 / Invariant 21 — before AI execution, unconditionally.
        user_message = self._conversations.record_user_message(
            conversation.conversation_id, query
        )

        # §34 order: store, then look the conversation up again, then select.
        # The lookup above predates this question, so a turn that completed
        # while this one waited to store its question would be missing from
        # it. The fresh read is owner-checked like the first; if a delete
        # landed in between it raises `ConversationNotFound` (§4.7: the delete
        # was ordered first). Selection is bounded by this question's store
        # position, so neither it nor any later question enters its context
        # (§42.2). No lock is held past this read — the AI call runs unlocked.
        current = self._conversations.get_owned(conversation.conversation_id, owner_id)
        ai_input = AIInput(
            original_query=query,
            conversation_context=select_conversation_context(
                current,
                max_exchanges=self._max_context_exchanges,
                asked_before=user_message,
            ),
        )

        if self._pipeline is None:
            # A missing provider is an operator/deployment state, not a caller
            # error and not INSUFFICIENT_EVIDENCE. This check intentionally
            # follows the User Message write so the same §33 rule applies to this
            # generation failure as to a provider timeout.
            raise SystemFailure(
                FailedComponent.LLM,
                "generation is not configured: no LLMPort was supplied to the "
                "composition root (System-Architecture §42)",
            )

        execution = self._pipeline.answer_question(ai_input)

        # §33 / Invariant 22 — only now, with a normal AIExecutionResult in hand.
        # `reply_to` is what later makes this turn a completed exchange (§42.2).
        self._conversations.record_assistant_message(
            conversation.conversation_id,
            execution.response.content,
            reply_to=user_message.message_id,
        )

        # NFR-O02 / NFR-S05: outcome and identity only. Neither the query, the
        # answer nor any evidence content is written to the log.
        _logger.info(
            "chat turn completed",
            extra={
                "conversation_id": conversation.conversation_id,
                "response_type": execution.response.response_type.value,
                "evidence_status": execution.evidence_decision.status.value,
                "context_usage": execution.query_context.context_usage.reason.value,
                "citation_count": len(execution.response.citations),
            },
        )
        return ChatResult(
            conversation_id=conversation.conversation_id, execution=execution
        )
