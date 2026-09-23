"""UC-001 / UC-002 chat use case — §5, §33, F-002.

    conversation 확인 → ownership 확인 → User Message 저장
      → AI 실행 → Assistant Message 저장 → 결과 반환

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
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from dask.ai.execution import AIExecutionResult
from dask.ai.input import AIInput, ConversationContext
from dask.ai.pipeline import AIPipeline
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
        self, conversations: ConversationService, pipeline: AIPipeline | None
    ) -> None:
        # §42 leaves the LLM provider open, so the default composition has no
        # pipeline. The use case still exists because the published chat route
        # must validate ownership and preserve the User Message before that
        # deployment state surfaces as a System Failure (§33).
        self._conversations = conversations
        self._pipeline = pipeline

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
        with no reply, which is **not** `INSUFFICIENT_EVIDENCE`.
        """
        # NFR-S01: refuse malformed input before the core pipeline — and, here,
        # before any write.
        if not isinstance(query, str) or not query.strip():
            raise RequestError("query가 비어 있습니다.")

        conversation = self._conversations.get_owned(conversation_id, owner_id)

        # §33 / Invariant 21 — before AI execution, unconditionally.
        self._conversations.record_user_message(conversation.conversation_id, query)

        # §9 Context Selection is Application's responsibility. Phase 1 selects
        # **nothing**: F-003's Context Management strategy (full history /
        # recent N / token budget / summary) is an Open Decision, and choosing
        # one here would close it by implementation. The consequence is recorded
        # rather than hidden — follow-up questions (UC-002, F-003) do not yet
        # see earlier turns, even though those turns are stored.
        ai_input = AIInput(
            original_query=query,
            conversation_context=ConversationContext(),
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
        self._conversations.record_assistant_message(
            conversation.conversation_id, execution.response.content
        )

        # NFR-O02 / NFR-S05: outcome and identity only. Neither the query, the
        # answer nor any evidence content is written to the log.
        _logger.info(
            "chat turn completed",
            extra={
                "conversation_id": conversation.conversation_id,
                "response_type": execution.response.response_type.value,
                "evidence_status": execution.evidence_decision.status.value,
                "citation_count": len(execution.response.citations),
            },
        )
        return ChatResult(
            conversation_id=conversation.conversation_id, execution=execution
        )
