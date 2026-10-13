"""The AI execution pipeline — §21, §29, §32, §34, F-002 steps 3-6.

    AIInput
      → QueryContextualizer   (§34, Context Interpretation)
    QueryContext
      → RetrievalService      (M2-3)
      → EvidenceScreen(s)     (optional; ADR-014 addendum A — drops, never adds)
      → EvidenceSufficiency   (§29)
      → GenerationService     (§30)
      → AIExecutionResult     (§21)

§21 composes the execution out of per-stage results so that retrieval, evidence
sufficiency and generation can be attributed separately (§32). This module is
the only place where all three stages meet, and it stays a composition: it makes
no judgement of its own, so no stage's decision can be silently overridden here.
The optional evidence screens are stages too: each one's outcome is logged the
moment it is made, and the later stages are handed the screened retrieval, so
the execution result's evidence is exactly what the model could see.

Invariant 20 / §31: a returned `AIExecutionResult` means the pipeline reached a
normal domain result. A `SystemFailure` from any stage propagates and no result
is built — there is deliberately no `except` in this module.

Because of that, the `EvidenceDecision` is **logged the moment it is made**,
before a provider is called. F-009 requires the decision to be observable for
every evaluated question, and §29 puts the stage before generation; if the
decision were only visible inside a returned result, a generation-path failure
would erase the record of a judgement that really happened and §32 could no
longer separate an Evidence Decision Failure from a Generation Failure. The log
record is the trace; it is not a second opinion, and nothing reads it back.

Two entry points, and the difference is §9:

    answer_question(AIInput)     the use-case operation §5 names. Runs Context
                                 Interpretation (§34), then the stages below.
    execute(QueryContext)        the stages, once the query is already fixed.

§5 requires Application to call a meaningful use-case operation
(`ai.answer_question(...)`) rather than drive this module's internals, and
Invariant 8 keeps query contextualization an internal AI stage. So Application
hands over an `AIInput` — which by §7 carries no `conversation_id`, no
`owner_id` and no conversation domain object — and never builds a
`QueryContext` itself.

`execute` stays public because retrieval, sufficiency and generation are also
exercised directly by evaluation and tests, where the query context is the
input under study rather than something derived from a conversation.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from dask.ai.evidence_screen import EvidenceScreen, verify_outcome
from dask.ai.execution import AIExecutionResult
from dask.ai.generation.service import GenerationService
from dask.ai.input import AIInput
from dask.ai.query import QueryContext
from dask.ai.retrieval.contextualization import (
    CONTEXTUALIZATION_PROMPT_VERSION,
    QueryContextualizer,
)
from dask.ai.retrieval.result import RetrievalResult
from dask.ai.retrieval.service import RetrievalService
from dask.ai.sufficiency import EvidenceSufficiencyPolicy

__all__ = ["AIPipeline"]

# NFR-O01 correlates the stages of one request; `dask.log` binds the request id in
# a ContextVar, so no transport concern enters this signature. Only the standard
# library is used — no observability vendor is selected (§42).
_logger = logging.getLogger("dask.ai.pipeline")


class AIPipeline:
    """One user question, one traceable execution."""

    def __init__(
        self,
        retrieval: RetrievalService,
        sufficiency: EvidenceSufficiencyPolicy,
        generation: GenerationService,
        contextualizer: QueryContextualizer,
        evidence_screens: Sequence[EvidenceScreen] = (),
    ) -> None:
        self._retrieval = retrieval
        self._evidence_screens = tuple(evidence_screens)
        self._sufficiency = sufficiency
        self._generation = generation
        self._contextualizer = contextualizer

    @property
    def evidence_screens(self) -> tuple[EvidenceScreen, ...]:
        return self._evidence_screens

    def _screen(self, query_context: QueryContext, retrieval: RetrievalResult) -> RetrievalResult:
        """Run the evidence screens in order; log each one that removed something.

        NFR-S05 / NFR-O02: the record carries the screen's name, a reason code, counts and
        the dropped document ids — never the query text or any evidence content.
        """
        for screen in self._evidence_screens:
            outcome = screen.screen(query_context, retrieval)
            verify_outcome(retrieval, outcome)
            if outcome.dropped:
                _logger.info(
                    "evidence screened",
                    extra={
                        "stage": "EVIDENCE_SCREEN",
                        "screen": screen.name,
                        "screen_reason": outcome.reason,
                        "screen_detail": outcome.detail,
                        "dropped_count": len(outcome.dropped),
                        "dropped_document_ids": sorted({e.document_id for e in outcome.dropped}),
                        "returned_count": outcome.retrieval.trace.returned_count,
                    },
                )
            retrieval = outcome.retrieval
        return retrieval

    def answer_question(
        self, ai_input: AIInput, *, top_k: int | None = None
    ) -> AIExecutionResult:
        """UC-001 / UC-002: answer one question from what Application selected.

        This is the operation §5 names `ai.answer_question(...)`. It is an
        instance method rather than a module-level function because the answer
        depends on the wired retrieval, sufficiency and generation — a free
        function would need a module-global stack, which is precisely what §17
        gives the Composition Root instead.

        A `SystemFailure` from any stage propagates unchanged. Nothing is caught
        here, so a failed execution produces no `AIExecutionResult`
        (Invariant 20) and the caller can honour §33 by not storing an assistant
        message for it. That includes the contextualization call (§34), which
        runs first.
        """
        query_context = self._contextualizer.contextualize(ai_input)
        # §11 / NFR-O02: which §34 case this execution took, as flags only. The
        # original and contextualized query texts are not logged (NFR-S05).
        _logger.info(
            "query contextualized",
            extra={
                "stage": "QUERY_CONTEXTUALIZATION",
                "context_usage": query_context.context_usage.reason.value,
                "structural_context_present": (
                    query_context.context_usage.structural_context_present
                ),
                "semantic_context_used": query_context.context_usage.semantic_context_used,
                "context_turns": len(ai_input.conversation_context.recent_turns),
                "contextualization_prompt_version": CONTEXTUALIZATION_PROMPT_VERSION,
            },
        )
        return self.execute(query_context, top_k=top_k)

    def execute(
        self, query_context: QueryContext, *, top_k: int | None = None
    ) -> AIExecutionResult:
        """Run retrieval, the sufficiency decision and the response path."""
        retrieval = self._retrieval.retrieve(query_context, top_k=top_k)
        retrieval = self._screen(query_context, retrieval)
        decision = self._sufficiency.decide(retrieval)
        # NFR-S05 / NFR-O02: stage outcome and counts only. The query text and the
        # evidence content are not written here; what an operator needs in order to
        # attribute a failure is which stage decided what.
        _logger.info(
            "evidence sufficiency decided",
            extra={
                "stage": "EVIDENCE_SUFFICIENCY",
                "evidence_status": decision.status.value,
                "evidence_reason": decision.reason,
                "retrieval_strategy": retrieval.trace.strategy,
                "requested_top_k": retrieval.trace.requested_top_k,
                "returned_count": retrieval.trace.returned_count,
            },
        )
        response = self._generation.generate(query_context, retrieval, decision)
        # Constructing the result is itself a check: §30 consistency and the §25
        # citation invariant are validated in `AIExecutionResult.__post_init__`,
        # so an inconsistent execution cannot be returned even if a stage
        # misbehaves.
        return AIExecutionResult(
            query_context=query_context,
            retrieval=retrieval,
            evidence_decision=decision,
            response=response,
        )
