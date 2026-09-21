"""The AI execution pipeline — §21, §29, §32, F-002 steps 3-6.

    QueryContext
      → RetrievalService      (M2-3)
      → EvidenceSufficiency   (§29)
      → GenerationService     (§30)
      → AIExecutionResult     (§21)

§21 composes the execution out of per-stage results so that retrieval, evidence
sufficiency and generation can be attributed separately (§32). This module is
the only place where all three stages meet, and it stays a composition: it makes
no judgement of its own, so no stage's decision can be silently overridden here.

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

Scope boundary: this takes a `QueryContext`, not an `AIInput`. Turning a
conversation into a query is §9 Context Selection, which Application owns and
which does not exist yet; building it here would place conversation concerns
inside `dask.ai` (§7, Invariant 4). `POST /chat`, conversation persistence and
message history remain out of this slice.
"""

from __future__ import annotations

import logging

from dask.ai.execution import AIExecutionResult
from dask.ai.generation.service import GenerationService
from dask.ai.query import QueryContext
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
    ) -> None:
        self._retrieval = retrieval
        self._sufficiency = sufficiency
        self._generation = generation

    def execute(
        self, query_context: QueryContext, *, top_k: int | None = None
    ) -> AIExecutionResult:
        """Run retrieval, the sufficiency decision and the response path."""
        retrieval = self._retrieval.retrieve(query_context, top_k=top_k)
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
