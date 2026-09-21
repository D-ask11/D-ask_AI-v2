"""Grounded generation and the insufficient-evidence path — §29 / §30, F-007..F-009.

    EvidenceDecision = SUFFICIENT    → prompt → LLMPort → validate → GROUNDED_ANSWER
    EvidenceDecision = INSUFFICIENT  → (no provider call)        → INSUFFICIENT_EVIDENCE

§30 fixes that correspondence, and `AIExecutionResult` enforces it. Two things
follow that this service holds strictly:

  - On `INSUFFICIENT` the provider is **not called at all** (F-007 rule 4,
    F-009 AC). Not called and its output discarded — not called, so a broken
    provider cannot affect the insufficient path and a cost is not paid for a
    response that is thrown away.
  - A provider failure propagates as `SystemFailure` (§31). It never becomes
    `INSUFFICIENT_EVIDENCE`, so no `AIExecutionResult` is produced for a failed
    execution (Invariant 20) and evaluation data stays uncontaminated.

Citation construction lives here rather than in the model: the validated
`evidence_id`s are mapped onto §25 `Citation` values, which is what makes
"no hallucinated source" a property of the code instead of a hope about the
prompt.
"""

from __future__ import annotations

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.generation.parsing import parse_generation_output
from dask.ai.generation.prompt import build_grounded_prompt
from dask.ai.generation.response import Citation, ResponseResult, ResponseType
from dask.ai.ports.llm import LLMPort
from dask.ai.query import QueryContext
from dask.ai.retrieval.result import RetrievalResult

__all__ = ["INSUFFICIENT_EVIDENCE_MESSAGE", "GenerationService"]

# NFR-AI03 requires a limited response that tells the user the basis is missing;
# NFR-U03 requires it to carry no internal detail. It deliberately does not
# promise what the corpus contains, suggest a rephrasing or name a document —
# no canonical document defines that wording, and inventing a specific message
# here would be a product decision this slice does not own.
INSUFFICIENT_EVIDENCE_MESSAGE = (
    "제공된 학교 문서에서 이 질문에 답할 근거를 찾지 못했습니다."
)


class GenerationService:
    """AI Generation (§14): context construction, generation, citation."""

    def __init__(self, llm: LLMPort) -> None:
        self._llm = llm

    def generate(
        self,
        query_context: QueryContext,
        retrieval: RetrievalResult,
        decision: EvidenceDecision,
    ) -> ResponseResult:
        """Produce the response the decision calls for (§30)."""
        if decision.status is EvidenceStatus.INSUFFICIENT:
            return self._insufficient()
        return self._grounded(query_context, retrieval)

    def _insufficient(self) -> ResponseResult:
        # No citations: §29 ran no grounded generation, so no evidence served as
        # an answer basis, and NFR-AI03 forbids presenting one anyway.
        # `ResponseResult` independently rejects a citation on this path.
        return ResponseResult(
            response_type=ResponseType.INSUFFICIENT_EVIDENCE,
            content=INSUFFICIENT_EVIDENCE_MESSAGE,
        )

    def _grounded(
        self, query_context: QueryContext, retrieval: RetrievalResult
    ) -> ResponseResult:
        prompt = build_grounded_prompt(query_context, retrieval)
        # A provider failure raises out of here unchanged (§31). Nothing in this
        # method catches it, by design: there is no `except` that could turn a
        # timeout into a domain result.
        completion = self._llm.generate(prompt.text)
        generated = parse_generation_output(completion, prompt.evidence_ids)
        return ResponseResult(
            response_type=ResponseType.GROUNDED_ANSWER,
            content=generated.answer,
            citations=tuple(
                Citation(evidence_id=evidence_id) for evidence_id in generated.evidence_ids
            ),
            # §27: the observability view is denormalized elsewhere. What is
            # recorded here is what a later generation evaluation needs in order
            # to know *which* prompt produced the answer and how much evidence
            # it had to choose from.
            generation_metadata={
                "prompt_version": prompt.prompt_version,
                "evidence_offered": len(prompt.evidence_ids),
                "evidence_cited": len(generated.evidence_ids),
            },
        )
