"""AIExecutionResult — §21 and its cross-stage invariants.

§21 composes the AI execution out of the per-stage results so that retrieval,
evidence sufficiency and generation can be evaluated independently (§32 failure
attribution).

Invariant 20 / §31: a valid AIExecutionResult means the pipeline reached a
normal domain result. A system failure raises `dask.errors.SystemFailure` and
must not be represented here — which is why nothing in this module accepts an
exception or degrades a failure into `INSUFFICIENT_EVIDENCE`.
"""

from __future__ import annotations

from dataclasses import dataclass

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.generation.response import ResponseResult, ResponseType
from dask.ai.query import QueryContext
from dask.ai.retrieval.result import RetrievalResult

__all__ = ["AIExecutionResult"]

# §30 정합성: the two enums are in bijection, not merely compatible.
_RESPONSE_FOR_STATUS = {
    EvidenceStatus.SUFFICIENT: ResponseType.GROUNDED_ANSWER,
    EvidenceStatus.INSUFFICIENT: ResponseType.INSUFFICIENT_EVIDENCE,
}


@dataclass(frozen=True, slots=True)
class AIExecutionResult:
    query_context: QueryContext
    retrieval: RetrievalResult
    evidence_decision: EvidenceDecision
    response: ResponseResult

    def __post_init__(self) -> None:
        expected = _RESPONSE_FOR_STATUS[self.evidence_decision.status]
        if self.response.response_type is not expected:
            raise ValueError(
                f"{self.evidence_decision.status} requires response_type {expected}"
            )
        # §25 Invariant: citations reference only evidence of THIS execution.
        available = {item.evidence_id for item in self.retrieval.evidence}
        unknown = {c.evidence_id for c in self.response.citations} - available
        if unknown:
            raise ValueError(f"citation references evidence outside this execution: {sorted(unknown)}")
