"""Runtime Evidence Sufficiency — §28 / §29, F-009.

§29 places this stage between retrieval and generation and requires it to be
independently observable: the decision exists as a value before any generation
happens, and F-009 requires it to be recorded for evaluation.

    RetrievalResult → EvidenceDecision → (generate | insufficient response)

The judging algorithm is an F-009 Open Decision ("Retrieval Score Threshold /
Top-k Score Distribution / 별도 Relevance·Answerability 판정 / LLM 기반 / 복합
정책", to be decided by ADR + Evaluation). M2-4 therefore does not *close* it;
it implements the narrowest defensible floor behind a port so that closing it
later is a Composition Root change.

Why presence, and not a score threshold
---------------------------------------
A threshold needs a number, and the repository has no evidence that yields one.
retrieval-benchmark-plan §4 and ADR-001 §5.1 both state that raw similarity
scores are **not comparable across embedding candidates**, and
`docs/m2-service-baseline.md` §2.1 requires swapping the candidate to remain a
configuration change. A threshold in application logic would therefore change
meaning silently whenever the candidate is swapped — the exact failure the
Representation Invariant exists to prevent — and its value would be invented
rather than measured. Prefer an honest floor over a fabricated constant.

Why not an LLM judge
--------------------
It would put generation inside the sufficiency stage that §29 keeps separate,
make the decision non-deterministic, and attribute a provider failure to the
decision stage, blurring §32 failure attribution.

Not the Golden predicate
------------------------
`golden-dataset-spec.md` §5's `sufficient(item, retrieved_document_ids)` is an
*offline* predicate over annotated `evidence_groups` ground truth. Nothing here
reads Golden data: this stage sees a `RetrievalResult` and nothing else. Using
ground truth at runtime would make the benchmark measure itself.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol, runtime_checkable

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.retrieval.result import RetrievalResult

__all__ = [
    "EvidenceSufficiencyPolicy",
    "RetrievalPresencePolicy",
    "SufficiencyReason",
]


class SufficiencyReason(StrEnum):
    """Observable reason codes (§28 `reason`, F-009 recordability).

    Stable machine-readable codes rather than prose: F-009 requires the decision
    to be analysable in evaluation records, and a sentence is not a category.
    """

    EMPTY_RETRIEVAL = "EMPTY_RETRIEVAL"
    EVIDENCE_PRESENT = "EVIDENCE_PRESENT"


@runtime_checkable
class EvidenceSufficiencyPolicy(Protocol):
    """The replaceable part of F-009.

    A policy maps a retrieval outcome onto a decision and must not call a
    provider, read Golden ground truth, or generate an answer.
    """

    def decide(self, retrieval: RetrievalResult) -> EvidenceDecision:
        """Judge whether the retrieved evidence may support generation."""
        ...


class RetrievalPresencePolicy:
    """M2 provisional policy: retrieved evidence is a precondition, nothing more.

        evidence present → SUFFICIENT  (EVIDENCE_PRESENT)
        empty retrieval  → INSUFFICIENT (EMPTY_RETRIEVAL)

    This answers the question F-006 left to F-009 — whether an empty retrieval
    implies `INSUFFICIENT` — with yes, and answers nothing else.

    Deterministic by construction: the decision depends only on
    `RetrievalResult.is_empty`, so the same retrieval always yields the same
    decision, independent of score scale, embedding candidate and provider.

    `confidence` is left `None`. §28 makes it optional precisely because the
    method is undecided, and a presence test produces no calibrated number; a
    number would have to be invented, and an invented confidence is worse than
    an absent one because downstream evaluation would treat it as measured.

    Known cost, recorded rather than hidden: a non-empty retrieval of irrelevant
    chunks is judged `SUFFICIENT` (false positive). That is the deliberate
    trade — the alternative is an unmeasured threshold — and it is the grounded
    prompt's job not to answer beyond the evidence. False negatives are
    confined to the case where the store genuinely returned nothing.
    """

    __slots__ = ()

    def decide(self, retrieval: RetrievalResult) -> EvidenceDecision:
        if retrieval.is_empty:
            return EvidenceDecision(
                status=EvidenceStatus.INSUFFICIENT,
                reason=SufficiencyReason.EMPTY_RETRIEVAL,
            )
        return EvidenceDecision(
            status=EvidenceStatus.SUFFICIENT,
            reason=SufficiencyReason.EVIDENCE_PRESENT,
        )
