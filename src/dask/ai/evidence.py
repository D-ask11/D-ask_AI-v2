"""EvidenceDecision — §28 / §29.

Evidence Sufficiency is an independently observable pipeline stage placed
between retrieval and generation (Architecture Invariant 16). `INSUFFICIENT` is
a normal domain result, not an exception and not a system failure
(Invariants 18 and 19).

The judging algorithm is an Open Decision (§28, F-009: retrieval score
threshold / classifier / LLM judge / rule + LLM / composite) and this module does
not decide it — it defines the decision *value*. `reason` and `confidence` stay
optional precisely because the method is undecided; the replaceable policy lives
in `dask.ai.sufficiency`, and what M2 provisionally runs is recorded in
`docs/m2-service-baseline.md` §2.4.

Not to be confused with the Golden Dataset's `sufficient()` predicate
(`golden-dataset-spec.md` §5), which consumes annotated ground truth and exists
only for offline scoring. Runtime code must never read Golden ground truth.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

__all__ = ["EvidenceDecision", "EvidenceStatus"]


class EvidenceStatus(StrEnum):
    """The required states of §28."""

    SUFFICIENT = "SUFFICIENT"
    INSUFFICIENT = "INSUFFICIENT"


@dataclass(frozen=True, slots=True)
class EvidenceDecision:
    status: EvidenceStatus
    reason: str | None = None
    confidence: float | None = None

    def __post_init__(self) -> None:
        if self.confidence is not None and not 0.0 <= self.confidence <= 1.0:
            raise ValueError("confidence must be within [0, 1]")
