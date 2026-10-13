"""Evidence screens — the stage between retrieval and the sufficiency decision (ADR-014 addendum A).

    RetrievalResult
      → EvidenceScreen(s)     remove evidence that must not reach the model
    RetrievalResult           (a subset, same order, same evidence ids)
      → EvidenceSufficiency   (§29)

A screen is **deterministic and local to the question and the evidence's own
metadata**. It never calls a provider, never reads a score and never reorders:
it only drops items, so every later stage sees a retrieval that is a subset of
what the retriever returned. `RetrievalService` is not changed — the retriever
keeps returning what Phase 1/2 measured, and the screen runs in the application
path only.

An empty result after screening is an ordinary empty retrieval: the existing
sufficiency policy judges it `INSUFFICIENT` (`EMPTY_RETRIEVAL`) and the
generation stage runs no provider call. Nothing here invents a new decision.

`SemesterMismatchScreen` (M7-6 Q10)
-----------------------------------
The 2026 after-school fee notice is a *1st-semester* notice. A question about the
*2nd* semester's withdrawal date was answered, in one of three real runs, with
the 1st-semester dates — the evidence's file name and text both said "1학기" and
the model accepted the question's premise. The screen removes that evidence
before the model sees it, instead of hoping the model notices.

The rule is deliberately narrow, because a wrongly removed document is a silent
loss of the only evidence:

  - the semester of the **question** is read from `original_query` only. A
    contextualized query (§34) is an interpretation, and a semester carried over
    from an earlier turn is a guess; this screen never acts on a guess;
  - the semester of a **document** is read from its official `title` only
    (`SourceRef.title`, the registered title), never from its body text, which
    may mention both semesters;
  - both sides must name **exactly one** semester. A question naming both
    ("1학기와 2학기"), none, or a list ("1,2학기") is unconstrained; so is a
    document whose title names none or both. Unclear is never filtered;
  - only a **conflict** removes evidence (question 2, title 1, or the reverse).
    A document that does not state a semester is never removed because of this
    screen, however it ranks.

Known cost, recorded rather than hidden: a document whose title states one
semester but whose rules apply to both (the 1st-semester fee notice's refund
rule) is withheld from a 2nd-semester question. That answers "not found", which
is the safe side of the trade; widening it needs a document-level scope field,
not a guess.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from dask.ai.query import QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace

__all__ = [
    "EvidenceScreen",
    "ScreenOutcome",
    "SemesterMismatchScreen",
    "semesters_in",
    "verify_outcome",
]

# A digit before the number ("21학기") is not a semester; "2026학년도" never matches
# because `학년도` is not `학기`.
_SEMESTER = re.compile(r"(?<![0-9])([12])\s*학기")
# "1,2학기" / "1·2학기" / "1~2학기" / "1과 2학기": the first number has no 학기 of its own,
# so the plain pattern would read only the 2 — name both, which makes the text unconstrained.
_SEMESTER_LIST = re.compile(r"(?<![0-9])[12]\s*(?:[,，·ㆍ/~∼-]|과|와|및)\s*[12]\s*학기")

REASON_SEMESTER_MISMATCH = "SEMESTER_MISMATCH"


def semesters_in(text: str) -> frozenset[int]:
    """The semesters (1 and/or 2) that `text` names; empty when it names none."""
    found = {int(match.group(1)) for match in _SEMESTER.finditer(text)}
    if _SEMESTER_LIST.search(text):
        found |= {1, 2}
    return frozenset(found)


@dataclass(frozen=True, slots=True)
class ScreenOutcome:
    """What one screen did. `retrieval` is the input object itself when nothing was dropped."""

    retrieval: RetrievalResult
    dropped: tuple[RetrievedEvidence, ...] = ()
    reason: str | None = None
    detail: str | None = None

    def __post_init__(self) -> None:
        if bool(self.dropped) != (self.reason is not None):
            raise ValueError("a screen that drops evidence must say why, and only then")


@runtime_checkable
class EvidenceScreen(Protocol):
    """A stage that may remove evidence; it must not call a provider or add evidence."""

    @property
    def name(self) -> str: ...

    def screen(self, query_context: QueryContext, retrieval: RetrievalResult) -> ScreenOutcome: ...


def verify_outcome(before: RetrievalResult, outcome: ScreenOutcome) -> None:
    """Refuse a screen that did anything but drop: add, reorder, replace or lose track of evidence.

    The pipeline calls this after every screen, so "a screen only removes" is enforced, not
    merely documented (a defect here would otherwise change what the model sees unnoticed).
    """
    original = {item.evidence_id: item for item in before.evidence}
    kept = outcome.retrieval.evidence
    dropped = outcome.dropped
    kept_ids = [item.evidence_id for item in kept]
    dropped_ids = [item.evidence_id for item in dropped]
    remaining = iter(item.evidence_id for item in before.evidence)
    in_order = all(evidence_id in remaining for evidence_id in kept_ids)  # a subsequence of the input
    same_objects = all(original.get(item.evidence_id) is item for item in (*kept, *dropped))
    complete = set(kept_ids) | set(dropped_ids) == set(original) and not set(kept_ids) & set(dropped_ids)
    if not (in_order and same_objects and complete):
        raise ValueError("an evidence screen may only drop evidence, keeping the rest unchanged and in order")


def subset(retrieval: RetrievalResult, kept: Sequence[RetrievedEvidence]) -> RetrievalResult:
    """The retrieval restricted to `kept`: same strategy and requested `top_k`, honest count."""
    return RetrievalResult(
        evidence=tuple(kept),
        trace=RetrievalTrace(
            strategy=retrieval.trace.strategy,
            requested_top_k=retrieval.trace.requested_top_k,
            returned_count=len(kept),
        ),
    )


class SemesterMismatchScreen:
    """Drop evidence whose title names the other semester than the question (see module doc)."""

    @property
    def name(self) -> str:
        return "semester-mismatch"

    def screen(self, query_context: QueryContext, retrieval: RetrievalResult) -> ScreenOutcome:
        wanted = semesters_in(query_context.original_query)
        if len(wanted) != 1:
            return ScreenOutcome(retrieval)
        (semester,) = wanted
        kept: list[RetrievedEvidence] = []
        dropped: list[RetrievedEvidence] = []
        for item in retrieval.evidence:
            stated = semesters_in(item.source.title)
            (dropped if len(stated) == 1 and semester not in stated else kept).append(item)
        if not dropped:
            return ScreenOutcome(retrieval)
        return ScreenOutcome(
            retrieval=subset(retrieval, kept),
            dropped=tuple(dropped),
            reason=REASON_SEMESTER_MISMATCH,
            detail=f"query_semester={semester}",
        )
