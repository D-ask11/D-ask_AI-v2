"""Timetable questions: the fixed guidance, and no lookup (`api-specification.md` §5.4.3).

This is the timetable path of every deployment that has not turned the lookup on (the default), and the text the
lookup path (`structured_timetable_lookup`) falls back to when its verification gate is closed. A composite holds
exactly one of the two.

    question ──► timetable_router ──► TIMETABLE_LOOKUP ──► fixed guidance (INSUFFICIENT_EVIDENCE)
                                  └─► NOT_TIMETABLE    ──► `None`, the next path (retrieval)

The sibling of `structured_meal` / `structured_schedule` for a data set D-ask does not have. Nothing is
read: no NEIS call, no snapshot, no cache file, no clock. Nothing is retrieved and no model is called —
the answer is a constant. Because nothing was looked up there is nothing to attribute, so the answer
names no source, no date and no timetable, and the response is the existing `INSUFFICIENT_EVIDENCE`
(`citations = []`, no `structured`), the same shape the unsupported meal and schedule questions have.

It is a normal result, not a failure: the question was understood, and the honest answer is that this
service does not serve it (§5.2; System-Architecture §31 keeps it apart from a System Failure).
"""

from __future__ import annotations

from dask.application.structured_meal import StructuredAnswer
from dask.application.timetable_router import TimetableIntent, classify_timetable_question
from dask.conversation.models import AssistantResult, ResultType

__all__ = ["TIMETABLE_GUIDANCE", "StructuredTimetableService", "render_unsupported_timetable_answer"]

TIMETABLE_GUIDANCE = (
    "현재 D-ask에서는 수업 시간표 조회를 지원하지 않습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)


def render_unsupported_timetable_answer() -> str:
    """The fixed guidance for a timetable question. It never contains any part of the question."""
    return TIMETABLE_GUIDANCE


class StructuredTimetableService:
    """Decline a timetable lookup with fixed guidance, or say the question is not one (`None`)."""

    def answer(self, query: str) -> StructuredAnswer | None:
        classification = classify_timetable_question(query)
        if classification.intent is TimetableIntent.NOT_TIMETABLE:
            return None
        return StructuredAnswer(
            content=render_unsupported_timetable_answer(),
            result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, ()),
            unsupported_reason=classification.reason,
        )
