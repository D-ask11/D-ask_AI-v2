"""One `StructuredAnswerPort` over several structured paths (meals, academic schedule, timetable guidance).

    ChatUseCase ──► CompositeStructuredService ──► StructuredMealService
                                              ├──► StructuredScheduleService
                                              └──► StructuredTimetableService
                    (none answers) ──► `None` ──► the unchanged RAG pipeline

The paths are asked in order and the first that returns an answer wins. Order is not what keeps them
apart: the meal router requires a meal word and the schedule router forbids one, and the timetable
router forbids both meal and schedule words, so a question is never claimed by two of them
(`tests_app/test_schedule_router.py`, `tests_app/test_timetable_router.py`). A path that recognises
a question but cannot serve it raises `SystemFailure`, which propagates — the later paths are not tried, because the
question was already recognised and "falling through" would turn a failure into a RAG answer (§31).

A path whose cache is missing fails only the questions it recognises: a missing schedule snapshot does
not touch meal answers, and the reverse.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from dask.application.structured_meal import StructuredAnswer

__all__ = ["CompositeStructuredService"]


class _Path(Protocol):
    def answer(self, query: str) -> StructuredAnswer | None: ...


class CompositeStructuredService:
    def __init__(self, *paths: _Path) -> None:
        if not paths:
            raise ValueError("at least one structured path is required")
        self._paths: Sequence[_Path] = paths

    def answer(self, query: str) -> StructuredAnswer | None:
        for path in self._paths:
            answered = path.answer(query)
            if answered is not None:
                return answered
        return None
