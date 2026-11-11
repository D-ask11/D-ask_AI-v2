"""StructuredTimetableService: the fixed guidance for a timetable lookup, and nothing else.

The service has no lookup, no cache, no clock and no model: what it returns is a constant, so these
tests pin the constant, the result shape the existing `INSUFFICIENT_EVIDENCE` contract expects, and
the order of the three structured paths.
"""

from __future__ import annotations

import inspect
from pathlib import Path

import pytest

from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredAnswer
from dask.application.structured_timetable import (
    TIMETABLE_GUIDANCE,
    StructuredTimetableService,
    render_unsupported_timetable_answer,
)
from dask.application.timetable_router import UnsupportedTimetableReason
from dask.conversation.models import ResultType
from tests_app.test_structured_schedule_service import make_meal_service, make_service
from tests_app.test_timetable_router import LOOKUP, LOOKUP_NAMED, LOOKUP_PARTIAL, NOT_TIMETABLE

# Written out, not imported: the text is what the user is told, so a change to it must be deliberate.
GUIDANCE = (
    "현재 D-ask에서는 수업 시간표 조회를 지원하지 않습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)


def test_the_guidance_is_exactly_the_agreed_text() -> None:
    assert TIMETABLE_GUIDANCE == GUIDANCE
    assert render_unsupported_timetable_answer() == GUIDANCE


@pytest.mark.parametrize("question", LOOKUP)
def test_a_timetable_lookup_is_answered_with_the_guidance_as_insufficient_evidence(question: str) -> None:
    answer = StructuredTimetableService().answer(question)
    assert isinstance(answer, StructuredAnswer)
    assert answer.content == GUIDANCE
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE
    assert answer.result.sources == ()
    assert answer.result.structured is None
    assert answer.unsupported_reason is UnsupportedTimetableReason.LOOKUP_NOT_IMPLEMENTED


@pytest.mark.parametrize("question", LOOKUP_NAMED + LOOKUP_PARTIAL)
def test_the_answer_repeats_nothing_from_the_question(question: str) -> None:
    """Nothing was looked up, so the text names no grade, class, day or period."""
    content = StructuredTimetableService().answer(question).content
    for fragment in ("2학년", "3학년", "1반", "2반", "3반", "내일", "오늘", "이번 주", "교시", "2026", "11월"):
        assert fragment not in content, (question, fragment)


@pytest.mark.parametrize("question", NOT_TIMETABLE)
def test_a_question_that_is_not_a_timetable_lookup_is_not_answered(question: str) -> None:
    assert StructuredTimetableService().answer(question) is None


def test_the_service_has_nothing_to_read() -> None:
    """No lookup, no cache directory, no clock, no organisation: there is nothing a request could read."""
    assert list(inspect.signature(StructuredTimetableService).parameters) == []
    assert list(inspect.signature(StructuredTimetableService.answer).parameters) == ["self", "query"]


def test_the_answer_is_the_same_for_every_lookup() -> None:
    contents = {StructuredTimetableService().answer(q).content for q in LOOKUP}
    assert contents == {GUIDANCE}


# ------------------------------------------------------------------ the three paths together


@pytest.fixture
def composite(tmp_path: Path) -> CompositeStructuredService:
    schedule, _ = make_service(tmp_path / "s")
    return CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule, StructuredTimetableService())


def test_meal_schedule_and_timetable_questions_reach_their_own_path(composite: CompositeStructuredService) -> None:
    meal = composite.answer("오늘 급식 알려줘")
    schedule = composite.answer("오늘 학사일정 알려줘")
    timetable = composite.answer("2학년 1반 내일 시간표 알려줘")
    assert meal.result.structured.kind == "MEAL" and meal.result.result_type is ResultType.STRUCTURED_ANSWER
    assert schedule.result.structured.kind == "SCHEDULE" and schedule.result.result_type is ResultType.STRUCTURED_ANSWER
    assert timetable.content == GUIDANCE and timetable.result.result_type is ResultType.INSUFFICIENT_EVIDENCE


@pytest.mark.parametrize(
    "question",
    ["시간표는 어디서 확인해?", "수업 시간 변경 규정", "시간표 변경 신청 방법 알려줘", "기숙사 귀사 시간 알려줘", "급식비 얼마야?"],
)
def test_a_question_no_path_claims_falls_through_to_retrieval(composite: CompositeStructuredService, question: str) -> None:
    assert composite.answer(question) is None


@pytest.mark.parametrize(
    "question", ["다음 주 급식 알려줘", "어제 급식", "다음 주 학사일정 알려줘", "4학년 오늘 학사일정", "급식 메뉴 알려줘"]
)
def test_the_unsupported_meal_and_schedule_guidance_is_unchanged(composite: CompositeStructuredService, question: str) -> None:
    answer = composite.answer(question)
    assert answer is not None and answer.content != GUIDANCE
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE and answer.result.structured is None


def test_the_timetable_path_is_asked_after_meals_and_schedule(composite: CompositeStructuredService) -> None:
    assert [type(p).__name__ for p in composite._paths] == [
        "StructuredMealService",
        "StructuredScheduleService",
        "StructuredTimetableService",
    ]
