"""The rule-based schedule router: what it reads, what it declines, and that it never overlaps the meal router."""

from __future__ import annotations

import datetime as dt

import pytest

from dask.application.meal_router import MealIntent, RouteScope, classify_meal_question
from dask.application.schedule_router import (
    ScheduleIntent,
    UnsupportedScheduleReason,
    classify_schedule_question,
    route_schedule_question,
)

KST = dt.timezone(dt.timedelta(hours=9))
NOW = dt.datetime(2026, 11, 6, 10, 0, tzinfo=KST)  # a Friday
D = dt.date
R = UnsupportedScheduleReason

SUPPORTED = [
    # The five questions the task names.
    ("오늘 학사일정 알려줘", RouteScope.TODAY, D(2026, 11, 6), D(2026, 11, 6), None),
    ("내일 학교 행사 있어?", RouteScope.TOMORROW, D(2026, 11, 7), D(2026, 11, 7), None),
    ("이번 주 학사일정 알려줘", RouteScope.WEEK, D(2026, 11, 2), D(2026, 11, 8), None),
    ("11월 10일 학교 일정 알려줘", RouteScope.DATE, D(2026, 11, 10), D(2026, 11, 10), None),
    ("2026년 11월 10일 학사일정 알려줘", RouteScope.DATE, D(2026, 11, 10), D(2026, 11, 10), None),
    # Other spellings of the same things.
    ("2026-11-10 학사일정", RouteScope.DATE, D(2026, 11, 10), D(2026, 11, 10), None),
    ("이번주 학교 행사", RouteScope.WEEK, D(2026, 11, 2), D(2026, 11, 8), None),
    ("금주 학사일정", RouteScope.WEEK, D(2026, 11, 2), D(2026, 11, 8), None),
    ("  오늘   학교  일정  ", RouteScope.TODAY, D(2026, 11, 6), D(2026, 11, 6), None),
    # A weak term (bare 일정 / 행사) with exactly one supported date.
    ("내일 일정 알려줘", RouteScope.TOMORROW, D(2026, 11, 7), D(2026, 11, 7), None),
    ("오늘 행사 있어?", RouteScope.TODAY, D(2026, 11, 6), D(2026, 11, 6), None),
    # A date without a year is read inside the academic year that contains `now`.
    ("1월 5일 학교 행사", RouteScope.DATE, D(2027, 1, 5), D(2027, 1, 5), None),
    ("3월 2일 학사일정", RouteScope.DATE, D(2026, 3, 2), D(2026, 3, 2), None),
    # A grade.
    ("2학년 오늘 학사일정", RouteScope.TODAY, D(2026, 11, 6), D(2026, 11, 6), 2),
    ("이번 주 3학년 학교 행사 알려줘", RouteScope.WEEK, D(2026, 11, 2), D(2026, 11, 8), 3),
    ("2026학년도 3월 2일 학사일정", RouteScope.DATE, D(2026, 3, 2), D(2026, 3, 2), None),  # 학년도 is not a grade
]


@pytest.mark.parametrize(("question", "scope", "first", "last", "grade"), SUPPORTED)
def test_supported_questions_resolve_to_a_route(question, scope, first, last, grade) -> None:
    classification = classify_schedule_question(question, NOW)
    assert classification.intent is ScheduleIntent.SUPPORTED_SCHEDULE, question
    route = classification.route
    assert (route.scope, route.first, route.last, route.grade) == (scope, first, last, grade)
    assert route_schedule_question(question, NOW) == route


UNSUPPORTED = [
    ("다음 주 학사일정 알려줘", R.DATE_EXPRESSION),
    ("이번 달 학사일정", R.DATE_EXPRESSION),
    ("어제 학교 행사 뭐였어?", R.DATE_EXPRESSION),
    ("금요일 학교 일정", R.DATE_EXPRESSION),
    ("11월 10일부터 11월 12일까지 학사일정", R.DATE_EXPRESSION),
    ("1학기 학사일정", R.DATE_EXPRESSION),
    ("다음 학교 행사 알려줘", R.DATE_EXPRESSION),
    ("올해 학사일정 보여줘", R.DATE_EXPRESSION),
    ("11월 10일 11월 12일 학사일정", R.AMBIGUOUS_DATE),
    ("오늘 내일 학교 일정", R.AMBIGUOUS_DATE),
    ("오늘 이번 주 학사일정", R.AMBIGUOUS_DATE),
    ("2월 30일 학교 일정", R.INVALID_DATE),
    ("13월 1일 학사일정", R.INVALID_DATE),
    ("2026-02-30 학사일정", R.INVALID_DATE),
    ("학사일정 알려줘", R.NO_DATE),
    ("학교 행사 있어?", R.NO_DATE),
    ("2026학년도 학사일정 알려줘", R.NO_DATE),
    ("4학년 오늘 학사일정", R.INVALID_GRADE),
    ("0학년 오늘 학사일정", R.INVALID_GRADE),
    ("1학년 2학년 오늘 학사일정", R.AMBIGUOUS_GRADE),
]


@pytest.mark.parametrize(("question", "reason"), UNSUPPORTED)
def test_a_clear_schedule_question_in_an_unreadable_form_is_declined_with_a_reason(question, reason) -> None:
    classification = classify_schedule_question(question, NOW)
    assert classification.intent is ScheduleIntent.UNSUPPORTED_SCHEDULE, question
    assert classification.reason is reason and classification.route is None


NOT_SCHEDULE = [
    # Named in the task as unsupported: they carry no schedule term, or a topic word. They go to RAG.
    "다음 시험 언제야?",
    "다음 방학은 언제야?",
    "2학년 1반 내일 시간표 알려줘",
    # Named in the task as questions that must reach the RAG pipeline.
    "학교 행사 참여 규정이 뭐야?",
    "체험학습 신청 방법 알려줘",
    "시험 성적 처리 기준이 뭐야?",
    # Administrative / other-topic questions that mention a schedule word.
    "학사일정 언제 나와?",
    "오늘 학교 행사 몇 시에 해?",
    "학교 행사 사진 어디서 봐?",
    "내일 일정 신청 방법",
    "중간고사 시험 일정 알려줘",
    "방학 일정이 어떻게 돼?",
    "2학년 1반 오늘 학교 일정",
    "개학식 일정 알려줘",
    # A bare term without a date, or with a date it cannot read, is never hijacked.
    "일정 알려줘",
    "다음 주 일정",
    "행사 후기 알려줘",
    # Not about the schedule at all.
    "기숙사 외박 규정 알려줘",
    "오늘 날씨 어때?",
    "",
    "   ",
    "가" * 121,
]


@pytest.mark.parametrize("question", NOT_SCHEDULE)
def test_everything_else_is_left_to_the_rag_pipeline(question: str) -> None:
    classification = classify_schedule_question(question, NOW)
    assert classification.intent is ScheduleIntent.NOT_SCHEDULE, question
    assert classification.route is None and classification.reason is None


def test_a_naive_clock_is_refused() -> None:
    with pytest.raises(ValueError):
        classify_schedule_question("오늘 학사일정", dt.datetime(2026, 11, 6, 10, 0))


def test_the_same_question_and_clock_give_the_same_route() -> None:
    assert classify_schedule_question("내일 학교 행사 있어?", NOW) == classify_schedule_question("내일 학교 행사 있어?", NOW)


def test_relative_words_follow_the_clock_across_midnight_in_seoul() -> None:
    late = dt.datetime(2026, 11, 6, 23, 30, tzinfo=dt.UTC)  # already 11-07 08:30 in Seoul
    assert route_schedule_question("오늘 학사일정", late).first == D(2026, 11, 7)


# -- the two routers never claim the same question ------------------------------------------------

MEAL_AND_SCHEDULE_MIXES = [
    "오늘 급식 일정",
    "오늘 점심 학교 행사",
    "이번 주 식단과 학사일정",
    "점심시간 학교 일정",
    "내일 석식 행사",
    "오늘 학교 일정이랑 급식 알려줘",
    "오늘 학사일정이랑 조식 알려줘",
    "내일 급식 메뉴 학교 행사",
    "11월 10일 점심 메뉴 일정",
    "다음 주 급식 일정",
    "학사일정 알려주고 오늘 급식도",
    "급식 학사일정",
]
MEAL_ONLY = ["오늘 급식 알려줘", "내일 점심 뭐야?", "이번 주 식단", "어제 급식", "급식 메뉴 알려줘", "오늘 점심 저녁"]
SCHEDULE_ONLY = [q for q, *_ in SUPPORTED] + [q for q, _ in UNSUPPORTED]
EVERYTHING = MEAL_AND_SCHEDULE_MIXES + MEAL_ONLY + SCHEDULE_ONLY + NOT_SCHEDULE


@pytest.mark.parametrize("question", EVERYTHING)
def test_no_question_is_claimed_by_both_routers(question: str) -> None:
    meal = classify_meal_question(question, NOW).intent is not MealIntent.NOT_MEAL
    schedule = classify_schedule_question(question, NOW).intent is not ScheduleIntent.NOT_SCHEDULE
    assert not (meal and schedule), question


@pytest.mark.parametrize("question", MEAL_AND_SCHEDULE_MIXES)
def test_a_question_with_a_meal_word_is_never_a_schedule_question(question: str) -> None:
    assert classify_schedule_question(question, NOW).intent is ScheduleIntent.NOT_SCHEDULE


@pytest.mark.parametrize("question", MEAL_ONLY)
def test_meal_questions_are_not_schedule_questions(question: str) -> None:
    assert classify_schedule_question(question, NOW).intent is ScheduleIntent.NOT_SCHEDULE


@pytest.mark.parametrize("question", [q for q, *_ in SUPPORTED] + [q for q, _ in UNSUPPORTED])
def test_schedule_questions_are_not_meal_questions(question: str) -> None:
    assert classify_meal_question(question, NOW).intent is MealIntent.NOT_MEAL
