"""`read_timetable_request`: what the lookup path reads from a question the gate already called a timetable lookup.

The gate (`classify_timetable_question`) is unchanged and keeps its own tests (`test_timetable_router.py`); what is
pinned here is that the reader agrees with it on every question, reads the day, grade, class and period exactly
as the specification says, and says *why* in a code — never in the question's words — when it cannot.
"""

from __future__ import annotations

import datetime as dt
import unicodedata

import pytest

from dask.application.meal_router import KST, RouteScope
from dask.application.timetable_router import (
    MAX_PERIOD,
    TimetableIntent,
    TimetableRead,
    TimetableRoute,
    UnsupportedTimetableReason,
    classify_timetable_question,
    read_timetable_request,
)
from tests_app.test_timetable_router import LOOKUP, NOT_TIMETABLE

R = UnsupportedTimetableReason
D = dt.date
NOW = dt.datetime(2026, 11, 12, 9, 0, tzinfo=KST)  # a Thursday


def read(question: str, now: dt.datetime = NOW) -> TimetableRead | None:
    return read_timetable_request(question, now)


def route(question: str, now: dt.datetime = NOW) -> TimetableRoute:
    result = read(question, now)
    assert result is not None and result.route is not None, (question, result)
    return result.route


def reason(question: str, now: dt.datetime = NOW) -> UnsupportedTimetableReason:
    result = read(question, now)
    assert result is not None and result.reason is not None, (question, result)
    return result.reason


# ------------------------------------------------------------------ the reader agrees with the gate


@pytest.mark.parametrize("question", LOOKUP)
def test_every_question_the_gate_calls_a_lookup_is_read_or_refused_with_a_code(question: str) -> None:
    result = read(question)
    assert result is not None
    assert (result.route is None) is not (result.reason is None)


@pytest.mark.parametrize("question", NOT_TIMETABLE)
def test_every_question_the_gate_leaves_to_retrieval_is_not_read(question: str) -> None:
    assert classify_timetable_question(question).intent is TimetableIntent.NOT_TIMETABLE
    assert read(question) is None


def test_the_gate_is_what_the_reader_asks_first() -> None:
    """'시간표는 어디서 확인해?' mentions a timetable but is administrative: the reader never sees a date or class."""
    assert read("2학년 1반 시간표는 어디서 확인해?") is None
    assert read("2학년 1반 오늘 시간표 변경 신청 방법") is None
    assert read("2학년 1반 오늘 급식 시간표") is None  # a meal word: the meal path's
    assert read("2학년 1반 오늘 학사일정 시간표") is None  # a schedule word: the schedule path's


# ------------------------------------------------------------------ what is read


@pytest.mark.parametrize(
    ("question", "scope", "first", "last", "grade", "class_name", "period"),
    [
        ("2학년 1반 오늘 시간표", RouteScope.TODAY, D(2026, 11, 12), D(2026, 11, 12), 2, "1", None),
        ("2학년 1반 내일 시간표 알려줘", RouteScope.TOMORROW, D(2026, 11, 13), D(2026, 11, 13), 2, "1", None),
        ("3학년 4반 이번 주 시간표", RouteScope.WEEK, D(2026, 11, 9), D(2026, 11, 15), 3, "4", None),
        ("1학년 2반 금주 시간표", RouteScope.WEEK, D(2026, 11, 9), D(2026, 11, 15), 1, "2", None),
        ("2학년 1반 2026-11-20 시간표", RouteScope.DATE, D(2026, 11, 20), D(2026, 11, 20), 2, "1", None),
        ("2학년 1반 2026년 11월 20일 시간표", RouteScope.DATE, D(2026, 11, 20), D(2026, 11, 20), 2, "1", None),
        ("2학년 1반 11월 20일 시간표", RouteScope.DATE, D(2026, 11, 20), D(2026, 11, 20), 2, "1", None),
        ("2학년 1반 오늘 3교시 과목 알려줘", RouteScope.TODAY, D(2026, 11, 12), D(2026, 11, 12), 2, "1", 3),
        ("2학년 1반 내일 2교시 무슨 과목이야?", RouteScope.TOMORROW, D(2026, 11, 13), D(2026, 11, 13), 2, "1", 2),
        ("3학년 2반 이번 주 1교시 시간표", RouteScope.WEEK, D(2026, 11, 9), D(2026, 11, 15), 3, "2", 1),
        ("오늘 시간표 2학년 12반", RouteScope.TODAY, D(2026, 11, 12), D(2026, 11, 12), 2, "12", None),
        ("  2학년   1반   오늘   시간표  ", RouteScope.TODAY, D(2026, 11, 12), D(2026, 11, 12), 2, "1", None),
        ("2 학년 1 반 오늘 시간표", RouteScope.TODAY, D(2026, 11, 12), D(2026, 11, 12), 2, "1", None),
        ("2학년 1반 시간표 바뀌었어? 내일", RouteScope.TOMORROW, D(2026, 11, 13), D(2026, 11, 13), 2, "1", None),
    ],
)
def test_a_readable_question_resolves_to_its_route(
    question: str, scope: RouteScope, first: dt.date, last: dt.date, grade: int, class_name: str, period: int | None
) -> None:
    assert route(question) == TimetableRoute(scope, first, last, grade, class_name, period)


def test_the_unicode_form_of_the_question_does_not_matter() -> None:
    question = "2학년 1반 오늘 시간표"
    assert route(unicodedata.normalize("NFD", question)) == route(unicodedata.normalize("NFC", question))


def test_the_week_runs_monday_to_sunday_whichever_day_it_is_asked() -> None:
    for offset in range(7):
        now = dt.datetime(2026, 11, 9 + offset, 12, 0, tzinfo=KST)
        found = route("2학년 1반 이번 주 시간표", now)
        assert (found.first, found.last) == (D(2026, 11, 9), D(2026, 11, 15)), now


def test_today_is_the_day_in_seoul_not_in_utc() -> None:
    """00:30 KST on the 12th is still the 11th in UTC."""
    now = dt.datetime(2026, 11, 11, 15, 30, tzinfo=dt.UTC)
    assert route("2학년 1반 오늘 시간표", now).first == D(2026, 11, 12)


@pytest.mark.parametrize(
    ("question", "now", "expected"),
    [
        ("2학년 1반 3월 3일 시간표", NOW, D(2026, 3, 3)),         # the academic year runs March to February
        ("2학년 1반 2월 3일 시간표", NOW, D(2027, 2, 3)),
        ("2학년 1반 11월 5일 시간표", dt.datetime(2027, 2, 10, 9, tzinfo=KST), D(2026, 11, 5)),
        ("2학년 1반 3월 3일 시간표", dt.datetime(2027, 2, 10, 9, tzinfo=KST), D(2026, 3, 3)),
    ],
)
def test_a_date_without_a_year_is_read_inside_the_academic_year_of_today(
    question: str, now: dt.datetime, expected: dt.date
) -> None:
    assert route(question, now).first == expected


# ------------------------------------------------------------------ what cannot be read, and why


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("2학년 1반 어제 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 다음 주 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 금요일 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 모레 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 내일모레 시간표", R.DATE_EXPRESSION),  # contains 내일: the unsupported word wins
        ("2학년 1반 이번 달 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 월요일부터 시간표", R.DATE_EXPRESSION),
        ("2학년 1반 오늘 내일 시간표", R.AMBIGUOUS_DATE),
        ("2학년 1반 오늘 이번 주 시간표", R.AMBIGUOUS_DATE),
        ("2학년 1반 11월 20일 11월 21일 시간표", R.AMBIGUOUS_DATE),
        ("2학년 1반 2월 30일 시간표", R.INVALID_DATE),
        ("2학년 1반 2026-13-01 시간표", R.INVALID_DATE),
        ("2학년 1반 시간표", R.NO_DATE),
        ("2학년 1반 시간표 알려줘", R.NO_DATE),
        ("시간표", R.NO_DATE),
        ("오늘 시간표", R.NO_CLASS),
        ("내일 2학년 시간표", R.NO_CLASS),
        ("이번 주 3반 시간표", R.NO_CLASS),
        ("오늘 1교시 뭐야?", R.NO_CLASS),
        ("4학년 1반 오늘 시간표", R.INVALID_GRADE),
        ("0학년 1반 오늘 시간표", R.INVALID_GRADE),
        ("1학년 2학년 1반 오늘 시간표", R.AMBIGUOUS_GRADE),
        ("2학년 0반 오늘 시간표", R.INVALID_CLASS),
        ("2학년 100반 오늘 시간표", R.INVALID_CLASS),
        ("2학년 1반 2반 오늘 시간표", R.AMBIGUOUS_CLASS),
        ("2학년 1반 오늘 0교시 뭐야?", R.INVALID_PERIOD),
        ("2학년 1반 오늘 10교시 뭐야?", R.INVALID_PERIOD),
        ("2학년 1반 오늘 1교시 2교시 뭐야?", R.AMBIGUOUS_PERIOD),
    ],
)
def test_a_question_that_cannot_be_read_gets_a_reason_code(question: str, expected: UnsupportedTimetableReason) -> None:
    assert reason(question) is expected


def test_the_first_problem_decides_the_reason_in_a_fixed_order() -> None:
    """date → ambiguity of date → grade/class/period ambiguity and range → missing grade or class."""
    assert reason("4학년 오늘 내일 시간표") is R.AMBIGUOUS_DATE
    assert reason("4학년 오늘 시간표") is R.INVALID_GRADE  # a grade is wrong before a class is missing
    assert reason("어제 4학년 시간표") is R.DATE_EXPRESSION


def test_the_period_bounds_are_a_sanity_range_not_the_schools_periods() -> None:
    assert route(f"2학년 1반 오늘 {MAX_PERIOD}교시 뭐야?").period == MAX_PERIOD
    assert reason(f"2학년 1반 오늘 {MAX_PERIOD + 1}교시 뭐야?") is R.INVALID_PERIOD


def test_a_reason_is_a_code_that_repeats_nothing_from_the_question() -> None:
    result = read("2학년 1반 어제 시간표")
    assert result is not None and result.route is None
    text = repr(result)
    for fragment in ("2학년", "1반", "어제", "시간표"):
        assert fragment not in text


# ------------------------------------------------------------------ shape and purity


def test_a_read_has_a_route_or_a_reason_not_both_and_not_neither() -> None:
    with pytest.raises(ValueError):
        TimetableRead()
    with pytest.raises(ValueError):
        TimetableRead(route=route("2학년 1반 오늘 시간표"), reason=R.NO_DATE)


def test_a_naive_clock_is_refused() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        read_timetable_request("2학년 1반 오늘 시간표", dt.datetime(2026, 11, 12, 9, 0))  # noqa: DTZ001 - naive on purpose


def test_the_read_is_deterministic_for_a_given_clock_and_immutable() -> None:
    first = read("2학년 1반 이번 주 2교시 뭐야?")
    assert first == read("2학년 1반 이번 주 2교시 뭐야?")
    assert first is not None and first.route is not None
    with pytest.raises(AttributeError):
        first.route.grade = 3  # type: ignore[misc]


def test_the_original_reasons_are_still_there() -> None:
    """A-stage code and tests name `LOOKUP_NOT_IMPLEMENTED`; adding reasons did not take it away."""
    assert R.LOOKUP_NOT_IMPLEMENTED.value == "LOOKUP_NOT_IMPLEMENTED"
    assert classify_timetable_question("오늘 시간표").reason is R.LOOKUP_NOT_IMPLEMENTED
