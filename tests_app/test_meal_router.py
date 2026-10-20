"""The meal-question router (R3): what it routes, what it refuses to guess, and where the day changes.

The router's contract is asymmetric on purpose. A question it routes is answered from NEIS data
with no model in the loop, so a wrong route is a wrong answer; a question it does not route simply
takes the RAG path it always took. Every ambiguity therefore resolves to `None`.
"""

from __future__ import annotations

import datetime as dt

import pytest

from dask.application.meal_router import (
    KST,
    MAX_QUERY_LENGTH,
    MealClassification,
    MealIntent,
    MealRoute,
    RouteScope,
    UnsupportedReason,
    classify_meal_question,
    route_meal_question,
)
from dask.structured_lookup.models import MealType

D = dt.date
MON = dt.datetime(2026, 10, 19, 10, 0, tzinfo=KST)  # a Monday


def route(query: str, now: dt.datetime = MON) -> MealRoute | None:
    return route_meal_question(query, now)


# ------------------------------------------------------------------ what is routed


@pytest.mark.parametrize(
    "query,scope,first,last,meal",
    [
        ("오늘 급식 뭐야?", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), None),
        ("오늘 급식 알려줘", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), None),
        ("오늘 식단 알려줘", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), None),
        ("내일 급식 뭐야", RouteScope.TOMORROW, D(2026, 10, 20), D(2026, 10, 20), None),
        ("내일 점심 알려줘.", RouteScope.TOMORROW, D(2026, 10, 20), D(2026, 10, 20), MealType.LUNCH),
        ("내일 중식 뭐 나와?", RouteScope.TOMORROW, D(2026, 10, 20), D(2026, 10, 20), MealType.LUNCH),
        ("오늘 조식 알려줘", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), MealType.BREAKFAST),
        ("오늘 석식 뭐야", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), MealType.DINNER),
        ("내일 아침 급식 알려줘", RouteScope.TOMORROW, D(2026, 10, 20), D(2026, 10, 20), MealType.BREAKFAST),
        ("오늘 저녁 메뉴 뭐야", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), MealType.DINNER),
        ("2026-10-21 급식 알려줘", RouteScope.DATE, D(2026, 10, 21), D(2026, 10, 21), None),
        ("2026-10-21 점심", RouteScope.DATE, D(2026, 10, 21), D(2026, 10, 21), MealType.LUNCH),
        ("2026-1-5 급식", RouteScope.DATE, D(2026, 1, 5), D(2026, 1, 5), None),
        ("2026년 10월 21일 급식", RouteScope.DATE, D(2026, 10, 21), D(2026, 10, 21), None),
        ("10월 21일 급식 뭐야?", RouteScope.DATE, D(2026, 10, 21), D(2026, 10, 21), None),
        ("10월 21일 석식", RouteScope.DATE, D(2026, 10, 21), D(2026, 10, 21), MealType.DINNER),
        ("이번 주 급식 알려줘", RouteScope.WEEK, D(2026, 10, 19), D(2026, 10, 25), None),
        ("이번주 급식", RouteScope.WEEK, D(2026, 10, 19), D(2026, 10, 25), None),
        ("금주 식단", RouteScope.WEEK, D(2026, 10, 19), D(2026, 10, 25), None),
        ("이번 주 점심 알려줘", RouteScope.WEEK, D(2026, 10, 19), D(2026, 10, 25), MealType.LUNCH),
        ("  오늘   급식   뭐야?  ", RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), None),
    ],
)
def test_a_certain_meal_question_is_routed(query, scope, first, last, meal) -> None:
    assert route(query) == MealRoute(scope, first, last, meal)


# ------------------------------------------------ what is not guessed (goes to RAG)


@pytest.mark.parametrize(
    "query",
    [
        # no date to answer for
        "급식 뭐야?", "점심 메뉴 알려줘", "급식이 어떻게 나와?", "식단",
        # a date, but not a menu question
        "오늘 급식 시간 알려줘", "오늘 점심시간 언제야?", "내일 점심 신청 방법", "오늘 급식비 납부 언제까지?",
        "급식비 면제 대상이 누구야 오늘", "오늘 저녁 자습 시간", "내일 아침 조회 몇 시야", "오늘 점심 먹고 외출 가능해?",
        "내일 점심 때 체험학습 신청해도 돼?",
        # a meal word is not a menu question without a food word (저녁/아침 alone)
        "오늘 저녁 알려줘", "내일 아침 알려줘", "오늘 저녁 일정 알려줘",
        # not a meal at all
        "오늘 날씨 어때?", "오늘 일정 알려줘", "내일 시험 있어?", "기숙사 귀사 시간", "2026-10-21", "",
        # school schedule words
        "10월 학사일정 알려줘", "오늘 급식 행사 있어?", "여름방학 급식",
        # a date expression this router does not read — never guessed
        "어제 급식 뭐였어", "모레 급식 알려줘", "내일모레 급식", "다음 주 급식 알려줘", "다음주 급식", "지난 주 급식",
        "이번 달 급식", "다음 달 급식 알려줘", "금요일 급식 뭐야", "이번 주 금요일 점심", "주말 급식", "매일 급식",
        "오늘부터 내일까지 급식", "10월 21일부터 급식", "평일 급식",
        # two dates, or a date that does not exist
        "오늘 내일 급식 알려줘", "오늘 2026-10-21 급식", "내일 급식이랑 이번 주 급식", "2026-10-21 2026-10-22 급식",
        "2026-02-30 급식", "2026-13-01 급식", "2월 30일 급식", "13월 1일 급식", "0월 5일 급식", "3000-01-01 급식",
        # two meal types is not "all of them"
        "오늘 점심 저녁 급식", "내일 조식 석식 알려줘",
        # over the length cap
        "오늘 급식 " + "알려주세요 " * 30,
    ],
)
def test_an_uncertain_question_is_not_routed(query: str) -> None:
    assert route(query) is None


def test_the_length_cap_is_the_only_reason_a_long_question_is_refused() -> None:
    ok = "오늘 급식 알려줘"
    assert route(ok) is not None
    assert route("오늘 급식 알려줘 " + "가" * MAX_QUERY_LENGTH) is None


def test_a_followup_without_its_own_meal_and_date_is_not_recognised() -> None:
    """Follow-ups are out of scope for R3: the router never reads the conversation."""
    for query in ("그럼 내일은?", "내일은 뭐야?", "저녁은?", "그날 점심은?"):
        assert route(query) is None


def test_the_router_is_deterministic() -> None:
    assert [route("오늘 급식 뭐야?") for _ in range(5)] == [route("오늘 급식 뭐야?")] * 5


# ------------------------------------------------------------ KST and day boundaries


@pytest.mark.parametrize(
    "now,today",
    [
        (dt.datetime(2026, 10, 19, 0, 0, tzinfo=KST), D(2026, 10, 19)),                 # the first minute
        (dt.datetime(2026, 10, 19, 23, 59, 59, tzinfo=KST), D(2026, 10, 19)),           # the last second
        (dt.datetime(2026, 10, 20, 0, 0, tzinfo=KST), D(2026, 10, 20)),                 # the next day
        (dt.datetime(2026, 10, 19, 14, 59, tzinfo=dt.UTC), D(2026, 10, 19)),            # 23:59 KST
        (dt.datetime(2026, 10, 19, 15, 0, tzinfo=dt.UTC), D(2026, 10, 20)),             # 00:00 KST next day
        (dt.datetime(2026, 10, 19, 15, 30, tzinfo=dt.UTC), D(2026, 10, 20)),
        (dt.datetime(2026, 10, 19, 12, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5))), D(2026, 10, 20)),  # 02:00 KST
    ],
)
def test_today_is_the_kst_date_whatever_zone_the_clock_carries(now: dt.datetime, today: dt.date) -> None:
    assert route("오늘 급식", now).first == today
    assert route("내일 급식", now).first == today + dt.timedelta(days=1)


def test_a_naive_clock_is_refused() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        route_meal_question("오늘 급식", dt.datetime(2026, 10, 19, 10, 0))


@pytest.mark.parametrize(
    "day,monday",
    [
        (D(2026, 10, 19), D(2026, 10, 19)),  # Monday
        (D(2026, 10, 22), D(2026, 10, 19)),
        (D(2026, 10, 25), D(2026, 10, 19)),  # Sunday still belongs to the week that began on Monday
        (D(2026, 10, 26), D(2026, 10, 26)),
        (D(2026, 12, 31), D(2026, 12, 28)),  # the week crosses the new year
        (D(2027, 1, 1), D(2026, 12, 28)),
    ],
)
def test_this_week_is_monday_to_sunday(day: dt.date, monday: dt.date) -> None:
    now = dt.datetime.combine(day, dt.time(12, 0), tzinfo=KST)
    assert route("이번 주 급식", now) == MealRoute(RouteScope.WEEK, monday, monday + dt.timedelta(days=6), None)


def test_a_sunday_night_utc_clock_is_already_monday_in_seoul() -> None:
    now = dt.datetime(2026, 10, 25, 16, 0, tzinfo=dt.UTC)  # Mon 01:00 KST
    assert route("이번 주 급식", now).first == D(2026, 10, 26)


@pytest.mark.parametrize(
    "today,query,expected",
    [
        (D(2026, 10, 19), "10월 20일 급식", D(2026, 10, 20)),
        (D(2026, 10, 19), "1월 5일 급식", D(2027, 1, 5)),       # inside the academic year that contains today
        (D(2026, 10, 19), "3월 2일 급식", D(2026, 3, 2)),
        (D(2027, 1, 20), "12월 1일 급식", D(2026, 12, 1)),       # January belongs to the year that began last March
        (D(2027, 1, 20), "2월 3일 급식", D(2027, 2, 3)),
        (D(2027, 2, 28), "3월 1일 급식", D(2026, 3, 1)),
        (D(2027, 3, 1), "3월 1일 급식", D(2027, 3, 1)),          # the new academic year starts on March 1
        (D(2028, 1, 10), "2월 29일 급식", D(2028, 2, 29)),       # a real leap day
    ],
)
def test_a_date_without_a_year_is_read_inside_the_academic_year(today, query, expected) -> None:
    now = dt.datetime.combine(today, dt.time(12, 0), tzinfo=KST)
    assert route(query, now).first == expected


def test_an_explicit_year_is_never_reinterpreted() -> None:
    assert route("2027-03-03 급식").first == D(2027, 3, 3)  # outside the cache window: the lookup says so
    assert route("2025년 3월 4일 급식").first == D(2025, 3, 4)


def test_a_feb_29_that_does_not_exist_is_not_routed() -> None:
    now = dt.datetime(2026, 10, 19, 12, 0, tzinfo=KST)  # AY 2026/27: Feb 2027 has no 29th
    assert route("2월 29일 급식", now) is None


# ----------------- every guard word is enough on its own (none is propped up by another guard)

from dask.application import meal_router  # noqa: E402


@pytest.mark.parametrize("word", meal_router._NOT_A_MENU_QUESTION)
def test_each_not_a_menu_word_alone_keeps_a_dated_meal_question_out(word: str) -> None:
    assert route("오늘 급식 알려줘") is not None            # the question is routable without the word …
    assert route(f"오늘 급식 {word}") is None                # … and the word alone makes it uncertain


@pytest.mark.parametrize("word", meal_router._UNSUPPORTED_DATE_WORDS)
def test_each_unsupported_date_word_alone_keeps_a_dated_meal_question_out(word: str) -> None:
    assert route(f"오늘 급식 {word}") is None
    assert route(f"내일 점심 {word}") is None


@pytest.mark.parametrize(
    "query",
    ["오늘 급식비 알려줘", "내일 급식 모레 알려줘", "오늘 급식 어제랑 달라?", "오늘 급식 다음 주도 알려줘",
     "오늘 급식 금요일에도 같아?", "내일 점심 다음달에도 나와?"],
)
def test_a_valid_date_next_to_an_unreadable_one_is_not_routed(query: str) -> None:
    assert route(query) is None


# ============================== SUPPORTED_MEAL / UNSUPPORTED_MEAL / NOT_MEAL (classification)

R = UnsupportedReason


def classify(query: str, now: dt.datetime = MON) -> MealClassification:
    return classify_meal_question(query, now)


@pytest.mark.parametrize(
    "query,reason",
    [
        # a date expression this router does not read: clearly a meal question, never retrieved
        ("어제 급식 뭐였어", R.DATE_EXPRESSION), ("모레 급식 알려줘", R.DATE_EXPRESSION),
        ("다음 주 급식 알려줘", R.DATE_EXPRESSION), ("다음주 급식", R.DATE_EXPRESSION),
        ("지난 주 급식", R.DATE_EXPRESSION), ("이번 달 급식", R.DATE_EXPRESSION),
        ("금요일 급식 뭐야", R.DATE_EXPRESSION), ("이번 주 금요일 점심", R.DATE_EXPRESSION),
        ("주말 급식", R.DATE_EXPRESSION), ("오늘부터 내일까지 급식", R.DATE_EXPRESSION),
        ("10월 21일부터 급식", R.DATE_EXPRESSION), ("어제 저녁 뭐 먹었어", R.DATE_EXPRESSION),
        ("오늘 급식 어제랑 달라?", R.DATE_EXPRESSION),   # a supported date next to an unreadable one
        # two dates, two meal types, a date that does not exist
        ("오늘 내일 급식 알려줘", R.AMBIGUOUS_DATE), ("내일 급식이랑 이번 주 급식", R.AMBIGUOUS_DATE),
        ("2026-10-21 2026-10-22 급식", R.AMBIGUOUS_DATE),
        ("오늘 점심 저녁 급식", R.AMBIGUOUS_MEAL_TYPE), ("내일 조식 석식 알려줘", R.AMBIGUOUS_MEAL_TYPE),
        ("2026-02-30 급식", R.INVALID_DATE), ("2월 30일 급식", R.INVALID_DATE), ("13월 1일 급식", R.INVALID_DATE),
        ("3000-01-01 급식", R.INVALID_DATE),
        # a menu request that names no day
        ("급식 메뉴 알려줘", R.NO_DATE), ("점심 메뉴 알려줘", R.NO_DATE), ("식단 알려줘", R.NO_DATE),
        ("급식 뭐 나와?", R.NO_DATE),
    ],
)
def test_a_clear_meal_question_in_an_unreadable_form_is_unsupported_not_rag(query: str, reason: R) -> None:
    result = classify(query)
    assert result == MealClassification(MealIntent.UNSUPPORTED_MEAL, reason=reason)
    assert route(query) is None                      # the pre-existing entry point still says "not routed"


@pytest.mark.parametrize(
    "query",
    [
        # administrative questions about meals go to RAG whatever date words they carry
        "급식비 얼마예요?", "급식비 납부 언제까지?", "급식비 면제 대상이 누구야", "오늘 급식비 납부", "다음 주 급식비 내야 해?",
        "점심시간이 몇 시야?", "점심시간 알려줘", "내일 점심시간 언제야", "어제 점심시간",
        "급식 알레르기 신청 방법 알려줘", "급식 신청은 어디서 해?", "급식 알레르기 신청", "다음 주 급식 신청",
        "급식 지원 대상", "급식 규정 알려줘", "급식실 위치 알려줘", "급식 도우미 모집", "급식 만족도 조사", "급식 공지 있어?",
        # not about meals
        "기숙사 귀사 시간 알려줘", "다음 주 시험 일정", "어제 일정 뭐였어", "오늘 날씨 어때?", "금요일 방과후 신청",
        # a meal word without a menu request and without a day
        "급식 뭐야?", "급식이 맛있어?", "저녁은?", "점심", "",
        # follow-ups are not read
        "그럼 내일은?", "내일은 뭐야?",
        # a weak word is not a meal without a food word
        "어제 저녁 일정 알려줘", "오늘 아침 알려줘",
        # over the length cap
        "오늘 급식 " + "알려주세요 " * 30,
    ],
)
def test_an_administrative_or_unrelated_question_is_not_a_meal_question(query: str) -> None:
    assert classify(query) == MealClassification(MealIntent.NOT_MEAL)


def test_misrouting_regression_the_questions_found_in_the_r2_r3_integration_test() -> None:
    """Each question the integration run sent: supported ones stay supported, the rest go where they belong."""
    expected = {
        "오늘 급식 뭐야?": MealIntent.SUPPORTED_MEAL,
        "내일 점심 알려줘.": MealIntent.SUPPORTED_MEAL,
        "이번 주 급식 알려줘.": MealIntent.SUPPORTED_MEAL,
        "2026-11-09 급식 알려줘.": MealIntent.SUPPORTED_MEAL,
        "10월 22일 석식 뭐야?": MealIntent.SUPPORTED_MEAL,
        "오늘 점심에 알레르기 유발 음식 있어?": MealIntent.SUPPORTED_MEAL,
        "오늘 저녁 뭐 나와?": MealIntent.SUPPORTED_MEAL,          # was RAG: 저녁 had no food word
        "내일 아침 급식 있어?": MealIntent.SUPPORTED_MEAL,
        "어제 급식 뭐였어?": MealIntent.UNSUPPORTED_MEAL,
        "다음 주 급식 알려줘": MealIntent.UNSUPPORTED_MEAL,
        "금요일 급식 알려줘": MealIntent.UNSUPPORTED_MEAL,
        "급식 메뉴 알려줘": MealIntent.UNSUPPORTED_MEAL,
        "점심시간이 몇 시야?": MealIntent.NOT_MEAL,
        "급식비 얼마예요?": MealIntent.NOT_MEAL,
        "급식 알레르기 신청 방법 알려줘": MealIntent.NOT_MEAL,
        "개학일이 언제야?": MealIntent.NOT_MEAL,
        "도서관 운영시간 알려줘": MealIntent.NOT_MEAL,
        "오늘 급식이랑 학사일정 알려줘": MealIntent.NOT_MEAL,
    }
    assert {q: classify(q).intent for q in expected} == expected


@pytest.mark.parametrize("word", ("아침", "저녁"))
def test_a_weak_meal_word_with_a_non_meal_use_stays_out_even_with_the_new_food_phrase(word: str) -> None:
    assert classify(f"오늘 {word} 조회 때 선생님 나와?").intent is MealIntent.NOT_MEAL
    assert classify(f"내일 {word} 자습 뭐 해?").intent is MealIntent.NOT_MEAL


def test_the_supported_expressions_were_not_widened() -> None:
    """The unsupported path adds no readable date expression: a day word outside the list is still unreadable."""
    for query in ("어제 급식", "모레 급식", "다음 주 급식", "금요일 급식", "이번 달 급식", "그제 급식"):
        assert classify(query).intent is MealIntent.UNSUPPORTED_MEAL and route(query) is None
    for query in ("오늘 급식", "내일 급식", "이번 주 급식", "2026-10-21 급식", "2026년 10월 21일 급식", "10월 21일 급식"):
        assert classify(query).intent is MealIntent.SUPPORTED_MEAL


def test_route_meal_question_is_exactly_the_route_of_a_supported_classification() -> None:
    for query in ("오늘 급식 뭐야?", "어제 급식", "급식비", "이번 주 점심", "급식 메뉴", "기숙사", "내일 아침 급식 있어?"):
        result = classify(query)
        assert route(query) == result.route
        assert (result.route is not None) is (result.intent is MealIntent.SUPPORTED_MEAL)


def test_a_classification_cannot_carry_a_route_or_reason_for_the_wrong_intent() -> None:
    some_route = MealRoute(RouteScope.TODAY, D(2026, 10, 19), D(2026, 10, 19), None)
    with pytest.raises(ValueError):
        MealClassification(MealIntent.NOT_MEAL, route=some_route)
    with pytest.raises(ValueError):
        MealClassification(MealIntent.SUPPORTED_MEAL)
    with pytest.raises(ValueError):
        MealClassification(MealIntent.UNSUPPORTED_MEAL)
    with pytest.raises(ValueError):
        MealClassification(MealIntent.SUPPORTED_MEAL, route=some_route, reason=R.NO_DATE)


def test_classification_is_deterministic_and_needs_an_aware_clock() -> None:
    assert [classify("어제 급식") for _ in range(3)] == [classify("어제 급식")] * 3
    with pytest.raises(ValueError, match="timezone-aware"):
        classify_meal_question("어제 급식", dt.datetime(2026, 10, 19, 10, 0))
