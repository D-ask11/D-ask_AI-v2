"""The structured meal service (R3): projection, answer text, and refusal to serve what it cannot.

The production projection is held to the same golden JSON as the reference oracle
(`tests_app/structured_meal_reference.py`), through the real path
question → router → `MealLookup` over a NEIS snapshot → projection → API mapper.
"""

from __future__ import annotations

import datetime as dt
import json
import socket
import urllib.request
from pathlib import Path

import pytest

from dask.api.v1.mappers import to_structured_response
from dask.application.meal_router import KST, UnsupportedReason
from dask.application.structured_meal import (
    MealContractViolation,
    StructuredMealService,
    project_meal,
    render_meal_answer,
    render_unsupported_meal_answer,
)
from dask.conversation.models import ResultType
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup import MEALS, JsonSnapshotStore, MealLookup
from dask.structured_lookup.meal_lookup import DayLookup
from dask.structured_lookup.models import Dish, MealRecord, MealType
from tests_app.structured_meal_reference import assert_meal_contract
from tests_app.structured_meal_scenarios import (
    CONTRACT_DIR,
    FETCHED,
    ORGANIZATION,
    SCENARIOS,
    build_lookup,
)

H = dt.timedelta

# (golden file, question, how far the router's clock is from the collection time, cache age at lookup)
CASES = [
    ("meal-ok-day", "오늘 급식 알려줘", H(0), H(hours=2)),
    ("meal-ok-week-with-no-data-day", "이번 주 급식 알려줘", H(0), H(hours=2)),
    ("meal-ok-week-partially-published", "이번 주 급식 알려줘", H(days=8), H(hours=2)),
    ("meal-ok-stale-lunch-only", "2026-10-21 점심 알려줘", H(0), H(days=3)),
    ("meal-no-data", "2026-10-25 급식", H(0), H(hours=2)),
    ("meal-not-yet-published", "11월 9일 급식 뭐야?", H(0), H(hours=2)),
    ("meal-not-yet-published-week", "이번 주 급식", H(days=22), H(hours=2)),
    ("meal-out-of-window", "2027-03-03 급식", H(0), H(hours=2)),
]


def service(tmp: Path, *, router_shift: dt.timedelta = H(0), cache_age: dt.timedelta = H(hours=2)) -> StructuredMealService:
    lookup, _ = build_lookup(tmp, clock_after=cache_age)
    return StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED + router_shift + H(hours=2))


def golden(name: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


# ------------------------------------------------ the production path == the golden contract


@pytest.mark.parametrize("name,question,shift,age", CASES, ids=[c[0] for c in CASES])
def test_the_production_path_produces_exactly_the_golden_json(tmp_path: Path, name, question, shift, age) -> None:
    answer = service(tmp_path, router_shift=shift, cache_age=age).answer(question)
    assert answer is not None and answer.result.result_type is ResultType.STRUCTURED_ANSWER
    produced = to_structured_response(answer.result.structured).model_dump(mode="json")
    assert produced == golden(name)
    assert_meal_contract(produced)  # the independent checker, on what production actually emitted


@pytest.mark.parametrize("name,question,shift,age", CASES, ids=[c[0] for c in CASES])
def test_production_and_the_reference_oracle_agree(tmp_path: Path, name, question, shift, age) -> None:
    produced = to_structured_response(
        service(tmp_path, router_shift=shift, cache_age=age).answer(question).result.structured
    ).model_dump(mode="json")
    assert produced == SCENARIOS[name](tmp_path / "ref")


def test_the_eight_goldens_are_all_covered() -> None:
    assert sorted(c[0] for c in CASES) == sorted(SCENARIOS)


def test_the_result_carries_no_sources_and_one_structured_value(tmp_path: Path) -> None:
    result = service(tmp_path).answer("오늘 급식").result
    assert result.sources == () and result.structured is not None and result.structured.kind == "MEAL"


def test_as_of_is_the_collection_instant_in_utc_and_the_text_shows_it_in_kst(tmp_path: Path) -> None:
    answer = service(tmp_path).answer("오늘 급식")
    assert answer.result.structured.as_of == dt.datetime(2026, 10, 19, 6, 0, tzinfo=dt.UTC)
    assert answer.result.structured.as_of.utcoffset() == dt.timedelta(0)
    assert "마지막 확인 2026-10-19 15:00 (KST)" in answer.content


# ------------------------------------------------------------------------ the answer text


def test_the_answer_for_today(tmp_path: Path) -> None:
    assert service(tmp_path).answer("오늘 급식 알려줘").content == (
        "오늘(2026-10-19 월) 급식입니다.\n"
        "\n"
        "[조식] 갈릭버터볶음밥 (1.2.5.6.10.13.15.16.18), 김치부대볶음 (1.2.5.6.9.10.13.15.16), 돌김자반 (5), "
        "아몬드후레이크/첵스초코 (2.5.6), 미니사과 · 1167.9 Kcal\n"
        "[중식] 흑미밥, 돼지고기짜글이 (5.6.10.13), 캐릭터찐빵 (1.2.5.6), 숙주맛살볶음 (1.5.6.8), "
        "연탄불고기/파채 (5.6.10.13), 깍두기 (9) · 999.8 Kcal\n"
        "[석식] 잡곡밥 (5), 나가사끼짬뽕탕 (5.6.9.13.17.18), 오징어두부두루치기 (5.6.13.17), "
        "쫄깃한돈피자튀김 (1.2.5.6.10.12.13.15.16), 열무김치 (9) · 876.2 Kcal\n"
        "\n"
        "알레르기 번호는 NEIS 표기 그대로이며, 정확한 정보는 학교 공지를 확인해 주세요.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"
    )


def test_the_answer_for_a_day_without_data(tmp_path: Path) -> None:
    assert service(tmp_path).answer("2026-10-25 급식").content == (
        "2026-10-25(일)의 급식 정보가 NEIS에 없습니다.\n"
        "NEIS가 게시한 마지막 날짜는 2026-10-26입니다.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"
    )


def test_the_answer_for_a_day_not_yet_published(tmp_path: Path) -> None:
    assert service(tmp_path).answer("11월 9일 급식 뭐야?").content == (
        "2026-11-09(월)의 급식은 아직 NEIS에 게시되지 않았습니다.\n"
        "확인 가능한 마지막 날짜는 2026-10-26입니다.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"
    )


def test_the_answer_for_a_day_outside_the_window(tmp_path: Path) -> None:
    assert service(tmp_path).answer("2027-03-03 급식").content == (
        "2027-03-03(수)의 급식은 조회할 수 있는 기간(2026-03-01 ~ 2027-02-28) 밖이라 확인할 수 없습니다.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"
    )


def test_the_answer_for_an_old_cache_carries_the_warning_before_the_source(tmp_path: Path) -> None:
    text = service(tmp_path, cache_age=H(days=3)).answer("2026-10-21 점심 알려줘").content
    assert text.endswith(
        "알레르기 번호는 NEIS 표기 그대로이며, 정확한 정보는 학교 공지를 확인해 주세요.\n"
        "\n"
        "※ 마지막 확인 이후 시간이 지난 데이터입니다. 최신 정보는 학교 공지를 확인해 주세요.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"
    )
    assert text.startswith("2026-10-21(수) 중식 급식입니다.")
    assert "땡초주먹밥(셀프) (1.5.6.13.16)" in text  # a name's own parenthesis is kept apart from the allergens


def test_a_fresh_cache_has_no_warning(tmp_path: Path) -> None:
    assert "시간이 지난" not in service(tmp_path).answer("오늘 급식").content


def test_a_week_names_the_days_without_meals_and_says_why(tmp_path: Path) -> None:
    text = service(tmp_path).answer("이번 주 급식").content
    assert text.startswith("이번 주(2026-10-19 월 ~ 2026-10-25 일) 급식입니다.")
    assert "NEIS에 급식 정보가 없는 날: 10월 25일 (일)" in text
    partial = service(tmp_path / "p", router_shift=H(days=8)).answer("이번 주 급식").content
    assert "아직 게시되지 않은 날: 10월 27일 (화), 10월 28일 (수), 10월 29일 (목), 10월 30일 (금), 10월 31일 (토), 11월 1일 (일)" in partial
    assert "10월 26일 (월)\n[중식] 기장밥, 꼬들비빔면 (1.5.6.13) · 905.0 Kcal" in partial


def test_a_meal_the_school_did_not_serve_is_never_invented(tmp_path: Path) -> None:
    text = service(tmp_path).answer("이번 주 급식").content
    saturday = text.split("10월 24일 (토)\n", 1)[1].split("\n\n", 1)[0]
    assert saturday.count("[") == 2 and "[석식]" not in saturday  # Saturday has no dinner
    assert "10월 25일 (일)\n[" not in text                         # Sunday has no meals at all
    assert "[중식]" not in service(tmp_path / "b").answer("오늘 조식 알려줘").content


@pytest.mark.parametrize("name,question,shift,age", CASES[:4], ids=[c[0] for c in CASES[:4]])
def test_the_text_and_structured_never_disagree(tmp_path: Path, name, question, shift, age) -> None:
    """Every meal, dish, allergen number and calorie of `structured` is in the text — and only those."""
    answer = service(tmp_path, router_shift=shift, cache_age=age).answer(question)
    data = golden(name)["data"]
    text = answer.content
    for meal in data["meals"]:
        for dish in meal["dishes"]:
            numbers = f" ({'.'.join(map(str, dish['allergens']))})" if dish["allergens"] else ""
            assert dish["name"] + numbers in text
        if meal["calories"]:
            assert meal["calories"] in text
    assert text.count("[조식]") == sum(m["meal_type"] == "조식" for m in data["meals"])
    assert text.count("[중식]") == sum(m["meal_type"] == "중식" for m in data["meals"])
    assert text.count("[석식]") == sum(m["meal_type"] == "석식" for m in data["meals"])
    assert text.count("출처:") == 1 and text.rstrip().endswith("(KST)")


@pytest.mark.parametrize("name,question,shift,age", CASES, ids=[c[0] for c in CASES])
def test_the_source_and_the_last_check_are_always_shown(tmp_path: Path, name, question, shift, age) -> None:
    text = service(tmp_path, router_shift=shift, cache_age=age).answer(question).content
    assert text.splitlines()[-1] == "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"


def test_the_text_is_deterministic(tmp_path: Path) -> None:
    svc = service(tmp_path)
    assert svc.answer("오늘 급식").content == svc.answer("오늘 급식").content


def test_a_relative_word_always_comes_with_its_date(tmp_path: Path) -> None:
    assert "오늘(2026-10-19 월)" in service(tmp_path).answer("오늘 급식").content
    assert "내일(2026-10-20 화)" in service(tmp_path / "t").answer("내일 점심").content


# ------------------------------------------- not a meal question, and what it must not touch


def test_a_question_that_is_not_a_meal_one_is_not_answered_and_the_cache_is_not_read(tmp_path: Path) -> None:
    reads: list[object] = []

    class Spy:
        def for_date(self, *args, **kwargs):
            reads.append(args)
            raise AssertionError("the cache must not be read for a non-meal question")

    svc = StructuredMealService(Spy(), organization=ORGANIZATION, clock=lambda: FETCHED)  # type: ignore[arg-type]
    for question in ("기숙사 귀사 시간 알려줘", "오늘 급식비 언제 내?", "급식 뭐야?", "급식 알레르기 신청 방법"):
        assert svc.answer(question) is None
    assert reads == []


UNSUPPORTED_QUESTIONS = [
    ("어제 급식 뭐였어", UnsupportedReason.DATE_EXPRESSION),
    ("다음 주 급식 알려줘", UnsupportedReason.DATE_EXPRESSION),
    ("금요일 급식 뭐야", UnsupportedReason.DATE_EXPRESSION),
    ("오늘 내일 급식 알려줘", UnsupportedReason.AMBIGUOUS_DATE),
    ("오늘 점심 저녁 급식", UnsupportedReason.AMBIGUOUS_MEAL_TYPE),
    ("2월 30일 급식", UnsupportedReason.INVALID_DATE),
    ("급식 메뉴 알려줘", UnsupportedReason.NO_DATE),
]


@pytest.mark.parametrize("question,reason", UNSUPPORTED_QUESTIONS)
def test_an_unsupported_meal_question_gets_fixed_guidance_and_the_cache_is_not_read(question, reason) -> None:
    class Spy:
        def for_date(self, *args, **kwargs):
            raise AssertionError("the cache must not be read for an unsupported meal question")

    svc = StructuredMealService(Spy(), organization=ORGANIZATION, clock=lambda: FETCHED)  # type: ignore[arg-type]
    answer = svc.answer(question)
    assert answer is not None and answer.unsupported_reason is reason
    # An INSUFFICIENT_EVIDENCE shape — no sources, no structured — so the API response type is one that already exists.
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE
    assert answer.result.sources == () and answer.result.structured is None
    assert answer.content == render_unsupported_meal_answer(reason)
    # Nothing was looked up, so the text names no menu, no date and no source.
    assert "출처" not in answer.content and "NEIS" not in answer.content
    assert not any(ch.isdigit() for ch in answer.content.replace("10월 23일", "").replace("2026-10-23", ""))
    assert "오늘" in answer.content and "내일" in answer.content and "이번 주" in answer.content


def test_the_unsupported_guidance_is_a_pure_function_of_the_reason() -> None:
    texts = {reason: render_unsupported_meal_answer(reason) for reason in UnsupportedReason}
    assert len(set(texts.values())) == len(UnsupportedReason)          # each reason says something different
    assert texts == {reason: render_unsupported_meal_answer(reason) for reason in UnsupportedReason}


def test_a_meal_question_never_touches_the_network_or_reads_the_neis_key(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", "sentinel-neis-key-0123456789")

    def forbidden(*_a, **_k):
        raise AssertionError("the request path must not use the network")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    svc = service(tmp_path)  # builds the cache first (offline), then locks the network
    answer = svc.answer("오늘 급식")
    assert answer is not None
    assert "sentinel-neis-key" not in answer.content and "sentinel-neis-key" not in repr(answer.result)


# ------------------------------------------------ what cannot be served is a System Failure


def failure_of(svc: StructuredMealService, question: str) -> SystemFailure:
    with pytest.raises(SystemFailure) as raised:
        svc.answer(question)
    return raised.value


def test_a_cache_older_than_the_refusal_limit_is_a_system_failure_not_an_answer(tmp_path: Path) -> None:
    failure = failure_of(service(tmp_path, cache_age=H(days=8)), "오늘 급식")
    assert failure.component is FailedComponent.EXTERNAL_PROVIDER
    assert "오늘" not in failure.message and "급식" not in failure.message  # nothing of the question


def test_a_missing_cache_is_a_system_failure_not_no_data(tmp_path: Path) -> None:
    lookup = MealLookup(JsonSnapshotStore(tmp_path, MEALS), clock=lambda: FETCHED)
    svc = StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED)
    assert failure_of(svc, "오늘 급식").component is FailedComponent.EXTERNAL_PROVIDER


def test_a_corrupt_cache_is_a_system_failure(tmp_path: Path) -> None:
    svc = service(tmp_path)
    (tmp_path / "meals.json").write_text("{broken", encoding="utf-8")
    assert failure_of(svc, "오늘 급식").component is FailedComponent.EXTERNAL_PROVIDER


def test_a_tampered_cache_is_a_system_failure(tmp_path: Path) -> None:
    svc = service(tmp_path)
    text = (tmp_path / "meals.json").read_text(encoding="utf-8").replace("1167.9 Kcal", "1.0 Kcal")
    (tmp_path / "meals.json").write_text(text, encoding="utf-8")
    assert failure_of(svc, "오늘 급식").component is FailedComponent.EXTERNAL_PROVIDER


def test_a_refused_week_is_a_system_failure_too(tmp_path: Path) -> None:
    assert failure_of(service(tmp_path, cache_age=H(days=8)), "이번 주 급식").component is FailedComponent.EXTERNAL_PROVIDER


# ---------------------------------- a value the contract cannot carry fails the whole answer


def _day_with(tmp_path: Path, **over) -> DayLookup:
    lookup, _ = build_lookup(tmp_path)
    base = lookup.for_date(dt.date(2026, 10, 19))
    fields = dict(
        date=dt.date(2026, 10, 19), meal_type=MealType.LUNCH, dishes=(Dish("밥", (5,)),),
        dish_text_raw="밥 (5)", calories="900.0 Kcal",
    )
    fields.update(over)
    return DayLookup(date=base.date, status=base.status, meals=(MealRecord(**fields),), cache=base.cache)


@pytest.mark.parametrize(
    "over",
    [
        {"dishes": (Dish("밥", (0,)),)},
        {"dishes": (Dish("밥", (100,)),)},
        {"dishes": (Dish("가" * 501, ()),)},
        {"dishes": (Dish("밥", ()),) * 101},
        {"dishes": ()},
        {"calories": "가" * 501},
        {"calories": "  "},
    ],
    ids=["allergen 0", "allergen 100", "name 501", "101 dishes", "no dishes", "calories 501", "calories blank"],
)
def test_the_projection_refuses_what_the_contract_cannot_carry(tmp_path: Path, over) -> None:
    with pytest.raises(MealContractViolation):
        project_meal([_day_with(tmp_path, **over)], meal_type=None, organization=ORGANIZATION)


def test_no_partial_answer_when_one_meal_of_a_week_violates_the_contract(tmp_path: Path, monkeypatch) -> None:
    svc = service(tmp_path)
    real = svc._lookup.for_date

    def poisoned(date, meal_type=None):
        day = real(date, meal_type)
        if date == dt.date(2026, 10, 21) and day.meals:
            bad = MealRecord(**{**{f: getattr(day.meals[0], f) for f in ("date", "meal_type", "dish_text_raw", "calories")},
                               "dishes": (Dish("밥", (0,)),)})
            return DayLookup(date=day.date, status=day.status, meals=(bad,), cache=day.cache)
        return day

    monkeypatch.setattr(svc._lookup, "for_date", poisoned)
    failure = failure_of(svc, "이번 주 급식")
    assert failure.component is FailedComponent.EXTERNAL_PROVIDER  # not "the other six days"


def test_a_violation_is_logged_without_the_menu_or_the_question(tmp_path: Path, caplog) -> None:
    import logging

    svc = service(tmp_path)
    day = _day_with(tmp_path / "x", dishes=(Dish("비밀메뉴", (0,)),))
    svc._lookup.for_date = lambda *_a, **_k: day  # type: ignore[method-assign]
    with caplog.at_level(logging.ERROR, logger="dask.application.structured_meal"):
        with pytest.raises(SystemFailure):
            svc.answer("오늘 급식 알려줘")
    assert "structured meal answer refused" in caplog.text
    assert "비밀메뉴" not in caplog.text and "알려줘" not in caplog.text


def test_organization_is_required() -> None:
    with pytest.raises(ValueError, match="organization"):
        StructuredMealService(object(), organization=" ")  # type: ignore[arg-type]


def test_render_is_a_pure_function_of_the_route_and_the_projection(tmp_path: Path) -> None:
    answer = service(tmp_path).answer("오늘 급식")
    from dask.application.meal_router import route_meal_question

    route = route_meal_question("오늘 급식", FETCHED + H(hours=2))
    assert render_meal_answer(route, answer.result.structured) == answer.content
    assert FETCHED.astimezone(KST) == FETCHED
