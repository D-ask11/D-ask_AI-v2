"""StructuredScheduleService and CompositeStructuredService: classification → lookup → contract → text."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredAnswer, StructuredMealService
from dask.application.structured_schedule import (
    StructuredScheduleService,
    project_schedule,
    render_schedule_answer,
    render_unsupported_schedule_answer,
)
from dask.application.schedule_router import UnsupportedScheduleReason, classify_schedule_question
from dask.conversation.models import ResultType
from dask.conversation.structured import thaw
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    MealLookup,
    NeisClient,
    ScheduleLookup,
    refresh,
)
from dask.structured_lookup.meal_lookup import FreshnessPolicy
from tests_app.neis_support import SEOUL, FakeTransport, config, meal_row, ok
from tests_app.structured_schedule_reference import assert_schedule_contract
from tests_app.structured_schedule_scenarios import ORGANIZATION, ROWS, WINDOW

H = dt.timedelta
D = dt.date
REFRESHED = dt.datetime(2026, 11, 6, 8, 0, tzinfo=SEOUL)  # the cache's last successful collection
NOW = dt.datetime(2026, 11, 6, 10, 0, tzinfo=SEOUL)       # a Friday, two hours later


class CountingLookup:
    """Wraps a `ScheduleLookup`, counting cache reads."""

    def __init__(self, inner: ScheduleLookup) -> None:
        self.inner = inner
        self.reads = 0

    def for_range(self, *args, **kwargs):
        self.reads += 1
        return self.inner.for_range(*args, **kwargs)


def make_service(
    tmp: Path, *, cache_age: dt.timedelta = H(hours=2), now: dt.datetime | None = None
) -> tuple[StructuredScheduleService, CountingLookup]:
    store = JsonSnapshotStore(tmp, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", ROWS)), sleep=lambda _s: None)
    refresh(client, store, SCHEDULE, window=WINDOW, now=REFRESHED)
    inner = ScheduleLookup(store, policy=FreshnessPolicy(), clock=lambda: REFRESHED + cache_age)
    lookup = CountingLookup(inner)
    clock = (lambda: now) if now is not None else (lambda: NOW + (cache_age - H(hours=2)))
    return StructuredScheduleService(lookup, organization=ORGANIZATION, clock=clock), lookup  # type: ignore[arg-type]


@pytest.fixture
def service(tmp_path: Path):
    return make_service(tmp_path)


def structured_of(answer: StructuredAnswer) -> dict:
    result = answer.result.structured
    return {
        "schema_version": result.schema_version, "kind": result.kind, "status": result.status,
        "source": {"kind": result.source.kind, "name": result.source.name, "organization": result.source.organization},
        "as_of": result.as_of.isoformat().replace("+00:00", "Z"),
        "freshness": result.freshness, "query": thaw(result.query), "data": thaw(result.data),
    }


# ------------------------------------------------------------------- a normal answer


def test_a_day_question_is_a_structured_answer_that_satisfies_the_contract(service) -> None:
    answer = service[0].answer("오늘 학사일정 알려줘")
    assert answer is not None and answer.result.result_type is ResultType.STRUCTURED_ANSWER
    assert answer.result.sources == () and answer.unsupported_reason is None
    structured = structured_of(answer)
    assert_schedule_contract(structured)
    assert (structured["kind"], structured["status"], structured["freshness"]) == ("SCHEDULE", "OK", "FRESH")
    assert structured["query"] == {"from": "2026-11-06", "to": "2026-11-06", "grade": None}
    assert structured["source"] == {
        "kind": "NEIS_OPENAPI", "name": "NEIS 교육정보 개방 포털 학사일정", "organization": ORGANIZATION,
    }
    assert "cross_check" not in json.dumps(structured)


def test_the_text_for_a_day_is_pinned(service) -> None:
    answer = service[0].answer("오늘 학사일정 알려줘")
    assert answer.content == (
        "오늘(2026-11-06 금) 학사일정입니다.\n"
        "\n"
        "- 재량휴업일 [휴업일] (대상: 1·2·3학년)\n"
        "- 프로젝트 발표회 (대상: 2·3학년)\n"
        "\n"
        "이 일정은 NEIS에 등록된 정보이며 학교 공식 학사일정과 대조하지 않았습니다. 중요한 일정은 학교 공지를 확인해 주세요.\n"
        "\n"
        "출처: NEIS 교육정보 개방 포털(학사일정) · 마지막 확인 2026-11-06 08:00 (KST)"
    )


def test_the_text_and_the_structured_data_agree(service) -> None:
    for question in ("오늘 학사일정", "내일 학교 일정", "이번 주 학사일정", "2학년 이번 주 학사일정", "11월 8일 학사일정"):
        answer = service[0].answer(question)
        structured = structured_of(answer)
        events = structured["data"].get("events", [])
        all_names = {r["event_name"] for r in ROWS_AS_DICTS}
        named = {n for n in all_names if n in answer.content}
        assert named == {e["event_name"] for e in events}, question  # no event named that is not in structured, none missing
        for e in events:
            assert e["event_name"] in answer.content
        assert answer.content.splitlines()[-1].startswith("출처: NEIS 교육정보 개방 포털(학사일정) · 마지막 확인 ")
        assert "대조하지 않았습니다" in answer.content


ROWS_AS_DICTS = [{"event_name": r["EVENT_NM"]} for r in ROWS]


def test_the_answer_is_deterministic(tmp_path: Path) -> None:
    a = make_service(tmp_path / "a")[0].answer("이번 주 학사일정")
    b = make_service(tmp_path / "b")[0].answer("이번 주 학사일정")
    assert a.content == b.content and structured_of(a) == structured_of(b)
    again = make_service(tmp_path / "a")[0].answer("이번 주 학사일정")
    assert again.content == a.content


def test_tomorrow_and_a_date_resolve_through_the_clock(service) -> None:
    tomorrow = structured_of(service[0].answer("내일 학교 행사 있어?"))
    assert tomorrow["query"]["from"] == "2026-11-07"
    assert [e["event_name"] for e in tomorrow["data"]["events"]] == ["토요휴업일"]
    dated = structured_of(service[0].answer("2026년 11월 9일 학사일정"))
    assert [e["event_name"] for e in dated["data"]["events"]] == ["졸업생 초청 특강"]


def test_a_week_lists_days_with_events_and_names_the_quiet_days(service) -> None:
    answer = service[0].answer("이번 주 학사일정 알려줘")
    assert structured_of(answer)["query"] == {"from": "2026-11-02", "to": "2026-11-08", "grade": None}
    assert "11월 2일 (월)\n- 전국연합학력평가" in answer.content
    assert "NEIS에 등록된 일정이 없는 날: 11월 3일 (화), 11월 8일 (일)" in answer.content
    # Days without events are never given an invented entry.
    assert "11월 3일 (화)\n-" not in answer.content


def test_a_grade_question_filters_and_says_how_many_were_left_out(service) -> None:
    answer = service[0].answer("2학년 이번 주 학사일정")
    structured = structured_of(answer)
    assert structured["query"]["grade"] == 2 and structured["data"]["omitted_by_grade"] == 1
    assert "2학년에 해당하지 않는 일정 1건은 제외했습니다." in answer.content
    assert "전국연합학력평가" not in answer.content and "2학년 학사일정입니다" in answer.content
    assert "대상: 2·3학년" in answer.content


def test_no_data_states_what_neis_has_not_what_happens(service) -> None:
    answer = service[0].answer("11월 8일 학사일정")
    structured = structured_of(answer)
    assert structured["status"] == "NO_DATA" and "events" not in structured["data"]
    assert "NEIS에 등록되어 있지 않습니다" in answer.content
    assert "NEIS에서 확인한 기간은 2026-03-01 ~ 2027-02-28입니다." in answer.content
    assert "마지막 행사" not in answer.content and "게시되지 않" not in answer.content


def test_out_of_window_is_unknown_not_absent(service) -> None:
    answer = service[0].answer("2027-03-03 학사일정")
    assert structured_of(answer)["status"] == "OUT_OF_WINDOW"
    assert "조회할 수 있는 기간(2026-03-01 ~ 2027-02-28) 밖이라 확인할 수 없습니다" in answer.content
    assert "등록되어 있지 않습니다" not in answer.content


def test_a_stale_cache_answers_with_a_warning_before_the_source_line(tmp_path: Path) -> None:
    service, _ = make_service(tmp_path, cache_age=H(days=3))
    answer = service.answer("오늘 학사일정")
    lines = answer.content.splitlines()
    assert structured_of(answer)["freshness"] == "STALE_WARNING"
    assert lines[-3].startswith("※ 마지막 확인 이후 시간이 지난 데이터입니다.") and lines[-1].startswith("출처:")
    assert "대조하지 않았습니다" in lines[-4]


def test_as_of_is_the_last_successful_collection_not_the_answer_time(tmp_path: Path) -> None:
    service, _ = make_service(tmp_path, cache_age=H(hours=30))
    structured = structured_of(service.answer("오늘 학사일정"))
    assert structured["as_of"] == "2026-11-05T23:00:00Z"  # 08:00 KST on the 6th, published in UTC


# ----------------------------------------------------------- unsupported / not schedule


def test_an_unreadable_schedule_question_gets_fixed_guidance_without_reading_the_cache(service) -> None:
    svc, lookup = service
    answer = svc.answer("다음 주 학사일정 알려줘")
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE and answer.result.structured is None
    assert answer.result.sources == () and answer.unsupported_reason is UnsupportedScheduleReason.DATE_EXPRESSION
    assert answer.content == render_unsupported_schedule_answer(UnsupportedScheduleReason.DATE_EXPRESSION)
    assert lookup.reads == 0
    for reason in UnsupportedScheduleReason:
        text = render_unsupported_schedule_answer(reason)
        assert "출처" not in text and "NEIS" not in text and "마지막 확인" not in text  # nothing was looked up


def test_guidance_works_whatever_state_the_cache_is_in(tmp_path: Path) -> None:
    empty = StructuredScheduleService(
        ScheduleLookup(JsonSnapshotStore(tmp_path, SCHEDULE), clock=lambda: NOW), organization=ORGANIZATION, clock=lambda: NOW
    )
    assert empty.answer("학사일정 알려줘").unsupported_reason is UnsupportedScheduleReason.NO_DATE


@pytest.mark.parametrize(
    "question",
    ["다음 시험 언제야?", "다음 방학은 언제야?", "2학년 1반 내일 시간표 알려줘", "학교 행사 참여 규정이 뭐야?",
     "체험학습 신청 방법 알려줘", "시험 성적 처리 기준이 뭐야?", "오늘 급식 알려줘", "기숙사 귀사 시간 알려줘"],
)
def test_a_question_that_is_not_a_schedule_question_is_not_answered_and_reads_nothing(service, question: str) -> None:
    svc, lookup = service
    assert svc.answer(question) is None and lookup.reads == 0


# ------------------------------------------------------------------- System Failure


def system_failure(call) -> SystemFailure:
    with pytest.raises(SystemFailure) as caught:
        call()
    return caught.value


def test_a_missing_cache_is_a_system_failure_not_no_data(tmp_path: Path) -> None:
    svc = StructuredScheduleService(
        ScheduleLookup(JsonSnapshotStore(tmp_path, SCHEDULE), clock=lambda: NOW), organization=ORGANIZATION, clock=lambda: NOW
    )
    failure = system_failure(lambda: svc.answer("오늘 학사일정 알려줘"))
    assert failure.component is FailedComponent.EXTERNAL_PROVIDER
    assert "NO_DATA" not in str(failure) and "오늘" not in str(failure)  # names the rule, not the question


def test_a_corrupt_cache_is_a_system_failure(tmp_path: Path) -> None:
    svc, _ = make_service(tmp_path)
    (tmp_path / "schedule.json").write_text("{broken", encoding="utf-8")
    assert system_failure(lambda: svc.answer("오늘 학사일정")).component is FailedComponent.EXTERNAL_PROVIDER


def test_a_cache_past_the_refusal_limit_is_a_system_failure(tmp_path: Path) -> None:
    svc, _ = make_service(tmp_path, cache_age=H(days=8))
    assert system_failure(lambda: svc.answer("오늘 학사일정")).component is FailedComponent.EXTERNAL_PROVIDER


def test_a_range_the_contract_cannot_carry_is_a_system_failure_not_a_clipped_answer(tmp_path: Path) -> None:
    from dask.structured_lookup import ScheduleRecord

    over = [
        ScheduleRecord(date=D(2026, 11, 6), event_name=f"행사{n:03}", academic_year=2026, day_type="해당없음", grade_flags={1: "Y"})
        for n in range(201)
    ]
    svc, lookup = make_service(tmp_path)
    inner = lookup.inner
    real = inner.for_range

    def too_many(first, last, grade=None):
        found = real(first, last, grade)
        return type(found)(found.first, found.last, found.status, tuple(over), found.cache, found.grade, 0)

    inner.for_range = too_many  # type: ignore[method-assign]
    assert system_failure(lambda: svc.answer("오늘 학사일정")).component is FailedComponent.EXTERNAL_PROVIDER


def test_a_blank_organization_is_refused(tmp_path: Path) -> None:
    store = JsonSnapshotStore(tmp_path, SCHEDULE)
    with pytest.raises(ValueError):
        StructuredScheduleService(ScheduleLookup(store), organization="  ")


# ------------------------------------------------------------------- composite


class Scripted:
    def __init__(self, result: StructuredAnswer | None = None, error: Exception | None = None) -> None:
        self.result, self.error, self.calls = result, error, 0

    def answer(self, query: str):
        self.calls += 1
        if self.error:
            raise self.error
        return self.result


def test_the_composite_returns_the_first_answer_and_stops() -> None:
    sentinel = object()
    first, second = Scripted(sentinel), Scripted(object())  # type: ignore[arg-type]
    assert CompositeStructuredService(first, second).answer("q") is sentinel
    assert (first.calls, second.calls) == (1, 0)


def test_the_composite_falls_through_to_the_next_path_and_finally_to_none() -> None:
    sentinel = object()
    assert CompositeStructuredService(Scripted(None), Scripted(sentinel)).answer("q") is sentinel  # type: ignore[arg-type]
    assert CompositeStructuredService(Scripted(None), Scripted(None)).answer("q") is None


def test_a_system_failure_is_not_swallowed_and_later_paths_are_not_tried() -> None:
    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "x")
    later = Scripted(object())  # type: ignore[arg-type]
    with pytest.raises(SystemFailure):
        CompositeStructuredService(Scripted(error=failure), later).answer("q")
    assert later.calls == 0


def test_a_composite_needs_at_least_one_path() -> None:
    with pytest.raises(ValueError):
        CompositeStructuredService()


def make_meal_service(tmp: Path) -> StructuredMealService:
    store = JsonSnapshotStore(tmp, MEALS)
    rows = [meal_row("20261106", "2", "백미밥 <br/>김치 (9)", cal="900.0 Kcal")]
    refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", rows)), sleep=lambda _s: None),
            store, MEALS, window=WINDOW, now=REFRESHED)
    return StructuredMealService(MealLookup(store, clock=lambda: NOW), organization=ORGANIZATION, clock=lambda: NOW)


def test_meal_and_schedule_questions_reach_their_own_service(tmp_path: Path) -> None:
    schedule, _ = make_service(tmp_path / "s")
    composite = CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule)
    meal = composite.answer("오늘 급식 알려줘")
    sched = composite.answer("오늘 학사일정 알려줘")
    assert meal.result.structured.kind == "MEAL" and sched.result.structured.kind == "SCHEDULE"
    assert composite.answer("기숙사 귀사 시간 알려줘") is None


def test_a_missing_schedule_snapshot_does_not_affect_meals(tmp_path: Path) -> None:
    empty = StructuredScheduleService(
        ScheduleLookup(JsonSnapshotStore(tmp_path / "none", SCHEDULE), clock=lambda: NOW), organization=ORGANIZATION, clock=lambda: NOW
    )
    composite = CompositeStructuredService(make_meal_service(tmp_path / "m"), empty)
    assert composite.answer("오늘 급식 알려줘").result.structured.kind == "MEAL"
    with pytest.raises(SystemFailure):
        composite.answer("오늘 학사일정 알려줘")
    assert composite.answer("다음 주 학사일정").result.structured is None  # guidance needs no snapshot


def test_a_mixed_meal_and_schedule_question_goes_to_neither_path(tmp_path: Path) -> None:
    schedule, lookup = make_service(tmp_path / "s")
    composite = CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule)
    assert composite.answer("오늘 급식이랑 학사일정 알려줘") is None
    assert lookup.reads == 0


def test_project_and_render_are_pure_functions_of_their_inputs(tmp_path: Path) -> None:
    svc, lookup = make_service(tmp_path)
    route = classify_schedule_question("이번 주 학사일정", NOW).route
    found = lookup.inner.for_range(route.first, route.last)
    result = project_schedule(found, organization=ORGANIZATION)
    assert render_schedule_answer(route, result) == render_schedule_answer(route, result)
