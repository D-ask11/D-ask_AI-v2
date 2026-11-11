"""Schedule questions end to end: `POST /api/v1/chat` → router → ScheduleLookup → stored → history.

The stack is the production one (`build_stack`, `build_chat_use_case`, `create_app`) with the usual
deterministic stand-ins for the embedding and the LLM and a **real NEIS snapshot cache** built from
NEIS-shaped rows by the real refresh path. What is asserted: the schedule path is wired into chat
without disturbing the meal path, the RAG path, conversation storage, turn idempotency, ownership or
the failure semantics of §31 / §33. Runs on whichever conversation store `conftest.repository` selects.
"""

from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.api.schemas import ErrorCode
from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredMealService
from dask.application.structured_schedule import StructuredScheduleService
from dask.application.structured_timetable import StructuredTimetableService
from dask.composition_root import Settings
from dask.composition_root.wiring import (
    build_chat_use_case,
    build_structured_schedule_service,
    build_structured_service,
)
from dask.conversation.models import ResultType, TurnStatus
from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    NeisClient,
    ScheduleLookup,
    academic_year_window,
    refresh,
)
from tests_app.neis_support import FakeTransport, config, meal_row, ok, schedule_row
from tests_app.structured_schedule_scenarios import CONTRACT_DIR, ORGANIZATION
from tests_app.test_api_v1 import OTHER_OWNER, OWNER, new_conversation, owner
from tests_app.test_structured_meal_chat import ask, history, make_client
from tests_app.test_structured_schedule_service import NOW, REFRESHED, make_meal_service, make_service
from tests_app.turns import new_turn_id

CONVERSATIONS = "/api/v1/conversations"
H = dt.timedelta


def golden(name: str) -> dict:
    import json

    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


@pytest.fixture
def stack(tmp_path: Path):
    """(composite, schedule lookup counter, meal service) over a schedule cache and a meal cache."""
    schedule, lookup = make_service(tmp_path / "schedule")
    meal = make_meal_service(tmp_path / "meal")
    return CompositeStructuredService(meal, schedule), lookup


@pytest.fixture
def client(settings, conversations, stack) -> TestClient:
    return make_client(settings, conversations, stack[0])


# ============================================================ the structured answer


def test_a_schedule_question_is_answered_as_a_structured_answer(client: TestClient) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, "오늘 학사일정 알려줘")
    assert response.status_code == 200, response.text
    body = response.json()
    assert list(body) == ["conversation_id", "answer", "result_type", "citations", "structured"]
    assert body["conversation_id"] == cid
    assert body["result_type"] == "STRUCTURED_ANSWER" and body["citations"] == []
    assert body["structured"]["kind"] == "SCHEDULE" and body["structured"]["status"] == "OK"
    assert [e["event_name"] for e in body["structured"]["data"]["events"]] == ["재량휴업일", "프로젝트 발표회"]
    assert body["answer"].startswith("오늘(2026-11-06 금) 학사일정입니다.")
    assert body["answer"].splitlines()[-1] == "출처: NEIS 교육정보 개방 포털(학사일정) · 마지막 확인 2026-11-06 08:00 (KST)"


def test_no_retrieval_and_no_model_run_for_a_schedule_question(client: TestClient) -> None:
    cid = new_conversation(client)
    ask(client, cid, "이번 주 학사일정 알려줘")
    assert client.llm.calls == 0


def test_the_response_has_the_published_contract_shape(client: TestClient) -> None:
    """The endpoint's `structured` is the golden contract shape (same fields, order-free)."""
    from tests_app.structured_schedule_reference import assert_schedule_contract

    cid = new_conversation(client)
    for question in ("오늘 학사일정", "이번 주 학사일정", "2학년 이번 주 학사일정", "11월 8일 학사일정", "2027-03-03 학사일정"):
        structured = ask(client, cid, question).json()["structured"]
        assert_schedule_contract(structured)
        assert set(structured) == set(golden("schedule-ok-day"))
        assert structured["source"] == golden("schedule-ok-day")["source"]


def test_the_endpoint_reproduces_the_golden_files_for_the_matching_questions(settings, conversations, tmp_path: Path) -> None:
    # The goldens were produced at a 2026-10-19 collection; build the same cache and clock here.
    from tests_app.structured_schedule_scenarios import FETCHED, build_lookup

    lookup, _ = build_lookup(tmp_path)
    service = StructuredScheduleService(lookup, organization=ORGANIZATION, clock=lambda: dt.datetime(2026, 11, 6, 10, 0, tzinfo=FETCHED.tzinfo))
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    for name, question in (
        ("schedule-ok-day", "오늘 학사일정"),
        ("schedule-ok-week-with-quiet-days", "이번 주 학사일정"),
        ("schedule-ok-grade-filtered", "2학년 이번 주 학사일정"),
        ("schedule-no-data", "11월 8일 학사일정"),
        ("schedule-no-data-grade-filtered", "1학년 11월 5일 학사일정"),
        ("schedule-out-of-window", "2027-03-03 학사일정"),
    ):
        assert ask(client, cid, question).json()["structured"] == golden(name), name


def test_the_stored_history_carries_the_same_structured_object(client: TestClient) -> None:
    cid = new_conversation(client)
    live = ask(client, cid, "오늘 학사일정 알려줘").json()
    [question, answer] = history(client, cid)
    assert (question["role"], question["content"], question["result_type"]) == ("USER", "오늘 학사일정 알려줘", None)
    assert "structured" not in question
    assert answer["role"] == "ASSISTANT" and answer["reply_to"] == question["message_id"]
    assert answer["result_type"] == "STRUCTURED_ANSWER" and answer["citations"] == []
    assert answer["structured"] == live["structured"]
    assert answer["content"] == live["answer"]


def test_a_domain_value_stored_by_this_path_is_a_structured_answer(client: TestClient, repository) -> None:
    cid = new_conversation(client)
    ask(client, cid, "오늘 학사일정 알려줘")
    stored = repository.get(cid).messages[1]
    assert stored.result.result_type is ResultType.STRUCTURED_ANSWER
    assert stored.result.sources == () and stored.result.structured.kind == "SCHEDULE"


# ========================================================== routing among the three paths


def test_meal_schedule_and_rag_questions_reach_their_own_path(client: TestClient) -> None:
    cid = new_conversation(client)
    got = [ask(client, cid, q).json() for q in ("오늘 급식 알려줘", "오늘 학사일정 알려줘", "기숙사 귀사 시간 알려줘")]
    assert [b["result_type"] for b in got] == ["STRUCTURED_ANSWER", "STRUCTURED_ANSWER", "GROUNDED_ANSWER"]
    assert [b.get("structured", {}).get("kind") for b in got] == ["MEAL", "SCHEDULE", None]
    answers = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    assert [("structured" in m) for m in answers] == [True, True, False]
    assert [len(m["citations"]) for m in answers] == [0, 0, 1]


@pytest.mark.parametrize(
    "question",
    [
        "학교 행사 참여 규정이 뭐야?", "체험학습 신청 방법 알려줘", "시험 성적 처리 기준이 뭐야?",
        "다음 시험 언제야?", "다음 방학은 언제야?",
        # "2학년 1반 내일 시간표 알려줘" is not a schedule lookup either, but it no longer takes the RAG path:
        # the production composite answers it with the timetable guidance (`test_structured_timetable_chat.py`).
    ],
)
def test_questions_that_are_not_schedule_lookups_take_the_rag_path_unchanged(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"} and "structured" not in body
    assert client.llm.generation_prompts


@pytest.mark.parametrize(
    "question", ["다음 주 학사일정 알려줘", "이번 달 학사일정", "학사일정 알려줘", "4학년 오늘 학사일정", "11월 10일 11월 12일 학사일정"]
)
def test_an_unreadable_schedule_question_gets_guidance_and_never_reaches_retrieval(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert list(body) == ["conversation_id", "answer", "result_type", "citations"]
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE" and body["citations"] == []
    assert "학사일정 질문으로 이해했지만" in body["answer"] and "출처" not in body["answer"]
    assert client.llm.calls == 0 and not client.llm.generation_prompts


def test_a_mixed_meal_and_schedule_question_is_left_to_rag(client: TestClient) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, "오늘 급식이랑 학사일정 알려줘").json()
    assert "structured" not in body and client.llm.generation_prompts


def test_the_rag_answer_json_is_unchanged_with_the_schedule_path_wired(client: TestClient) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, "기숙사 귀사 시간 알려줘").json()
    assert list(body) == ["conversation_id", "answer", "result_type", "citations"]
    assert set(body["citations"][0]) == {"title", "source_name", "source_type", "source_uri", "location", "excerpt"}


# ============================================================ turns, owners, history


def test_the_same_turn_id_replays_the_stored_answer_without_reading_the_cache_again(
    settings, conversations, repository, tmp_path: Path
) -> None:
    service, lookup = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    reads = lookup.reads
    again = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    assert first.status_code == again.status_code == 200
    assert first.content == again.content and lookup.reads == reads
    assert [m["role"] for m in history(client, cid)] == ["USER", "ASSISTANT"]
    assert repository.get(cid).turn(turn).status is TurnStatus.COMPLETED


def test_a_replay_is_not_affected_by_a_later_change_of_the_cache(settings, conversations, tmp_path: Path) -> None:
    service, _ = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    (tmp_path / "schedule.json").unlink()
    again = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    assert again.status_code == 200 and again.content == first.content


def test_the_same_turn_id_with_another_question_conflicts(client: TestClient) -> None:
    cid = new_conversation(client)
    turn = new_turn_id()
    ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    other = ask(client, cid, "내일 학사일정 알려줘", turn_id=turn)
    assert other.status_code == 409 and other.json()["error"]["code"] == ErrorCode.TURN_ID_CONFLICT
    assert len(history(client, cid)) == 2


def test_another_owner_cannot_use_or_read_the_conversation(client: TestClient) -> None:
    cid = new_conversation(client, OWNER)
    ask(client, cid, "오늘 학사일정 알려줘")
    denied = ask(client, cid, "오늘 학사일정 알려줘", who=OTHER_OWNER)
    assert denied.status_code == 403 and "structured" not in denied.text and "학사일정입니다" not in denied.text
    read = client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner(OTHER_OWNER))
    assert read.status_code == 403 and "structured" not in read.text


def test_a_deleted_conversation_removes_its_structured_answers(client: TestClient) -> None:
    cid = new_conversation(client)
    ask(client, cid, "오늘 학사일정 알려줘")
    assert client.delete(f"{CONVERSATIONS}/{cid}", headers=owner()).status_code == 204
    assert client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner()).status_code == 404


def test_an_unreadable_question_is_stored_and_replayed_like_any_other_turn(
    settings, conversations, repository, tmp_path: Path
) -> None:
    service, lookup = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "다음 주 학사일정 알려줘", turn_id=turn)
    again = ask(client, cid, "다음 주 학사일정 알려줘", turn_id=turn)
    assert first.status_code == again.status_code == 200 and first.content == again.content
    assert lookup.reads == 0
    [question, answer] = history(client, cid)
    assert answer["result_type"] == "INSUFFICIENT_EVIDENCE" and answer["reply_to"] == question["message_id"]
    assert "structured" not in answer and repository.get(cid).turn(turn).status is TurnStatus.COMPLETED


def test_the_completed_turn_is_logged_by_outcome_only(client: TestClient, caplog: pytest.LogCaptureFixture) -> None:
    cid = new_conversation(client)
    with caplog.at_level(logging.INFO, logger="dask.application.chat"):
        ask(client, cid, "오늘 학사일정 알려줘")
        ask(client, cid, "다음 주 학사일정 알려줘")
    records = [r for r in caplog.records if r.getMessage() == "chat turn completed"]
    assert (records[0].structured_kind, records[0].structured_status) == ("SCHEDULE", "OK")
    assert records[1].structured_unsupported_reason == "DATE_EXPRESSION"
    logged = "".join(str(v) for r in records for v in vars(r).values())
    assert "학사일정" not in logged and "재량휴업일" not in logged


# ================================================== a cache that cannot be served is a failure


def test_a_missing_schedule_cache_fails_the_turn_and_is_never_no_data(
    settings, conversations, repository, tmp_path: Path
) -> None:
    schedule = StructuredScheduleService(
        ScheduleLookup(JsonSnapshotStore(tmp_path / "none", SCHEDULE), clock=lambda: NOW),
        organization=ORGANIZATION, clock=lambda: NOW,
    )
    client = make_client(settings, conversations, CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule))
    cid = new_conversation(client)
    turn = new_turn_id()
    response = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    assert response.status_code == 500 and response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert "INSUFFICIENT_EVIDENCE" not in response.text and "NO_DATA" not in response.text and "structured" not in response.text
    assert [m["role"] for m in history(client, cid)] == ["USER"]
    assert repository.get(cid).turn(turn).status is TurnStatus.FAILED
    assert client.llm.calls == 0
    # The meal cache is a separate snapshot: meals keep answering while the schedule cannot.
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    # And guidance for an unreadable schedule question needs no cache at all.
    assert ask(client, cid, "다음 주 학사일정").json()["result_type"] == "INSUFFICIENT_EVIDENCE"


def test_a_schedule_cache_older_than_the_refusal_limit_fails_the_turn(
    settings, conversations, repository, tmp_path: Path
) -> None:
    service, _ = make_service(tmp_path, cache_age=H(days=8))
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    response = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    assert response.status_code == 500 and response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert [m["role"] for m in history(client, cid)] == ["USER"]
    assert repository.get(cid).turn(turn).status is TurnStatus.FAILED


def test_a_failed_turn_can_be_retried_with_the_same_turn_id(settings, conversations, tmp_path: Path) -> None:
    service, _ = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    (tmp_path / "schedule.json").rename(tmp_path / "schedule.bak")
    assert ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn).status_code == 500
    (tmp_path / "schedule.bak").rename(tmp_path / "schedule.json")
    retry = ask(client, cid, "오늘 학사일정 알려줘", turn_id=turn)
    assert retry.status_code == 200 and retry.json()["result_type"] == "STRUCTURED_ANSWER"
    assert [m["role"] for m in history(client, cid)] == ["USER", "ASSISTANT"]


# ======================================================================= the feature flag


def _flag_settings(tmp: Path, **over) -> Settings:
    return Settings(
        app_name="d-ask-test", environment="test", log_level="WARNING",
        structured_lookup_enabled=True, structured_lookup_cache_dir=str(tmp),
        structured_lookup_school_name=ORGANIZATION, **over,
    )


def _write_caches(tmp: Path, *, meals: bool = True, schedule: bool = True) -> None:
    now = dt.datetime.now(dt.UTC)
    today = now.astimezone(REFRESHED.tzinfo).date()
    window = academic_year_window(today)
    ymd = today.strftime("%Y%m%d")
    if meals:
        refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", [meal_row(ymd)])), sleep=lambda _s: None),
                JsonSnapshotStore(tmp, MEALS), MEALS, window=window, now=now)
    if schedule:
        refresh(NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", [schedule_row(ymd, "개교기념행사")])), sleep=lambda _s: None),
                JsonSnapshotStore(tmp, SCHEDULE), SCHEDULE, window=window, now=now)


def test_the_flag_is_off_by_default_and_builds_neither_path(conversations) -> None:
    settings = Settings(app_name="d-ask-test", environment="test", log_level="WARNING")
    assert build_structured_schedule_service(settings) is None and build_structured_service(settings) is None
    assert build_chat_use_case(conversations, None, settings=settings)._structured is None


def test_with_the_flag_on_the_composite_holds_meals_then_schedule_then_timetable_guidance(
    tmp_path: Path, conversations
) -> None:
    settings = _flag_settings(tmp_path)
    assert isinstance(build_structured_schedule_service(settings), StructuredScheduleService)
    composite = build_structured_service(settings)
    assert isinstance(composite, CompositeStructuredService)
    assert [type(p) for p in composite._paths] == [
        StructuredMealService,
        StructuredScheduleService,
        StructuredTimetableService,
    ]
    assert build_chat_use_case(conversations, None, settings=settings)._structured is not None


def test_a_cache_directory_that_does_not_exist_stops_assembly(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not an existing directory"):
        build_structured_schedule_service(_flag_settings(tmp_path / "missing"))


def test_the_flag_on_serves_both_paths_through_the_real_wiring_without_neis(
    tmp_path: Path, conversations, monkeypatch
) -> None:
    """Settings → `build_chat_use_case` → app, with the NEIS client made unusable: the request path
    needs nothing from it (no key, no network, no refresh)."""
    _write_caches(tmp_path)

    def forbidden(*_a, **_k):
        raise AssertionError("the request path must not build or use a NEIS client")

    monkeypatch.setattr(NeisClient, "__init__", forbidden)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    client = make_client(_flag_settings(tmp_path), conversations, structured=None)  # None → built from settings
    cid = new_conversation(client)
    schedule = ask(client, cid, "오늘 학사일정 알려줘").json()
    assert schedule["result_type"] == "STRUCTURED_ANSWER" and schedule["structured"]["kind"] == "SCHEDULE"
    assert schedule["structured"]["source"]["organization"] == ORGANIZATION
    assert schedule["structured"]["freshness"] == "FRESH"
    assert [e["event_name"] for e in schedule["structured"]["data"]["events"]] == ["개교기념행사"]
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").json()["result_type"] == "GROUNDED_ANSWER"


def test_with_only_the_meal_snapshot_present_meals_answer_and_schedule_fails(
    tmp_path: Path, conversations, monkeypatch
) -> None:
    _write_caches(tmp_path, schedule=False)
    client = make_client(_flag_settings(tmp_path), conversations, structured=None)
    cid = new_conversation(client)
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    failed = ask(client, cid, "오늘 학사일정 알려줘")
    assert failed.status_code == 500 and failed.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR


def test_with_the_flag_off_a_schedule_question_goes_to_rag_as_before(settings, conversations) -> None:
    client = make_client(settings, conversations, structured=None)
    cid = new_conversation(client)
    body = ask(client, cid, "오늘 학사일정 알려줘").json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"} and "structured" not in body
    assert client.llm.generation_prompts
