"""Timetable lookup end to end: `POST /api/v1/chat` → structured composite → NEIS snapshot (api-specification §5.4.4).

The stack is the production one (`build_stack`, `build_chat_use_case`, `create_app`, the real `build_structured_service`
from `Settings`) with the usual deterministic stand-ins for the embedding and the LLM. What is asserted:

  * with the lookup on, a verified class's timetable question is a `STRUCTURED_ANSWER` of kind `TIMETABLE` — stored,
    replayed by `turn_id` without reading again, and shown by the history — and **nothing is retrieved and no model
    is called**;
  * with it off (the default), the same question is the unchanged fixed guidance, whatever state the snapshot is in;
  * a closed gate gives the same guidance; a snapshot that cannot be served fails the turn (500) and is never guidance,
    no-data or retrieval — while meals and the schedule keep answering;
  * a question that merely mentions a timetable still takes the retrieval path;
  * nothing leaves the process.
"""

from __future__ import annotations

import datetime as dt
import socket
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.api.schemas import ErrorCode
from dask.application.structured_timetable_lookup import CLASS_NOT_VERIFIED_GUIDANCE
from dask.conversation.models import TurnStatus
from dask.structured_lookup.timetable_verification import KST
from tests_app.neis_support import timetable_row
from tests_app.structured_timetable_support import ORGANIZATION, changed, write_record
from tests_app.test_api_v1 import HashEmbedding, new_conversation
from tests_app.test_structured_meal_chat import ask, history, make_client
from tests_app.test_structured_schedule_chat import _write_caches
from tests_app.test_structured_timetable_wiring import fresh_record, settings_for
from tests_app.timetable_lookup_support import (
    make_store,
    school_days,
    timetable_rows,
    ymd,
)
from tests_app.turns import new_turn_id

GUIDANCE = (
    "현재 D-ask에서는 수업 시간표 조회를 지원하지 않습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)
STRUCTURED_KEYS = ["conversation_id", "answer", "result_type", "citations", "structured"]
GUIDANCE_KEYS = ["conversation_id", "answer", "result_type", "citations"]
RAG_TYPES = {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"}
VERIFIED = ((2, "1"), (2, "2"), (3, "1"))


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*_a, **_k):
        raise AssertionError("a timetable question must not open a network connection")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)


@pytest.fixture
def retrievals(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    seen: list[str] = []
    original = HashEmbedding.embed_query

    def counting(self, text):
        seen.append(text)
        return original(self, text)

    monkeypatch.setattr(HashEmbedding, "embed_query", counting)
    return seen


def today() -> dt.date:
    return dt.datetime.now(KST).date()


def school_day() -> dt.date:
    """The first day from today that is not a Sunday (the synthetic snapshot has no Sunday rows)."""
    day = today()
    while day.weekday() == 6:
        day += dt.timedelta(days=1)
    return day


def collect_now(tmp_path: Path, *, age: dt.timedelta = dt.timedelta(hours=1), rows: list[dict] | None = None):
    """A snapshot collected `age` ago by the real refresh, holding the days around today for the verified classes."""
    collected = dt.datetime.now(KST) - age
    first = collected.date() - dt.timedelta(days=3)
    rows = timetable_rows(classes=VERIFIED, days=school_days(first, first + dt.timedelta(days=30))) if rows is None else rows
    return make_store(tmp_path, rows, now=collected)


def build(tmp_path: Path, settings, conversations, *, llm=None, **kwargs) -> TestClient:
    return make_client(settings, conversations, structured=None, **kwargs)


def real_settings(tmp_path: Path, store, **over):
    path = write_record(tmp_path, fresh_record(store))
    return settings_for(tmp_path, path, **over)


def assert_structured(body: dict) -> None:
    assert list(body) == STRUCTURED_KEYS, body
    assert body["result_type"] == "STRUCTURED_ANSWER" and body["citations"] == []
    assert body["structured"]["kind"] == "TIMETABLE"


def assert_guidance(body: dict) -> None:
    assert list(body) == GUIDANCE_KEYS, body
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE" and body["citations"] == []
    assert body["answer"] == GUIDANCE


def make_app_client(settings, conversations, **kwargs) -> TestClient:
    return make_client(settings, conversations, None, **kwargs)  # None → built from `settings`


QUESTION = "2학년 1반 {day} 시간표"


# ============================================================ the lookup on


def test_a_verified_class_gets_a_structured_timetable_answer(tmp_path: Path, conversations, retrievals) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    response = ask(client, cid, QUESTION.format(day=school_day().isoformat()))
    assert response.status_code == 200, response.text
    body = response.json()
    assert_structured(body)
    structured = body["structured"]
    assert structured["status"] == "OK" and structured["freshness"] == "FRESH"
    assert structured["source"]["organization"] == ORGANIZATION
    assert structured["query"]["grade"] == 2 and structured["query"]["class_name"] == "1"
    assert [e["period"] for e in structured["data"]["days"][0]["entries"]] == [1, 2, 3]
    assert body["answer"].splitlines()[-1].startswith("출처: NEIS 교육정보 개방 포털(시간표) · 마지막 확인")
    assert "학교 공식 시간표와 대조한 것은 아닙니다" in body["answer"]
    assert retrievals == [] and client.llm.calls == 0
    assert client.llm.generation_prompts == [] and client.llm.contextualization_prompts == []


def test_the_answer_is_stored_replayed_by_turn_id_without_reading_again_and_shown_in_the_history(
    tmp_path: Path, conversations
) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid, turn = new_conversation(client), new_turn_id()
    question = QUESTION.format(day=school_day().isoformat())
    first = ask(client, cid, question, turn_id=turn)
    assert first.status_code == 200
    (tmp_path / "timetable.json").unlink()  # a re-read would now fail the turn
    replay = ask(client, cid, question, turn_id=turn)
    assert replay.status_code == 200 and replay.json() == first.json()
    assistant = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    assert len(assistant) == 1
    assert assistant[0]["result_type"] == "STRUCTURED_ANSWER" and assistant[0]["structured"] == first.json()["structured"]


def test_a_period_question_through_the_whole_stack(tmp_path: Path, conversations) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    body = ask(client, cid, f"2학년 1반 {school_day().isoformat()} 2교시 뭐야?").json()
    assert_structured(body)
    assert [(e["period"]) for e in body["structured"]["data"]["days"][0]["entries"]] == [2]


def test_an_unreadable_question_gets_reasoned_guidance_and_no_retrieval(tmp_path: Path, conversations, retrievals) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    for question, expected in (
        ("오늘 시간표", "학년과 반을 함께 알려 주세요"),
        ("2학년 1반 어제 시간표", "이 날짜 표현은 아직 조회할 수 없어요"),
        ("2학년 1반 시간표", "어느 날의 시간표인지 알려 주세요"),
    ):
        response = ask(client, cid, question)
        assert response.status_code == 200, (question, response.text)
        body = response.json()
        assert list(body) == GUIDANCE_KEYS and body["result_type"] == "INSUFFICIENT_EVIDENCE"
        assert expected in body["answer"] and body["answer"] != GUIDANCE
    assert retrievals == [] and client.llm.calls == 0


def test_a_question_that_only_mentions_a_timetable_still_takes_the_retrieval_path(
    tmp_path: Path, conversations, retrievals
) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    for question in ("시간표는 어디서 확인해?", "시간표 변경 신청 방법 알려줘", "기말고사 시간표 알려줘"):
        before = len(retrievals)
        body = ask(client, cid, question).json()
        assert body["result_type"] in RAG_TYPES, question
        assert len(retrievals) > before, question  # the control: the counter moves when retrieval runs


def test_meals_the_schedule_and_the_timetable_answer_side_by_side(tmp_path: Path, conversations) -> None:
    _write_caches(tmp_path)
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    assert ask(client, cid, "오늘 학사일정 알려줘").json()["structured"]["kind"] == "SCHEDULE"
    assert ask(client, cid, QUESTION.format(day=school_day().isoformat())).json()["structured"]["kind"] == "TIMETABLE"
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").json()["result_type"] == "GROUNDED_ANSWER"


# ============================================================ the gate


def test_a_class_the_record_does_not_name_gets_its_own_guidance_through_the_whole_stack(
    tmp_path: Path, conversations, retrievals
) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    for question in (f"3학년 4반 {school_day().isoformat()} 시간표", f"1학년 1반 {school_day().isoformat()} 시간표"):
        response = ask(client, cid, question)
        assert response.status_code == 200
        body = response.json()
        assert list(body) == GUIDANCE_KEYS and body["result_type"] == "INSUFFICIENT_EVIDENCE" and body["citations"] == []
        assert body["answer"] == CLASS_NOT_VERIFIED_GUIDANCE != GUIDANCE
    assert retrievals == [] and client.llm.calls == 0


def test_an_unverified_class_gets_its_guidance_not_a_failure_whatever_the_snapshot_is(
    tmp_path: Path, conversations
) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    (tmp_path / "timetable.json").write_bytes(b"\xff\xfe")  # nothing of the snapshot is read for this class
    cid = new_conversation(client)
    response = ask(client, cid, f"3학년 4반 {school_day().isoformat()} 시간표")
    assert response.status_code == 200 and response.json()["answer"] == CLASS_NOT_VERIFIED_GUIDANCE


def test_a_refresh_that_changes_the_content_closes_the_path_until_it_is_compared_again(
    tmp_path: Path, conversations
) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    day = school_day().isoformat()
    assert ask(client, cid, QUESTION.format(day=day)).json()["result_type"] == "STRUCTURED_ANSWER"
    extra = timetable_rows(classes=VERIFIED, days=school_days(school_day(), school_day() + dt.timedelta(days=20)))
    extra.append(timetable_row(ymd(school_day()), 2, "1", 4, "추가 교시"))
    collect_now(tmp_path, age=dt.timedelta(minutes=5), rows=extra)  # same lineage, changed content
    response = ask(client, cid, QUESTION.format(day=day))
    assert response.status_code == 200
    assert_guidance(response.json())


def test_a_snapshot_collected_anew_since_the_comparison_gets_the_guidance(tmp_path: Path, conversations) -> None:
    store = collect_now(tmp_path)
    settings = real_settings(tmp_path, store)
    client = make_app_client(settings, conversations)
    cid = new_conversation(client)
    day = school_day().isoformat()
    assert ask(client, cid, QUESTION.format(day=day)).json()["result_type"] == "STRUCTURED_ANSWER"
    (tmp_path / "timetable.json").unlink()
    collect_now(tmp_path)  # same school, same rows, a new lineage
    response = ask(client, cid, QUESTION.format(day=day))
    assert response.status_code == 200
    assert_guidance(response.json())


def test_a_record_that_names_another_snapshot_gives_the_guidance_from_the_first_request(tmp_path: Path, conversations) -> None:
    store = collect_now(tmp_path)
    other = changed(fresh_record(store), "snapshot.created_at", "2026-01-01T00:00:00+09:00")
    settings = settings_for(tmp_path, write_record(tmp_path, other))
    client = make_app_client(settings, conversations)
    cid = new_conversation(client)
    assert_guidance(ask(client, cid, QUESTION.format(day=school_day().isoformat())).json())


# ============================================================ a snapshot that cannot be served


def failed_turn(client, repository, conversations_id, question):
    turn = new_turn_id()
    response = ask(client, conversations_id, question, turn_id=turn)
    assert response.status_code == 500 and response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    for word in ("INSUFFICIENT_EVIDENCE", "NO_DATA", "structured", "NOT_YET_PUBLISHED", GUIDANCE):
        assert word not in response.text, word
    assert [m["role"] for m in history(client, conversations_id)][-1] == "USER"
    assert repository.get(conversations_id).turn(turn).status is TurnStatus.FAILED
    return response


def test_a_missing_snapshot_fails_the_turn_and_never_becomes_guidance_or_no_data(
    tmp_path: Path, conversations, repository
) -> None:
    _write_caches(tmp_path)
    elsewhere = collect_now(tmp_path / "elsewhere")
    client = make_app_client(real_settings(tmp_path, elsewhere), conversations)
    cid = new_conversation(client)
    failed_turn(client, repository, cid, QUESTION.format(day=school_day().isoformat()))
    assert client.llm.calls == 0
    # The other snapshots are separate files: meals and the schedule keep answering while the timetable cannot.
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    assert ask(client, cid, "오늘 학사일정 알려줘").json()["structured"]["kind"] == "SCHEDULE"


def test_a_snapshot_older_than_72_hours_fails_the_turn(tmp_path: Path, conversations, repository) -> None:
    store = collect_now(tmp_path, age=dt.timedelta(hours=80))
    client = make_app_client(real_settings(tmp_path, store), conversations)
    cid = new_conversation(client)
    day = (dt.datetime.now(KST) - dt.timedelta(hours=80)).date() + dt.timedelta(days=1)
    while day.weekday() == 6:
        day += dt.timedelta(days=1)
    failed_turn(client, repository, cid, QUESTION.format(day=day.isoformat()))


def test_a_corrupt_snapshot_fails_the_turn(tmp_path: Path, conversations, repository) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    (tmp_path / "timetable.json").write_bytes(b"\xff\xfe not json")
    cid = new_conversation(client)
    failed_turn(client, repository, cid, QUESTION.format(day=school_day().isoformat()))


def test_a_failed_turn_leaves_the_conversation_usable(tmp_path: Path, conversations, repository) -> None:
    store = collect_now(tmp_path)
    client = make_app_client(real_settings(tmp_path, store), conversations)
    (tmp_path / "timetable.json").write_bytes(b"not json")
    cid = new_conversation(client)
    failed_turn(client, repository, cid, QUESTION.format(day=school_day().isoformat()))
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").json()["result_type"] == "GROUNDED_ANSWER"


# ============================================================ the lookup off (the default)


def off_settings(tmp_path: Path):
    return settings_for(tmp_path, None, structured_timetable_enabled=False)


@pytest.mark.parametrize("state", ["fresh", "missing", "corrupt", "old"])
def test_with_the_lookup_off_the_answer_is_the_fixed_guidance_whatever_the_snapshot_is(
    tmp_path: Path, conversations, retrievals, state: str
) -> None:
    if state == "fresh":
        collect_now(tmp_path)
    elif state == "corrupt":
        (tmp_path / "timetable.json").write_bytes(b"\xff\xfe")
    elif state == "old":
        collect_now(tmp_path, age=dt.timedelta(days=30))
    _write_caches(tmp_path)
    client = make_app_client(off_settings(tmp_path), conversations)
    cid = new_conversation(client)
    for question in ("2학년 1반 오늘 시간표", "오늘 시간표", "2학년 1반 어제 시간표", "오늘 1교시 뭐야?"):
        response = ask(client, cid, question)
        assert response.status_code == 200, (question, response.text)
        assert_guidance(response.json())
    assert retrievals == [] and client.llm.calls == 0
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"


def test_with_the_lookup_off_a_record_path_is_never_read(tmp_path: Path, conversations) -> None:
    settings = settings_for(tmp_path, tmp_path / "does-not-exist.json", structured_timetable_enabled=False)
    _write_caches(tmp_path)
    client = make_app_client(settings, conversations)
    cid = new_conversation(client)
    assert_guidance(ask(client, cid, f"2학년 1반 {school_day().isoformat()} 시간표").json())
