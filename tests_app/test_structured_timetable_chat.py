"""Timetable questions end to end: `POST /api/v1/chat` → structured composite → fixed guidance.

The stack is the production one (`build_stack`, `build_chat_use_case`, `create_app`, the real
`build_structured_service` for the wiring tests) with the usual deterministic stand-ins for the
embedding and the LLM. What is asserted:

  * a timetable lookup is answered with the fixed guidance as the existing `INSUFFICIENT_EVIDENCE`
    response — same four keys, `citations = []`, no `structured` — and stored and replayed like any
    other turn;
  * **nothing is retrieved and no model is called**: not for generation, not for the §34
    contextualization of a follow-up, and a client that has no generation configured at all still
    answers. A counter on the embedding stand-in proves retrieval did not run, and the same counter
    moving for a question that *does* go to retrieval proves the counter works;
  * every question that merely mentions a timetable (where to find it, a request or a rule for a
    change) still takes the retrieval path, and meals and the academic schedule are unchanged;
  * nothing leaves the process: the socket layer is made unusable for the whole module.

Runs on whichever conversation store `conftest.repository` selects (the in-process one by default).
"""

from __future__ import annotations

import socket
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_timetable import StructuredTimetableService
from dask.composition_root.wiring import build_chat_use_case, build_structured_service
from dask.conversation.models import ResultType
from tests_app.test_api_v1 import HashEmbedding, new_conversation
from tests_app.test_structured_meal_chat import ask, history, make_client
from tests_app.test_structured_schedule_chat import _flag_settings, _write_caches
from tests_app.test_structured_schedule_service import make_meal_service, make_service
from tests_app.test_timetable_router import (
    LOOKUP_NAMED,
    LOOKUP_PARTIAL,
    NOT_TIMETABLE_ADMIN,
    NOT_TIMETABLE_CURRICULUM,
)
from tests_app.turns import new_turn_id

GUIDANCE = (
    "현재 D-ask에서는 수업 시간표 조회를 지원하지 않습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)
RESPONSE_KEYS = ["conversation_id", "answer", "result_type", "citations"]
RAG_TYPES = {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"}


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """No NEIS, no provider, nothing: a connection attempt fails the test."""

    def forbidden(*_a, **_k):
        raise AssertionError("a timetable question must not open a network connection")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)


@pytest.fixture
def retrievals(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every query embedded for retrieval. Document embedding at start-up is not counted."""
    seen: list[str] = []
    original = HashEmbedding.embed_query

    def counting(self, text):
        seen.append(text)
        return original(self, text)

    monkeypatch.setattr(HashEmbedding, "embed_query", counting)
    return seen


@pytest.fixture
def composite(tmp_path: Path) -> CompositeStructuredService:
    schedule, _ = make_service(tmp_path / "s")
    return CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule, StructuredTimetableService())


@pytest.fixture
def client(settings, conversations, composite) -> TestClient:
    return make_client(settings, conversations, composite)


def assert_guidance(body: dict) -> None:
    assert list(body) == RESPONSE_KEYS, body
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE" and body["citations"] == []
    assert body["answer"] == GUIDANCE


# ============================================================ the guidance


@pytest.mark.parametrize("question", LOOKUP_NAMED)
def test_a_named_timetable_question_gets_the_guidance(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, question)
    assert response.status_code == 200, response.text
    body = response.json()
    assert_guidance(body)
    assert body["conversation_id"] == cid


@pytest.mark.parametrize("question", LOOKUP_PARTIAL)
def test_a_timetable_question_missing_its_day_grade_or_class_gets_the_same_guidance(
    client: TestClient, question: str
) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, question)
    assert response.status_code == 200, response.text
    assert_guidance(response.json())


def test_the_guidance_is_the_existing_insufficient_evidence_shape(client: TestClient) -> None:
    """Same four keys and values as §5.2; no `structured`, no citations, an ordinary 200."""
    cid = new_conversation(client)
    response = ask(client, cid, "2학년 1반 내일 시간표 알려줘")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    body = response.json()
    assert set(body) == set(RESPONSE_KEYS) and "structured" not in body
    assert isinstance(body["answer"], str) and body["answer"]
    assert body["citations"] == []


# ============================================================ no retrieval, no model


@pytest.mark.parametrize("question", LOOKUP_NAMED + LOOKUP_PARTIAL)
def test_a_timetable_lookup_calls_neither_retrieval_nor_the_model(
    client: TestClient, retrievals: list[str], question: str
) -> None:
    cid = new_conversation(client)
    assert ask(client, cid, question).status_code == 200
    assert retrievals == []
    assert client.llm.calls == 0
    assert client.llm.generation_prompts == [] and client.llm.contextualization_prompts == []


def test_a_client_with_no_generation_configured_still_answers_a_timetable_lookup(
    settings, conversations, composite
) -> None:
    """Without a provider the RAG path is a System Failure (§31); the guidance never reaches it."""
    client = make_client(settings, conversations, composite, configure_generation=False)
    cid = new_conversation(client)
    for question in LOOKUP_NAMED:
        response = ask(client, cid, question)
        assert response.status_code == 200, (question, response.text)
        assert_guidance(response.json())
    # the same client cannot answer a question that does go to retrieval
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").status_code == 500


def test_a_follow_up_timetable_question_does_not_call_the_model_for_context(
    client: TestClient, retrievals: list[str]
) -> None:
    """With earlier turns the RAG path spends a model call on §34 contextualization; this one must not."""
    cid = new_conversation(client)
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").json()["result_type"] == "GROUNDED_ANSWER"
    calls, embedded = client.llm.calls, len(retrievals)
    assert calls >= 1 and embedded >= 1
    body = ask(client, cid, "오늘 1교시 뭐야?").json()
    assert_guidance(body)
    assert client.llm.calls == calls and len(retrievals) == embedded and client.llm.contextualization_prompts == []


def test_the_retrieval_counter_does_move_for_a_question_that_goes_to_retrieval(
    client: TestClient, retrievals: list[str]
) -> None:
    """The control: without it a counter that never moves would prove nothing."""
    cid = new_conversation(client)
    ask(client, cid, "기숙사 귀사 시간 알려줘")
    assert len(retrievals) >= 1 and client.llm.generation_prompts


# ============================================================ stored like any other turn


def test_the_guidance_is_stored_and_listed_in_the_history(client: TestClient, repository) -> None:
    cid = new_conversation(client)
    live = ask(client, cid, "내일 시간표 알려줘").json()
    messages = history(client, cid)
    assert [m["role"] for m in messages] == ["USER", "ASSISTANT"]
    question, answer = messages
    assert question["content"] == "내일 시간표 알려줘" and "structured" not in question
    assert answer["content"] == live["answer"] == GUIDANCE
    assert answer["result_type"] == "INSUFFICIENT_EVIDENCE" and answer["citations"] == []
    assert "structured" not in answer and answer["reply_to"] == question["message_id"]
    stored = repository.get(cid).messages[1]
    assert stored.result.result_type is ResultType.INSUFFICIENT_EVIDENCE
    assert stored.result.sources == () and stored.result.structured is None


def test_the_same_turn_id_replays_the_stored_guidance(client: TestClient, retrievals: list[str]) -> None:
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "오늘 시간표", turn_id=turn)
    again = ask(client, cid, "오늘 시간표", turn_id=turn)
    assert first.status_code == again.status_code == 200
    assert first.json() == again.json()
    assert len(history(client, cid)) == 2
    assert client.llm.calls == 0 and retrievals == []


# ============================================================ what stays on the retrieval path


@pytest.mark.parametrize("question", NOT_TIMETABLE_ADMIN)
def test_an_administrative_question_about_a_timetable_still_goes_to_retrieval(
    client: TestClient, retrievals: list[str], question: str
) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert body["result_type"] in RAG_TYPES and "structured" not in body
    assert body["answer"] != GUIDANCE
    assert len(retrievals) >= 1 and client.llm.generation_prompts


@pytest.mark.parametrize("question", NOT_TIMETABLE_CURRICULUM + ["면접 시간표 알려줘", "기숙사 시간표 알려줘", "캠프 시간표 알려줘"])
def test_a_curriculum_or_other_timetable_question_still_goes_to_retrieval(
    client: TestClient, retrievals: list[str], question: str
) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert body["result_type"] in RAG_TYPES and "structured" not in body and body["answer"] != GUIDANCE
    assert len(retrievals) >= 1 and client.llm.generation_prompts


def test_the_agreed_examples_that_must_stay_on_retrieval(client: TestClient, retrievals: list[str]) -> None:
    for question in ("시간표는 어디서 확인해?", "수업 시간 변경 규정", "시간표 변경 신청 방법 알려줘"):
        cid = new_conversation(client)
        before = len(retrievals)
        body = ask(client, cid, question).json()
        assert body["answer"] != GUIDANCE and "structured" not in body, question
        assert len(retrievals) == before + 1, question


# ============================================================ meals and the schedule are unchanged


def test_meals_and_the_schedule_still_reach_their_own_path(client: TestClient, retrievals: list[str]) -> None:
    cid = new_conversation(client)
    got = [ask(client, cid, q).json() for q in ("오늘 급식 알려줘", "오늘 학사일정 알려줘", "기숙사 귀사 시간 알려줘")]
    assert [b["result_type"] for b in got] == ["STRUCTURED_ANSWER", "STRUCTURED_ANSWER", "GROUNDED_ANSWER"]
    assert [b.get("structured", {}).get("kind") for b in got] == ["MEAL", "SCHEDULE", None]
    assert len(retrievals) == 1  # only the RAG question


@pytest.mark.parametrize("question", ["다음 주 급식 알려줘", "어제 급식", "다음 주 학사일정 알려줘", "4학년 오늘 학사일정"])
def test_the_unsupported_meal_and_schedule_guidance_is_still_fixed_guidance(
    client: TestClient, retrievals: list[str], question: str
) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert list(body) == RESPONSE_KEYS and body["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert body["answer"] != GUIDANCE
    assert client.llm.calls == 0 and retrievals == []


def test_a_mixed_meal_and_timetable_question_is_left_to_the_path_it_took_before(client: TestClient) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, "오늘 급식이랑 시간표 알려줘").json()
    assert body["answer"] != GUIDANCE and "structured" not in body
    assert client.llm.generation_prompts


# ============================================================ the real wiring


def test_with_the_flag_on_the_real_composite_holds_meals_schedule_and_timetable(tmp_path: Path, conversations) -> None:
    composite = build_structured_service(_flag_settings(tmp_path))
    assert isinstance(composite, CompositeStructuredService)
    assert [type(p).__name__ for p in composite._paths] == [
        "StructuredMealService",
        "StructuredScheduleService",
        "StructuredTimetableService",
    ]
    assert build_chat_use_case(conversations, None, settings=_flag_settings(tmp_path))._structured is not None


def test_with_the_flag_on_the_real_wiring_answers_all_three_without_retrieval(
    tmp_path: Path, conversations, retrievals: list[str]
) -> None:
    _write_caches(tmp_path)
    client = make_client(_flag_settings(tmp_path), conversations, structured=None)  # None → built from settings
    cid = new_conversation(client)
    assert ask(client, cid, "오늘 급식 알려줘").json()["structured"]["kind"] == "MEAL"
    assert ask(client, cid, "오늘 학사일정 알려줘").json()["structured"]["kind"] == "SCHEDULE"
    assert_guidance(ask(client, cid, "2학년 1반 내일 시간표 알려줘").json())
    assert retrievals == [] and client.llm.calls == 0


def test_with_the_timetable_guidance_the_cache_is_not_needed(tmp_path: Path, conversations, retrievals: list[str]) -> None:
    """The guidance reads no snapshot: an empty cache directory does not change it."""
    client = make_client(_flag_settings(tmp_path), conversations, structured=None)  # nothing written to tmp_path
    cid = new_conversation(client)
    assert_guidance(ask(client, cid, "오늘 시간표").json())
    assert retrievals == [] and client.llm.calls == 0


def test_with_the_flag_off_a_timetable_question_goes_to_retrieval_as_before(
    settings, conversations, retrievals: list[str]
) -> None:
    client = make_client(settings, conversations, structured=None)
    cid = new_conversation(client)
    body = ask(client, cid, "2학년 1반 내일 시간표 알려줘").json()
    assert body["result_type"] in RAG_TYPES and "structured" not in body and body["answer"] != GUIDANCE
    assert len(retrievals) >= 1 and client.llm.generation_prompts
