"""R3 end to end: a meal question to `POST /api/v1/chat` is answered from the NEIS cache.

The stack is the production one (`build_stack`, `build_chat_use_case`, `create_app`) with the usual
deterministic stand-ins for the embedding and the LLM, and a **real NEIS snapshot cache** built from
NEIS-shaped rows by the real refresh path. What is asserted here is that the structured path is
wired into chat without disturbing anything around it: the RAG path, conversation storage, turn
idempotency, ownership, and the failure semantics of §31 / §33.

Runs on whichever conversation store `conftest.repository` selects.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.api.schemas import ErrorCode
from dask.application.structured_meal import StructuredMealService
from dask.composition_root import Settings
from dask.composition_root.wiring import build_chat_use_case, build_stack, build_structured_meal_service
from dask.conversation.models import ResultType, TurnStatus
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.structured_lookup import MEALS, JsonSnapshotStore, MealLookup, NeisClient, refresh
from tests_app.neis_support import FakeTransport, config, ok
from tests_app.structured_meal_scenarios import (
    CONTRACT_DIR,
    FETCHED,
    ORGANIZATION,
    ROWS,
    WINDOW,
    build_lookup,
)
from tests_app.test_api_v1 import (
    OTHER_OWNER,
    OWNER,
    PDF_ENTRY,
    HashEmbedding,
    ScriptedLLM,
    new_conversation,
    owner,
)
from tests_app.test_structured_meal_service import CASES
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
CONVERSATIONS = "/api/v1/conversations"
H = dt.timedelta


def golden(name: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


class CountingLookup:
    """Wraps a `MealLookup`, counting cache reads."""

    def __init__(self, inner: MealLookup) -> None:
        self.inner = inner
        self.reads = 0

    def for_date(self, *args, **kwargs):
        self.reads += 1
        return self.inner.for_date(*args, **kwargs)


def make_service(tmp: Path, *, shift: dt.timedelta = H(0), cache_age: dt.timedelta = H(hours=2)):
    lookup, _ = build_lookup(tmp, clock_after=cache_age)
    counting = CountingLookup(lookup)
    service = StructuredMealService(counting, organization=ORGANIZATION, clock=lambda: FETCHED + shift + H(hours=2))
    return service, counting


def make_client(
    settings: Settings,
    conversations,
    structured,
    *,
    llm: ScriptedLLM | None = None,
    configure_generation: bool = True,
) -> TestClient:
    index = InMemoryExactSearchIndex()
    provider = llm if llm is not None else ScriptedLLM()
    stack = build_stack(
        settings, embedding=HashEmbedding(), search_index=index, llm=provider if configure_generation else None
    )
    chunk, meta = PDF_ENTRY
    index.index([chunk], HashEmbedding().embed_documents([chunk.content]), [meta])
    index.mark_ready()
    chat = build_chat_use_case(conversations, stack.pipeline, settings=settings, structured=structured)
    client = TestClient(create_app(settings, conversations=conversations, chat=chat), raise_server_exceptions=False)
    client.llm = provider  # type: ignore[attr-defined]
    return client


def ask(client: TestClient, conversation_id: str, query: str, *, turn_id: str | None = None, who: str = OWNER):
    return client.post(
        CHAT,
        headers=owner(who),
        json={"conversation_id": conversation_id, "turn_id": turn_id or new_turn_id(), "query": query},
    )


def history(client: TestClient, conversation_id: str, who: str = OWNER) -> list[dict]:
    response = client.get(f"{CONVERSATIONS}/{conversation_id}/messages", headers=owner(who))
    assert response.status_code == 200, response.text
    return response.json()["messages"]


@pytest.fixture
def service(tmp_path: Path):
    return make_service(tmp_path)


@pytest.fixture
def client(settings, conversations, service) -> TestClient:
    return make_client(settings, conversations, service[0])


# ================================================================ the structured answer


def test_a_meal_question_is_answered_as_a_structured_answer(client: TestClient) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, "오늘 급식 알려줘")
    assert response.status_code == 200, response.text
    body = response.json()
    assert list(body) == ["conversation_id", "answer", "result_type", "citations", "structured"]
    assert body["conversation_id"] == cid
    assert body["result_type"] == "STRUCTURED_ANSWER" and body["citations"] == []
    assert body["structured"] == golden("meal-ok-day")
    assert body["answer"].startswith("오늘(2026-10-19 월) 급식입니다.")
    assert body["answer"].splitlines()[-1] == "출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)"


def test_no_retrieval_and_no_model_run_for_a_meal_question(client: TestClient) -> None:
    cid = new_conversation(client)
    ask(client, cid, "오늘 급식 알려줘")
    assert client.llm.calls == 0  # neither the contextualizer nor the generator was called


@pytest.mark.parametrize("name,question,shift,age", CASES, ids=[c[0] for c in CASES])
def test_every_golden_contract_is_what_the_endpoint_returns(
    settings, conversations, tmp_path: Path, name, question, shift, age
) -> None:
    service, _ = make_service(tmp_path, shift=shift, cache_age=age)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    response = ask(client, cid, question)
    assert response.status_code == 200, response.text
    assert response.json()["structured"] == golden(name)
    assert response.json()["result_type"] == "STRUCTURED_ANSWER"


def test_the_stored_history_carries_the_same_structured_object(client: TestClient) -> None:
    cid = new_conversation(client)
    live = ask(client, cid, "오늘 급식 알려줘").json()
    [question, answer] = history(client, cid)
    assert (question["role"], question["content"], question["result_type"]) == ("USER", "오늘 급식 알려줘", None)
    assert "structured" not in question
    assert answer["role"] == "ASSISTANT" and answer["reply_to"] == question["message_id"]
    assert answer["result_type"] == "STRUCTURED_ANSWER" and answer["citations"] == []
    assert answer["structured"] == live["structured"] == golden("meal-ok-day")
    assert answer["content"] == live["answer"]


def test_a_week_question_returns_the_range_contract(client: TestClient) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, "이번 주 급식 알려줘").json()
    assert body["structured"] == golden("meal-ok-week-with-no-data-day")
    assert "NEIS에 급식 정보가 없는 날: 10월 25일 (일)" in body["answer"]


# ===================================================== conversations, turns and ownership


def test_the_same_turn_id_replays_the_stored_answer_without_reading_the_cache_again(
    settings, conversations, repository, tmp_path: Path
) -> None:
    service, lookup = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    reads = lookup.reads
    again = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    assert first.status_code == again.status_code == 200
    assert first.content == again.content                      # byte for byte
    assert lookup.reads == reads                               # nothing was looked up again
    assert [m["role"] for m in history(client, cid)] == ["USER", "ASSISTANT"]
    assert repository.get(cid).turn(turn).status is TurnStatus.COMPLETED


def test_a_replay_is_not_affected_by_a_later_change_of_the_cache(
    settings, conversations, tmp_path: Path
) -> None:
    service, lookup = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    (tmp_path / "meals.json").unlink()                         # the cache vanishes afterwards
    again = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    assert again.status_code == 200 and again.content == first.content


def test_the_same_turn_id_with_another_question_conflicts_and_stores_nothing(client: TestClient) -> None:
    cid = new_conversation(client)
    turn = new_turn_id()
    ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    other = ask(client, cid, "내일 급식 알려줘", turn_id=turn)
    assert other.status_code == 409 and other.json()["error"]["code"] == ErrorCode.TURN_ID_CONFLICT
    assert len(history(client, cid)) == 2


def test_another_owner_cannot_use_or_read_the_conversation(client: TestClient) -> None:
    cid = new_conversation(client, OWNER)
    ask(client, cid, "오늘 급식 알려줘")
    denied = ask(client, cid, "오늘 급식 알려줘", who=OTHER_OWNER)
    assert denied.status_code == 403 and "structured" not in denied.text and "급식입니다" not in denied.text
    read = client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner(OTHER_OWNER))
    assert read.status_code == 403 and "structured" not in read.text
    assert len(history(client, cid)) == 2                      # the denied request stored nothing


def test_two_owners_each_get_their_own_conversation(client: TestClient) -> None:
    a, b = new_conversation(client, OWNER), new_conversation(client, OTHER_OWNER)
    ask(client, a, "오늘 급식 알려줘", who=OWNER)
    ask(client, b, "내일 급식 알려줘", who=OTHER_OWNER)
    assert history(client, a)[1]["structured"]["query"]["from"] == "2026-10-19"
    assert history(client, b, OTHER_OWNER)[1]["structured"]["query"]["from"] == "2026-10-20"


def test_a_deleted_conversation_removes_its_structured_answers(client: TestClient) -> None:
    cid = new_conversation(client)
    ask(client, cid, "오늘 급식 알려줘")
    assert client.delete(f"{CONVERSATIONS}/{cid}", headers=owner()).status_code == 204
    assert client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner()).status_code == 404


# ============================================================ the RAG path is untouched


def test_a_question_that_is_not_about_meals_takes_the_rag_path(client: TestClient) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, "기숙사 귀사 시간 알려줘")
    assert response.status_code == 200
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER" and len(body["citations"]) == 1 and "structured" not in body
    assert client.llm.calls >= 1 and client.llm.generation_prompts


@pytest.mark.parametrize(
    "question",
    ["급식 뭐야?", "오늘 급식비 언제 내?", "오늘 점심시간 언제야?", "급식비 얼마예요?", "급식 알레르기 신청 방법 알려줘", "다음 주 급식비 내야 해?"],
)
def test_an_uncertain_meal_question_also_takes_the_rag_path(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"}
    assert "structured" not in body and client.llm.generation_prompts


def test_structured_and_rag_answers_coexist_in_one_conversation(client: TestClient) -> None:
    cid = new_conversation(client)
    kinds = []
    for question in ("오늘 급식 알려줘", "기숙사 귀사 시간 알려줘", "내일 점심 알려줘"):
        kinds.append(ask(client, cid, question).json()["result_type"])
    assert kinds == ["STRUCTURED_ANSWER", "GROUNDED_ANSWER", "STRUCTURED_ANSWER"]
    answers = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    assert [m["result_type"] for m in answers] == kinds
    assert [("structured" in m) for m in answers] == [True, False, True]
    assert [len(m["citations"]) for m in answers] == [0, 1, 0]


def test_the_rag_answer_json_is_the_same_with_the_structured_path_wired(client: TestClient, settings, conversations) -> None:
    """The original two result types carry no `structured` key, with or without the new path."""
    cid = new_conversation(client)
    body = ask(client, cid, "기숙사 귀사 시간 알려줘").json()
    assert list(body) == ["conversation_id", "answer", "result_type", "citations"]
    assert set(body["citations"][0]) == {"title", "source_name", "source_type", "source_uri", "location", "excerpt"}


def test_with_no_structured_path_a_meal_question_goes_to_rag_exactly_as_before(settings, conversations) -> None:
    client = make_client(settings, conversations, structured=None)
    cid = new_conversation(client)
    body = ask(client, cid, "오늘 급식 알려줘").json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"} and "structured" not in body
    assert client.llm.generation_prompts


def test_generation_not_configured_still_answers_meals_but_not_documents(settings, conversations, service) -> None:
    client = make_client(settings, conversations, service[0], configure_generation=False)
    cid = new_conversation(client)
    assert ask(client, cid, "오늘 급식 알려줘").json()["result_type"] == "STRUCTURED_ANSWER"
    rag = ask(client, cid, "기숙사 귀사 시간 알려줘")
    assert rag.status_code == 500 and rag.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR


# ================================================ a cache that cannot be served is a failure


def test_a_missing_cache_fails_the_turn_and_is_never_no_data(settings, conversations, repository, tmp_path: Path) -> None:
    lookup = MealLookup(JsonSnapshotStore(tmp_path, MEALS), clock=lambda: FETCHED)
    service = StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    response = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    assert response.status_code == 500 and response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert "INSUFFICIENT_EVIDENCE" not in response.text and "NO_DATA" not in response.text and "structured" not in response.text
    # §33: the question is kept, no answer is stored, the turn is FAILED — and no model was asked.
    assert [m["role"] for m in history(client, cid)] == ["USER"]
    assert repository.get(cid).turn(turn).status is TurnStatus.FAILED
    assert client.llm.calls == 0


def test_a_cache_older_than_the_refusal_limit_fails_the_turn(settings, conversations, repository, tmp_path: Path) -> None:
    service, _ = make_service(tmp_path, cache_age=H(days=8))
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    response = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    assert response.status_code == 500 and response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert [m["role"] for m in history(client, cid)] == ["USER"]
    assert repository.get(cid).turn(turn).status is TurnStatus.FAILED


def test_a_corrupt_cache_fails_the_turn(settings, conversations, service, repository, tmp_path: Path) -> None:
    client = make_client(settings, conversations, service[0])
    (tmp_path / "meals.json").write_text("{not json", encoding="utf-8")
    cid = new_conversation(client)
    response = ask(client, cid, "오늘 급식 알려줘")
    assert response.status_code == 500 and [m["role"] for m in history(client, cid)] == ["USER"]


def test_the_failed_turn_is_retried_with_the_same_turn_id_once_the_cache_is_back(
    settings, conversations, repository, tmp_path: Path
) -> None:
    store = JsonSnapshotStore(tmp_path, MEALS)
    lookup = MealLookup(store, clock=lambda: FETCHED + H(hours=2))
    service = StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED + H(hours=2))
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    assert ask(client, cid, "오늘 급식 알려줘", turn_id=turn).status_code == 500
    # The refresh job runs (offline here: a fake transport) and the cache appears.
    refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", ROWS)), sleep=lambda _s: None),
            store, MEALS, window=WINDOW, now=FETCHED)
    retried = ask(client, cid, "오늘 급식 알려줘", turn_id=turn)
    assert retried.status_code == 200 and retried.json()["structured"] == golden("meal-ok-day")
    assert [m["role"] for m in history(client, cid)] == ["USER", "ASSISTANT"]  # one question, reused
    assert repository.get(cid).turn(turn).status is TurnStatus.COMPLETED


def test_a_contract_violation_fails_the_turn_without_a_partial_answer(
    settings, conversations, repository, tmp_path: Path
) -> None:
    from tests_app.neis_support import meal_row

    store = JsonSnapshotStore(tmp_path, MEALS)
    rows = [meal_row("20261019", "2", "흑미밥 (0)<br/>김치 (9)", cal="900.0 Kcal")]  # NEIS "(0)": no such allergen
    refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", rows)), sleep=lambda _s: None),
            store, MEALS, window=WINDOW, now=FETCHED)
    lookup = MealLookup(store, clock=lambda: FETCHED + H(hours=2))
    client = make_client(settings, conversations, StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED))
    cid = new_conversation(client)
    response = ask(client, cid, "2026-10-19 급식")
    assert response.status_code == 500 and "김치" not in response.text and "structured" not in response.text
    assert [m["role"] for m in history(client, cid)] == ["USER"]


# ===================================================================== logging and secrets


def test_the_log_names_the_outcome_but_neither_the_question_nor_the_menu(client: TestClient, caplog) -> None:
    cid = new_conversation(client)
    with caplog.at_level(logging.INFO):
        ask(client, cid, "오늘 급식 알려줘")
    completed = [r for r in caplog.records if r.getMessage() == "chat turn completed"]
    assert len(completed) == 1
    record = completed[0]
    assert (record.response_type, record.structured_kind, record.structured_status, record.structured_freshness) == (
        "STRUCTURED_ANSWER", "MEAL", "OK", "FRESH")
    assert "알려줘" not in caplog.text and "갈릭버터볶음밥" not in caplog.text


def test_the_neis_key_is_never_needed_or_leaked_on_the_request_path(
    settings, conversations, service, monkeypatch
) -> None:
    monkeypatch.setenv("NEIS_API_KEY", "sentinel-neis-key-0123456789")
    client = make_client(settings, conversations, service[0])
    cid = new_conversation(client)
    response = ask(client, cid, "오늘 급식 알려줘")
    assert response.status_code == 200
    assert "sentinel-neis-key" not in response.text
    assert "sentinel-neis-key" not in json.dumps(history(client, cid), ensure_ascii=False)


# ======================================================================= the feature flag


def _flag_settings(tmp: Path, **over) -> Settings:
    return Settings(
        app_name="d-ask-test", environment="test", log_level="WARNING",
        structured_lookup_enabled=True, structured_lookup_cache_dir=str(tmp),
        structured_lookup_school_name=ORGANIZATION, **over,
    )


def test_the_flag_is_off_by_default_and_builds_no_structured_path(conversations) -> None:
    settings = Settings(app_name="d-ask-test", environment="test", log_level="WARNING")
    assert settings.structured_lookup_enabled is False
    assert build_structured_meal_service(settings) is None
    chat = build_chat_use_case(conversations, None, settings=settings)
    assert chat._structured is None


def test_with_the_flag_on_the_service_is_built_from_the_cache_directory(tmp_path: Path, conversations) -> None:
    settings = _flag_settings(tmp_path)
    service = build_structured_meal_service(settings)
    assert isinstance(service, StructuredMealService)
    assert build_chat_use_case(conversations, None, settings=settings)._structured is not None


def test_a_cache_directory_that_does_not_exist_stops_assembly(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not an existing directory"):
        build_structured_meal_service(_flag_settings(tmp_path / "missing"))


def test_the_flag_on_serves_meals_through_the_real_wiring_without_neis(tmp_path: Path, conversations, monkeypatch) -> None:
    """Settings → `build_chat_use_case` → app, with the NEIS client made unusable: the request path
    must need nothing from it (no key, no network, no refresh)."""
    store = JsonSnapshotStore(tmp_path, MEALS)
    now = dt.datetime.now(dt.UTC)
    refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", ROWS)), sleep=lambda _s: None),
            store, MEALS, window=WINDOW, now=now)

    def forbidden(*_a, **_k):
        raise AssertionError("the request path must not build or use a NEIS client")

    monkeypatch.setattr(NeisClient, "__init__", forbidden)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    settings = _flag_settings(tmp_path)
    client = make_client(settings, conversations, structured=None)  # None → built from settings
    cid = new_conversation(client)
    response = ask(client, cid, "2026-10-19 급식 알려줘")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["result_type"] == "STRUCTURED_ANSWER"
    assert body["structured"]["source"]["organization"] == ORGANIZATION
    assert body["structured"]["freshness"] == "FRESH"
    assert [m["meal_type"] for m in body["structured"]["data"]["meals"]] == ["조식", "중식", "석식"]


def test_the_flag_on_still_sends_other_questions_to_rag(tmp_path: Path, conversations) -> None:
    store = JsonSnapshotStore(tmp_path, MEALS)
    refresh(NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", ROWS)), sleep=lambda _s: None),
            store, MEALS, window=WINDOW, now=dt.datetime.now(dt.UTC))
    client = make_client(_flag_settings(tmp_path), conversations, structured=None)
    cid = new_conversation(client)
    assert ask(client, cid, "기숙사 귀사 시간 알려줘").json()["result_type"] == "GROUNDED_ANSWER"


def test_a_domain_value_stored_by_this_path_is_a_structured_answer(client: TestClient, repository) -> None:
    cid = new_conversation(client)
    ask(client, cid, "오늘 급식 알려줘")
    stored = repository.get(cid).messages[1]
    assert stored.result.result_type is ResultType.STRUCTURED_ANSWER
    assert stored.result.sources == () and stored.result.structured.kind == "MEAL"


# ======================== a meal question in a form the path does not read (UNSUPPORTED_MEAL)

UNSUPPORTED = ["어제 급식 뭐였어?", "다음 주 급식 알려줘", "금요일 급식 알려줘", "오늘 내일 급식 알려줘", "급식 메뉴 알려줘"]


@pytest.mark.parametrize("question", UNSUPPORTED)
def test_an_unsupported_meal_question_never_reaches_retrieval_or_a_model(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    response = ask(client, cid, question)
    assert response.status_code == 200, response.text
    body = response.json()
    # An existing response shape: INSUFFICIENT_EVIDENCE, no citations, no `structured` key.
    assert list(body) == ["conversation_id", "answer", "result_type", "citations"]
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE" and body["citations"] == []
    assert "오늘" in body["answer"] and "출처" not in body["answer"] and "NEIS" not in body["answer"]
    assert client.llm.calls == 0 and not client.llm.generation_prompts   # neither retrieval-side model call ran


def test_an_unsupported_meal_question_is_stored_and_replayed_like_any_other_turn(
    settings, conversations, repository, tmp_path: Path
) -> None:
    service, lookup = make_service(tmp_path)
    client = make_client(settings, conversations, service)
    cid = new_conversation(client)
    turn = new_turn_id()
    first = ask(client, cid, "다음 주 급식 알려줘", turn_id=turn)
    again = ask(client, cid, "다음 주 급식 알려줘", turn_id=turn)
    assert first.status_code == again.status_code == 200 and first.content == again.content
    assert lookup.reads == 0                                               # the cache was never read
    [question, answer] = history(client, cid)
    assert question["role"] == "USER" and question["content"] == "다음 주 급식 알려줘"
    assert answer["role"] == "ASSISTANT" and answer["reply_to"] == question["message_id"]
    assert answer["result_type"] == "INSUFFICIENT_EVIDENCE" and answer["citations"] == [] and "structured" not in answer
    assert answer["content"] == first.json()["answer"]
    assert repository.get(cid).turn(turn).status is TurnStatus.COMPLETED
    conflict = ask(client, cid, "어제 급식 뭐였어?", turn_id=turn)       # the same turn id with another question
    assert conflict.status_code == 409 and conflict.json()["error"]["code"] == ErrorCode.TURN_ID_CONFLICT


def test_an_unsupported_meal_question_does_not_depend_on_the_cache_or_on_generation(
    settings, conversations, tmp_path: Path
) -> None:
    lookup = MealLookup(JsonSnapshotStore(tmp_path, MEALS), clock=lambda: FETCHED)   # no snapshot at all
    service = StructuredMealService(lookup, organization=ORGANIZATION, clock=lambda: FETCHED)
    client = make_client(settings, conversations, service, configure_generation=False)
    cid = new_conversation(client)
    unsupported = ask(client, cid, "어제 급식 뭐였어?")
    assert unsupported.status_code == 200 and unsupported.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    # … whereas a supported question with the same missing cache is still a System Failure, never this guidance.
    supported = ask(client, cid, "오늘 급식 알려줘")
    assert supported.status_code == 500 and supported.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR


def test_with_the_structured_path_off_an_unsupported_meal_question_takes_the_rag_path_as_before(
    settings, conversations
) -> None:
    client = make_client(settings, conversations, structured=None)
    cid = new_conversation(client)
    body = ask(client, cid, "다음 주 급식 알려줘").json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"} and "structured" not in body
    assert client.llm.generation_prompts


@pytest.mark.parametrize(
    "question",
    ["급식비 얼마예요?", "점심시간이 몇 시야?", "급식 알레르기 신청 방법 알려줘", "다음 주 급식비 납부", "기숙사 귀사 시간 알려줘"],
)
def test_administrative_meal_questions_take_the_normal_rag_path(client: TestClient, question: str) -> None:
    cid = new_conversation(client)
    body = ask(client, cid, question).json()
    assert body["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"} and "structured" not in body
    assert client.llm.generation_prompts                                  # retrieval-side generation ran


def test_supported_unsupported_and_rag_answers_coexist_in_one_conversation(client: TestClient) -> None:
    cid = new_conversation(client)
    kinds = [
        ask(client, cid, q).json()["result_type"]
        for q in ("오늘 급식 알려줘", "어제 급식 뭐였어?", "기숙사 귀사 시간 알려줘", "내일 점심 알려줘")
    ]
    assert kinds == ["STRUCTURED_ANSWER", "INSUFFICIENT_EVIDENCE", "GROUNDED_ANSWER", "STRUCTURED_ANSWER"]
    answers = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    assert [("structured" in m) for m in answers] == [True, False, False, True]
    assert [len(m["citations"]) for m in answers] == [0, 0, 1, 0]


def test_the_unsupported_answer_is_logged_by_reason_only(client: TestClient, caplog: pytest.LogCaptureFixture) -> None:
    cid = new_conversation(client)
    with caplog.at_level(logging.INFO, logger="dask.application.chat"):
        ask(client, cid, "다음 주 급식 알려줘")
    records = [r for r in caplog.records if r.getMessage() == "chat turn completed"]
    assert records and records[-1].structured_unsupported_reason == "DATE_EXPRESSION"
    assert records[-1].response_type == "INSUFFICIENT_EVIDENCE"
    assert "다음 주" not in "".join(str(v) for v in vars(records[-1]).values())
