"""STRUCTURED_ANSWER over the API — read-compatible only (R1).

R1 can store, restore and serialize a structured answer; it cannot produce one from a
question. These tests therefore *seed* a stored structured answer through the
Conversation service (the one thing a producer will later do) and check what the API
says about it: history, replay of a completed turn, owner isolation, and that the two
original result types are byte-for-byte what they were.

They run on whichever store `conftest.repository` selects, so
`DASK_TEST_CONVERSATION_BACKEND=postgres` repeats them on PostgreSQL.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from dask.api.schemas import ErrorCode
from dask.api.v1.schemas import ChatResponse, ChatResultType, MessageResponse
from dask.conversation.models import AssistantResult, ResultSource, ResultType, StructuredResult
from dask.conversation.structured import StructuredSource

from tests_app.test_api_v1 import OTHER_OWNER, OWNER, build_client, new_conversation, owner
from tests_app.test_chat_idempotency import CountingLLM
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
CONVERSATIONS = "/api/v1/conversations"

AS_OF = datetime(2026, 10, 19, 6, 0, tzinfo=UTC)
STRUCTURED = AssistantResult(
    ResultType.STRUCTURED_ANSWER,
    (),
    StructuredResult(
        schema_version=1,
        kind="MEAL",
        status="OK",
        source=StructuredSource(
            "NEIS_OPENAPI",
            "NEIS 교육정보 개방 포털 급식식단정보",
            "대전광역시교육청 대덕소프트웨어마이스터고등학교",
        ),
        as_of=AS_OF,
        freshness="FRESH",
        query={"date": "2026-10-19", "meal_type": None},
        data={
            "meals": [
                {
                    "date": "2026-10-19",
                    "meal_type": "조식",
                    "dishes": [
                        {"name": "갈릭버터볶음밥", "allergens": [1, 2, 5]},
                        {"name": "미니사과", "allergens": []},
                    ],
                    "calories": "1167.9 Kcal",
                }
            ]
        },
    ),
)
STRUCTURED_WITH_CROSS_CHECK = AssistantResult(
    ResultType.STRUCTURED_ANSWER,
    (),
    StructuredResult(
        1, "SCHEDULE", "OK",
        StructuredSource("NEIS_OPENAPI", "NEIS 학사일정", "대덕소프트웨어마이스터고등학교",
                         {"document_id": "academic-calendar-2026-0618", "reference_review": "HUMAN_REVIEWED"}),
        AS_OF, "STALE_WARNING", {"from": "2026-10-30", "to": "2026-10-30"},
        {"items": [{"date": "2026-10-30", "name": "신입생 2차전형", "confirmed": True}],
         "unconfirmed_omitted": 0},
    ),
)
GROUNDED = AssistantResult(
    ResultType.GROUNDED_ANSWER,
    (ResultSource("2026학년도 연간 학사일정 안내", "calendar.pdf", "PDF", "https://example.test/c", 2, "근거 문장"),
     ResultSource("생활관 안내", "dorm.txt", "TXT", None, None, "다른 근거")),
)
INSUFFICIENT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)

EXPECTED_STRUCTURED_JSON = {
    "schema_version": 1,
    "kind": "MEAL",
    "status": "OK",
    "source": {
        "kind": "NEIS_OPENAPI",
        "name": "NEIS 교육정보 개방 포털 급식식단정보",
        "organization": "대전광역시교육청 대덕소프트웨어마이스터고등학교",
    },
    "as_of": "2026-10-19T06:00:00Z",
    "freshness": "FRESH",
    "query": {"date": "2026-10-19", "meal_type": None},
    "data": {
        "meals": [
            {
                "calories": "1167.9 Kcal",
                "date": "2026-10-19",
                "dishes": [
                    {"allergens": [1, 2, 5], "name": "갈릭버터볶음밥"},
                    {"allergens": [], "name": "미니사과"},
                ],
                "meal_type": "조식",
            }
        ]
    },
}


def seed(conversations, conversation_id: str, query: str, result: AssistantResult, content: str, turn_id: str | None = None) -> str:
    """Store one completed turn exactly as a producer would, bypassing any AI."""
    turn_id = turn_id or new_turn_id()
    token = conversations.new_claim_token()
    claim = conversations.begin_turn(conversation_id, turn_id, query, claim_token=token)
    conversations.complete_turn(
        conversation_id, turn_id, content,
        reply_to=claim.user_message.message_id, result=result, claim_token=token,
    )
    return turn_id


def history(client, conversation_id: str, who: str = OWNER):
    response = client.get(f"{CONVERSATIONS}/{conversation_id}/messages", headers=owner(who))
    assert response.status_code == 200, response.text
    return response.json()["messages"]


def raw(response) -> bytes:
    return response.content


# ============================================================== history (§4.8)


def test_a_structured_answer_is_restored_in_history_with_its_provenance(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    seed(conversations, cid, "오늘 급식 뭐야?", STRUCTURED, "오늘(2026-10-19 월) 급식입니다.")
    [question, answer] = history(client, cid)
    assert question["result_type"] is None and "structured" not in question
    assert answer["result_type"] == "STRUCTURED_ANSWER"
    assert answer["citations"] == []
    assert answer["content"] == "오늘(2026-10-19 월) 급식입니다."
    assert answer["structured"] == EXPECTED_STRUCTURED_JSON
    assert answer["reply_to"] == question["message_id"]


def test_the_structured_object_is_exactly_the_documented_field_set(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    seed(conversations, cid, "q", STRUCTURED, "a")
    seed(conversations, cid, "q2", STRUCTURED_WITH_CROSS_CHECK, "b")
    answers = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    meal, schedule = (m["structured"] for m in answers)
    assert set(meal) == {"schema_version", "kind", "status", "source", "as_of", "freshness", "query", "data"}
    assert set(meal["source"]) == {"kind", "name", "organization"}            # no cross_check key
    assert set(schedule["source"]) == {"kind", "name", "organization", "cross_check"}
    assert schedule["source"]["cross_check"] == {
        "document_id": "academic-calendar-2026-0618", "reference_review": "HUMAN_REVIEWED"}
    assert "source_type" not in meal["source"]       # the corpus enum is not widened


def test_the_three_result_types_read_back_in_store_order(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    for q, result in (("a", GROUNDED), ("b", STRUCTURED), ("c", INSUFFICIENT)):
        seed(conversations, cid, q, result, f"답 {q}")
    answers = [m for m in history(client, cid) if m["role"] == "ASSISTANT"]
    assert [m["result_type"] for m in answers] == ["GROUNDED_ANSWER", "STRUCTURED_ANSWER", "INSUFFICIENT_EVIDENCE"]
    assert [len(m["citations"]) for m in answers] == [2, 0, 0]
    assert ["structured" in m for m in answers] == [False, True, False]


# ====================================================== replay (NFR-R03, §4.3)


def test_resending_a_completed_structured_turn_replays_it_and_runs_nothing(settings, conversations) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    cid = new_conversation(client)
    turn_id = seed(conversations, cid, "오늘 급식 뭐야?", STRUCTURED, "오늘 급식입니다.")
    body = {"conversation_id": cid, "turn_id": turn_id, "query": "오늘 급식 뭐야?"}
    first = client.post(CHAT, headers=owner(), json=body)
    again = client.post(CHAT, headers=owner(), json=body)
    assert first.status_code == again.status_code == 200
    assert raw(first) == raw(again)
    assert first.json() == {
        "conversation_id": cid,
        "answer": "오늘 급식입니다.",
        "result_type": "STRUCTURED_ANSWER",
        "citations": [],
        "structured": EXPECTED_STRUCTURED_JSON,
    }
    assert llm.calls == 0 and llm.generation_attempts == 0          # no retrieval, no LLM
    assert [m["role"] for m in history(client, cid)] == ["USER", "ASSISTANT"]


def test_replay_and_history_carry_the_same_structured_object(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    turn_id = seed(conversations, cid, "q", STRUCTURED_WITH_CROSS_CHECK, "본문")
    live = client.post(CHAT, headers=owner(), json={"conversation_id": cid, "turn_id": turn_id, "query": "q"}).json()
    [_, stored] = history(client, cid)
    assert live["structured"] == stored["structured"]
    assert live["result_type"] == stored["result_type"] and live["answer"] == stored["content"]


def test_a_different_query_under_a_completed_structured_turn_conflicts(settings, conversations) -> None:
    client = build_client(settings, conversations, llm=CountingLLM())
    cid = new_conversation(client)
    turn_id = seed(conversations, cid, "q", STRUCTURED, "a")
    response = client.post(CHAT, headers=owner(), json={"conversation_id": cid, "turn_id": turn_id, "query": "다른 질문"})
    assert response.status_code == 409 and response.json()["error"]["code"] == ErrorCode.TURN_ID_CONFLICT
    assert len(history(client, cid)) == 2


# ============================================================== owner isolation


def test_another_owner_cannot_read_a_structured_answer(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client, OWNER)
    turn_id = seed(conversations, cid, "q", STRUCTURED, "a")
    other = client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner(OTHER_OWNER))
    assert other.status_code == 403 and "structured" not in other.text and "급식" not in other.text
    replay = client.post(CHAT, headers=owner(OTHER_OWNER), json={"conversation_id": cid, "turn_id": turn_id, "query": "q"})
    assert replay.status_code == 403 and "structured" not in replay.text


def test_deleting_a_conversation_removes_its_structured_answers(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    seed(conversations, cid, "q", STRUCTURED, "a")
    assert client.delete(f"{CONVERSATIONS}/{cid}", headers=owner()).status_code == 204
    assert client.get(f"{CONVERSATIONS}/{cid}/messages", headers=owner()).status_code == 404


# ============================ the two original types: the JSON is what it was


def test_grounded_and_insufficient_responses_are_unchanged_byte_for_byte(settings, conversations) -> None:
    client = build_client(settings, conversations, llm=CountingLLM())
    cid = new_conversation(client)
    grounded_turn = seed(conversations, cid, "근거 질문", GROUNDED, "근거 답변")
    insufficient_turn = seed(conversations, cid, "모르는 질문", INSUFFICIENT, "근거를 찾지 못했습니다.")
    grounded = client.post(CHAT, headers=owner(), json={"conversation_id": cid, "turn_id": grounded_turn, "query": "근거 질문"})
    insufficient = client.post(CHAT, headers=owner(), json={"conversation_id": cid, "turn_id": insufficient_turn, "query": "모르는 질문"})
    # The literal JSON text, in key order, as `api-specification.md` §5.1 / §5.2 publish it.
    assert raw(grounded) == json.dumps(
        {
            "conversation_id": cid,
            "answer": "근거 답변",
            "result_type": "GROUNDED_ANSWER",
            "citations": [
                {"title": "2026학년도 연간 학사일정 안내", "source_name": "calendar.pdf", "source_type": "PDF",
                 "source_uri": "https://example.test/c", "location": {"type": "page", "page": 2}, "excerpt": "근거 문장"},
                {"title": "생활관 안내", "source_name": "dorm.txt", "source_type": "TXT",
                 "source_uri": None, "location": None, "excerpt": "다른 근거"},
            ],
        },
        ensure_ascii=False, separators=(",", ":"),
    ).encode()
    assert raw(insufficient) == json.dumps(
        {"conversation_id": cid, "answer": "근거를 찾지 못했습니다.", "result_type": "INSUFFICIENT_EVIDENCE", "citations": []},
        ensure_ascii=False, separators=(",", ":"),
    ).encode()


def test_history_of_the_original_types_has_the_original_keys_only(settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    seed(conversations, cid, "a", GROUNDED, "x")
    seed(conversations, cid, "b", INSUFFICIENT, "y")
    messages = history(client, cid)
    assert {tuple(m) for m in messages if m["role"] == "USER"} == {
        ("message_id", "role", "content", "created_at", "reply_to", "result_type", "citations")}
    assert {tuple(m) for m in messages if m["role"] == "ASSISTANT"} == {
        ("message_id", "role", "content", "created_at", "reply_to", "result_type", "citations")}


# ======================================================== schema and validators


def test_the_openapi_document_describes_structured_as_optional(client) -> None:
    schemas = client.get("/openapi.json").json()["components"]["schemas"]
    for name in ("ChatResponse", "MessageResponse"):
        assert "structured" in schemas[name]["properties"]
        assert "structured" not in schemas[name]["required"]
    assert "STRUCTURED_ANSWER" in schemas["ChatResultType"]["enum"]
    assert set(schemas["StructuredResponse"]["required"]) == {
        "schema_version", "kind", "status", "source", "as_of", "freshness", "query", "data"}
    assert set(schemas["StructuredSourceResponse"]["required"]) == {"kind", "name", "organization"}


def _structured_json():
    from dask.api.v1.mappers import to_structured_response

    return to_structured_response(STRUCTURED.structured)


def test_the_response_models_enforce_the_structured_invariant() -> None:
    structured = _structured_json()
    ChatResponse(conversation_id="c", answer="a", result_type=ChatResultType.STRUCTURED_ANSWER,
                 citations=(), structured=structured)
    with pytest.raises(ValueError, match="requires structured"):
        ChatResponse(conversation_id="c", answer="a", result_type=ChatResultType.STRUCTURED_ANSWER, citations=())
    with pytest.raises(ValueError, match="only for STRUCTURED_ANSWER"):
        ChatResponse(conversation_id="c", answer="a", result_type=ChatResultType.INSUFFICIENT_EVIDENCE,
                     citations=(), structured=structured)
    with pytest.raises(ValueError, match="only for STRUCTURED_ANSWER"):
        MessageResponse(message_id="m", role="ASSISTANT", content="x", created_at=AS_OF, reply_to="u",
                        result_type=ChatResultType.GROUNDED_ANSWER, citations=(), structured=structured)
    with pytest.raises(ValueError, match="no citations"):
        from dask.api.v1.schemas import CitationResponse

        ChatResponse(conversation_id="c", answer="a", result_type=ChatResultType.STRUCTURED_ANSWER,
                     citations=(CitationResponse(title="t", source_name="n", source_type="PDF",
                                                 source_uri=None, location=None, excerpt="e"),),
                     structured=structured)


def test_a_user_message_has_no_structured_key() -> None:
    message = MessageResponse(message_id="m", role="USER", content="q", created_at=AS_OF,
                              reply_to=None, result_type=None, citations=None)
    assert "structured" not in message.model_dump(mode="json")
    assert json.loads(message.model_dump_json())["result_type"] is None


# ======================================================== production stays off


def test_structured_answers_are_not_produced_by_a_question(settings, conversations) -> None:
    """R1: a meal question goes through the unchanged RAG path, never to a structured answer."""
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    cid = new_conversation(client)
    response = client.post(CHAT, headers=owner(), json={"conversation_id": cid, "turn_id": new_turn_id(), "query": "오늘 급식 뭐야?"})
    assert response.status_code == 200
    assert response.json()["result_type"] in {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"}
    assert "structured" not in response.json()
