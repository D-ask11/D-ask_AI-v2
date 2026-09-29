"""Message history and conversation title — `api-specification.md` §4.8 / §4.9, FR-C02.

What is pinned here, over HTTP:

  - a turn read back from history is what the Chat response returned — same
    result type, same citations in the same order (§26: one stored value, one
    mapping);
  - `INSUFFICIENT_EVIDENCE` and a failed turn are restored as they happened
    (§30, §33);
  - `reply_to` pairs answers with questions when replies were stored out of
    order;
  - the history route keeps the lookup's ownership semantics exactly (§4.2):
    404 unknown or deleted, 403 foreign, 400 missing owner header;
  - the title is the conversation's own, derived from the first question.
"""

from __future__ import annotations

from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.api.schemas import ErrorCode
from dask.conversation.models import AssistantResult, ResultSource, ResultType

from tests_app.test_api_v1 import (
    HWP_ENTRY,
    OTHER_OWNER,
    OWNER,
    PDF_ENTRY,
    ExplodingLLM,
    build_client,
    chat_client,  # noqa: F401  (fixture)
    empty_client,  # noqa: F401  (fixture)
    new_conversation,
    owner,
)

CONVERSATIONS = "/api/v1/conversations"


def _messages_url(conversation_id: str) -> str:
    return f"{CONVERSATIONS}/{conversation_id}/messages"


def _history(client: TestClient, conversation_id: str, owner_id: str = OWNER) -> list[dict]:
    response = client.get(_messages_url(conversation_id), headers=owner(owner_id))
    assert response.status_code == 200, response.text
    return response.json()["messages"]


def _ask(client: TestClient, conversation_id: str, query: str):
    return client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    )


def _code(response) -> str:
    return response.json()["error"]["code"]


# ------------------------------------------------------------------ shape


def test_a_new_conversation_has_an_empty_history(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.get(_messages_url(conversation_id), headers=owner())
    assert response.status_code == 200
    assert response.json() == {"messages": []}


def test_a_grounded_turn_is_restored_as_it_was_returned(
    settings, conversations
) -> None:
    client = build_client(settings, conversations, entries=(PDF_ENTRY, HWP_ENTRY))
    conversation_id = new_conversation(client)
    live = _ask(client, conversation_id, "귀사 시간과 수강료").json()
    assert live["result_type"] == "GROUNDED_ANSWER"
    assert len(live["citations"]) == 2

    question, answer = _history(client, conversation_id)
    assert question["role"] == "USER"
    assert question["content"] == "귀사 시간과 수강료"
    assert (question["reply_to"], question["result_type"], question["citations"]) == (
        None,
        None,
        None,
    )

    assert answer["role"] == "ASSISTANT"
    assert answer["reply_to"] == question["message_id"]
    assert answer["content"] == live["answer"]
    assert answer["result_type"] == live["result_type"]
    # §26: the same citations, in the same order — PDF page, HWP null location,
    # excerpt and source_uri all included.
    assert answer["citations"] == live["citations"]


def test_history_is_stable_across_reads(settings, conversations) -> None:
    client = build_client(settings, conversations, entries=(PDF_ENTRY, HWP_ENTRY))
    conversation_id = new_conversation(client)
    _ask(client, conversation_id, "귀사 시간과 수강료")
    assert _history(client, conversation_id) == _history(client, conversation_id)


def test_an_assistant_message_keys_are_exactly_the_contract(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    _ask(chat_client, conversation_id, "귀사 시간")
    for message in _history(chat_client, conversation_id):
        assert set(message) == {
            "message_id",
            "role",
            "content",
            "created_at",
            "reply_to",
            "result_type",
            "citations",
        }


def test_history_carries_no_internal_identifier(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    _ask(chat_client, conversation_id, "귀사 시간")
    text = chat_client.get(_messages_url(conversation_id), headers=owner()).text
    for forbidden in (
        OWNER,
        PDF_ENTRY[0].chunk_id,
        PDF_ENTRY[0].document_id,
        '"sequence"',
        '"evidence_id"',
        '"evidence_text"',
        '"retrieval_score"',
    ):
        assert forbidden not in text, forbidden


# ------------------------------------------------ domain results / failures


def test_insufficient_evidence_is_restored_with_no_citations(empty_client) -> None:
    conversation_id = new_conversation(empty_client)
    live = _ask(empty_client, conversation_id, "급식 메뉴").json()
    assert live["result_type"] == "INSUFFICIENT_EVIDENCE"

    _, answer = _history(empty_client, conversation_id)
    assert answer["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert answer["citations"] == []
    assert answer["content"] == live["answer"]


def test_a_failed_turn_leaves_an_unanswered_question(settings, conversations) -> None:
    # §33: the question is stored before AI execution; no answer is stored.
    client = build_client(settings, conversations, llm=ExplodingLLM())
    conversation_id = new_conversation(client)
    assert _ask(client, conversation_id, "귀사 시간").status_code == 500
    [question] = _history(client, conversation_id)
    assert question["role"] == "USER"
    # No message replies to it.
    assert question["message_id"] not in {m["reply_to"] for m in _history(client, conversation_id)}


def test_reply_to_pairs_answers_stored_out_of_order(settings, conversations) -> None:
    # Two turns in flight store U1, U2, A2, A1 (NFR-P03). History keeps store
    # order and `reply_to` — not adjacency — says which question each answers.
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    result = AssistantResult(
        ResultType.GROUNDED_ANSWER,
        (ResultSource("제목", "a.pdf", "PDF", None, 1, "근거  본문"),),
    )
    u1 = conversations.begin_turn(conversation_id, "turn-1", "첫 질문", claim_token="claim-1").user_message
    u2 = conversations.begin_turn(conversation_id, "turn-2", "둘째 질문", claim_token="claim-1").user_message
    conversations.complete_turn(
        conversation_id, "turn-2", "둘째 답", reply_to=u2.message_id, result=result,
        claim_token="claim-1",
    )
    conversations.complete_turn(
        conversation_id,
        "turn-1",
        "첫 답",
        reply_to=u1.message_id,
        result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE),
        claim_token="claim-1",
    )

    history = _history(client, conversation_id)
    assert [(m["role"], m["content"]) for m in history] == [
        ("USER", "첫 질문"),
        ("USER", "둘째 질문"),
        ("ASSISTANT", "둘째 답"),
        ("ASSISTANT", "첫 답"),
    ]
    by_id = {m["message_id"]: m for m in history}
    assert by_id[history[2]["reply_to"]]["content"] == "둘째 질문"
    assert by_id[history[3]["reply_to"]]["content"] == "첫 질문"
    assert history[2]["citations"][0]["excerpt"] == "근거 본문"


# --------------------------------------------------------------- ownership


def test_history_of_an_unknown_conversation_is_not_found(chat_client: TestClient) -> None:
    response = chat_client.get(_messages_url("conv_missing"), headers=owner())
    assert response.status_code == 404
    assert _code(response) == ErrorCode.CONVERSATION_NOT_FOUND


def test_history_of_another_owners_conversation_is_forbidden(
    chat_client: TestClient,
) -> None:
    conversation_id = new_conversation(chat_client, OWNER)
    _ask(chat_client, conversation_id, "귀사 시간")
    response = chat_client.get(_messages_url(conversation_id), headers=owner(OTHER_OWNER))
    assert response.status_code == 403
    assert _code(response) == ErrorCode.CONVERSATION_FORBIDDEN
    # Nothing of the conversation travels with the refusal.
    assert "귀사 시간" not in response.text


def test_history_requires_the_owner_header(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.get(_messages_url(conversation_id))
    assert response.status_code == 400
    assert _code(response) == ErrorCode.INVALID_REQUEST


def test_a_deleted_conversation_has_no_history(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    _ask(chat_client, conversation_id, "귀사 시간")
    deleted = chat_client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner())
    assert deleted.status_code == 204
    response = chat_client.get(_messages_url(conversation_id), headers=owner())
    assert response.status_code == 404
    assert _code(response) == ErrorCode.CONVERSATION_NOT_FOUND


def test_history_does_not_accept_a_write(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.post(_messages_url(conversation_id), headers=owner(), json={})
    assert response.status_code == 405


# ------------------------------------------------------------------- title


def test_a_conversation_is_titled_by_its_first_question(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    detail = f"{CONVERSATIONS}/{conversation_id}"
    assert chat_client.get(detail, headers=owner()).json()["title"] is None

    _ask(chat_client, conversation_id, "  생활관\n귀사   시간이 언제야?  ")
    _ask(chat_client, conversation_id, "다른 질문")

    assert chat_client.get(detail, headers=owner()).json()["title"] == "생활관 귀사 시간이 언제야?"
    [entry] = chat_client.get(CONVERSATIONS, headers=owner()).json()["conversations"]
    assert entry["title"] == "생활관 귀사 시간이 언제야?"


def test_a_long_first_question_gives_a_bounded_title(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    _ask(chat_client, conversation_id, "가" * 100)
    title = chat_client.get(f"{CONVERSATIONS}/{conversation_id}", headers=owner()).json()["title"]
    assert title == "가" * 40


def test_a_failed_first_turn_still_titles_the_conversation(settings, conversations) -> None:
    client = build_client(settings, conversations, llm=ExplodingLLM())
    conversation_id = new_conversation(client)
    assert _ask(client, conversation_id, "귀사 시간").status_code == 500
    assert client.get(f"{CONVERSATIONS}/{conversation_id}", headers=owner()).json()[
        "title"
    ] == "귀사 시간"
