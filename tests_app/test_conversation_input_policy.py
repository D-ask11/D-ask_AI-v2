"""NUL / lone-surrogate input policy — ADR-016 §9.4 item 2, M8-5.

The rule is a request error (400 `INVALID_REQUEST`) for every store, applied before
anything is stored. These tests run on whichever store the `repository` fixture
selects (in-memory by default, PostgreSQL with
`DASK_TEST_CONVERSATION_BACKEND=postgres`), so one rule is checked on both.
"""

from __future__ import annotations

import json

import pytest

from dask.api.schemas import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.conversation.text import has_unstorable_character

OWNER = {OWNER_ID_HEADER: "owner_policy"}


@pytest.mark.parametrize(
    "value,expected",
    [
        ("plain", False),
        ("한국어 질문입니다", False),
        ("emoji 😀 is a valid surrogate PAIR in UTF-8", False),
        ("tab\tand\nnewline\r\n", False),
        ("a\x00b", True),
        ("\x00", True),
        ("a\ud800b", True),
        ("\udfff", True),
        ("high\ud83dalone", True),
    ],
)
def test_the_predicate(value: str, expected: bool) -> None:
    assert has_unstorable_character(value) is expected


def assert_invalid(response) -> None:
    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def chat(client, conversation_id: str, turn_id: str, query: str):
    # `json.dumps` escapes a lone surrogate as \udXXX, which is what a client sends.
    body = json.dumps(
        {"conversation_id": conversation_id, "turn_id": turn_id, "query": query}
    )
    return client.post(
        "/api/v1/chat",
        content=body,
        headers={**OWNER, "Content-Type": "application/json"},
    )


@pytest.mark.parametrize("bad", ["a\x00b", "a\ud800b"])
def test_a_chat_query_with_an_unstorable_character_is_a_400_and_stores_nothing(
    client, bad: str
) -> None:
    conversation_id = client.post("/api/v1/conversations", headers=OWNER).json()["conversation_id"]

    assert_invalid(chat(client, conversation_id, "turn-1", bad))

    messages = client.get(f"/api/v1/conversations/{conversation_id}/messages", headers=OWNER)
    assert messages.json() == {"messages": []}


@pytest.mark.parametrize("bad", ["t\x00", "t\ud800"])
def test_a_turn_id_with_an_unstorable_character_is_a_400(client, bad: str) -> None:
    conversation_id = client.post("/api/v1/conversations", headers=OWNER).json()["conversation_id"]
    assert_invalid(chat(client, conversation_id, bad, "valid question"))


@pytest.mark.parametrize("bad", ["c\x00", "c\ud800"])
def test_a_body_conversation_id_with_an_unstorable_character_is_a_400(client, bad: str) -> None:
    assert_invalid(chat(client, bad, "turn-1", "valid question"))


def test_a_path_conversation_id_with_a_nul_is_a_400_on_every_route(client) -> None:
    for method, path in (
        ("get", "/api/v1/conversations/conv_%00"),
        ("get", "/api/v1/conversations/conv_%00/messages"),
        ("delete", "/api/v1/conversations/conv_%00"),
    ):
        assert_invalid(getattr(client, method)(path, headers=OWNER))


def test_an_owner_id_with_an_unstorable_character_is_a_400(client) -> None:
    for bad in ("o\x00", "o\ud800"):
        headers = {OWNER_ID_HEADER: bad}
        # httpx refuses to encode a lone surrogate into a header; the service rule
        # is exercised directly for it below. NUL passes through the test client.
        if "\ud800" in bad:
            continue
        assert_invalid(client.post("/api/v1/conversations", headers=headers))
        assert_invalid(client.get("/api/v1/conversations", headers=headers))


def test_the_service_rejects_a_lone_surrogate_owner_id(conversations) -> None:
    from dask.errors import RequestError

    with pytest.raises(RequestError):
        conversations.create("o\ud800")
    with pytest.raises(RequestError):
        conversations.list_owned("o\x00")
    assert conversations.list_owned("owner_policy") == ()


def test_the_error_response_never_echoes_the_value(client) -> None:
    conversation_id = client.post("/api/v1/conversations", headers=OWNER).json()["conversation_id"]
    marker = "MARKER-QUERY-TEXT"
    response = chat(client, conversation_id, "turn-1", marker + "\x00")
    assert_invalid(response)
    assert marker not in response.text
