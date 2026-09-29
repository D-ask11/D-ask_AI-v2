"""Conversation list / delete — `api-specification.md` §4.6 / §4.7, FR-C02.

Listing and deleting are owner-scoped exactly like lookup (§4.2): another
owner's conversation never appears in a list, and deleting it is refused with
the existing `CONVERSATION_FORBIDDEN`. Deletion is permanent, so a deleted id
afterwards answers like one that never existed.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.api.app import create_app
from dask.api.schemas import ErrorCode
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

from tests_app.test_api_v1 import OTHER_OWNER, OWNER, build_client, new_conversation, owner

CONVERSATIONS = "/api/v1/conversations"


def _code(response) -> str:
    return response.json()["error"]["code"]


def _ids(response) -> list[str]:
    return [item["conversation_id"] for item in response.json()["conversations"]]


# ------------------------------------------------------------------ list


def test_an_owner_with_no_conversations_gets_an_empty_list(client: TestClient) -> None:
    response = client.get(CONVERSATIONS, headers=owner())
    assert response.status_code == 200
    assert response.json() == {"conversations": []}


def test_the_list_contains_only_the_callers_conversations(client: TestClient) -> None:
    mine = new_conversation(client, OWNER)
    theirs = new_conversation(client, OTHER_OWNER)
    assert _ids(client.get(CONVERSATIONS, headers=owner(OWNER))) == [mine]
    assert _ids(client.get(CONVERSATIONS, headers=owner(OTHER_OWNER))) == [theirs]


def test_the_list_is_newest_first_with_a_deterministic_tie_break(settings) -> None:
    base = datetime(2026, 9, 24, 9, tzinfo=UTC)
    instants = iter([base, base + timedelta(minutes=5), base + timedelta(minutes=5)])
    ids = iter(["conv_a", "conv_c", "conv_b"])
    service = ConversationService(
        InMemoryConversationRepository(),
        clock=lambda: next(instants),
        id_factory=lambda prefix: next(ids),
    )
    client = TestClient(create_app(settings, conversations=service))
    for _ in range(3):
        new_conversation(client)
    # conv_b and conv_c share an instant; the id breaks the tie ascending.
    assert _ids(client.get(CONVERSATIONS, headers=owner())) == ["conv_b", "conv_c", "conv_a"]


def test_a_list_entry_is_the_conversation_view_and_nothing_more(
    client: TestClient,
) -> None:
    conversation_id = new_conversation(client)
    [entry] = client.get(CONVERSATIONS, headers=owner()).json()["conversations"]
    assert set(entry) == {"conversation_id", "created_at", "title"}
    assert entry == client.get(f"{CONVERSATIONS}/{conversation_id}", headers=owner()).json()


def test_listing_requires_the_owner_header(client: TestClient) -> None:
    response = client.get(CONVERSATIONS)
    assert response.status_code == 400
    assert _code(response) == ErrorCode.INVALID_REQUEST


# ---------------------------------------------------------------- delete


def test_delete_is_204_with_no_body(client: TestClient) -> None:
    conversation_id = new_conversation(client)
    response = client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner())
    assert response.status_code == 204
    assert response.content == b""


def test_a_deleted_conversation_is_gone_everywhere(settings, conversations) -> None:
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner())

    lookup = client.get(f"{CONVERSATIONS}/{conversation_id}", headers=owner())
    assert (lookup.status_code, _code(lookup)) == (404, ErrorCode.CONVERSATION_NOT_FOUND)
    chat = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "주말에는?"},
    )
    assert (chat.status_code, _code(chat)) == (404, ErrorCode.CONVERSATION_NOT_FOUND)
    assert _ids(client.get(CONVERSATIONS, headers=owner())) == []


def test_deleting_twice_is_not_found(client: TestClient) -> None:
    conversation_id = new_conversation(client)
    client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner())
    again = client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner())
    assert (again.status_code, _code(again)) == (404, ErrorCode.CONVERSATION_NOT_FOUND)


def test_deleting_an_unknown_conversation_is_not_found(client: TestClient) -> None:
    response = client.delete(f"{CONVERSATIONS}/conv_missing", headers=owner())
    assert (response.status_code, _code(response)) == (404, ErrorCode.CONVERSATION_NOT_FOUND)


def test_another_owner_cannot_delete_and_the_conversation_survives(
    client: TestClient,
) -> None:
    conversation_id = new_conversation(client, OWNER)
    response = client.delete(
        f"{CONVERSATIONS}/{conversation_id}", headers=owner(OTHER_OWNER)
    )
    assert (response.status_code, _code(response)) == (403, ErrorCode.CONVERSATION_FORBIDDEN)
    assert client.get(f"{CONVERSATIONS}/{conversation_id}", headers=owner()).status_code == 200


def test_deleting_one_conversation_leaves_the_others(client: TestClient) -> None:
    kept = new_conversation(client)
    deleted = new_conversation(client)
    client.delete(f"{CONVERSATIONS}/{deleted}", headers=owner())
    assert _ids(client.get(CONVERSATIONS, headers=owner())) == [kept]


def test_delete_requires_the_owner_header(client: TestClient) -> None:
    conversation_id = new_conversation(client)
    response = client.delete(f"{CONVERSATIONS}/{conversation_id}")
    assert (response.status_code, _code(response)) == (400, ErrorCode.INVALID_REQUEST)
