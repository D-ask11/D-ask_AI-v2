"""Conversation persistence and the §33 Message Persistence Rule.

Invariants 21 and 22 are the subject:

    User Message      stored **before** AI execution, always
    Assistant Message stored **only** once a normal AIExecutionResult exists

§33 spells out the consequence explicitly — a conversation may end with a user
message and no reply, and that state must not be confused with
`INSUFFICIENT_EVIDENCE`. Both are asserted below.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from tests_app.turns import new_turn_id
from dask.conversation.errors import ConversationAccessDenied, ConversationNotFound
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultType,
)
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.service import ConversationService
from dask.errors import FailedComponent, RequestError, SystemFailure
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

from tests_app.test_api_v1 import (
    HWP_ENTRY,
    PDF_ENTRY,
    OWNER,
    OTHER_OWNER,
    ExplodingLLM,
    build_client,
    new_conversation,
    owner,
)


# The smallest valid stored result. These tests are about ordering, linking and
# ownership, not about what an answer returned.
RESULT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


# ------------------------------------------------------------- the adapter


def test_the_adapter_satisfies_the_port() -> None:
    assert isinstance(InMemoryConversationRepository(), ConversationRepositoryPort)


def test_absence_is_none_not_a_failure(repository) -> None:
    # A store that raised here would make "no such conversation" look like an
    # outage, and the service could not tell them apart.
    assert repository.get("conv_missing") is None


def test_duplicate_creation_is_a_database_system_failure(repository) -> None:
    conversation = Conversation(
        conversation_id="conv_x", owner_id=OWNER, created_at=datetime.now(UTC)
    )
    repository.create(conversation)
    with pytest.raises(SystemFailure) as caught:
        repository.create(conversation)
    assert caught.value.component is FailedComponent.DATABASE


def test_claiming_a_turn_in_a_missing_conversation_is_none_not_a_failure(repository) -> None:
    # Conversations can be deleted (api-specification.md §4.7), so a turn can
    # find its conversation gone. That is a race with a legitimate delete, not
    # a store fault, and must not surface as a DATABASE System Failure.
    question = Message(
        message_id="msg_1",
        role=MessageRole.USER,
        content="질문",
        created_at=datetime.now(UTC),
    )
    assert repository.begin_turn("conv_missing", "turn-1", question, "claim-1") is None
    repository.fail_turn("conv_missing", "turn-1", "claim-1")  # no-op, not a failure
    # Nor is the conversation recreated by the attempt.
    assert repository.get("conv_missing") is None


def test_messages_are_kept_in_append_order(conversations, repository) -> None:
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "첫 질문", claim_token="claim-1").user_message
    conversations.complete_turn(
        conversation.conversation_id, "turn-1", "첫 답변", reply_to=question.message_id, result=RESULT,
        claim_token="claim-1",
    )
    stored = repository.get(conversation.conversation_id)
    assert [message.role for message in stored.messages] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]
    assert [message.content for message in stored.messages] == ["첫 질문", "첫 답변"]


# ------------------------------------------------------------- the service


def test_create_records_the_owner(conversations, repository) -> None:
    conversation = conversations.create(OWNER)
    assert repository.get(conversation.conversation_id).owner_id == OWNER


def test_get_owned_distinguishes_missing_from_forbidden(conversations) -> None:
    conversation = conversations.create(OWNER)
    with pytest.raises(ConversationNotFound):
        conversations.get_owned("conv_missing", OWNER)
    with pytest.raises(ConversationAccessDenied):
        conversations.get_owned(conversation.conversation_id, OTHER_OWNER)


def test_a_blank_identifier_is_a_request_error(conversations) -> None:
    # NFR-S01 at the application boundary, independent of any transport.
    with pytest.raises(RequestError):
        conversations.create("   ")
    with pytest.raises(RequestError):
        conversations.get_owned("conv_x", "")
    with pytest.raises(RequestError):
        conversations.get_owned("   ", OWNER)


def test_the_id_generator_is_injectable_and_prefixed() -> None:
    service = ConversationService(
        InMemoryConversationRepository(),
        clock=lambda: datetime(2026, 9, 23, tzinfo=UTC),
        id_factory=lambda prefix: f"{prefix}fixed",
    )
    conversation = service.create(OWNER)
    assert conversation.conversation_id == "conv_fixed"
    assert conversation.created_at == datetime(2026, 9, 23, tzinfo=UTC)


# ---------------------------------------------------------------- §33


def _messages(repository, conversation_id):
    return repository.get(conversation_id).messages


def test_a_grounded_turn_stores_both_messages(settings, conversations, repository):
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    assert response.status_code == 200
    stored = _messages(repository, conversation_id)
    assert [message.role for message in stored] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]
    assert stored[0].content == "귀사 시간"
    assert stored[1].content == response.json()["answer"]


def test_insufficient_evidence_also_stores_the_assistant_message(
    settings, conversations, repository
):
    # §33's sequence stores the assistant message on this branch too: it is a
    # normal AIExecutionResult, so Invariant 22 is satisfied.
    client = build_client(settings, conversations, entries=())
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"},
    )
    assert response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    stored = _messages(repository, conversation_id)
    assert [message.role for message in stored] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]


def test_a_system_failure_leaves_the_user_message_without_a_reply(
    settings, conversations, repository
):
    # Invariants 21 and 22, and the state §33 names explicitly.
    client = build_client(settings, conversations, llm=ExplodingLLM())
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    assert response.status_code == 500
    stored = _messages(repository, conversation_id)
    assert [message.role for message in stored] == [MessageRole.USER]
    assert stored[0].content == "귀사 시간"


def test_unconfigured_generation_also_leaves_the_user_message_without_a_reply(
    settings, conversations, repository
):
    client = build_client(settings, conversations, configure_generation=False)
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"},
    )
    assert response.status_code == 500
    stored = _messages(repository, conversation_id)
    assert [message.role for message in stored] == [MessageRole.USER]


def test_that_state_is_not_insufficient_evidence(settings, conversations, repository):
    # §33: "이 상태를 INSUFFICIENT_EVIDENCE와 혼동해서는 안 된다."
    failed = build_client(settings, conversations, llm=ExplodingLLM())
    failed_id = new_conversation(failed)
    failed.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": failed_id, "turn_id": new_turn_id(), "query": "질문"},
    )

    insufficient = build_client(settings, conversations, entries=())
    insufficient_id = new_conversation(insufficient)
    insufficient.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": insufficient_id, "turn_id": new_turn_id(), "query": "질문"},
    )

    assert len(_messages(repository, failed_id)) == 1
    assert len(_messages(repository, insufficient_id)) == 2


@pytest.mark.parametrize(
    "payload,owner_id",
    [
        ({"conversation_id": "conv_missing", "turn_id": new_turn_id(), "query": "질문"}, OWNER),
        (None, OTHER_OWNER),
    ],
)
def test_a_refused_request_stores_nothing(
    settings, conversations, repository, payload, owner_id
):
    # A rejected request must leave no user message behind: §33 uses exactly
    # that trace to mean "the user really asked and execution failed".
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client, OWNER)
    body = payload or {"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"}
    client.post("/api/v1/chat", headers=owner(owner_id), json=body)
    assert _messages(repository, conversation_id) == ()


def test_a_blank_query_stores_nothing(settings, conversations, repository):
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "   "},
    )
    assert response.status_code == 400
    assert _messages(repository, conversation_id) == ()


def test_a_second_turn_appends_to_the_same_conversation(
    settings, conversations, repository
):
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    for query in ("첫 질문", "두 번째 질문"):
        client.post(
            "/api/v1/chat",
            headers=owner(),
            json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
        )
    stored = _messages(repository, conversation_id)
    assert len(stored) == 4
    assert [message.role for message in stored] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]


def test_messages_stay_inside_their_own_conversation(
    settings, conversations, repository
):
    # F-003 AC: context from one conversation must not mix into another.
    client = build_client(settings, conversations, entries=(PDF_ENTRY, HWP_ENTRY))
    first = new_conversation(client)
    second = new_conversation(client)
    client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": first, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    assert len(_messages(repository, first)) == 2
    assert _messages(repository, second) == ()


def test_an_unprojectable_result_stores_no_assistant_message(
    settings, conversations, repository
):
    """§33 / §26: what the user is given is decided before anything is stored.

    The `AssistantResult` projection is a precondition of the Assistant Message
    write, so an execution whose result cannot be given to the user — here an
    undecided `SourceLocation` type — fails the turn before storage. The caller
    gets a sanitized 500 and the conversation holds the question with no reply,
    the state of any other failed execution. (Previously this was a mapping
    failure *after* storage, which left in history an answer that was never
    delivered.)

    The parser cannot currently produce an undecided location type
    (api-specification.md §6.2); this pins the behaviour for the day one is
    added.
    """
    from dask.ai.retrieval.evidence import SourceLocation, SourceRef
    from tests_app.test_api_v1 import FakeChunk

    class Unsurveyed(SourceLocation):
        __slots__ = ()

    unmappable = (
        FakeChunk("c-html-1", "doc-9c1f22", "온라인 공지 본문"),
        {
            "source": SourceRef(
                source_type="HTML", title="온라인 공지", source_name="notice.html"
            ),
            "source_location": Unsurveyed(),
        },
    )

    client = build_client(settings, conversations, entries=(unmappable,))
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "온라인 공지"},
    )

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
    # NFR-U03: the projection's message names an internal type; it must not travel.
    assert "Unsurveyed" not in response.text
    assert "SourceLocation" not in response.text

    stored = _messages(repository, conversation_id)
    assert [message.role for message in stored] == [MessageRole.USER]


# --------------------------------------------------- the stored result (§33)


def test_an_assistant_result_survives_the_store_round_trip(conversations, repository) -> None:
    # §6: the snapshot is kept whole and uninterpreted — every source, in order,
    # with its evidence text byte-for-byte.
    from dask.conversation.models import ResultSource

    result = AssistantResult(
        ResultType.GROUNDED_ANSWER,
        (
            ResultSource("학사일정", "calendar.pdf", "PDF", "https://example.test/c.pdf", 2, "개학\n\n3월 2일"),
            ResultSource("수강료", "fee.hwp", "HWP", None, None, "월 3만 원"),
        ),
    )
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1").user_message
    stored = conversations.complete_turn(
        conversation.conversation_id, "turn-1", "답변", reply_to=question.message_id, result=result,
        claim_token="claim-1",
    )
    read_back = repository.get(conversation.conversation_id).messages[-1]
    assert read_back == stored
    assert read_back.result == result
    assert read_back.result.sources[0].evidence_text == "개학\n\n3월 2일"
    assert conversations.get_owned(conversation.conversation_id, OWNER).messages[-1].result == result


def test_an_assistant_message_cannot_be_stored_without_its_result(conversations) -> None:
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1").user_message
    with pytest.raises(TypeError):
        conversations.complete_turn(  # type: ignore[call-arg]
            conversation.conversation_id, "turn-1", "답변", reply_to=question.message_id,
            claim_token="claim-1",
        )
    assert len(conversations.get_owned(conversation.conversation_id, OWNER).messages) == 1
