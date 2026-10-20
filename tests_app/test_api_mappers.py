"""API Response Mapper — §26, `api-specification.md` §4 / §5 / §6.

Unit level: no HTTP, no app, no wiring. Under test is the crossing from a stored
`AssistantResult` / `Conversation` to the published view — the representation
only. What an execution *means* for the user (location, evidence text, order) is
decided by the Application projection and tested in `test_assistant_result.py`.
"""

from __future__ import annotations

from datetime import UTC, datetime

from tests_app.turns import turns_for
from dask.ai.generation.response import ResponseType
from dask.api.v1 import mappers
from dask.api.v1.schemas import ChatResultType, CitationResponse, MessageResponse
from dask.application.assistant_result import EXCERPT_MAX
from dask.application.assistant_result import project_assistant_result
from dask.application.chat import ExecutedTurn, ReplayedTurn
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
)

CREATED = datetime(2026, 9, 23, 4, 12, 31, tzinfo=UTC)
CONVERSATION_ID = "conv_1f0c5b2e"

PDF = ResultSource(
    title="2026학년도 연간 학사일정 안내",
    source_name="calendar.pdf",
    source_type="PDF",
    source_uri="https://example.test/calendar.pdf",
    page=2,
    evidence_text="1학기  개학\n\n3월 2일\t(월)",
)
HWP = ResultSource(
    title="방과후 수강료 안내",
    source_name="fee.hwp",
    source_type="HWP",
    source_uri=None,
    page=None,
    evidence_text="수강료는 월 3만 원이다.",
)
GROUNDED = AssistantResult(ResultType.GROUNDED_ANSWER, (PDF, HWP))
INSUFFICIENT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


def question(message_id: str = "msg_u1", sequence: int = 1) -> Message:
    return Message(
        message_id=message_id,
        role=MessageRole.USER,
        content="생활관 귀사 시간이 언제야?",
        created_at=CREATED,
        sequence=sequence,
    )


def answer(result: AssistantResult, *, reply_to: str = "msg_u1", sequence: int = 2) -> Message:
    return Message(
        message_id=f"msg_a{sequence}",
        role=MessageRole.ASSISTANT,
        content="답변",
        created_at=CREATED,
        reply_to=reply_to,
        sequence=sequence,
        result=result,
    )


def turn(result: AssistantResult) -> ReplayedTurn:
    """A turn whose stored answer is `result`. The response depends only on the
    stored answer, so a replayed turn is the simplest honest carrier."""
    return ReplayedTurn(conversation_id=CONVERSATION_ID, assistant_message=answer(result))


# ----------------------------------------------------------------- citation


def test_a_citation_carries_exactly_the_published_fields() -> None:
    mapped = mappers.to_citation_response(PDF)
    assert set(mapped.model_dump()) == {
        "title",
        "source_name",
        "source_type",
        "source_uri",
        "location",
        "excerpt",
    }


def test_internal_fields_are_absent_from_the_citation_type() -> None:
    # Enforced by the field set, not by remembering to strip.
    forbidden = {
        "evidence_id",
        "chunk_id",
        "document_id",
        "retrieval_score",
        "rank",
        "span",
        "content",
        "evidence_text",
        "stream",
        "section",
        "citation_id",
        "number",
    }
    assert forbidden.isdisjoint(CitationResponse.model_fields)


def test_source_fields_pass_through() -> None:
    mapped = mappers.to_citation_response(PDF)
    assert mapped.title == "2026학년도 연간 학사일정 안내"
    assert mapped.source_name == "calendar.pdf"
    assert mapped.source_type == "PDF"
    assert mapped.source_uri == "https://example.test/calendar.pdf"


def test_a_page_becomes_a_page_location() -> None:
    assert mappers.to_citation_response(PDF).location.model_dump() == {
        "type": "page",
        "page": 2,
    }


def test_no_user_facing_location_and_no_uri_map_to_null() -> None:
    mapped = mappers.to_citation_response(HWP)
    assert mapped.location is None
    assert mapped.source_uri is None


def test_an_hwpx_source_maps_to_a_null_location() -> None:
    hwpx = ResultSource(
        title="학점이수 안내",
        source_name="credit.hwpx",
        source_type="HWPX",
        source_uri=None,
        page=None,
        evidence_text="이수기준은 학업성취율 40% 이상이다.",
    )
    mapped = mappers.to_citation_response(hwpx)
    assert mapped.location is None
    assert mapped.source_type == "HWPX"


# ------------------------------------------------------------------ excerpt


def test_the_excerpt_is_the_whitespace_normalized_evidence_text() -> None:
    # §6.4: every Unicode whitespace run → one space, ends trimmed.
    assert mappers.to_citation_response(PDF).excerpt == "1학기 개학 3월 2일 (월)"


def test_normalization_covers_unicode_whitespace() -> None:
    text = "　 가 나 다\r\n라 "
    assert mappers.to_excerpt(text) == "가 나 다 라"


def test_normalization_keeps_every_non_whitespace_character() -> None:
    text = "제12조(귀사) ①사생은  21:00까지 — 귀사한다."
    assert mappers.to_excerpt(text).replace(" ", "") == text.replace(" ", "")


def test_an_evidence_text_at_the_bound_is_not_cut() -> None:
    text = "가" * EXCERPT_MAX
    source = ResultSource("t", "n", "PDF", None, 1, text)
    excerpt = mappers.to_citation_response(source).excerpt
    assert excerpt == text
    assert len(excerpt) == EXCERPT_MAX


def test_the_published_excerpt_bounds_are_in_the_schema() -> None:
    schema = CitationResponse.model_json_schema()["properties"]["excerpt"]
    assert schema["minLength"] == 1
    assert schema["maxLength"] == EXCERPT_MAX == 800


# ------------------------------------------------------------ chat response


def test_the_two_result_vocabularies_agree() -> None:
    # §26 keeps the API, the stored and the AI enums separate. Separate is not
    # free to disagree.
    api = {member.value for member in ChatResultType}
    assert api == {member.value for member in ResultType}
    # STRUCTURED_ANSWER is not an AI result: the AI pipeline (ResponseType) cannot
    # produce it, and the stored and external vocabularies must not leak back into it.
    assert api - {"STRUCTURED_ANSWER"} == {member.value for member in ResponseType}
    assert "STRUCTURED_ANSWER" not in {member.value for member in ResponseType}


def test_a_grounded_turn_maps_to_a_grounded_response() -> None:
    mapped = mappers.to_chat_response(turn(GROUNDED))
    assert mapped.conversation_id == CONVERSATION_ID
    assert mapped.result_type is ChatResultType.GROUNDED_ANSWER
    assert mapped.answer == "답변"
    assert [citation.source_name for citation in mapped.citations] == [
        "calendar.pdf",
        "fee.hwp",
    ]


def test_citations_keep_the_stored_presentation_order() -> None:
    reordered = AssistantResult(ResultType.GROUNDED_ANSWER, (HWP, PDF))
    mapped = mappers.to_chat_response(turn(reordered))
    assert [citation.source_name for citation in mapped.citations] == [
        "fee.hwp",
        "calendar.pdf",
    ]


def test_insufficient_evidence_maps_to_zero_citations() -> None:
    mapped = mappers.to_chat_response(turn(INSUFFICIENT))
    assert mapped.result_type is ChatResultType.INSUFFICIENT_EVIDENCE
    assert mapped.citations == ()


# ------------------------------------------------------ live == history


def test_executed_replayed_and_history_are_the_same_mapping() -> None:
    # §26 / NFR-R03: one stored value, one mapping. The first live response, a
    # replay of the same turn and the message read back from history must be
    # indistinguishable.
    from tests_app.test_assistant_result import HWP_SOURCE, evidence, execution, section

    run = execution([evidence(1), evidence(2, source=HWP_SOURCE, location=section())])
    message = answer(project_assistant_result(run))
    executed = mappers.to_chat_response(ExecutedTurn(CONVERSATION_ID, message, run))
    replayed = mappers.to_chat_response(ReplayedTurn(CONVERSATION_ID, message))
    history = mappers.to_message_response(message)
    assert executed == replayed
    assert history.citations == executed.citations
    assert history.result_type == executed.result_type
    assert history.content == executed.answer


# ---------------------------------------------------------------- messages


def test_a_user_message_has_null_result_keys() -> None:
    mapped = mappers.to_message_response(question())
    assert mapped.model_dump() == {
        "message_id": "msg_u1",
        "role": "USER",
        "content": "생활관 귀사 시간이 언제야?",
        "created_at": CREATED,
        "reply_to": None,
        "result_type": None,
        "citations": None,
    }


def test_an_assistant_message_carries_its_reply_link_and_result() -> None:
    mapped = mappers.to_message_response(answer(INSUFFICIENT))
    assert mapped.role == "ASSISTANT"
    assert mapped.reply_to == "msg_u1"
    assert mapped.result_type is ChatResultType.INSUFFICIENT_EVIDENCE
    assert mapped.citations == ()


def test_the_message_view_hides_internal_fields() -> None:
    assert set(MessageResponse.model_fields) == {
        "message_id",
        "role",
        "content",
        "created_at",
        "reply_to",
        "result_type",
        "citations",
        "structured",
    }


def test_the_message_list_keeps_store_order() -> None:
    messages = (
        question("msg_u1", 1),
        question("msg_u2", 2),
        answer(GROUNDED, reply_to="msg_u2", sequence=3),
        answer(INSUFFICIENT, reply_to="msg_u1", sequence=4),
    )
    conversation = Conversation(
        conversation_id="conv_x",
        owner_id="owner_123",
        created_at=CREATED,
        messages=messages,
        turns=turns_for(messages),
    )
    mapped = mappers.to_message_list_response(conversation)
    assert [(m.message_id, m.reply_to) for m in mapped.messages] == [
        ("msg_u1", None),
        ("msg_u2", None),
        ("msg_a3", "msg_u2"),
        ("msg_a4", "msg_u1"),
    ]


# ------------------------------------------------------------ conversation


def test_a_conversation_maps_to_its_identity_and_title() -> None:
    mapped = mappers.to_conversation_response(
        Conversation(conversation_id="conv_x", owner_id="owner_123", created_at=CREATED)
    )
    assert mapped.model_dump() == {
        "conversation_id": "conv_x",
        "created_at": CREATED,
        "title": None,
    }
    assert "owner_id" not in type(mapped).model_fields
    assert "messages" not in type(mapped).model_fields


def test_the_title_is_the_conversations_own() -> None:
    conversation = Conversation(
        conversation_id="conv_x",
        owner_id="owner_123",
        created_at=CREATED,
        messages=(question(),),
        turns=turns_for((question(),)),
    )
    assert mappers.to_conversation_response(conversation).title == conversation.title


def test_the_list_entry_is_the_single_view() -> None:
    conversation = Conversation(
        "conv_x", "owner_123", CREATED, (question(),), turns_for((question(),))
    )
    single = mappers.to_conversation_response(conversation)
    listed = mappers.to_conversation_list_response([conversation]).conversations[0]
    assert listed == single
