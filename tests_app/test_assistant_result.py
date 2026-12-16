"""AssistantResult — System-Architecture §6 / §26 / §33, `api-specification.md` §4.9 / §6.

Three things are under test here:

  - the Conversation-side value: what an assistant message keeps, and the
    conversation title derived from its own messages;
  - the Application projection `AIExecutionResult → AssistantResult`, which is
    where user-facing source semantics are decided (location, evidence text,
    order) — including every case it must refuse;
  - the §33 rule that projection happens **before** the Assistant Message is
    stored, so a refused result leaves no assistant message behind.
"""

from __future__ import annotations

from dataclasses import fields
from datetime import UTC, datetime

import pytest

from tests_app.turns import new_turn_id, turns_for
from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.execution import AIExecutionResult
from dask.ai.generation.response import Citation, ResponseResult, ResponseType
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.application.assistant_result import (
    EXCERPT_MAX,
    AssistantResultProjectionError,
    project_assistant_result,
)
from dask.application.chat import ChatUseCase
from dask.conversation.models import (
    TITLE_MAX_CODE_POINTS,
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
)
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)
from dask.knowledge.chunking import C0_CHUNK_SIZE

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
CREATED = datetime(2026, 9, 29, tzinfo=UTC)
OWNER = "owner-1"

PDF_SOURCE = SourceRef(
    source_type="PDF",
    title="2026학년도 연간 학사일정 안내",
    source_name="calendar.pdf",
    source_uri="https://example.test/calendar.pdf",
)
HWP_SOURCE = SourceRef(source_type="HWP", title="방과후 수강료 안내", source_name="fee.hwp")
HWPX_SOURCE = SourceRef(
    source_type="HWPX", title="학점이수 안내", source_name="credit.hwpx"
)


def page(number: int = 2) -> PageLocation:
    return PageLocation(page=number, span=CharSpan(0, 5))


def section(index: int = 0) -> SectionLocation:
    return SectionLocation(
        section=index, stream=f"BodyText/Section{index}", span=CharSpan(0, 5)
    )


def hwpx_section(index: int = 0) -> SectionLocation:
    return SectionLocation(
        section=index, stream=f"Contents/section{index}.xml", span=CharSpan(0, 5)
    )


def evidence(
    index: int,
    *,
    source: SourceRef = PDF_SOURCE,
    location: SourceLocation | None = None,
    content: str | None = None,
) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"chunk-{index}",
        content=f"근거 본문 {index}" if content is None else content,
        source=source,
        source_location=page() if location is None else location,
        retrieval_score=0.9 - index / 100,
    )


def execution(items, cited: tuple[str, ...] | None = None) -> AIExecutionResult:
    items = tuple(items)
    if cited is None:
        cited = tuple(item.evidence_id for item in items)
    grounded = bool(items)
    return AIExecutionResult(
        query_context=QueryContext(original_query="질문", context_usage=NO_CONTEXT),
        retrieval=RetrievalResult(
            evidence=items,
            trace=RetrievalTrace(strategy="DENSE", requested_top_k=5, returned_count=len(items)),
        ),
        evidence_decision=EvidenceDecision(
            status=EvidenceStatus.SUFFICIENT if grounded else EvidenceStatus.INSUFFICIENT
        ),
        response=ResponseResult(
            response_type=(
                ResponseType.GROUNDED_ANSWER if grounded else ResponseType.INSUFFICIENT_EVIDENCE
            ),
            content="답변" if grounded else "근거 없음",
            citations=tuple(Citation(evidence_id) for evidence_id in cited),
        ),
    )


# ================================================================ invariants


def test_the_c0_chunk_fits_the_excerpt_bound() -> None:
    # api-specification.md §6.4: under the current C0 no cited evidence can be
    # over the v1 bound, so no C0 evidence is ever refused or cut. A chunking
    # change that breaks this must reopen the excerpt policy, not slip past it.
    assert C0_CHUNK_SIZE <= EXCERPT_MAX
    assert EXCERPT_MAX == 800


# ============================================================ domain values


def test_the_snapshot_holds_semantics_only() -> None:
    # §6: no retrieval implementation, no internal identity, no FE formatting.
    assert {field.name for field in fields(ResultSource)} == {
        "title",
        "source_name",
        "source_type",
        "source_uri",
        "page",
        "evidence_text",
    }
    assert {field.name for field in fields(AssistantResult)} == {
        "result_type",
        "sources",
        "structured",
    }


def test_a_grounded_result_keeps_at_least_one_source() -> None:
    with pytest.raises(ValueError):
        AssistantResult(ResultType.GROUNDED_ANSWER, ())


def test_an_insufficient_result_keeps_no_source() -> None:
    source = ResultSource("t", "n", "PDF", None, 1, "근거")
    with pytest.raises(ValueError):
        AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, (source,))


@pytest.mark.parametrize(
    "overrides",
    [
        {"title": " "},
        {"source_name": ""},
        {"source_type": " "},
        {"evidence_text": " \n\t"},
        {"page": 0},
    ],
)
def test_a_source_refuses_blank_or_invalid_values(overrides) -> None:
    values = {
        "title": "t",
        "source_name": "n",
        "source_type": "PDF",
        "source_uri": None,
        "page": 1,
        "evidence_text": "근거",
    }
    with pytest.raises(ValueError):
        ResultSource(**{**values, **overrides})


def test_the_result_belongs_to_assistant_messages_only() -> None:
    result = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)
    with pytest.raises(ValueError, match="result"):
        Message("a1", MessageRole.ASSISTANT, "답", CREATED, reply_to="u1")
    with pytest.raises(ValueError, match="result"):
        Message("u1", MessageRole.USER, "질문", CREATED, result=result)


# ==================================================================== title


def _conversation(*contents: tuple[MessageRole, str]) -> Conversation:
    messages = []
    last_user = None
    for position, (role, content) in enumerate(contents, start=1):
        message_id = f"m{position}"
        if role is MessageRole.USER:
            messages.append(Message(message_id, role, content, CREATED, sequence=position))
            last_user = message_id
        else:
            messages.append(
                Message(
                    message_id,
                    role,
                    content,
                    CREATED,
                    reply_to=last_user,
                    sequence=position,
                    result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE),
                )
            )
    return Conversation("conv_x", OWNER, CREATED, tuple(messages), turns_for(messages))


def test_a_conversation_without_a_question_has_no_title() -> None:
    assert _conversation().title is None


def test_the_title_is_the_first_question() -> None:
    conversation = _conversation(
        (MessageRole.USER, "생활관 귀사 시간이 언제야?"),
        (MessageRole.ASSISTANT, "일요일 21시"),
        (MessageRole.USER, "주말에는?"),
    )
    assert conversation.title == "생활관 귀사 시간이 언제야?"


def test_the_title_folds_whitespace_and_trims() -> None:
    conversation = _conversation((MessageRole.USER, "  생활관\n\n귀사\t 시간　? "))
    assert conversation.title == "생활관 귀사 시간 ?"


def test_the_title_is_bounded_in_code_points() -> None:
    question = "가" * (TITLE_MAX_CODE_POINTS + 10)
    title = _conversation((MessageRole.USER, question)).title
    assert title == "가" * TITLE_MAX_CODE_POINTS
    assert TITLE_MAX_CODE_POINTS == 40


def test_the_title_does_not_change_as_the_conversation_grows() -> None:
    first = _conversation((MessageRole.USER, "첫 질문"))
    later = _conversation(
        (MessageRole.USER, "첫 질문"),
        (MessageRole.ASSISTANT, "답"),
        (MessageRole.USER, "완전히 다른 두 번째 질문"),
    )
    assert first.title == later.title == "첫 질문"


# =============================================================== projection


def test_a_pdf_citation_projects_its_physical_page() -> None:
    result = project_assistant_result(execution([evidence(1, location=page(3))]))
    assert result.result_type is ResultType.GROUNDED_ANSWER
    assert result.sources[0].page == 3


def test_an_hwp_citation_has_no_user_facing_location() -> None:
    # §6.2: the BodyText/Section{n} stream is a parser identifier, not a place
    # a reader can turn to, and no HWP page is invented.
    result = project_assistant_result(
        execution([evidence(1, source=HWP_SOURCE, location=section(1))])
    )
    assert result.sources[0].page is None


def test_an_hwpx_citation_has_a_null_page_and_keeps_its_source_type() -> None:
    # ADR-012 §3.4: the package stores no physical page, so none is invented, and
    # the Contents/section{n}.xml entry is a parser identifier, not a reader location.
    result = project_assistant_result(
        execution([evidence(1, source=HWPX_SOURCE, location=hwpx_section(0))])
    )
    assert result.result_type is ResultType.GROUNDED_ANSWER
    assert result.sources[0].page is None
    assert result.sources[0].source_type == "HWPX"


TXT_SOURCE = SourceRef(
    source_type="TXT",
    title="2026학년도 우정관 생활 안내",
    source_name="2026학년도 우정관 생활 안내",  # a post-body snapshot is not an attachment record: the post title is the name
    source_uri="https://dsmhs.djsch.kr/boardCnts/view.do?action=view&boardID=54813&boardSeq=9660688&lev=0&m=0505",
)


def test_a_txt_citation_has_a_null_page_and_points_at_the_official_post() -> None:
    # ADR-013 §3.4: a text file stores no page, so none is invented; what the reader
    # gets is the title, the file name and the official post, and the excerpt.
    text_section = SectionLocation(section=0, stream="text", span=CharSpan(0, 5))
    result = project_assistant_result(
        execution([evidence(1, source=TXT_SOURCE, location=text_section, content="토요일 저녁만 배달 가능")])
    )
    source = result.sources[0]
    assert result.result_type is ResultType.GROUNDED_ANSWER
    assert (source.source_type, source.page, source.source_uri) == ("TXT", None, TXT_SOURCE.source_uri)
    assert source.evidence_text == "토요일 저녁만 배달 가능"
    assert source.source_name == source.title and not source.source_name.endswith(".txt")


def test_a_txt_citation_is_refused_with_a_page_location() -> None:
    with pytest.raises(AssistantResultProjectionError, match="TXT citation requires a SectionLocation"):
        project_assistant_result(execution([evidence(1, source=TXT_SOURCE, location=page(1))]))


def test_source_metadata_is_kept_as_given() -> None:
    source = project_assistant_result(execution([evidence(1)])).sources[0]
    assert (source.title, source.source_name, source.source_type, source.source_uri) == (
        "2026학년도 연간 학사일정 안내",
        "calendar.pdf",
        "PDF",
        "https://example.test/calendar.pdf",
    )


def test_the_evidence_text_is_kept_verbatim() -> None:
    # Normalization is representation (the API mapper's); the stored value is
    # the source-derived text exactly as the model read it.
    content = "1학기  개학\n\n3월 2일\t(월)  "
    source = project_assistant_result(execution([evidence(1, content=content)])).sources[0]
    assert source.evidence_text == content


def test_a_c0_sized_evidence_is_kept_whole() -> None:
    content = "가" * C0_CHUNK_SIZE
    source = project_assistant_result(execution([evidence(1, content=content)])).sources[0]
    assert source.evidence_text == content


def test_an_oversized_evidence_is_refused_not_cut() -> None:
    with pytest.raises(AssistantResultProjectionError, match="EXCERPT_MAX"):
        project_assistant_result(
            execution([evidence(1, content="가" * (EXCERPT_MAX + 1))])
        )


def test_only_cited_evidence_becomes_a_source() -> None:
    items = [evidence(1), evidence(2), evidence(3)]
    result = project_assistant_result(execution(items, cited=("ev-003", "ev-001")))
    assert [source.evidence_text for source in result.sources] == ["근거 본문 3", "근거 본문 1"]


def test_the_source_order_is_the_response_citation_order() -> None:
    # Generation fixes citations to retrieval order; the projection keeps it,
    # and the same execution always projects the same order.
    items = [evidence(1), evidence(2, source=HWP_SOURCE, location=section())]
    first = project_assistant_result(execution(items, cited=("ev-001", "ev-002")))
    again = project_assistant_result(execution(items, cited=("ev-001", "ev-002")))
    assert [s.source_name for s in first.sources] == ["calendar.pdf", "fee.hwp"]
    assert first == again


def test_insufficient_evidence_projects_no_source() -> None:
    result = project_assistant_result(execution([]))
    assert result == AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


@pytest.mark.parametrize("source_type", ["HTML"])
def test_an_undecided_source_type_is_refused(source_type: str) -> None:
    # Even a known location class must not make an undecided format look decided.
    source = SourceRef(source_type=source_type, title="t", source_name="n")
    with pytest.raises(AssistantResultProjectionError):
        project_assistant_result(execution([evidence(1, source=source, location=page())]))


@pytest.mark.parametrize(
    ("source", "location"),
    [
        (PDF_SOURCE, section()),
        (HWP_SOURCE, page()),
        (HWPX_SOURCE, page()),
    ],
)
def test_a_mismatched_source_type_and_location_is_refused(source, location) -> None:
    with pytest.raises(AssistantResultProjectionError):
        project_assistant_result(execution([evidence(1, source=source, location=location)]))


def test_an_unknown_location_type_is_refused() -> None:
    class Unsurveyed(SourceLocation):
        __slots__ = ()

    with pytest.raises(AssistantResultProjectionError):
        project_assistant_result(execution([evidence(1, location=Unsurveyed())]))


# ============================================ §33: projection before storing


class _FixedPipeline:
    """Returns one prepared execution; stands in for `AIPipeline`."""

    def __init__(self, result: AIExecutionResult) -> None:
        self._result = result

    def answer_question(self, _):
        return self._result


def _chat(result: AIExecutionResult):
    repository = InMemoryConversationRepository()
    service = ConversationService(repository)
    chat = ChatUseCase(service, _FixedPipeline(result), max_context_exchanges=1)
    conversation_id = service.create(OWNER).conversation_id
    return chat, repository, conversation_id


def test_a_refused_projection_stores_no_assistant_message() -> None:
    chat, repository, conversation_id = _chat(
        execution([evidence(1, content="가" * (EXCERPT_MAX + 1))])
    )
    with pytest.raises(AssistantResultProjectionError):
        chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="질문")
    # §33: the question stays, no answer is stored — the same state as any
    # other failed execution, and no partial assistant message.
    assert [m.role for m in repository.get(conversation_id).messages] == [MessageRole.USER]


def test_a_completed_turn_stores_the_projected_result() -> None:
    items = [evidence(1), evidence(2, source=HWP_SOURCE, location=section())]
    run = execution(items)
    chat, repository, conversation_id = _chat(run)
    turn = chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="질문")
    stored = repository.get(conversation_id).messages[-1]
    assert stored.result == project_assistant_result(run)
    assert turn.assistant_message == stored


# ======================================================= deep immutability


def _source(**overrides) -> ResultSource:
    values = {
        "title": "t",
        "source_name": "n",
        "source_type": "PDF",
        "source_uri": None,
        "page": 1,
        "evidence_text": "근거",
    }
    return ResultSource(**{**values, **overrides})


def test_sources_are_copied_out_of_the_callers_list() -> None:
    sources = [_source(title="첫째"), _source(title="둘째")]
    result = AssistantResult(ResultType.GROUNDED_ANSWER, sources)

    sources.clear()
    sources.append(_source(title="끼어든 출처"))

    assert isinstance(result.sources, tuple)
    assert [s.title for s in result.sources] == ["첫째", "둘째"]


def test_any_iterable_of_sources_is_canonicalized_to_a_tuple() -> None:
    result = AssistantResult(ResultType.GROUNDED_ANSWER, (s for s in [_source()]))
    assert result.sources == (_source(),)


def test_a_stored_result_does_not_follow_the_callers_list(conversations, repository) -> None:
    sources = [_source()]
    result = AssistantResult(ResultType.GROUNDED_ANSWER, sources)
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1").user_message
    conversations.complete_turn(
        conversation.conversation_id, "turn-1", "답", reply_to=question.message_id, result=result,
        claim_token="claim-1",
    )
    sources.append(_source(title="나중에 추가"))
    stored = repository.get(conversation.conversation_id).messages[-1].result
    assert [s.title for s in stored.sources] == ["t"]


def test_the_cardinality_holds_after_the_callers_list_is_emptied() -> None:
    sources = [_source()]
    result = AssistantResult(ResultType.GROUNDED_ANSWER, sources)
    sources.clear()
    assert len(result.sources) == 1  # still a valid GROUNDED_ANSWER


def test_values_cannot_be_reassigned() -> None:
    import dataclasses

    result = AssistantResult(ResultType.GROUNDED_ANSWER, (_source(),))
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.sources = ()  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.sources[0].evidence_text = "변조"  # type: ignore[misc]


@pytest.mark.parametrize("result_type", ["GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE", None, 1])
def test_a_result_type_must_be_the_enum(result_type) -> None:
    # A plain string would compare equal to the enum but fail every `is`
    # check, silently skipping the cardinality rule.
    with pytest.raises(TypeError):
        AssistantResult(result_type, ())  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "sources",
    [
        [{"title": "t"}],
        ["근거"],
        [_source(), None],
        "근거",  # a string is iterable, and is refused rather than exploded
    ],
)
def test_sources_must_be_result_sources(sources) -> None:
    with pytest.raises(TypeError):
        AssistantResult(ResultType.GROUNDED_ANSWER, sources)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"title": ["목록"]}, TypeError),
        ({"title": 7}, TypeError),
        ({"evidence_text": b"bytes"}, TypeError),
        ({"title": "   "}, ValueError),
        ({"source_uri": ["https://x"]}, TypeError),
        ({"page": True}, TypeError),
        ({"page": 1.0}, TypeError),
        ({"page": "2"}, TypeError),
    ],
)
def test_a_source_refuses_non_scalar_or_mistyped_fields(overrides, error) -> None:
    with pytest.raises(error):
        _source(**overrides)


def test_an_assistant_message_result_must_be_an_assistant_result() -> None:
    with pytest.raises(TypeError):
        Message(
            "a1",
            MessageRole.ASSISTANT,
            "답",
            CREATED,
            reply_to="u1",
            result={"result_type": "GROUNDED_ANSWER"},  # type: ignore[arg-type]
        )


def test_conversation_collections_are_copied_too() -> None:
    question = Message("m1", MessageRole.USER, "질문", CREATED, sequence=1)
    messages = [question]
    turns = list(turns_for(messages))
    conversation = Conversation("conv_x", OWNER, CREATED, messages, turns)
    messages.clear()
    turns.clear()
    assert conversation.messages == (question,)
    assert len(conversation.turns) == 1


def test_a_turn_status_must_be_the_enum() -> None:
    from dask.conversation.models import Turn

    with pytest.raises(TypeError):
        Turn("turn-1", "m1", "COMPLETED")  # type: ignore[arg-type]
