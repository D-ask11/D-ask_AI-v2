"""API Response Mapper and Citation Mapper — §26, `api-specification.md` §5/§6.

Unit level: no HTTP, no app, no wiring. What is under test is the single
crossing from the internal result to the published view, including the things
that must **not** cross it.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.execution import AIExecutionResult
from dask.ai.generation.response import Citation, ResponseResult, ResponseType
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.api.v1 import mappers
from dask.api.v1.schemas import ChatResultType, CitationResponse
from dask.application.chat import ChatResult
from dask.conversation.models import Conversation

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)


def evidence(index: int, *, source: SourceRef, location: SourceLocation):
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"chunk-{index}",
        content=f"근거 본문 {index}",
        source=source,
        source_location=location,
        retrieval_score=0.9 - index / 100,
    )


PDF_SOURCE = SourceRef(
    source_type="PDF",
    title="2026학년도 연간 학사일정 안내",
    source_name="calendar.pdf",
    source_uri="https://example.test/calendar.pdf",
)
HWP_SOURCE = SourceRef(
    source_type="HWP", title="방과후 수강료 안내", source_name="fee.hwp"
)


CONVERSATION_ID = "conv_1f0c5b2e"


def turn(items, response: ResponseResult, status: EvidenceStatus) -> ChatResult:
    """One completed Application turn, as `ChatUseCase.ask` returns it."""
    return ChatResult(
        conversation_id=CONVERSATION_ID,
        execution=execution(items, response, status),
    )


def execution(items, response: ResponseResult, status: EvidenceStatus):
    return AIExecutionResult(
        query_context=QueryContext(original_query="질문", context_usage=NO_CONTEXT),
        retrieval=RetrievalResult(
            evidence=tuple(items),
            trace=RetrievalTrace(
                strategy="DENSE", requested_top_k=5, returned_count=len(items)
            ),
        ),
        evidence_decision=EvidenceDecision(status=status),
        response=response,
    )


# ----------------------------------------------------------------- location


def test_a_pdf_page_becomes_a_page_location() -> None:
    mapped = mappers.to_location_response(
        "PDF", PageLocation(page=3, span=CharSpan(0, 10))
    )
    assert mapped.model_dump() == {"type": "page", "page": 3}


def test_a_page_number_stays_one_based() -> None:
    assert mappers.to_location_response(
        "PDF", PageLocation(page=1, span=CharSpan(0, 1))
    ).page == 1


def test_an_hwp_section_becomes_null() -> None:
    # §6.2: the internal BodyText/Section{n} stream is a parser storage
    # identifier and is not an external location.
    assert (
        mappers.to_location_response(
            "HWP",
            SectionLocation(section=0, stream="BodyText/Section0", span=CharSpan(0, 5)),
        )
        is None
    )


@pytest.mark.parametrize("source_type", ["HTML", "HWPX"])
def test_an_undecided_source_type_fails_closed(source_type: str) -> None:
    # Even a currently known location class must not make an undecided format
    # look decided.
    with pytest.raises(ValueError):
        mappers.to_location_response(
            source_type, PageLocation(page=1, span=CharSpan(0, 5))
        )


@pytest.mark.parametrize(
    ("source_type", "location"),
    [
        (
            "PDF",
            SectionLocation(section=0, stream="BodyText/Section0", span=CharSpan(0, 5)),
        ),
        ("HWP", PageLocation(page=1, span=CharSpan(0, 5))),
    ],
)
def test_a_mismatched_source_type_and_location_fails_closed(
    source_type: str, location: SourceLocation
) -> None:
    with pytest.raises(ValueError):
        mappers.to_location_response(source_type, location)


def test_an_unknown_location_type_fails_closed() -> None:
    class Unsurveyed(SourceLocation):
        __slots__ = ()

    with pytest.raises(ValueError):
        mappers.to_location_response("PDF", Unsurveyed())


# ----------------------------------------------------------------- citation


def test_a_citation_carries_exactly_the_published_fields() -> None:
    mapped = mappers.to_citation_response(
        evidence(1, source=PDF_SOURCE, location=PageLocation(page=2, span=CharSpan(0, 5)))
    )
    assert set(mapped.model_dump()) == {
        "title",
        "source_name",
        "source_type",
        "source_uri",
        "location",
    }


def test_internal_fields_are_absent_from_the_citation_type() -> None:
    # Enforced by the field set, not by remembering to strip: there is no
    # evidence_id / chunk_id / document_id / score / span to leak.
    forbidden = {
        "evidence_id",
        "chunk_id",
        "document_id",
        "retrieval_score",
        "span",
        "content",
        "stream",
        "section",
    }
    assert forbidden.isdisjoint(CitationResponse.model_fields)


def test_the_title_comes_from_the_source_ref() -> None:
    mapped = mappers.to_citation_response(
        evidence(1, source=PDF_SOURCE, location=PageLocation(page=2, span=CharSpan(0, 5)))
    )
    assert mapped.title == "2026학년도 연간 학사일정 안내"
    assert mapped.source_name == "calendar.pdf"
    assert mapped.source_type == "PDF"
    assert mapped.source_uri == "https://example.test/calendar.pdf"


def test_a_missing_source_uri_maps_to_null() -> None:
    mapped = mappers.to_citation_response(
        evidence(
            2,
            source=HWP_SOURCE,
            location=SectionLocation(
                section=0, stream="BodyText/Section0", span=CharSpan(0, 5)
            ),
        )
    )
    assert mapped.source_uri is None
    assert mapped.location is None


# ------------------------------------------------------------ chat response


def test_the_two_result_vocabularies_agree() -> None:
    # §26 keeps the API enum separate from the domain one. Separate is not
    # free to disagree, and this is what checks it rather than an import.
    assert {member.value for member in ChatResultType} == {
        member.value for member in ResponseType
    }


def test_a_grounded_execution_maps_to_a_grounded_response() -> None:
    items = [
        evidence(1, source=PDF_SOURCE, location=PageLocation(page=2, span=CharSpan(0, 5))),
        evidence(
            2,
            source=HWP_SOURCE,
            location=SectionLocation(
                section=1, stream="BodyText/Section1", span=CharSpan(0, 5)
            ),
        ),
    ]
    mapped = mappers.to_chat_response(
        turn(
            items,
            ResponseResult(
                response_type=ResponseType.GROUNDED_ANSWER,
                content="답변",
                citations=(Citation("ev-001"), Citation("ev-002")),
            ),
            EvidenceStatus.SUFFICIENT,
        )
    )
    assert mapped.result_type is ChatResultType.GROUNDED_ANSWER
    assert mapped.answer == "답변"
    assert len(mapped.citations) == 2
    assert mapped.citations[0].location.model_dump() == {"type": "page", "page": 2}
    assert mapped.citations[1].location is None


def test_citations_follow_the_response_order() -> None:
    items = [
        evidence(1, source=PDF_SOURCE, location=PageLocation(page=2, span=CharSpan(0, 5))),
        evidence(
            2,
            source=HWP_SOURCE,
            location=SectionLocation(
                section=1, stream="BodyText/Section1", span=CharSpan(0, 5)
            ),
        ),
    ]
    mapped = mappers.to_chat_response(
        turn(
            items,
            ResponseResult(
                response_type=ResponseType.GROUNDED_ANSWER,
                content="답변",
                citations=(Citation("ev-002"), Citation("ev-001")),
            ),
            EvidenceStatus.SUFFICIENT,
        )
    )
    assert [citation.source_name for citation in mapped.citations] == [
        "fee.hwp",
        "calendar.pdf",
    ]


def test_insufficient_evidence_maps_to_zero_citations() -> None:
    mapped = mappers.to_chat_response(
        turn(
            [],
            ResponseResult(
                response_type=ResponseType.INSUFFICIENT_EVIDENCE, content="근거 없음"
            ),
            EvidenceStatus.INSUFFICIENT,
        )
    )
    assert mapped.result_type is ChatResultType.INSUFFICIENT_EVIDENCE
    assert mapped.citations == ()


def test_a_grounded_response_that_lost_its_citations_is_refused() -> None:
    # §30 owns the cardinality; this guard catches the mapper losing one on the
    # way out, which would publish a contract-violating 200 silently.
    items = [
        evidence(1, source=PDF_SOURCE, location=PageLocation(page=2, span=CharSpan(0, 5)))
    ]
    result = turn(
        items,
        ResponseResult(
            response_type=ResponseType.GROUNDED_ANSWER,
            content="답변",
            citations=(Citation("ev-001"),),
        ),
        EvidenceStatus.SUFFICIENT,
    )
    object.__setattr__(result.execution.response, "citations", ())
    with pytest.raises(ValueError, match="at least one citation"):
        mappers.to_chat_response(result)


# ------------------------------------------------------------ conversation


def test_a_conversation_maps_to_its_identity_only() -> None:
    created = datetime(2026, 9, 23, 4, 12, 31, tzinfo=UTC)
    mapped = mappers.to_conversation_response(
        Conversation(conversation_id="conv_x", owner_id="owner_123", created_at=created)
    )
    assert mapped.model_dump() == {"conversation_id": "conv_x", "created_at": created}
    assert "owner_id" not in type(mapped).model_fields
    assert "messages" not in type(mapped).model_fields
