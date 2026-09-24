"""API Response Mapper — §26, `api-specification.md` §5 / §6.

    Conversation[]     → ConversationListResponse
    ChatResult         → ChatResponse
    RetrievedEvidence  → CitationResponse
    SourceLocation     → PageLocationResponse | None
    RegisteredDocument → DocumentResponse

§26 puts the denormalization in exactly one place. That is what this module is:
the single crossing from the normalized internal result to the denormalized API
view. Nothing upstream of here knows the external field names, and nothing
downstream of here sees a domain object.

The internal `Citation` carries only an `evidence_id` (§25), so building the
external citation means resolving that id back to the `RetrievedEvidence` of
**this** execution. `AIExecutionResult` already guarantees every cited id is
present (Invariant 24), so the lookup cannot miss — and when it does anyway, it
fails loudly rather than dropping a citation, because a dropped citation would
quietly break the §30 cardinality the response promises.
"""

from __future__ import annotations

from collections.abc import Iterable

from dask.ai.generation.response import ResponseType
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation
from dask.ai.retrieval.locations import PageLocation, SectionLocation
from dask.api.v1.schemas import (
    ChatResponse,
    ChatResultType,
    CitationResponse,
    ConversationListResponse,
    ConversationResponse,
    DocumentResponse,
    PageLocationResponse,
)
from dask.application.chat import ChatResult
from dask.conversation.models import Conversation
from dask.knowledge.registry import RegisteredDocument

__all__ = [
    "to_chat_response",
    "to_citation_response",
    "to_conversation_list_response",
    "to_conversation_response",
    "to_document_response",
    "to_location_response",
]

# §26 keeps the API vocabulary separate from the domain one, so the crossing is
# written out rather than inherited. A domain type with no external spelling is
# a contract change, and a missing key here is what makes that visible.
_RESULT_TYPES: dict[ResponseType, ChatResultType] = {
    ResponseType.GROUNDED_ANSWER: ChatResultType.GROUNDED_ANSWER,
    ResponseType.INSUFFICIENT_EVIDENCE: ChatResultType.INSUFFICIENT_EVIDENCE,
}


def to_conversation_response(conversation: Conversation) -> ConversationResponse:
    """§4.1 / §4.2. `owner_id` and messages are not part of this view."""
    return ConversationResponse(
        conversation_id=conversation.conversation_id,
        created_at=conversation.created_at,
    )


def to_conversation_list_response(
    conversations: Iterable[Conversation],
) -> ConversationListResponse:
    """§4.6. Each entry is the §4.2 view; the order is the service's."""
    return ConversationListResponse(
        conversations=tuple(
            to_conversation_response(conversation) for conversation in conversations
        )
    )


def to_document_response(document: RegisteredDocument) -> DocumentResponse:
    """§4.4 / §4.5. `content_hash` is an internal duplicate key, not published."""
    return DocumentResponse(
        document_id=document.document_id,
        title=document.title,
        source_name=document.source_name,
        source_type=document.source_type,
    )


def to_location_response(
    source_type: str, location: SourceLocation
) -> PageLocationResponse | None:
    """Map one decided source-type/location pair and reject every other pair.

    PDF requires its observed physical `PageLocation`. HWP requires the observed
    `SectionLocation`, which maps to `null` because the parser stream is not an
    external reader location. HTML, HWPX, unknown source types and mismatched
    pairs all raise: accepting a familiar location class under the wrong source
    type would bypass the undecided-format guard in §6.2.
    """
    if source_type == "PDF":
        if not isinstance(location, PageLocation):
            raise ValueError("PDF citation requires a PageLocation")
        return PageLocationResponse(type="page", page=location.page)
    if source_type == "HWP":
        if not isinstance(location, SectionLocation):
            raise ValueError("HWP citation requires a SectionLocation")
        return None
    raise ValueError(
        f"no external citation location is defined for source_type {source_type!r}"
    )


def to_citation_response(evidence: RetrievedEvidence) -> CitationResponse:
    """§6.1. Only the five published fields; nothing internal travels."""
    return CitationResponse(
        title=evidence.source.title,
        source_name=evidence.source.source_name,
        source_type=evidence.source.source_type,
        source_uri=evidence.source.source_uri,
        location=to_location_response(
            evidence.source.source_type, evidence.source_location
        ),
    )


def to_chat_response(result: ChatResult) -> ChatResponse:
    """§5. Citations follow the order the response produced them in.

    Takes the Application result rather than the bare `AIExecutionResult`
    because the published payload names the conversation, and §7 keeps that
    identity out of the AI boundary. Application joins the two halves; this
    maps the join.
    """
    execution = result.execution
    by_id = {item.evidence_id: item for item in execution.retrieval.evidence}
    citations = []
    for citation in execution.response.citations:
        evidence = by_id.get(citation.evidence_id)
        if evidence is None:  # pragma: no cover - Invariant 24 forbids it
            raise ValueError(
                f"cited evidence is not part of this execution: {citation.evidence_id}"
            )
        citations.append(to_citation_response(evidence))

    result_type = _RESULT_TYPES[execution.response.response_type]
    # A transport-level guard against a mapping bug, not a second owner of the
    # rule: §30 owns the cardinality and `ResponseResult` already enforces it.
    # What this catches is this module losing a citation on the way out, which
    # would publish a contract-violating 200 that nothing else would notice.
    if result_type is ChatResultType.GROUNDED_ANSWER and not citations:
        raise ValueError("GROUNDED_ANSWER must carry at least one citation")

    return ChatResponse(
        conversation_id=result.conversation_id,
        answer=execution.response.content,
        result_type=result_type,
        citations=tuple(citations),
    )
