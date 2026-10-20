"""API Response Mapper — §26, `api-specification.md` §4 / §5 / §6.

    Conversation        → ConversationResponse / ConversationListResponse
    Conversation        → MessageListResponse
    ChatResult          → ChatResponse
    ResultSource        → CitationResponse
    RegisteredDocument  → DocumentResponse

§26 splits the work on a result the user is given. Application decides what it
means (`dask.application.assistant_result`) and Conversation keeps it; this
module turns that stored value into the external representation — field names,
JSON shape, display normalization — and decides nothing else. Nothing upstream
of here knows the external field names, and nothing downstream sees a domain
object.

A live Chat response and the same answer read back from history are built from
the **same** `AssistantResult` by the **same** functions below: the live path
maps the message the turn just stored, not the AI execution. There is no second
citation mapping that could drift from the first.
"""

from __future__ import annotations

from collections.abc import Iterable

from dask.api.v1.schemas import (
    ChatResponse,
    ChatResultType,
    CitationResponse,
    ConversationListResponse,
    ConversationResponse,
    DocumentResponse,
    MessageListResponse,
    MessageResponse,
    MessageRoleType,
    PageLocationResponse,
    StructuredResponse,
    StructuredSourceResponse,
)
from dask.application.chat import ChatResult
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    StructuredResult,
)
from dask.conversation.structured import thaw
from dask.knowledge.registry import RegisteredDocument

__all__ = [
    "to_chat_response",
    "to_citation_response",
    "to_conversation_list_response",
    "to_conversation_response",
    "to_document_response",
    "to_excerpt",
    "to_message_list_response",
    "to_message_response",
    "to_structured_response",
]

# §26 keeps the API vocabulary separate from the domain one, so the crossing is
# written out rather than inherited. A domain value with no external spelling is
# a contract change, and a missing key here is what makes that visible.
_RESULT_TYPES: dict[ResultType, ChatResultType] = {
    ResultType.GROUNDED_ANSWER: ChatResultType.GROUNDED_ANSWER,
    ResultType.INSUFFICIENT_EVIDENCE: ChatResultType.INSUFFICIENT_EVIDENCE,
    ResultType.STRUCTURED_ANSWER: ChatResultType.STRUCTURED_ANSWER,
}
_ROLES: dict[MessageRole, MessageRoleType] = {
    MessageRole.USER: MessageRoleType.USER,
    MessageRole.ASSISTANT: MessageRoleType.ASSISTANT,
}


def to_conversation_response(conversation: Conversation) -> ConversationResponse:
    """§4.1 / §4.2. `owner_id` and messages are not part of this view."""
    return ConversationResponse(
        conversation_id=conversation.conversation_id,
        created_at=conversation.created_at,
        title=conversation.title,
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


def to_excerpt(evidence_text: str) -> str:
    """§6.4 display normalization of a stored evidence text.

    Every Unicode whitespace run becomes one space and the ends are trimmed.
    Characters are otherwise kept: this is the source-derived text, not a
    summary, and it is never cut — Application already refused evidence over
    `EXCERPT_MAX`, and normalization can only shorten it.
    """
    return " ".join(evidence_text.split())


def to_citation_response(source: ResultSource) -> CitationResponse:
    """§6.1. One stored source, as the external citation."""
    return CitationResponse(
        title=source.title,
        source_name=source.source_name,
        source_type=source.source_type,
        source_uri=source.source_uri,
        location=(
            None
            if source.page is None
            else PageLocationResponse(type="page", page=source.page)
        ),
        excerpt=to_excerpt(source.evidence_text),
    )


def to_structured_response(structured: StructuredResult | None) -> StructuredResponse | None:
    """§5.4. The stored structured provenance, as the external object; `None` stays `None`.

    The payload is thawed into plain dicts and lists: the response model carries JSON,
    not the domain's frozen containers. Nothing is added, renamed or re-formatted.
    """
    if structured is None:
        return None
    source = structured.source
    return StructuredResponse(
        schema_version=structured.schema_version,
        kind=structured.kind,
        status=structured.status,
        source=StructuredSourceResponse(
            kind=source.kind,
            name=source.name,
            organization=source.organization,
            cross_check=None if source.cross_check is None else thaw(source.cross_check),
        ),
        as_of=structured.as_of,
        freshness=structured.freshness,
        query=thaw(structured.query),
        data=thaw(structured.data),
    )


def _citations(result: AssistantResult) -> tuple[CitationResponse, ...]:
    # Presentation order is the stored order (§6.1); nothing is re-sorted here.
    return tuple(to_citation_response(source) for source in result.sources)


def _result(message: Message) -> AssistantResult:
    if message.result is None:  # pragma: no cover - `Message` forbids it
        raise ValueError("an assistant message must carry its result")
    return message.result


def to_message_response(message: Message) -> MessageResponse:
    """§4.8. USER → the three result keys are `null`; ASSISTANT → as returned."""
    if message.role is MessageRole.USER:
        return MessageResponse(
            message_id=message.message_id,
            role=MessageRoleType.USER,
            content=message.content,
            created_at=message.created_at,
            reply_to=None,
            result_type=None,
            citations=None,
        )
    result = _result(message)
    return MessageResponse(
        message_id=message.message_id,
        role=_ROLES[message.role],
        content=message.content,
        created_at=message.created_at,
        reply_to=message.reply_to,
        result_type=_RESULT_TYPES[result.result_type],
        citations=_citations(result),
        structured=to_structured_response(result.structured),
    )


def to_message_list_response(conversation: Conversation) -> MessageListResponse:
    """§4.8. Store order (`sequence`), which is the order `messages` holds."""
    return MessageListResponse(
        messages=tuple(to_message_response(message) for message in conversation.messages)
    )


def to_chat_response(result: ChatResult) -> ChatResponse:
    """§5. Built from the stored assistant message, exactly as history is.

    Takes the Application result because the published payload names the
    conversation, and §7 keeps that identity out of the AI boundary.
    """
    message = result.assistant_message
    assistant = _result(message)
    return ChatResponse(
        conversation_id=result.conversation_id,
        answer=message.content,
        result_type=_RESULT_TYPES[assistant.result_type],
        citations=_citations(assistant),
        structured=to_structured_response(assistant.structured),
    )
