"""`/api/v1` routes — `api-specification.md` §4.

Eight routes, and nothing else. Document listing/deletion and pagination are
absent from the contract, not merely unimplemented.

Each handler does the same three things and no more: read the transport input,
call one use-case operation, map the result to the API view. No ownership check,
no persistence ordering and no domain branching lives here — those are §6, §33
and §5 concerns, and a second transport would have to re-implement any of them
that leaked into this file.

Failures are not caught here either. `ConversationNotFound`,
`ConversationAccessDenied`, the document errors, `RequestError` and
`SystemFailure` propagate to the handlers installed by `dask.api.errors`, which
is the one place §31 is mapped onto HTTP.
"""

from __future__ import annotations

from fastapi import (
    APIRouter,
    Depends,
    Header,
    Request,
    Response,
    status,
)

from dask.api.schemas import ERROR_STATUS, ErrorCode, ErrorResponse
from dask.api.upload import BoundedDocumentUpload, parse_document_upload
from dask.api.v1.mappers import (
    to_chat_response,
    to_conversation_list_response,
    to_conversation_response,
    to_document_response,
    to_message_list_response,
)
from dask.api.v1.schemas import (
    ChatRequest,
    ChatResponse,
    ConversationListResponse,
    ConversationResponse,
    DocumentResponse,
    MessageListResponse,
)
from dask.application.chat import ReplayedTurn
from dask.errors import RequestError
from dask.latency import record_chat_outcome

__all__ = ["API_V1_PREFIX", "OWNER_ID_HEADER", "router"]

API_V1_PREFIX = "/api/v1"
OWNER_ID_HEADER = "X-Owner-Id"

router = APIRouter(prefix=API_V1_PREFIX)

# `api-specification.md` §3.1. Required on every Conversation/Chat route; a
# missing header is a `RequestValidationError`, which §7.4 normalizes onto 400
# INVALID_REQUEST. The Document routes do not take it: documents are the shared
# Knowledge Base, not an owner's resource.
#
# It is a caller-provided logical owner identifier, **not** an authentication
# token and not a verified identity (FR-C02 Phase 1 제약, NFR-S02). Nothing
# downstream treats it as one.
_OwnerId = Header(
    ...,
    alias=OWNER_ID_HEADER,
    description="Caller-provided logical owner identifier. Not authentication.",
)


def _errors(*codes: ErrorCode) -> dict[int, dict[str, object]]:
    """Declare the error responses a route can produce.

    Published so that the generated OpenAPI document says the same thing
    `api-specification.md` §7 does. FastAPI's own automatic 422 entry is removed
    in `dask.api.app`: §7.4 normalizes validation failures onto 400, and a
    schema advertising a status the service never returns is a contract that
    disagrees with the service.
    """
    # Several codes can share a status (409: TURN_IN_PROGRESS, TURN_ID_CONFLICT),
    # so the description lists every code the route can return with it rather
    # than letting the last one overwrite the others.
    by_status: dict[int, list[str]] = {}
    for code in codes:
        by_status.setdefault(int(ERROR_STATUS[code]), []).append(code.value)
    return {
        status_code: {"model": ErrorResponse, "description": " | ".join(names)}
        for status_code, names in by_status.items()
    }


_COMMON_ERRORS = (
    ErrorCode.INVALID_REQUEST,
    ErrorCode.RATE_LIMIT_EXCEEDED,
    ErrorCode.INTERNAL_ERROR,
)
_CONVERSATION_ERRORS = (
    ErrorCode.INVALID_REQUEST,
    ErrorCode.RATE_LIMIT_EXCEEDED,
    ErrorCode.CONVERSATION_FORBIDDEN,
    ErrorCode.CONVERSATION_NOT_FOUND,
    ErrorCode.INTERNAL_ERROR,
)
# §4.3 / NFR-R03. Both are 409; the OpenAPI entry names the two codes because a
# status alone cannot tell them apart.
_CHAT_ERRORS = (
    *_CONVERSATION_ERRORS,
    ErrorCode.TURN_IN_PROGRESS,
    ErrorCode.TURN_ID_CONFLICT,
)


# The five Conversation routes below are plain `def`, like `chat`, on purpose (M8-5).
# Every one of them calls a store that may block: the PostgreSQL repository waits for
# a pooled connection (`pool_timeout`) and for a row lock (`lock_timeout`), both
# seconds. As `async def` that wait would run on the event loop and stall every
# request, `/health` included; as `def` FastAPI runs it in the worker threadpool. The
# in-process store is unaffected apart from the thread hop, and the HTTP contract is
# the same either way.


def _conversations(request: Request):
    return request.app.state.conversations


def _chat(request: Request):
    return request.app.state.chat


def _documents(request: Request):
    return request.app.state.documents


def _source_name(filename: str | None) -> str:
    """The uploaded file's own name, without any client-side directory part.

    Some clients send a full local path as the multipart filename; that path
    describes the uploader's machine, not the document.
    """
    if filename is None:
        return ""
    return filename.replace("\\", "/").rsplit("/", 1)[-1]


def _require_json_content_type(request: Request) -> None:
    """Enforce `api-specification.md` §3.3 before the use case runs."""
    value = request.headers.get("content-type")
    media_type = "" if value is None else value.split(";", 1)[0].strip().lower()
    if media_type != "application/json":
        raise RequestError("Content-Type은 application/json이어야 합니다.")


@router.post(
    "/conversations",
    response_model=ConversationResponse,
    status_code=status.HTTP_201_CREATED,
    responses=_errors(*_COMMON_ERRORS),
    tags=["conversations"],
)
def create_conversation(
    request: Request, owner_id: str = _OwnerId
) -> ConversationResponse:
    """F-001. The identifier is server-generated; a caller cannot supply one."""
    return to_conversation_response(_conversations(request).create(owner_id))


@router.get(
    "/conversations",
    response_model=ConversationListResponse,
    responses=_errors(*_COMMON_ERRORS),
    tags=["conversations"],
)
def list_conversations(
    request: Request, owner_id: str = _OwnerId
) -> ConversationListResponse:
    """F-001 / FR-C02 (§4.6). Only the caller's own conversations, newest first."""
    return to_conversation_list_response(_conversations(request).list_owned(owner_id))


@router.get(
    "/conversations/{conversation_id}",
    response_model=ConversationResponse,
    responses=_errors(*_CONVERSATION_ERRORS),
    tags=["conversations"],
)
def get_conversation(
    request: Request, conversation_id: str, owner_id: str = _OwnerId
) -> ConversationResponse:
    """F-001 / FR-C02. Messages are not part of this endpoint (§4.2)."""
    conversation = _conversations(request).get_owned(conversation_id, owner_id)
    return to_conversation_response(conversation)


@router.get(
    "/conversations/{conversation_id}/messages",
    response_model=MessageListResponse,
    responses=_errors(*_CONVERSATION_ERRORS),
    tags=["conversations"],
)
def list_messages(
    request: Request, conversation_id: str, owner_id: str = _OwnerId
) -> MessageListResponse:
    """F-001 / FR-C02 (§4.8). The conversation's messages in store order.

    The ownership rule is `get_owned`'s, unchanged: an unknown id is 404, a
    foreign one 403, a missing owner header 400. An assistant message carries
    the result its Chat response returned, mapped by the same functions.
    """
    conversation = _conversations(request).get_owned(conversation_id, owner_id)
    return to_message_list_response(conversation)


@router.delete(
    "/conversations/{conversation_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    response_class=Response,
    responses=_errors(*_CONVERSATION_ERRORS),
    tags=["conversations"],
)
def delete_conversation(
    request: Request, conversation_id: str, owner_id: str = _OwnerId
) -> Response:
    """F-001 / FR-C02 (§4.7). Permanent: the conversation and its messages go."""
    _conversations(request).delete_owned(conversation_id, owner_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/chat",
    response_model=ChatResponse,
    responses=_errors(*_CHAT_ERRORS),
    tags=["chat"],
)
def chat(
    request: Request,
    payload: ChatRequest,
    owner_id: str = _OwnerId,
    _: None = Depends(_require_json_content_type),
) -> ChatResponse:
    """F-002 / UC-001 / UC-002.

    Both `GROUNDED_ANSWER` and `INSUFFICIENT_EVIDENCE` return 200: the second is
    a normal domain result, not a failure (§31, Invariant 18). The §33 storage
    ordering happens inside the use case, where it is written once.

    A plain `def`, for the reason `register_document` gives: the use case
    blocks on the embedding forward pass and on one or two synchronous
    `LLMPort` calls. FastAPI runs a plain `def` in its worker thread pool, so
    that wait stays off the event loop — which is what lets a concurrent
    `DELETE` on the same conversation actually run and be ordered against this
    turn as `api-specification.md` §4.7 describes, instead of queuing behind it.
    """
    result = _chat(request).ask(
        conversation_id=payload.conversation_id,
        owner_id=owner_id,
        turn_id=payload.turn_id,
        query=payload.query,
    )
    response = to_chat_response(result)
    # M10: names the domain result for the `chat latency` record. A no-op unless the
    # middleware opened one; it reads the result and changes nothing in it.
    record_chat_outcome(response.result_type, replayed=isinstance(result, ReplayedTurn))
    return response


@router.post(
    "/documents",
    response_model=DocumentResponse,
    status_code=status.HTTP_201_CREATED,
    responses=_errors(
        ErrorCode.INVALID_REQUEST,
        ErrorCode.ADMIN_AUTHENTICATION_REQUIRED,
        ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE,
        ErrorCode.UPLOAD_TOO_LARGE,
        ErrorCode.DOCUMENT_ALREADY_EXISTS,
        ErrorCode.UNSUPPORTED_MEDIA_TYPE,
        ErrorCode.INTERNAL_ERROR,
    ),
    tags=["documents"],
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "required": ["file", "title"],
                        "properties": {
                            "file": {"type": "string", "format": "binary"},
                            "title": {"type": "string"},
                        },
                    }
                }
            },
        }
    },
)
def register_document(
    request: Request,
    upload: BoundedDocumentUpload = Depends(parse_document_upload),
) -> DocumentResponse:
    """F-004 / UC-003. Synchronous: 201 means indexed and retrievable.

    A plain `def` rather than `async def`, unlike the other routes: parsing
    runs external tools and embedding runs a model forward pass, so the handler
    blocks for seconds. FastAPI runs a plain `def` in its worker thread pool,
    which keeps that wait off the event loop that serves every other request
    (NFR-P03).
    """
    registered = _documents(request).register(
        title=upload.title,
        source_name=_source_name(upload.file.filename),
        content=upload.file.file.read(),
    )
    return to_document_response(registered)


@router.get(
    "/documents/{document_id}",
    response_model=DocumentResponse,
    responses=_errors(
        ErrorCode.ADMIN_AUTHENTICATION_REQUIRED,
        ErrorCode.DOCUMENT_NOT_FOUND,
        ErrorCode.INTERNAL_ERROR,
        ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE,
    ),
    tags=["documents"],
)
async def get_document(request: Request, document_id: str) -> DocumentResponse:
    """§4.5. Metadata only — no hash, chunk, embedding, score or text."""
    return to_document_response(_documents(request).get(document_id))
