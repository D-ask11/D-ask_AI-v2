"""HTTP exception mapping — §31 Failure Boundary at the outer layer.

§31 classifies an execution outcome as a Domain Result, a Request Error or a
System Failure. Translating the latter two into HTTP status codes and the
external error codes of `api-specification.md` §7 is a transport concern, so it
happens here and nowhere deeper.

What this module must never do (§31 Architecture Rule, Invariant 19): turn a
`SystemFailure` into `INSUFFICIENT_EVIDENCE` or into any other domain result. A
system failure leaves as a system error response, and the corresponding
execution produces no `AIExecutionResult`.

Domain Results are not handled here at all — `GROUNDED_ANSWER` and
`INSUFFICIENT_EVIDENCE` are successful 200 responses of the chat route, not
errors, and converting either into a 4xx/5xx is forbidden by the spec.

The `outcome` field in every log record below stays on §31's vocabulary
(`REQUEST_ERROR` / `SYSTEM_FAILURE`) while the response carries the external
code. That is deliberate: the architecture boundary is what an operator
attributes a failure with (§32), and the external code is what a caller acts on.
"""

from __future__ import annotations

import logging
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from dask.api.middleware import REQUEST_ID_HEADER
from dask.api.schemas import ERROR_STATUS, ErrorBody, ErrorCode, ErrorResponse
from dask.budget import BudgetBlocked
from dask.conversation.errors import (
    ConversationAccessDenied,
    ConversationNotFound,
    TurnIdConflict,
    TurnInProgress,
)
from dask.errors import RequestError, SystemFailure
from dask.knowledge.errors import (
    DocumentAlreadyExists,
    DocumentNotFound,
    UnsupportedDocumentType,
)
from dask.log import current_request_id
from dask.observability import capture_budget_blocked, capture_system_failure

__all__ = ["error_response", "install_exception_handlers"]

_logger = logging.getLogger("dask.api.error")

_REQUEST_ERROR = "REQUEST_ERROR"
_SYSTEM_FAILURE = "SYSTEM_FAILURE"

# NFR-U03: the user sees whether the request failed and what to do next, never
# an internal detail. The operator gets the detail from the log record instead.
_INTERNAL_ERROR_MESSAGE = "요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."
# ADR-023 §3.9: the same words whatever the reason — a spent month, a price nobody registered, a guard that could
# not reach its database. Nothing here tells a caller which, or how much is left.
_BUDGET_BLOCKED_MESSAGE = "현재 AI 답변을 제공할 수 없습니다. 잠시 후 다시 시도해 주세요."
_INVALID_REQUEST_MESSAGE = "요청 형식이 올바르지 않습니다."
_NOT_FOUND_MESSAGE = "요청한 경로를 찾을 수 없습니다."
_METHOD_NOT_ALLOWED_MESSAGE = "허용되지 않은 HTTP method입니다."

# Routing-level statuses Starlette raises on its own. `api-specification.md`
# §7.2 gives the two that actually occur their own codes precisely so a caller
# can tell "no such route" from "no such conversation".
_ROUTING_CODES = {
    HTTPStatus.NOT_FOUND: (ErrorCode.NOT_FOUND, _NOT_FOUND_MESSAGE),
    HTTPStatus.METHOD_NOT_ALLOWED: (
        ErrorCode.METHOD_NOT_ALLOWED,
        _METHOD_NOT_ALLOWED_MESSAGE,
    ),
}


def error_response(
    code: ErrorCode,
    message: str,
    *,
    request_id: str | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorBody(
            code=code,
            message=message,
            request_id=current_request_id() if request_id is None else request_id,
        )
    )
    return JSONResponse(
        status_code=int(ERROR_STATUS[code]),
        content=body.model_dump(mode="json"),
        headers=headers,
    )


_envelope = error_response


def install_exception_handlers(app: FastAPI) -> None:
    from dask.api.upload import UploadTooLarge

    @app.exception_handler(UploadTooLarge)
    async def _upload_too_large(_: Request, __: UploadTooLarge) -> JSONResponse:
        _logger.warning("document upload too large", extra={"outcome": _REQUEST_ERROR})
        return _envelope(
            ErrorCode.UPLOAD_TOO_LARGE,
            "업로드 파일 크기는 10 MiB 이하여야 합니다.",
        )

    @app.exception_handler(ConversationNotFound)
    async def _conversation_not_found(
        _: Request, exc: ConversationNotFound
    ) -> JSONResponse:
        # The id is named in the log, not in the body (§32, NFR-U03).
        _logger.warning(
            "conversation not found",
            extra={"conversation_id": exc.conversation_id, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.CONVERSATION_NOT_FOUND, exc.message)

    @app.exception_handler(ConversationAccessDenied)
    async def _conversation_forbidden(
        _: Request, exc: ConversationAccessDenied
    ) -> JSONResponse:
        # FR-C02 / NFR-S02 logical isolation. Phase 1 has no authentication, so
        # this is a refusal, not an authenticated authorization decision — and
        # the response says nothing about who does own the conversation.
        _logger.warning(
            "conversation access denied",
            extra={"conversation_id": exc.conversation_id, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.CONVERSATION_FORBIDDEN, exc.message)

    @app.exception_handler(TurnInProgress)
    async def _turn_in_progress(_: Request, exc: TurnInProgress) -> JSONResponse:
        # NFR-R03: the same logical request is already running. The turn id is
        # a client value and stays out of the log along with the query.
        _logger.warning(
            "chat turn in progress",
            extra={"conversation_id": exc.conversation_id, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.TURN_IN_PROGRESS, exc.message)

    @app.exception_handler(TurnIdConflict)
    async def _turn_id_conflict(_: Request, exc: TurnIdConflict) -> JSONResponse:
        _logger.warning(
            "chat turn id conflict",
            extra={"conversation_id": exc.conversation_id, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.TURN_ID_CONFLICT, exc.message)

    @app.exception_handler(DocumentNotFound)
    async def _document_not_found(_: Request, exc: DocumentNotFound) -> JSONResponse:
        _logger.warning(
            "document not found",
            extra={"document_id": exc.document_id, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.DOCUMENT_NOT_FOUND, exc.message)

    @app.exception_handler(DocumentAlreadyExists)
    async def _document_exists(_: Request, exc: DocumentAlreadyExists) -> JSONResponse:
        # NFR-D02. The content hash stays internal — neither the body nor the
        # log carries it.
        _logger.warning("document already registered", extra={"outcome": _REQUEST_ERROR})
        return _envelope(ErrorCode.DOCUMENT_ALREADY_EXISTS, exc.message)

    @app.exception_handler(UnsupportedDocumentType)
    async def _unsupported_document(
        _: Request, exc: UnsupportedDocumentType
    ) -> JSONResponse:
        _logger.warning("unsupported document type", extra={"outcome": _REQUEST_ERROR})
        return _envelope(ErrorCode.UNSUPPORTED_MEDIA_TYPE, exc.message)

    @app.exception_handler(RequestError)
    async def _request_error(_: Request, exc: RequestError) -> JSONResponse:
        _logger.warning(
            "request rejected",
            extra={"error_type": type(exc).__name__, "outcome": _REQUEST_ERROR},
        )
        return _envelope(ErrorCode.INVALID_REQUEST, exc.message)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        # NFR-S01: malformed input is refused before it reaches the core
        # pipeline. `api-specification.md` §7.4 normalizes this onto 400 rather
        # than leaking FastAPI's 422 — whether the framework or the application
        # caught it is an internal detail, and the caller's fact is the same one.
        _logger.warning("request validation failed", extra={"outcome": _REQUEST_ERROR})
        return _envelope(ErrorCode.INVALID_REQUEST, _INVALID_REQUEST_MESSAGE)

    @app.exception_handler(StarletteHTTPException)
    async def _http_exception(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        # Routing-level responses go through the same envelope so the API has
        # one error shape rather than two.
        status = HTTPStatus(exc.status_code)
        routed = _ROUTING_CODES.get(status)
        if routed is not None:
            code, message = routed
        elif status >= HTTPStatus.INTERNAL_SERVER_ERROR:
            code, message = ErrorCode.INTERNAL_ERROR, _INTERNAL_ERROR_MESSAGE
        else:
            # Any other 4xx Starlette raises is, from the caller's side, a
            # malformed request. No new code is invented for a case the spec's
            # closed enum does not name.
            code, message = ErrorCode.INVALID_REQUEST, _INVALID_REQUEST_MESSAGE
        _logger.warning(
            "request rejected",
            extra={
                "http_status": exc.status_code,
                "outcome": (
                    _SYSTEM_FAILURE
                    if code is ErrorCode.INTERNAL_ERROR
                    else _REQUEST_ERROR
                ),
            },
        )
        return _envelope(code, message)

    @app.exception_handler(BudgetBlocked)
    async def _budget_blocked(_: Request, exc: BudgetBlocked) -> JSONResponse:
        # A `SystemFailure(LLM)` the monthly budget guard raised on purpose: it is selected ahead of the
        # generic handler below because Starlette looks a handler up by the exception's own class first.
        # 503, never 429 (that is the caller's rate limit) and never 500 (nothing broke). The turn is
        # FAILED like any failed AI execution, so the same `turn_id` can be sent again. The reasons go to
        # the log by name; the body and the headers say nothing of them (and carry no `Retry-After`).
        _logger.warning(
            "budget blocked response",
            extra={
                "component": str(exc.component),
                "outcome": _SYSTEM_FAILURE,
                "reasons": [r.value for r in exc.reasons],
                "state": exc.state.value,
            },
        )
        capture_budget_blocked(exc)
        return _envelope(ErrorCode.BUDGET_BLOCKED, _BUDGET_BLOCKED_MESSAGE)

    @app.exception_handler(SystemFailure)
    async def _system_failure(_: Request, exc: SystemFailure) -> JSONResponse:
        # §32 failure attribution stays in the log; the response body does not
        # name the failing component, the provider or the message.
        _logger.error(
            "system failure",
            exc_info=exc,
            extra={"component": str(exc.component), "outcome": _SYSTEM_FAILURE},
        )
        # Handled here, so the SDK never sees it; report it explicitly (once).
        capture_system_failure(exc)
        return _envelope(ErrorCode.INTERNAL_ERROR, _INTERNAL_ERROR_MESSAGE)

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        # NFR-R01: a component failure must not take the process down, and
        # NFR-U03 keeps the stack trace out of the response.
        # Starlette invokes this catch-all outside user middleware, after the
        # correlation ContextVar has been reset. The middleware preserved the
        # generated id on request.state for exactly this path.
        request_id = getattr(request.state, "request_id", current_request_id())
        _logger.exception(
            "unhandled error",
            extra={"outcome": _SYSTEM_FAILURE, "request_id": request_id},
        )
        response = _envelope(
            ErrorCode.INTERNAL_ERROR,
            _INTERNAL_ERROR_MESSAGE,
            request_id=request_id,
        )
        response.headers[REQUEST_ID_HEADER] = request_id
        return response
