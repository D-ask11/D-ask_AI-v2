"""HTTP exception mapping — §31 Failure Boundary at the outer layer.

§31 classifies an execution outcome as a Domain Result, a Request Error or a
System Failure. Translating the latter two into HTTP status codes is a transport
concern, so it happens here and nowhere deeper.

What this module must never do (§31 Architecture Rule, Invariant 19): turn a
`SystemFailure` into `INSUFFICIENT_EVIDENCE` or into any other domain result. A
system failure leaves as a system error response, and the corresponding
execution produces no `AIExecutionResult`.

Domain Results are not handled here at all — `GROUNDED_ANSWER` and
`INSUFFICIENT_EVIDENCE` are successful responses of the (not yet implemented)
chat route, not errors.
"""

from __future__ import annotations

import logging
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from dask.api.schemas import ErrorBody, ErrorResponse
from dask.errors import RequestError, SystemFailure
from dask.log import current_request_id

__all__ = ["install_exception_handlers"]

_logger = logging.getLogger("dask.api.error")

_REQUEST_ERROR = "REQUEST_ERROR"
_SYSTEM_FAILURE = "SYSTEM_FAILURE"

# NFR-U03: the user sees whether the request failed and what to do next, never
# an internal detail. The operator gets the detail from the log record instead.
_SYSTEM_FAILURE_MESSAGE = "요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."


def _envelope(status: HTTPStatus, error_type: str, message: str) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorBody(type=error_type, message=message, request_id=current_request_id())
    )
    return JSONResponse(status_code=int(status), content=body.model_dump())


def install_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestError)
    async def _request_error(_: Request, exc: RequestError) -> JSONResponse:
        _logger.warning(
            "request rejected", extra={"error_type": type(exc).__name__, "outcome": _REQUEST_ERROR}
        )
        return _envelope(HTTPStatus.BAD_REQUEST, _REQUEST_ERROR, exc.message)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        # NFR-S01: malformed input is refused before it reaches the core
        # pipeline. FastAPI's own 422 status is kept; only the body is
        # normalized onto the envelope above.
        _logger.warning("request validation failed", extra={"outcome": _REQUEST_ERROR})
        return _envelope(
            HTTPStatus.UNPROCESSABLE_ENTITY, _REQUEST_ERROR, "요청 형식이 올바르지 않습니다."
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http_exception(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        # Routing-level responses (404, 405, ...) go through the same envelope so
        # the API has one error shape rather than two. This reuses the existing
        # two §31 kinds; it does not add a new error category.
        status = HTTPStatus(exc.status_code)
        server_side = status >= HTTPStatus.INTERNAL_SERVER_ERROR
        _logger.warning(
            "request rejected",
            extra={"http_status": exc.status_code, "outcome": _SYSTEM_FAILURE if server_side else _REQUEST_ERROR},
        )
        return _envelope(
            status,
            _SYSTEM_FAILURE if server_side else _REQUEST_ERROR,
            _SYSTEM_FAILURE_MESSAGE if server_side else status.phrase,
        )

    @app.exception_handler(SystemFailure)
    async def _system_failure(_: Request, exc: SystemFailure) -> JSONResponse:
        # §32 failure attribution stays in the log; the response body does not
        # name the failing component.
        _logger.error(
            "system failure",
            exc_info=exc,
            extra={"component": str(exc.component), "outcome": _SYSTEM_FAILURE},
        )
        return _envelope(
            HTTPStatus.INTERNAL_SERVER_ERROR, _SYSTEM_FAILURE, _SYSTEM_FAILURE_MESSAGE
        )

    @app.exception_handler(Exception)
    async def _unhandled(_: Request, exc: Exception) -> JSONResponse:
        # NFR-R01: a component failure must not take the process down, and
        # NFR-U03 keeps the stack trace out of the response.
        _logger.exception("unhandled error", extra={"outcome": _SYSTEM_FAILURE})
        return _envelope(
            HTTPStatus.INTERNAL_SERVER_ERROR, _SYSTEM_FAILURE, _SYSTEM_FAILURE_MESSAGE
        )
