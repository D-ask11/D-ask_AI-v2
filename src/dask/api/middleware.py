"""Request correlation middleware — NFR-O01.

NFR-O01 requires every stage of one request to be linkable, and leaves the
concrete Request ID / Trace ID transport to architecture design. This slice
therefore takes the narrow choice: the id is always generated server-side and
returned on the response, and no inbound header is trusted as an id
(NFR-S01 treats external input as untrusted). Accepting a caller-supplied
correlation id is a later decision, not a silent default.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from dask.log import bind_request_id, current_request_id, new_request_id
from dask.observability import tag_request_id

__all__ = ["REQUEST_ID_HEADER", "RequestCorrelationMiddleware"]

REQUEST_ID_HEADER = "X-Request-ID"

_logger = logging.getLogger("dask.api.request")


class RequestCorrelationMiddleware(BaseHTTPMiddleware):
    async def dispatch(
        self, request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        token = bind_request_id(new_request_id())
        # Starlette handles an unregistered exception outside user middleware,
        # after this ContextVar has been reset. Preserve the server-generated id
        # on the request so the outermost 500 handler can still return and log
        # the same correlation id as every normal response.
        request.state.request_id = current_request_id()
        # Lets an error report be joined to this request's log lines (no-op when off).
        tag_request_id(request.state.request_id)
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            # NFR-O02: 발생 시각 / 요청 식별 정보 / component / 오류 종류 / 처리 결과.
            _logger.exception(
                "request failed",
                extra={
                    "http_method": request.method,
                    "http_path": request.url.path,
                    "outcome": "SYSTEM_FAILURE",
                    "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                },
            )
            raise
        else:
            response.headers[REQUEST_ID_HEADER] = current_request_id()
            _logger.info(
                "request completed",
                extra={
                    "http_method": request.method,
                    "http_path": request.url.path,
                    "http_status": response.status_code,
                    "outcome": "COMPLETED",
                    "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                },
            )
            return response
        finally:
            token.var.reset(token)
