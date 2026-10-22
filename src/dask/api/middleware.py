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

from dask.api.v1.router import API_V1_PREFIX
from dask.latency import RequestLatency
from dask.log import bind_request_id, current_request_id, new_request_id
from dask.observability import tag_request_id

__all__ = ["REQUEST_ID_HEADER", "RequestCorrelationMiddleware"]

REQUEST_ID_HEADER = "X-Request-ID"

_logger = logging.getLogger("dask.api.request")

_CHAT_PATH = f"{API_V1_PREFIX}/chat"


class RequestCorrelationMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, *, latency_enabled: bool = False) -> None:
        super().__init__(app)
        # Off by default: nothing below differs from the middleware before M10.
        self._latency_enabled = latency_enabled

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
        # One `chat latency` record per chat request, only when enabled (M10). Opened
        # here so the handler's worker thread sees it; `start` returns None on failure.
        latency = (
            RequestLatency.start()
            if self._latency_enabled
            and request.method == "POST"
            and request.url.path == _CHAT_PATH
            else None
        )
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            duration_ms = round((time.perf_counter() - started) * 1000, 3)
            # NFR-O02: 발생 시각 / 요청 식별 정보 / component / 오류 종류 / 처리 결과.
            _logger.exception(
                "request failed",
                extra={
                    "http_method": request.method,
                    "http_path": request.url.path,
                    "outcome": "SYSTEM_FAILURE",
                    "duration_ms": duration_ms,
                },
            )
            if latency is not None:
                # The outermost handler turns this into the 500 the caller sees.
                latency.emit(http_status=500, e2e_ms=duration_ms)
            raise
        else:
            duration_ms = round((time.perf_counter() - started) * 1000, 3)
            response.headers[REQUEST_ID_HEADER] = current_request_id()
            _logger.info(
                "request completed",
                extra={
                    "http_method": request.method,
                    "http_path": request.url.path,
                    "http_status": response.status_code,
                    "outcome": "COMPLETED",
                    "duration_ms": duration_ms,
                },
            )
            if latency is not None:
                # Same `duration_ms` as the record above, not a second reading.
                latency.emit(http_status=response.status_code, e2e_ms=duration_ms)
            return response
        finally:
            if latency is not None:
                latency.close()
            token.var.reset(token)
