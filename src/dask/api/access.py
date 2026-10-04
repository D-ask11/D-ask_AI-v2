"""ADR-005/007/008 access boundary and process-local public abuse ceiling."""

from __future__ import annotations

import hmac
import logging
import math
import threading
import time
from collections.abc import Callable

from starlette.requests import Request

from dask.api.errors import error_response
from dask.api.schemas import ErrorCode
from dask.composition_root import Settings

__all__ = [
    "ADMIN_ONLY_ROUTES",
    "INTERNAL_OPERATIONAL_ROUTES",
    "PUBLIC_STUDENT_ROUTES",
    "GlobalFixedWindowLimiter",
    "PublicAccessMiddleware",
]

_logger = logging.getLogger("dask.api.access")

_AUTHENTICATION_MESSAGE = "관리자 인증이 필요합니다."
_AUTHENTICATION_UNAVAILABLE_MESSAGE = "관리자 인증을 사용할 수 없습니다."
_RATE_LIMIT_MESSAGE = "요청이 너무 많습니다. 잠시 후 다시 시도해 주세요."

_DOCS_PATHS = frozenset({"/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"})
ADMIN_ONLY_ROUTES = frozenset(
    {
        ("POST", "/api/v1/documents"),
        ("GET", "/api/v1/documents/{document_id}"),
    }
)
PUBLIC_STUDENT_ROUTES = frozenset(
    {
        ("POST", "/api/v1/conversations"),
        ("GET", "/api/v1/conversations"),
        ("GET", "/api/v1/conversations/{conversation_id}"),
        ("GET", "/api/v1/conversations/{conversation_id}/messages"),
        ("DELETE", "/api/v1/conversations/{conversation_id}"),
        ("POST", "/api/v1/chat"),
    }
)
INTERNAL_OPERATIONAL_ROUTES = frozenset({("GET", "/health")})


def _is_admin_request(method: str, path: str) -> bool:
    if path in _DOCS_PATHS:
        return True
    if method == "POST" and path == "/api/v1/documents":
        return True
    return method == "GET" and path.startswith("/api/v1/documents/") and path.count("/") == 4


def _is_public_student_request(method: str, path: str) -> bool:
    if method == "POST" and path in {"/api/v1/chat", "/api/v1/conversations"}:
        return True
    if method == "GET" and path == "/api/v1/conversations":
        return True
    if not path.startswith("/api/v1/conversations/"):
        return False
    tail = path.removeprefix("/api/v1/conversations/")
    if "/" not in tail:
        return method in {"GET", "DELETE"}
    conversation_id, suffix = tail.split("/", 1)
    return bool(conversation_id) and suffix == "messages" and method == "GET"


class GlobalFixedWindowLimiter:
    """One thread-safe process bucket; deliberately no caller identity."""

    def __init__(
        self,
        limit: int,
        window_seconds: int,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._limit = limit
        self._window_seconds = window_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._window_started: float | None = None
        self._count = 0

    def consume(self) -> int | None:
        """Return Retry-After seconds when rejected, otherwise ``None``."""
        now = self._clock()
        with self._lock:
            if (
                self._window_started is None
                or now >= self._window_started + self._window_seconds
            ):
                self._window_started = now
                self._count = 1
                return None
            if self._count < self._limit:
                self._count += 1
                return None
            remaining = self._window_started + self._window_seconds - now
            return max(1, math.ceil(remaining))


class PublicAccessMiddleware:
    def __init__(self, app, *, settings: Settings) -> None:
        self.app = app
        self._secret = (
            None
            if settings.admin_bearer_secret is None
            else settings.admin_bearer_secret.encode("ascii")
        )
        self._unavailable_logged = False
        self._unavailable_log_lock = threading.Lock()
        self._limiter = GlobalFixedWindowLimiter(
            settings.public_rate_limit_requests,
            settings.public_rate_limit_window_seconds,
        )

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope)
        method = request.method.upper()
        path = request.url.path

        if _is_admin_request(method, path):
            if self._secret is None:
                with self._unavailable_log_lock:
                    if not self._unavailable_logged:
                        _logger.error(
                            "admin authentication unavailable: bearer secret is not configured"
                        )
                        self._unavailable_logged = True
                response = error_response(
                    ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE,
                    _AUTHENTICATION_UNAVAILABLE_MESSAGE,
                )
                await response(scope, receive, send)
                return
            authorization = request.headers.get("authorization", "")
            scheme, separator, presented = authorization.partition(" ")
            try:
                presented_bytes = presented.encode("ascii")
            except UnicodeEncodeError:
                presented_bytes = None
            valid = (
                bool(separator)
                and scheme.lower() == "bearer"
                and bool(presented)
                and " " not in presented
                and presented_bytes is not None
                and hmac.compare_digest(presented_bytes, self._secret)
            )
            if not valid:
                response = error_response(
                    ErrorCode.ADMIN_AUTHENTICATION_REQUIRED,
                    _AUTHENTICATION_MESSAGE,
                    headers={"WWW-Authenticate": "Bearer"},
                )
                await response(scope, receive, send)
                return

        if _is_public_student_request(method, path):
            retry_after = self._limiter.consume()
            if retry_after is not None:
                response = error_response(
                    ErrorCode.RATE_LIMIT_EXCEEDED,
                    _RATE_LIMIT_MESSAGE,
                    headers={"Retry-After": str(retry_after)},
                )
                await response(scope, receive, send)
                return

        await self.app(scope, receive, send)
