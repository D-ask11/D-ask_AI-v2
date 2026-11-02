"""HTTP request/response models — the API view, kept apart from the domain.

§26 / §27 separate the normalized internal domain from the denormalized API and
observability views, so a FastAPI model is never reused as a domain type and a
domain dataclass is never returned directly from a route.

This module holds what every route shares: the health payload and the error
envelope. The `/api/v1` request/response models live in `dask.api.v1.schemas`
so that the versioned contract and the operational endpoints do not share a file
and cannot drift into sharing a model.
"""

from __future__ import annotations

from enum import StrEnum
from http import HTTPStatus

from pydantic import BaseModel, ConfigDict

__all__ = ["ERROR_STATUS", "ErrorBody", "ErrorCode", "ErrorResponse", "HealthResponse"]


class HealthResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: str
    app_name: str
    environment: str


class ErrorCode(StrEnum):
    """Phase 1 external error codes — `api-specification.md` §7.2.

    These are a **transport-level** vocabulary layered on top of §31's three
    execution outcomes, not a replacement for them:

        Request Error   INVALID_REQUEST / CONVERSATION_NOT_FOUND /
                        CONVERSATION_FORBIDDEN / TURN_IN_PROGRESS /
                        TURN_ID_CONFLICT / DOCUMENT_NOT_FOUND /
                        DOCUMENT_ALREADY_EXISTS / UNSUPPORTED_MEDIA_TYPE /
                        NOT_FOUND / METHOD_NOT_ALLOWED
        System Failure  INTERNAL_ERROR / ADMIN_AUTHENTICATION_UNAVAILABLE / BUDGET_BLOCKED
        Domain Result   not an error at all — it leaves as 200 (§5 of the spec)

    `CONVERSATION_NOT_FOUND` and `NOT_FOUND` share a status but stay separate
    because they ask the caller to do different things: one says the target does
    not exist, the other says the path does not. Collapsing them would make that
    undecidable from the response. `TURN_IN_PROGRESS` and `TURN_ID_CONFLICT`
    share 409 for the same reason: one says "the same request is running, send
    it again later", the other "this turn_id belongs to another question, use a
    new one".
    """

    INVALID_REQUEST = "INVALID_REQUEST"
    ADMIN_AUTHENTICATION_REQUIRED = "ADMIN_AUTHENTICATION_REQUIRED"
    RATE_LIMIT_EXCEEDED = "RATE_LIMIT_EXCEEDED"
    CONVERSATION_NOT_FOUND = "CONVERSATION_NOT_FOUND"
    CONVERSATION_FORBIDDEN = "CONVERSATION_FORBIDDEN"
    TURN_IN_PROGRESS = "TURN_IN_PROGRESS"
    TURN_ID_CONFLICT = "TURN_ID_CONFLICT"
    DOCUMENT_NOT_FOUND = "DOCUMENT_NOT_FOUND"
    DOCUMENT_ALREADY_EXISTS = "DOCUMENT_ALREADY_EXISTS"
    UNSUPPORTED_MEDIA_TYPE = "UNSUPPORTED_MEDIA_TYPE"
    UPLOAD_TOO_LARGE = "UPLOAD_TOO_LARGE"
    NOT_FOUND = "NOT_FOUND"
    METHOD_NOT_ALLOWED = "METHOD_NOT_ALLOWED"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    ADMIN_AUTHENTICATION_UNAVAILABLE = "ADMIN_AUTHENTICATION_UNAVAILABLE"
    # M11-4 (ADR-023): the monthly LLM budget guard refused a paid call. A system-side refusal, not a
    # request error, and not the provider's own 429 (which stays INTERNAL_ERROR, ADR-023 P-20).
    BUDGET_BLOCKED = "BUDGET_BLOCKED"


# `api-specification.md` §7.2. One table rather than a status argument at each
# raise site: the mapping is part of the published contract, so it is stated
# once and can be asserted as a whole.
ERROR_STATUS: dict[ErrorCode, HTTPStatus] = {
    ErrorCode.INVALID_REQUEST: HTTPStatus.BAD_REQUEST,
    ErrorCode.ADMIN_AUTHENTICATION_REQUIRED: HTTPStatus.UNAUTHORIZED,
    ErrorCode.RATE_LIMIT_EXCEEDED: HTTPStatus.TOO_MANY_REQUESTS,
    ErrorCode.CONVERSATION_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.CONVERSATION_FORBIDDEN: HTTPStatus.FORBIDDEN,
    # Both are a request that conflicts with the turn's current state — the
    # status DOCUMENT_ALREADY_EXISTS already uses for a state conflict. Not 422:
    # §7.4 keeps that status out of the contract. Not 5xx: nothing failed.
    ErrorCode.TURN_IN_PROGRESS: HTTPStatus.CONFLICT,
    ErrorCode.TURN_ID_CONFLICT: HTTPStatus.CONFLICT,
    ErrorCode.DOCUMENT_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.DOCUMENT_ALREADY_EXISTS: HTTPStatus.CONFLICT,
    ErrorCode.UNSUPPORTED_MEDIA_TYPE: HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
    ErrorCode.UPLOAD_TOO_LARGE: HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
    ErrorCode.NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.METHOD_NOT_ALLOWED: HTTPStatus.METHOD_NOT_ALLOWED,
    ErrorCode.INTERNAL_ERROR: HTTPStatus.INTERNAL_SERVER_ERROR,
    ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE: HTTPStatus.SERVICE_UNAVAILABLE,
    ErrorCode.BUDGET_BLOCKED: HTTPStatus.SERVICE_UNAVAILABLE,
}


class ErrorBody(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: ErrorCode
    message: str
    request_id: str


class ErrorResponse(BaseModel):
    """The single external error envelope — `api-specification.md` §7.1.

    Every failing request uses this shape, routing-level ones included, so the
    API has one error format rather than two. NFR-O02 wants the request identity
    recoverable; NFR-U03 forbids exposing internal detail or a stack trace, so
    `message` is user-facing and everything an operator needs goes to the log.
    """

    model_config = ConfigDict(frozen=True)

    error: ErrorBody
