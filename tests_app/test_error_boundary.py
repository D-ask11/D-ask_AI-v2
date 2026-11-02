"""§31 failure boundary at the HTTP edge, and `api-specification.md` §7."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dask.ai.evidence import EvidenceStatus
from dask.ai.generation.response import ResponseType
from dask.api.errors import install_exception_handlers
from dask.api.middleware import RequestCorrelationMiddleware
from dask.api.schemas import ERROR_STATUS, ErrorCode
from dask.conversation.errors import ConversationAccessDenied, ConversationNotFound
from dask.errors import DaskError, FailedComponent, RequestError, SystemFailure


@pytest.fixture
def failing_client() -> TestClient:
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)

    @app.get("/boom/request")
    async def _request_error() -> None:
        raise RequestError("conversation_id 형식이 올바르지 않습니다.")

    @app.get("/boom/missing")
    async def _not_found() -> None:
        raise ConversationNotFound("conv_deadbeef")

    @app.get("/boom/forbidden")
    async def _forbidden() -> None:
        raise ConversationAccessDenied("conv_deadbeef")

    @app.get("/boom/llm")
    async def _llm_failure() -> None:
        raise SystemFailure(FailedComponent.LLM, "provider timeout after 30s")

    @app.get("/boom/unhandled")
    async def _unhandled() -> None:
        raise RuntimeError("upstream socket closed")

    return TestClient(app, raise_server_exceptions=False)


# --------------------------------------------------------------- the enum


def test_every_code_has_exactly_one_status() -> None:
    # api-specification.md §7.2. The whole table is asserted at once so a code
    # cannot be added without its status being decided.
    assert {code: int(status) for code, status in ERROR_STATUS.items()} == {
        ErrorCode.INVALID_REQUEST: 400,
        ErrorCode.ADMIN_AUTHENTICATION_REQUIRED: 401,
        ErrorCode.RATE_LIMIT_EXCEEDED: 429,
        ErrorCode.CONVERSATION_FORBIDDEN: 403,
        ErrorCode.CONVERSATION_NOT_FOUND: 404,
        ErrorCode.TURN_IN_PROGRESS: 409,
        ErrorCode.TURN_ID_CONFLICT: 409,
        ErrorCode.DOCUMENT_NOT_FOUND: 404,
        ErrorCode.DOCUMENT_ALREADY_EXISTS: 409,
        ErrorCode.UNSUPPORTED_MEDIA_TYPE: 415,
        ErrorCode.UPLOAD_TOO_LARGE: 413,
        ErrorCode.NOT_FOUND: 404,
        ErrorCode.METHOD_NOT_ALLOWED: 405,
        ErrorCode.INTERNAL_ERROR: 500,
        ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE: 503,
        ErrorCode.BUDGET_BLOCKED: 503,
    }
    assert set(ERROR_STATUS) == set(ErrorCode)


# ----------------------------------------------------------- Request Error


def test_request_error_maps_to_400(failing_client: TestClient) -> None:
    response = failing_client.get("/boom/request")
    assert response.status_code == 400
    body = response.json()["error"]
    assert body["code"] == ErrorCode.INVALID_REQUEST
    assert body["message"] == "conversation_id 형식이 올바르지 않습니다."
    assert body["request_id"]


def test_conversation_not_found_maps_to_404(failing_client: TestClient) -> None:
    response = failing_client.get("/boom/missing")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_NOT_FOUND


def test_conversation_forbidden_maps_to_403(failing_client: TestClient) -> None:
    response = failing_client.get("/boom/forbidden")
    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_FORBIDDEN


def test_conversation_errors_do_not_echo_the_id(failing_client: TestClient) -> None:
    # §32 keeps the identifier in the log; NFR-U03 keeps the body minimal.
    for path in ("/boom/missing", "/boom/forbidden"):
        assert "conv_deadbeef" not in failing_client.get(path).text


def test_a_conversation_error_is_a_request_error() -> None:
    # §31 has three kinds and these two are not a fourth. The external code is a
    # transport-level refinement of Request Error, not a new failure category.
    assert issubclass(ConversationNotFound, RequestError)
    assert issubclass(ConversationAccessDenied, RequestError)


# ---------------------------------------------------------- System Failure


def test_system_failure_maps_to_500_and_never_to_a_domain_result(
    failing_client: TestClient,
) -> None:
    response = failing_client.get("/boom/llm")
    assert response.status_code == 500
    assert response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    # Invariant 19: an LLM failure is not INSUFFICIENT_EVIDENCE.
    assert ResponseType.INSUFFICIENT_EVIDENCE not in response.text
    assert EvidenceStatus.INSUFFICIENT not in response.text


def test_system_failure_response_hides_internal_detail(failing_client: TestClient) -> None:
    # NFR-U03: no stack trace, no component name, no provider message.
    response = failing_client.get("/boom/llm")
    assert "provider timeout" not in response.text
    assert "Traceback" not in response.text
    assert FailedComponent.LLM not in response.text


def test_unhandled_error_does_not_escape_as_a_domain_result(
    failing_client: TestClient,
) -> None:
    response = failing_client.get("/boom/unhandled")
    assert response.status_code == 500
    assert response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert "upstream socket closed" not in response.text

def test_unhandled_error_preserves_one_request_id(
    failing_client: TestClient,
) -> None:
    response = failing_client.get("/boom/unhandled")
    header_id = response.headers["X-Request-ID"]
    body_id = response.json()["error"]["request_id"]
    assert header_id == body_id
    assert header_id != "-"


def test_error_response_carries_a_request_id(failing_client: TestClient) -> None:
    body = failing_client.get("/boom/request").json()["error"]
    assert body["request_id"] and body["request_id"] != "-"


def test_domain_results_are_values_not_exceptions() -> None:
    # §31: only Request Error and System Failure are raised; the domain results
    # live in dask.ai as values.
    assert issubclass(RequestError, DaskError)
    assert issubclass(SystemFailure, DaskError)
    for status in EvidenceStatus:
        assert not isinstance(status, BaseException)
    for response_type in ResponseType:
        assert not isinstance(response_type, BaseException)


# --------------------------------------------------------------- routing


def test_unknown_route_is_not_found_not_conversation_not_found(
    client: TestClient,
) -> None:
    # §7.2: the two 404 codes are separate so a caller can tell "no such path"
    # from "no such conversation".
    response = client.get("/not-a-route")
    assert response.status_code == 404
    body = response.json()["error"]
    assert body["code"] == ErrorCode.NOT_FOUND
    assert body["request_id"]


def test_method_not_allowed_uses_the_same_envelope(client: TestClient) -> None:
    response = client.post("/health")
    assert response.status_code == 405
    assert response.json()["error"]["code"] == ErrorCode.METHOD_NOT_ALLOWED


def test_every_error_response_uses_one_envelope(client: TestClient) -> None:
    for response in (client.get("/not-a-route"), client.post("/health")):
        assert set(response.json()) == {"error"}
        assert set(response.json()["error"]) == {"code", "message", "request_id"}
