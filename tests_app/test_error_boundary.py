"""§31 failure boundary at the HTTP edge."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dask.api.errors import install_exception_handlers
from dask.api.middleware import RequestCorrelationMiddleware
from dask.ai.evidence import EvidenceStatus
from dask.ai.generation.response import ResponseType
from dask.errors import DaskError, FailedComponent, RequestError, SystemFailure


@pytest.fixture
def failing_client() -> TestClient:
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)

    @app.get("/boom/request")
    async def _request_error() -> None:
        raise RequestError("conversation_id 형식이 올바르지 않습니다.")

    @app.get("/boom/llm")
    async def _llm_failure() -> None:
        raise SystemFailure(FailedComponent.LLM, "provider timeout after 30s")

    @app.get("/boom/unhandled")
    async def _unhandled() -> None:
        raise RuntimeError("upstream socket closed")

    return TestClient(app, raise_server_exceptions=False)


def test_request_error_maps_to_400(failing_client: TestClient) -> None:
    response = failing_client.get("/boom/request")
    assert response.status_code == 400
    body = response.json()["error"]
    assert body["type"] == "REQUEST_ERROR"
    assert body["message"] == "conversation_id 형식이 올바르지 않습니다."
    assert body["request_id"]


def test_system_failure_maps_to_500_and_never_to_a_domain_result(
    failing_client: TestClient,
) -> None:
    response = failing_client.get("/boom/llm")
    assert response.status_code == 500
    assert response.json()["error"]["type"] == "SYSTEM_FAILURE"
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
    assert response.json()["error"]["type"] == "SYSTEM_FAILURE"
    assert "upstream socket closed" not in response.text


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


def test_routing_errors_use_the_same_envelope(client: TestClient) -> None:
    response = client.get("/not-a-route")
    assert response.status_code == 404
    body = response.json()["error"]
    assert body["type"] == "REQUEST_ERROR"
    assert body["request_id"]


def test_method_not_allowed_uses_the_same_envelope(client: TestClient) -> None:
    response = client.post("/health")
    assert response.status_code == 405
    assert response.json()["error"]["type"] == "REQUEST_ERROR"
