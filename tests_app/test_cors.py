"""CORS policy — m2-service-baseline §2.14, `api-specification.md` §2.3.

The allowed origins are deployment configuration. With none configured the
application installs no CORS middleware and behaves exactly as before; with some,
only those origins, the contract's methods and its two request headers pass a
preflight, and the X-Request-ID contract holds on every CORS response.
"""

from __future__ import annotations

import dataclasses

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.api.middleware import REQUEST_ID_HEADER
from dask.api.v1.router import OWNER_ID_HEADER
from dask.composition_root import Settings
from dask.conversation.service import ConversationService
from tests_app.turns import new_turn_id
from tests_app.conftest import TEST_ADMIN_HEADER

ALLOWED = "http://localhost:5173"
OTHER_ALLOWED = "https://app.example.test"
FOREIGN = "https://evil.example.test"

ACAO = "access-control-allow-origin"


@pytest.fixture
def cors_client(settings: Settings, conversations: ConversationService) -> TestClient:
    configured = dataclasses.replace(settings, cors_allow_origins=(ALLOWED, OTHER_ALLOWED))
    client = TestClient(
        create_app(configured, conversations=conversations),
        raise_server_exceptions=False,
    )
    client.headers.update(TEST_ADMIN_HEADER)
    return client


def _preflight(
    client: TestClient,
    path: str,
    *,
    origin: str,
    method: str = "POST",
    headers: str | None = None,
):
    request_headers = {"Origin": origin, "Access-Control-Request-Method": method}
    if headers is not None:
        request_headers["Access-Control-Request-Headers"] = headers
    return client.options(path, headers=request_headers)


# --- allowed origin: preflight ---------------------------------------------------


def test_chat_preflight_from_an_allowed_origin_succeeds(cors_client: TestClient) -> None:
    response = _preflight(
        cors_client, "/api/v1/chat", origin=ALLOWED, headers="content-type,x-owner-id"
    )
    assert response.status_code == 200
    assert response.headers[ACAO] == ALLOWED
    assert "POST" in response.headers["access-control-allow-methods"]
    allowed_headers = response.headers["access-control-allow-headers"].lower()
    assert "content-type" in allowed_headers
    assert "x-owner-id" in allowed_headers
    assert "access-control-allow-credentials" not in response.headers
    assert "Origin" in response.headers["vary"]


def test_every_configured_origin_is_echoed_back_individually(cors_client: TestClient) -> None:
    # An explicit list is never answered with "*".
    for origin in (ALLOWED, OTHER_ALLOWED):
        response = _preflight(cors_client, "/api/v1/conversations", origin=origin)
        assert response.status_code == 200
        assert response.headers[ACAO] == origin


@pytest.mark.parametrize("header", ["X-Owner-Id", "x-owner-id"])
def test_the_owner_header_is_allowed_in_a_preflight(cors_client: TestClient, header: str) -> None:
    response = _preflight(
        cors_client, "/api/v1/conversations", origin=ALLOWED, method="GET", headers=header
    )
    assert response.status_code == 200
    assert response.headers[ACAO] == ALLOWED


def test_content_type_is_allowed_in_a_preflight(cors_client: TestClient) -> None:
    response = _preflight(cors_client, "/api/v1/chat", origin=ALLOWED, headers="Content-Type")
    assert response.status_code == 200
    assert response.headers[ACAO] == ALLOWED


@pytest.mark.parametrize("method", ["GET", "POST", "DELETE"])
def test_every_contract_method_is_allowed(cors_client: TestClient, method: str) -> None:
    response = _preflight(
        cors_client,
        "/api/v1/conversations/conv_x",
        origin=ALLOWED,
        method=method,
        headers=OWNER_ID_HEADER,
    )
    assert response.status_code == 200


# --- allowed origin: actual requests ---------------------------------------------


def test_a_get_from_an_allowed_origin_is_readable(cors_client: TestClient) -> None:
    response = cors_client.get(
        "/api/v1/conversations", headers={"Origin": ALLOWED, OWNER_ID_HEADER: "owner-a"}
    )
    assert response.status_code == 200
    assert response.headers[ACAO] == ALLOWED
    assert "access-control-allow-credentials" not in response.headers


def test_a_post_from_an_allowed_origin_is_readable(cors_client: TestClient) -> None:
    response = cors_client.post(
        "/api/v1/conversations", json={}, headers={"Origin": ALLOWED, OWNER_ID_HEADER: "owner-a"}
    )
    assert response.status_code == 201
    assert response.headers[ACAO] == ALLOWED


def test_a_chat_error_envelope_is_readable_cross_origin(cors_client: TestClient) -> None:
    # The default composition has no generation, so /chat is a SystemFailure.
    # A registered handler answers it inside the CORS middleware, so the browser
    # can read the envelope and its request_id.
    conversation = cors_client.post(
        "/api/v1/conversations", json={}, headers={OWNER_ID_HEADER: "owner-a"}
    ).json()
    response = cors_client.post(
        "/api/v1/chat",
        json={
            "conversation_id": conversation["conversation_id"],
            "turn_id": new_turn_id(),
            "query": "귀사 시간",
        },
        headers={"Origin": ALLOWED, OWNER_ID_HEADER: "owner-a"},
    )
    assert response.status_code == 500
    assert response.headers[ACAO] == ALLOWED
    assert response.json()["error"]["request_id"] == response.headers[REQUEST_ID_HEADER]


def test_the_request_id_is_exposed_to_browser_code(cors_client: TestClient) -> None:
    response = cors_client.get("/health", headers={"Origin": ALLOWED})
    exposed = response.headers["access-control-expose-headers"].lower()
    assert REQUEST_ID_HEADER.lower() in exposed


def test_rate_limit_retry_after_is_exposed_to_browser_code() -> None:
    client = TestClient(
        create_app(
            Settings(
                environment="test",
                log_level="WARNING",
                cors_allow_origins=(ALLOWED,),
                public_rate_limit_requests=1,
            )
        ),
        raise_server_exceptions=False,
    )
    headers = {"Origin": ALLOWED, OWNER_ID_HEADER: "owner-a"}
    assert client.post("/api/v1/conversations", headers=headers).status_code == 201
    response = client.post("/api/v1/conversations", headers=headers)
    assert response.status_code == 429
    assert int(response.headers["Retry-After"]) > 0
    exposed = response.headers["access-control-expose-headers"].lower()
    assert REQUEST_ID_HEADER.lower() in exposed
    assert "retry-after" in exposed


# --- refused ---------------------------------------------------------------------


def test_a_preflight_from_a_foreign_origin_is_refused(cors_client: TestClient) -> None:
    response = _preflight(
        cors_client, "/api/v1/chat", origin=FOREIGN, headers="content-type,x-owner-id"
    )
    assert response.status_code == 400
    assert ACAO not in response.headers
    # §2.3: a refused preflight is Starlette's plain-text CORS response, not an
    # API error envelope.
    assert response.headers["content-type"].startswith("text/plain")


@pytest.mark.parametrize(
    "origin",
    [
        "http://localhost:5174",  # another port
        "https://localhost:5173",  # another scheme
        "http://localhost:5173.evil.example.test",  # prefix match
        "null",
    ],
)
def test_near_miss_origins_are_refused(cors_client: TestClient, origin: str) -> None:
    response = _preflight(cors_client, "/api/v1/chat", origin=origin)
    assert response.status_code == 400
    assert ACAO not in response.headers


def test_an_actual_request_from_a_foreign_origin_gets_no_cors_grant(
    cors_client: TestClient,
) -> None:
    # CORS does not block the server from answering; it withholds the grant, so
    # the browser keeps the response from the page.
    response = cors_client.get(
        "/api/v1/conversations", headers={"Origin": FOREIGN, OWNER_ID_HEADER: "owner-a"}
    )
    assert response.status_code == 200
    assert ACAO not in response.headers


@pytest.mark.parametrize("header", ["Authorization", "X-Request-ID", "X-Custom"])
def test_headers_outside_the_contract_are_refused(cors_client: TestClient, header: str) -> None:
    response = _preflight(cors_client, "/api/v1/chat", origin=ALLOWED, headers=header)
    assert response.status_code == 400


@pytest.mark.parametrize("method", ["PUT", "PATCH"])
def test_methods_outside_the_contract_are_refused(cors_client: TestClient, method: str) -> None:
    response = _preflight(cors_client, "/api/v1/conversations", origin=ALLOWED, method=method)
    assert response.status_code == 400


# --- not configured: unchanged behaviour ------------------------------------------


def test_without_configuration_no_cors_middleware_is_installed(client: TestClient) -> None:
    names = [m.cls.__name__ for m in client.app.user_middleware]
    assert names == ["RequestCorrelationMiddleware", "PublicAccessMiddleware"]


def test_without_configuration_a_preflight_is_the_pre_cors_405(client: TestClient) -> None:
    response = _preflight(client, "/api/v1/chat", origin=ALLOWED, headers="content-type")
    assert response.status_code == 405
    assert ACAO not in response.headers
    assert response.json()["error"]["code"] == "METHOD_NOT_ALLOWED"


def test_without_configuration_no_origin_is_granted(client: TestClient) -> None:
    response = client.get("/health", headers={"Origin": ALLOWED})
    assert response.status_code == 200
    assert ACAO not in response.headers
    assert "access-control-expose-headers" not in response.headers


# --- X-Request-ID / correlation middleware ----------------------------------------


def test_a_preflight_carries_a_server_generated_request_id(cors_client: TestClient) -> None:
    allowed = _preflight(cors_client, "/api/v1/chat", origin=ALLOWED)
    refused = _preflight(cors_client, "/api/v1/chat", origin=FOREIGN)
    assert allowed.headers[REQUEST_ID_HEADER]
    assert refused.headers[REQUEST_ID_HEADER]
    assert allowed.headers[REQUEST_ID_HEADER] != refused.headers[REQUEST_ID_HEADER]


def test_cors_responses_keep_the_request_id_contract(cors_client: TestClient) -> None:
    first = cors_client.get("/health", headers={"Origin": ALLOWED})
    second = cors_client.get(
        "/health", headers={"Origin": ALLOWED, REQUEST_ID_HEADER: "client-supplied"}
    )
    assert first.headers[REQUEST_ID_HEADER]
    assert second.headers[REQUEST_ID_HEADER] not in (
        "client-supplied",
        first.headers[REQUEST_ID_HEADER],
    )


def test_correlation_stays_the_outermost_user_middleware(cors_client: TestClient) -> None:
    # The last-added middleware is first in `user_middleware` and outermost.
    names = [m.cls.__name__ for m in cors_client.app.user_middleware]
    assert names == [
        "RequestCorrelationMiddleware",
        "CORSMiddleware",
        "PublicAccessMiddleware",
    ]


def test_cors_changes_neither_the_route_set_nor_the_schema(
    client: TestClient, cors_client: TestClient
) -> None:
    assert {r.path for r in client.app.routes} == {r.path for r in cors_client.app.routes}
    assert client.get("/openapi.json").json() == cors_client.get("/openapi.json").json()
