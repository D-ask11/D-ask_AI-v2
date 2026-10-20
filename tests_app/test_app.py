"""FastAPI application startup, health and request correlation."""

from __future__ import annotations

import importlib

from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.api.middleware import REQUEST_ID_HEADER


def test_application_package_imports() -> None:
    for name in (
        "dask",
        "dask.errors",
        "dask.log",
        "dask.ai",
        "dask.ai.ports",
        "dask.application",
        "dask.conversation",
        "dask.knowledge",
        "dask.infrastructure",
        "dask.composition_root",
        "dask.api.app",
    ):
        assert importlib.import_module(name) is not None


def test_create_app_builds_an_application(settings) -> None:
    app = create_app(settings)
    assert app.title == "d-ask-test"
    assert app.state.settings is settings


def test_health_returns_ok(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "app_name": "d-ask-test",
        "environment": "test",
    }


def test_health_carries_a_request_id(client: TestClient) -> None:
    response = client.get("/health")
    assert response.headers[REQUEST_ID_HEADER]


def test_request_ids_differ_per_request(client: TestClient) -> None:
    first = client.get("/health").headers[REQUEST_ID_HEADER]
    second = client.get("/health").headers[REQUEST_ID_HEADER]
    assert first != second


def test_inbound_request_id_header_is_not_trusted(client: TestClient) -> None:
    # NFR-S01: external input is untrusted, and NFR-O01 leaves the propagation
    # mechanism undecided, so the id is always generated server-side.
    response = client.get("/health", headers={REQUEST_ID_HEADER: "client-supplied"})
    assert response.headers[REQUEST_ID_HEADER] != "client-supplied"


def _application_paths(client: TestClient) -> set[str]:
    # FastAPI installs /openapi.json, /docs, /docs/oauth2-redirect and /redoc on
    # every app. They are framework surface, not D-ask's contract, so the route
    # set is compared after removing them.
    framework = {"/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"}
    return {
        route.path
        for route in client.app.routes
        if route.path.startswith("/")
    } - framework


def test_the_exposed_route_set_is_exactly_the_contract(client: TestClient) -> None:
    # api-specification.md §4 states the route set, and absence there is part of
    # the contract. Asserted by equality rather than by "does not start with":
    # a prefixed path like /api/v1/documents would slip past a prefix check and
    # leave this test passing while proving nothing.
    assert _application_paths(client) == {
        "/health",
        "/api/v1/conversations",
        "/api/v1/conversations/{conversation_id}",
        "/api/v1/conversations/{conversation_id}/messages",
        "/api/v1/chat",
        "/api/v1/documents",
        "/api/v1/documents/{document_id}",
    }


def test_absent_apis_stay_absent(client: TestClient) -> None:
    # Document listing/deletion and pagination are not part of Phase 1
    # (api-specification.md §4, §9). Conversation listing/deletion and the
    # message list are (§4.6 / §4.7 / §4.8) and are exercised in
    # test_conversation_api.py.
    # `GET /api/v1/documents` is the listing: the path exists for POST only.
    assert client.get("/api/v1/documents").status_code == 405
    assert client.delete("/api/v1/documents/doc_x").status_code == 405
    for path in (
        "/api/v1/documents/doc_x/chunks",
        "/api/v1/conversations/conv_x/messages/msg_x",
        "/documents",
        "/chat",
        "/conversations",
    ):
        assert client.get(path).status_code in (404, 405), path


def test_every_versioned_route_sits_under_the_v1_prefix(client: TestClient) -> None:
    versioned = _application_paths(client) - {"/health"}
    assert versioned
    assert all(path.startswith("/api/v1/") for path in versioned)


def test_health_is_outside_the_version_prefix(client: TestClient) -> None:
    # api-specification.md §8: an operational endpoint does not move when the
    # product contract versions.
    assert client.get("/health").status_code == 200
    assert client.get("/api/v1/health").status_code == 404


def test_the_generated_schema_never_advertises_422(client: TestClient) -> None:
    # api-specification.md §7.4 normalizes validation failures onto 400, so
    # FastAPI's automatic 422 entry must not survive into the published
    # document — a generated contract that contradicts the written one is worse
    # than no generated contract.
    schema = client.get("/openapi.json").json()
    for path, operations in schema["paths"].items():
        for method, operation in operations.items():
            assert "422" not in operation["responses"], f"{method} {path}"


def test_the_schema_documents_request_id_on_every_response(
    client: TestClient,
) -> None:
    schema = client.get("/openapi.json").json()
    for operations in schema["paths"].values():
        for operation in operations.values():
            for response in operation["responses"].values():
                request_id = response["headers"]["X-Request-ID"]
                assert request_id["schema"] == {"type": "string"}


def test_the_schema_documents_the_notion_chat_contract(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()
    chat = schema["components"]["schemas"]["ChatResponse"]
    assert list(chat["properties"]) == [
        "conversation_id",
        "answer",
        "result_type",
        "citations",
        "structured",  # optional, present only for STRUCTURED_ANSWER (§5.4)
    ]
    assert chat["required"] == [
        "conversation_id",
        "answer",
        "result_type",
        "citations",
    ]

    page = schema["components"]["schemas"]["PageLocationResponse"]
    assert page["properties"]["page"]["minimum"] == 1


def test_the_schema_documents_the_error_statuses_it_can_return(
    client: TestClient,
) -> None:
    schema = client.get("/openapi.json").json()
    expected = {
        ("/health", "get"): {"200"},
        ("/api/v1/conversations", "post"): {"201", "400", "429", "500"},
        ("/api/v1/conversations", "get"): {"200", "400", "429", "500"},
        ("/api/v1/conversations/{conversation_id}", "get"): {
            "200",
            "400",
            "403",
            "404",
            "429",
            "500",
        },
        ("/api/v1/conversations/{conversation_id}/messages", "get"): {
            "200",
            "400",
            "403",
            "404",
            "429",
            "500",
        },
        ("/api/v1/conversations/{conversation_id}", "delete"): {
            "204",
            "400",
            "403",
            "404",
            "429",
            "500",
        },
        ("/api/v1/chat", "post"): {"200", "400", "403", "404", "409", "429", "500"},
        ("/api/v1/documents", "post"): {
            "201", "400", "401", "409", "413", "415", "500", "503"
        },
        ("/api/v1/documents/{document_id}", "get"): {
            "200", "401", "404", "500", "503"
        },
    }
    actual = {
        (path, method): set(operation["responses"])
        for path, operations in schema["paths"].items()
        for method, operation in operations.items()
    }
    assert actual == expected

    for operations in schema["paths"].values():
        for operation in operations.values():
            for status, response in operation["responses"].items():
                if status.startswith(("4", "5")):
                    response_schema = response["content"]["application/json"]["schema"]
                    assert response_schema == {
                        "$ref": "#/components/schemas/ErrorResponse"
                    }


def test_a_process_without_generation_still_starts(settings) -> None:
    # §42 leaves the provider open; indexing and the conversation endpoints must
    # not require one.
    probe = TestClient(create_app(settings), raise_server_exceptions=False)
    assert probe.get("/health").status_code == 200
    assert (
        probe.post("/api/v1/conversations", headers={"X-Owner-Id": "owner_1"}).status_code
        == 201
    )
