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


def test_only_health_is_exposed(client: TestClient) -> None:
    # /chat, conversation and document APIs belong to later slices.
    paths = {route.path for route in client.app.routes if route.path.startswith("/")}
    assert "/health" in paths
    assert not {p for p in paths if p.startswith(("/chat", "/conversations", "/documents"))}
