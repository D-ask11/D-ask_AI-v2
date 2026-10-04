"""M5-3-5 public/admin/operational access and abuse boundaries."""

from __future__ import annotations

import dataclasses
import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient

import dask.api.access as access_module
from dask.api.access import (
    ADMIN_ONLY_ROUTES,
    INTERNAL_OPERATIONAL_ROUTES,
    PUBLIC_STUDENT_ROUTES,
    GlobalFixedWindowLimiter,
)
from dask.api.app import create_app
from dask.api.schemas import ErrorCode
from dask.composition_root import Settings, load_settings
from dask.knowledge.registry import RegisteredDocument
from tests_app.conftest import TEST_ADMIN_HEADER, TEST_ADMIN_SECRET

OWNER = {"X-Owner-Id": "anonymous-partition"}
DOCUMENTS = "/api/v1/documents"
PROTECTED_DOCS = ("/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect")


class RecordingDocuments:
    registration_configured = True

    def __init__(self) -> None:
        self.register_calls = 0

    def register(self, *, title: str, source_name: str, content: bytes):
        self.register_calls += 1
        return RegisteredDocument("doc_test", title, source_name, "BIN", "0" * 64)

    def get(self, document_id: str):
        return None


def app_client(*, documents=None, **overrides) -> TestClient:
    settings = Settings(environment="test", log_level="WARNING", **overrides)
    return TestClient(
        create_app(settings, documents=documents), raise_server_exceptions=False
    )


def assert_error(response, status: int, code: ErrorCode) -> None:
    assert response.status_code == status, response.text
    assert response.json()["error"]["code"] == code
    assert response.json()["error"]["request_id"] == response.headers["X-Request-ID"]


def test_public_student_route_stays_anonymous_without_admin_configuration() -> None:
    client = app_client()
    response = client.post("/api/v1/conversations", headers=OWNER)
    assert response.status_code == 201


def test_protected_docs_have_no_unprotected_duplicate_routes() -> None:
    app = create_app(
        Settings(
            environment="test",
            log_level="WARNING",
            admin_bearer_secret=TEST_ADMIN_SECRET,
        )
    )
    for path in PROTECTED_DOCS:
        assert [route.path for route in app.routes].count(path) == 1


@pytest.mark.parametrize("path", PROTECTED_DOCS)
def test_docs_routes_fail_closed_without_server_secret(path: str) -> None:
    assert_error(
        app_client().get(path),
        503,
        ErrorCode.ADMIN_AUTHENTICATION_UNAVAILABLE,
    )


@pytest.mark.parametrize("path", PROTECTED_DOCS)
def test_docs_routes_require_and_accept_the_same_bearer_guard(path: str) -> None:
    client = app_client(admin_bearer_secret=TEST_ADMIN_SECRET)
    denied = client.get(path)
    assert_error(denied, 401, ErrorCode.ADMIN_AUTHENTICATION_REQUIRED)
    assert denied.headers["WWW-Authenticate"] == "Bearer"
    assert client.get(path, headers=TEST_ADMIN_HEADER).status_code == 200


@pytest.mark.parametrize(
    "authorization",
    [None, "Basic abc", "Bearer", "Bearer wrong", "Bearer wrong extra"],
)
def test_document_admin_rejects_missing_malformed_and_wrong_credentials(
    authorization: str | None,
) -> None:
    client = app_client(admin_bearer_secret=TEST_ADMIN_SECRET)
    headers = {} if authorization is None else {"Authorization": authorization}
    response = client.get(f"{DOCUMENTS}/doc_x", headers=headers)
    assert_error(response, 401, ErrorCode.ADMIN_AUTHENTICATION_REQUIRED)
    assert response.headers["WWW-Authenticate"] == "Bearer"


@pytest.mark.parametrize("path", ["/docs", f"{DOCUMENTS}/doc_x"])
def test_non_ascii_bearer_is_a_malformed_401_not_a_500(path: str) -> None:
    response = app_client(admin_bearer_secret=TEST_ADMIN_SECRET).get(
        path, headers={"Authorization": b"Bearer \xff"}
    )
    assert_error(response, 401, ErrorCode.ADMIN_AUTHENTICATION_REQUIRED)
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert "Bearer" not in response.text


def test_missing_admin_secret_logs_one_safe_operator_diagnostic(monkeypatch) -> None:
    messages: list[tuple[tuple, dict]] = []
    monkeypatch.setattr(
        access_module._logger,
        "error",
        lambda *args, **kwargs: messages.append((args, kwargs)),
    )
    client = app_client()
    assert client.get("/docs").status_code == 503
    assert client.get(f"{DOCUMENTS}/doc_x").status_code == 503
    assert len(messages) == 1
    assert messages[0][1].get("exc_info") in (None, False)
    assert TEST_ADMIN_SECRET not in str(messages[0])


def test_x_owner_id_never_grants_admin_access() -> None:
    client = app_client(admin_bearer_secret=TEST_ADMIN_SECRET)
    response = client.get(f"{DOCUMENTS}/doc_x", headers=OWNER)
    assert_error(response, 401, ErrorCode.ADMIN_AUTHENTICATION_REQUIRED)


def test_valid_admin_credential_reaches_existing_document_semantics() -> None:
    client = app_client(admin_bearer_secret=TEST_ADMIN_SECRET)
    response = client.get(f"{DOCUMENTS}/doc_x", headers=TEST_ADMIN_HEADER)
    assert_error(response, 404, ErrorCode.DOCUMENT_NOT_FOUND)


def test_health_requires_no_credential_and_consumes_no_public_budget() -> None:
    client = app_client(public_rate_limit_requests=1)
    assert client.get("/health").status_code == 200
    assert client.get("/health").status_code == 200
    assert client.post("/api/v1/conversations", headers=OWNER).status_code == 201


def test_global_rate_limit_has_no_caller_identity_and_excludes_admin() -> None:
    client = app_client(
        admin_bearer_secret=TEST_ADMIN_SECRET,
        public_rate_limit_requests=2,
        public_rate_limit_window_seconds=60,
    )
    # ADMIN_ONLY does not consume the public bucket.
    assert client.get(f"{DOCUMENTS}/missing", headers=TEST_ADMIN_HEADER).status_code == 404
    assert client.post("/api/v1/conversations", headers=OWNER).status_code == 201
    other = {"X-Owner-Id": "another-partition"}
    assert client.post("/api/v1/conversations", headers=other).status_code == 201
    limited = client.post("/api/v1/conversations", headers={"X-Owner-Id": "third"})
    assert_error(limited, 429, ErrorCode.RATE_LIMIT_EXCEEDED)
    assert limited.headers["Retry-After"] == "60"


def test_default_http_rate_limit_allows_60th_and_rejects_61st() -> None:
    client = app_client()
    for _ in range(60):
        assert client.post("/api/v1/conversations", headers=OWNER).status_code == 201
    limited = client.post("/api/v1/conversations", headers=OWNER)
    assert_error(limited, 429, ErrorCode.RATE_LIMIT_EXCEEDED)
    assert int(limited.headers["Retry-After"]) > 0


@pytest.mark.parametrize(
    ("method", "path", "kwargs"),
    [
        ("post", "/api/v1/conversations", {"headers": OWNER}),
        ("get", "/api/v1/conversations", {"headers": OWNER}),
        ("get", "/api/v1/conversations/missing", {"headers": OWNER}),
        ("get", "/api/v1/conversations/missing/messages", {"headers": OWNER}),
        ("delete", "/api/v1/conversations/missing", {"headers": OWNER}),
        (
            "post",
            "/api/v1/chat",
            {"headers": OWNER, "json": {"conversation_id": "missing"}},
        ),
    ],
)
def test_every_public_student_route_consumes_the_global_bucket(
    method: str, path: str, kwargs: dict,
) -> None:
    client = app_client(public_rate_limit_requests=1)
    getattr(client, method)(path, **kwargs)
    limited = getattr(client, method)(path, **kwargs)
    assert_error(limited, 429, ErrorCode.RATE_LIMIT_EXCEEDED)


def test_fixed_window_reset_is_deterministic() -> None:
    now = [100.0]
    limiter = GlobalFixedWindowLimiter(2, 60, clock=lambda: now[0])
    assert limiter.consume() is None
    assert limiter.consume() is None
    assert limiter.consume() == 60
    now[0] = 159.1
    assert limiter.consume() == 1
    now[0] = 160.0
    assert limiter.consume() is None


@pytest.mark.parametrize("size,status", [(7, 500), (8, 500), (9, 413)])
def test_upload_hard_cap_is_inclusive(size: int, status: int) -> None:
    client = app_client(
        admin_bearer_secret=TEST_ADMIN_SECRET,
        document_upload_max_bytes=8,
    )
    response = client.post(
        DOCUMENTS,
        headers=TEST_ADMIN_HEADER,
        data={"title": "bounded"},
        files={"file": ("x.bin", b"x" * size, "application/octet-stream")},
    )
    assert response.status_code == status, response.text
    if status == 413:
        assert_error(response, 413, ErrorCode.UPLOAD_TOO_LARGE)
    else:
        # The default app has no indexing adapter, so reaching its existing 500
        # proves the byte cap admitted the file and did not manufacture a 413.
        assert_error(response, 500, ErrorCode.INTERNAL_ERROR)


@pytest.mark.parametrize("size", [10_485_759, 10_485_760, 10_485_761])
def test_production_upload_limit_uses_actual_file_bytes(size: int) -> None:
    documents = RecordingDocuments()
    client = app_client(
        documents=documents,
        admin_bearer_secret=TEST_ADMIN_SECRET,
    )
    response = client.post(
        DOCUMENTS,
        headers=TEST_ADMIN_HEADER,
        data={"title": "production-boundary"},
        files={"file": ("x.bin", b"x" * size, "application/octet-stream")},
    )
    if size <= 10_485_760:
        assert response.status_code == 201, response.text
        assert documents.register_calls == 1
    else:
        assert_error(response, 413, ErrorCode.UPLOAD_TOO_LARGE)
        assert documents.register_calls == 0


@pytest.mark.parametrize("chunk_size", [1, 7, 8192])
def test_stream_chunk_boundaries_cannot_bypass_upload_limit(chunk_size: int) -> None:
    boundary = "dask-chunk-boundary"
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "bounded\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="x.bin"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + b"123456789" + f"\r\n--{boundary}--\r\n".encode()
    documents = RecordingDocuments()

    async def exercise():
        app = create_app(
            Settings(
                environment="test",
                log_level="WARNING",
                admin_bearer_secret=TEST_ADMIN_SECRET,
                document_upload_max_bytes=8,
            ),
            documents=documents,
        )

        async def chunks():
            for offset in range(0, len(body), chunk_size):
                yield body[offset : offset + chunk_size]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            return await client.post(
                DOCUMENTS,
                headers={
                    **TEST_ADMIN_HEADER,
                    "Content-Type": f"multipart/form-data; boundary={boundary}",
                },
                content=chunks(),
            )

    response = asyncio.run(exercise())
    assert_error(response, 413, ErrorCode.UPLOAD_TOO_LARGE)
    assert documents.register_calls == 0


@pytest.mark.parametrize(
    ("content_type", "body"),
    [
        ("multipart/form-data", b"not-a-multipart-body"),
        ("multipart/form-data; boundary=x", b"malformed bytes"),
    ],
)
def test_malformed_multipart_is_invalid_request_before_registration(
    content_type: str, body: bytes
) -> None:
    documents = RecordingDocuments()
    response = app_client(
        documents=documents, admin_bearer_secret=TEST_ADMIN_SECRET
    ).post(
        DOCUMENTS,
        headers={**TEST_ADMIN_HEADER, "Content-Type": content_type},
        content=body,
    )
    assert_error(response, 400, ErrorCode.INVALID_REQUEST)
    assert documents.register_calls == 0


def test_misleading_or_missing_content_length_cannot_bypass_upload_cap() -> None:
    client = app_client(
        admin_bearer_secret=TEST_ADMIN_SECRET,
        document_upload_max_bytes=4,
    )
    request = client.build_request(
        "POST",
        DOCUMENTS,
        headers={**TEST_ADMIN_HEADER, "Content-Length": "1"},
        data={"title": "bounded"},
        files={"file": ("x.bin", b"12345", "application/octet-stream")},
    )
    response = client.send(request)
    assert_error(response, 413, ErrorCode.UPLOAD_TOO_LARGE)


def test_missing_content_length_is_still_bounded() -> None:
    boundary = "dask-boundary"
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "bounded\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="x.bin"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + b"12345" + f"\r\n--{boundary}--\r\n".encode()

    async def exercise():
        app = create_app(
            Settings(
                environment="test",
                log_level="WARNING",
                admin_bearer_secret=TEST_ADMIN_SECRET,
                document_upload_max_bytes=4,
            )
        )

        async def chunks():
            yield body

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            return await client.post(
                DOCUMENTS,
                headers={
                    **TEST_ADMIN_HEADER,
                    "Content-Type": f"multipart/form-data; boundary={boundary}",
                },
                content=chunks(),
            )

    response = asyncio.run(exercise())
    assert "content-length" not in response.request.headers
    assert_error(response, 413, ErrorCode.UPLOAD_TOO_LARGE)


def test_unauthorized_document_upload_does_not_consume_the_body() -> None:
    consumed = [False]

    async def exercise():
        app = create_app(
            Settings(
                environment="test",
                log_level="WARNING",
                admin_bearer_secret=TEST_ADMIN_SECRET,
            )
        )

        async def body():
            consumed[0] = True
            yield b"must-not-be-read"

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            return await client.post(
                DOCUMENTS,
                headers={"Content-Type": "multipart/form-data; boundary=x"},
                content=body(),
            )

    response = asyncio.run(exercise())
    assert_error(response, 401, ErrorCode.ADMIN_AUTHENTICATION_REQUIRED)
    assert consumed == [False]


def test_settings_hide_secret_and_enforce_production_public_contract() -> None:
    settings = Settings(admin_bearer_secret=TEST_ADMIN_SECRET)
    assert TEST_ADMIN_SECRET not in repr(settings)

    with pytest.raises(ValueError, match="admin_bearer_secret"):
        Settings(environment="production", cors_allow_origins=("https://app.example",))
    with pytest.raises(ValueError, match="cors_allow_origins"):
        Settings(environment="production", admin_bearer_secret=TEST_ADMIN_SECRET)

    production = Settings(
        environment="production",
        admin_bearer_secret=TEST_ADMIN_SECRET,
        cors_allow_origins=("https://app.example",),
    )
    assert production.document_upload_max_bytes == 10_485_760
    with pytest.raises(ValueError, match="production document_upload_max_bytes"):
        dataclasses.replace(production, document_upload_max_bytes=1)


@pytest.mark.parametrize("environment", [" production", "production ", "production", "Production"])
def test_production_environment_spellings_share_one_fail_closed_semantics(
    environment: str,
) -> None:
    with pytest.raises(ValueError, match="admin_bearer_secret"):
        Settings(environment=environment, cors_allow_origins=("https://app.example",))
    settings = Settings(
        environment=environment,
        admin_bearer_secret=TEST_ADMIN_SECRET,
        cors_allow_origins=("https://app.example",),
    )
    assert settings.environment == "production"


def test_environment_loader_reads_public_access_settings() -> None:
    settings = load_settings(
        {
            "DASK_ADMIN_BEARER_SECRET": TEST_ADMIN_SECRET,
            "DASK_PUBLIC_RATE_LIMIT_REQUESTS": "2",
            "DASK_PUBLIC_RATE_LIMIT_WINDOW_SECONDS": "3",
            "DASK_DOCUMENT_UPLOAD_MAX_BYTES": "4",
        }
    )
    assert settings.public_rate_limit_requests == 2
    assert settings.public_rate_limit_window_seconds == 3
    assert settings.document_upload_max_bytes == 4


def test_every_real_route_has_an_explicit_access_classification() -> None:
    app = create_app(
        Settings(
            environment="test",
            log_level="WARNING",
            admin_bearer_secret=TEST_ADMIN_SECRET,
        )
    )
    actual = {
        (method, route.path)
        for route in app.routes
        for method in (route.methods or ())
    }
    expected = (
        ADMIN_ONLY_ROUTES
        | PUBLIC_STUDENT_ROUTES
        | INTERNAL_OPERATIONAL_ROUTES
        | frozenset(("GET", path) for path in PROTECTED_DOCS)
    )
    assert actual == expected


def test_openapi_admin_bearer_applies_only_to_document_operations() -> None:
    schema = app_client(admin_bearer_secret=TEST_ADMIN_SECRET).get(
        "/openapi.json", headers=TEST_ADMIN_HEADER
    ).json()
    assert schema["components"]["securitySchemes"]["AdminBearer"] == {
        "type": "http",
        "scheme": "bearer",
    }
    for path, operations in schema["paths"].items():
        for method, operation in operations.items():
            expected = path in {"/api/v1/documents", "/api/v1/documents/{document_id}"}
            assert (operation.get("security") == [{"AdminBearer": []}]) is expected, (
                method,
                path,
            )
