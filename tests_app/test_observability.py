"""Error reporting — ADR-018 / NFR-S05 / NFR-O02.

Everything here runs against a capturing transport: no network, no Sentry
project. The assertions that matter are about what is *absent* from an event, so
each leak test plants a distinctive string in every place a leak could come from
(query, body, headers, cookie, exception messages along the whole chain, a local
variable) and then searches the serialized event for it.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from typing import Any

import pytest
import sentry_sdk
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sentry_sdk.transport import Transport

from dask.api.errors import install_exception_handlers
from dask.api.app import create_app
from dask.api.middleware import REQUEST_ID_HEADER, RequestCorrelationMiddleware
from dask.api.v1.router import OWNER_ID_HEADER
from dask.composition_root import Settings, load_settings
from dask.conversation.service import ConversationService
from dask.errors import FailedComponent, RequestError, SystemFailure
from dask.observability import (
    REDACTED,
    init_sentry,
    report_startup_failure,
    scrub_event,
)
from tests_app.turns import new_turn_id

DSN = "https://publickey@o0.ingest.sentry.invalid/1"

# Distinctive, not substrings of each other or of any legitimate field.
QUESTION = "LEAK-QUESTION-급식비는-얼마인가요"
ANSWER = "LEAK-ANSWER-모델이-생성한-답변"
CAUSE = "LEAK-CAUSE-provider-body"
CONTEXT = "LEAK-CONTEXT-earlier-failure"
OWNER = "LEAK-OWNER-id-1234"
# Network identity. The SDK must not send any of it, and the Sentry server derives
# `user.geo` from the *connection* address (ADR-018 §3.11), which no code here controls.
CLIENT_IP = "203.0.113.77"
FORWARDED_IP = "198.51.100.77"
REAL_IP = "192.0.2.77"
GEO_CITY = "LEAK-GEO-city-Gunsan"
GEO_REGION = "LEAK-GEO-subdivision-Jeollabuk"
USER_EMAIL = "LEAK-USER-email@example.invalid"
NETWORK_MARKERS = (CLIENT_IP, FORWARDED_IP, REAL_IP, GEO_CITY, GEO_REGION, USER_EMAIL)
TOKEN = "LEAK-TOKEN-bearer-secret"
COOKIE = "LEAK-COOKIE-session"
API_KEY = "LEAK-APIKEY-sk-123"
LOCAL = "LEAK-LOCAL-variable"
DB_URL = "postgresql://dask:LEAK-DBPASSWORD@db.internal/dask"
ALL_SECRETS = (
    QUESTION,
    ANSWER,
    CAUSE,
    CONTEXT,
    OWNER,
    TOKEN,
    COOKIE,
    API_KEY,
    LOCAL,
    "LEAK-DBPASSWORD",
)


class CapturingTransport(Transport):
    """Keeps every envelope the SDK would have sent: headers, items and wire bytes.

    The SDK queues some items (session aggregates) and sends them only on a flush, so
    every reader flushes first: a check on "what was sent" made before that proves
    nothing about those items.
    """

    def __init__(self) -> None:
        super().__init__()
        self._items: list[tuple[str, Any]] = []
        self._headers: list[dict[str, Any]] = []
        self._wire: list[bytes] = []

    def capture_envelope(self, envelope: Any) -> None:
        self._headers.append(dict(envelope.headers))
        self._wire.append(envelope.serialize())
        for item in envelope.items:
            self._items.append((str(item.type), item.payload.json))

    @property
    def items(self) -> list[tuple[str, Any]]:
        sentry_sdk.flush(timeout=2.0)
        return self._items

    def kinds(self) -> list[str]:
        return [kind for kind, _ in self.items]

    @property
    def events(self) -> list[dict[str, Any]]:
        return [payload for kind, payload in self.items if kind == "event"]

    @property
    def envelope_headers(self) -> list[dict[str, Any]]:
        sentry_sdk.flush(timeout=2.0)
        return self._headers

    def wire(self) -> str:
        """Every byte that would leave the process: envelope headers and payloads."""
        sentry_sdk.flush(timeout=2.0)
        return b"".join(self._wire).decode("utf-8", errors="replace")

    def dump(self) -> str:
        return json.dumps(self.items, default=str, ensure_ascii=False)


def _reset_sdk() -> None:
    sentry_sdk.get_client().close(timeout=0)
    sentry_sdk.get_global_scope().set_client(None)
    sentry_sdk.get_isolation_scope().clear()
    sentry_sdk.get_current_scope().clear()


@pytest.fixture(autouse=True)
def _clean_sdk() -> Iterator[None]:
    _reset_sdk()
    yield
    _reset_sdk()


@pytest.fixture
def transport() -> CapturingTransport:
    return CapturingTransport()


def _settings(dsn: str | None = DSN, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "app_name": "d-ask-test",
        "environment": "test",
        "log_level": "WARNING",
        "sentry_dsn": dsn,
        **overrides,
    }
    return Settings(**values)


def _enabled(transport: CapturingTransport) -> Settings:
    settings = _settings()
    assert init_sentry(settings, transport=transport)
    return settings


# --------------------------------------------------------------- configuration


def test_settings_read_the_dsn_and_never_print_it() -> None:
    settings = load_settings({"DASK_SENTRY_DSN": DSN})
    assert settings.sentry_dsn == DSN
    assert DSN not in repr(settings)


def test_a_blank_or_missing_dsn_means_off() -> None:
    assert load_settings({}).sentry_dsn is None
    assert load_settings({"DASK_SENTRY_DSN": ""}).sentry_dsn is None


def test_without_a_dsn_nothing_is_started(transport: CapturingTransport) -> None:
    assert init_sentry(_settings(None), transport=transport) is False
    assert not sentry_sdk.get_client().dsn
    app = TestClient(create_app(_settings(None)), raise_server_exceptions=False)
    assert app.get("/health").status_code == 200
    assert transport.items == []


def test_environment_comes_from_dask_environment(transport: CapturingTransport) -> None:
    assert init_sentry(_settings(environment="staging"), transport=transport)
    assert sentry_sdk.get_client().options["environment"] == "staging"


def test_init_is_idempotent(transport: CapturingTransport) -> None:
    settings = _enabled(transport)
    client = sentry_sdk.get_client()
    assert init_sentry(settings, transport=CapturingTransport()) is True
    assert sentry_sdk.get_client() is client


def test_only_errors_are_enabled(transport: CapturingTransport) -> None:
    _enabled(transport)
    options = sentry_sdk.get_client().options
    # Tracing, profiling and log forwarding stay off; PII, bodies and locals too.
    assert options["traces_sample_rate"] is None
    assert options["profiles_sample_rate"] is None
    assert options["profile_session_sample_rate"] is None
    assert options["enable_logs"] is False
    collection = options["data_collection"]
    assert collection["user_info"] is False
    assert collection["cookies"]["mode"] == "off"
    assert collection["http_headers"]["request"]["mode"] == "off"
    assert collection["http_bodies"] == []
    assert collection["url_query_params"]["mode"] == "off"
    assert collection["gen_ai"] == {"inputs": False, "outputs": False}
    assert collection["database_query_data"] is False
    assert collection["stack_frame_variables"] is False
    assert options["max_request_body_size"] == "never"
    assert options["include_local_variables"] is False
    assert options["max_breadcrumbs"] == 0
    # Session aggregates are a second envelope type that `before_send` never sees.
    assert options["auto_session_tracking"] is False
    assert options["auto_enabling_integrations"] is False
    enabled = set(sentry_sdk.get_client().integrations)
    # Nothing that talks to a provider or a database is enabled by auto-discovery.
    assert not enabled & {"openai", "sqlalchemy", "httpx", "huggingface_hub", "asyncio"}
    assert {"starlette", "fastapi"} <= enabled


def test_an_invalid_dsn_keeps_the_service_up_and_logs_no_dsn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bad = "this-is-not-a-dsn-LEAK-BADDSN"
    with caplog.at_level(logging.WARNING, logger="dask.observability"):
        assert init_sentry(_settings(bad)) is False
    assert not sentry_sdk.get_client().dsn
    (record,) = caplog.records
    assert record.error_type == "BadDsn"  # type: ignore[attr-defined]
    assert "LEAK-BADDSN" not in caplog.text
    app = TestClient(create_app(_settings(bad)), raise_server_exceptions=False)
    assert app.get("/health").status_code == 200


# ------------------------------------------------------------------- scrub_event


def test_scrub_event_is_an_allowlist() -> None:
    event = {
        "event_id": "e" * 32,
        "level": "error",
        "environment": "test",
        "user": {"id": OWNER, "ip_address": "10.0.0.1"},
        "request": {
            "method": "POST",
            "url": f"http://x/api/v1/conversations/{QUESTION}",
            "query_string": QUESTION,
            "headers": {"Authorization": TOKEN},
            "cookies": COOKIE,
            "data": QUESTION,
        },
        "extra": {"q": QUESTION},
        "logentry": {"message": QUESTION},
        "breadcrumbs": {"values": [{"message": QUESTION}]},
        "server_name": "host",
        "modules": {"x": "1"},
        "a_field_a_future_sdk_adds": QUESTION,
        "tags": {"request_id": "r1", "component": "LLM", "handled": "yes", "secret": QUESTION},
        "contexts": {"runtime": {"name": "CPython", "version": "3.12", "build": QUESTION}},
        "exception": {
            "values": [
                {
                    "type": "ValueError",
                    "value": CAUSE,
                    "module": "builtins",
                    "mechanism": {"type": "asgi", "handled": False, "data": {"q": QUESTION}},
                    "stacktrace": {
                        "frames": [
                            {
                                "filename": "dask/a.py",
                                "abs_path": "/home/someone/a.py",
                                "function": "f",
                                "module": "dask.a",
                                "lineno": 3,
                                "context_line": "raise ValueError(x)",
                                "pre_context": [QUESTION],
                                "post_context": [QUESTION],
                                "vars": {"query": QUESTION},
                                "in_app": True,
                            }
                        ]
                    },
                }
            ]
        },
    }
    clean = scrub_event(event)
    assert clean is not None
    assert QUESTION not in json.dumps(clean) and CAUSE not in json.dumps(clean)
    assert set(clean) == {
        "event_id",
        "level",
        "environment",
        "request",
        "tags",
        "contexts",
        "exception",
    }
    assert clean["request"] == {"method": "POST"}
    assert clean["tags"] == {"request_id": "r1", "component": "LLM"}
    assert clean["contexts"] == {"runtime": {"name": "CPython", "version": "3.12"}}
    (value,) = clean["exception"]["values"]
    assert value["value"] == REDACTED
    assert value["type"] == "ValueError" and value["module"] == "builtins"
    assert value["mechanism"] == {"type": "asgi", "handled": False}
    assert value["stacktrace"]["frames"] == [
        {
            "filename": "dask/a.py",
            "function": "f",
            "module": "dask.a",
            "lineno": 3,
            "in_app": True,
        }
    ]
    # No source text of any kind survives, not even the failing line.
    assert "raise ValueError(x)" not in json.dumps(clean)


def test_an_event_that_cannot_be_rebuilt_is_dropped_not_sent() -> None:
    assert scrub_event(None) is None  # type: ignore[arg-type]


def test_scrub_event_drops_user_identity_geo_and_client_address() -> None:
    event = {
        "event_id": "e" * 32,
        "level": "error",
        "user": {
            "id": OWNER,
            "email": USER_EMAIL,
            "ip_address": CLIENT_IP,
            "geo": {"country_code": "KR", "city": GEO_CITY, "subdivision": GEO_REGION},
        },
        "request": {
            "method": "GET",
            "env": {"REMOTE_ADDR": CLIENT_IP, "SERVER_NAME": "internal.host"},
            "headers": {"X-Forwarded-For": FORWARDED_IP, "X-Real-IP": REAL_IP},
        },
        "contexts": {
            "runtime": {"name": "CPython", "version": "3.12"},
            "geo": {"city": GEO_CITY},
            "client_os": {"name": "LEAK-OS"},
        },
        "tags": {"request_id": "r1", "client_ip": CLIENT_IP},
        "exception": {
            "values": [
                {
                    "type": "RuntimeError",
                    "value": FORWARDED_IP,
                    "stacktrace": {"frames": [{"function": "f", "lineno": 1, "module": "dask.a"}]},
                }
            ]
        },
    }
    clean = scrub_event(event)
    assert clean is not None
    rendered = json.dumps(clean, ensure_ascii=False)
    for marker in (*NETWORK_MARKERS, "internal.host", "LEAK-OS", "REMOTE_ADDR"):
        assert marker not in rendered
    assert "user" not in clean
    assert clean["request"] == {"method": "GET"}
    assert clean["contexts"] == {"runtime": {"name": "CPython", "version": "3.12"}}
    assert clean["tags"] == {"request_id": "r1"}
    # What grouping and diagnosis need is untouched.
    assert clean["exception"]["values"][0]["type"] == "RuntimeError"
    assert clean["exception"]["values"][0]["stacktrace"]["frames"][0]["function"] == "f"


# ----------------------------------------------------- end to end, bespoke app


def _boom_app(
    transport: CapturingTransport, *, client_address: tuple[str, int] = ("testclient", 50000)
) -> TestClient:
    """The real handlers and correlation middleware, with routes that fail."""
    settings = _enabled(transport)
    assert settings.sentry_dsn
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)

    @app.post("/boom/chain-cause")
    async def _cause() -> None:
        local_secret = LOCAL  # noqa: F841 — what include_local_variables would leak
        try:
            raise ValueError(f"upstream said {CAUSE}")
        except ValueError as exc:
            raise RuntimeError(f"turn failed for {QUESTION}") from exc

    @app.post("/boom/chain-context")
    async def _context() -> None:
        try:
            raise KeyError(CONTEXT)
        except KeyError:
            # No `from`: the first error is only the implicit __context__.
            raise RuntimeError(f"then {ANSWER}")  # noqa: B904

    @app.post("/boom/system")
    async def _system() -> None:
        try:
            raise ConnectionError(f"connect {DB_URL}")
        except ConnectionError as exc:
            raise SystemFailure(FailedComponent.DATABASE, f"store down {DB_URL}") from exc

    @app.post("/boom/request-error")
    async def _request_error() -> None:
        raise RequestError(QUESTION)

    return TestClient(app, raise_server_exceptions=False, client=client_address)


_LEAKY = {
    "headers": {
        "Authorization": f"Bearer {TOKEN}",
        "Cookie": f"sid={COOKIE}",
        "X-API-Key": API_KEY,
        OWNER_ID_HEADER: OWNER,
    },
    "params": {"q": QUESTION},
    "json": {"query": QUESTION, "answer": ANSWER},
}


def test_unhandled_exception_is_captured_once_with_no_secret(
    transport: CapturingTransport,
) -> None:
    client = _boom_app(transport)
    response = client.post("/boom/chain-cause", **_LEAKY)

    # The contract is untouched: same 500 envelope, same request id header.
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
    request_id = response.headers[REQUEST_ID_HEADER]
    assert response.json()["error"]["request_id"] == request_id

    assert transport.kinds() == ["event"]
    (event,) = transport.events
    for secret in ALL_SECRETS:
        assert secret not in transport.dump()
    assert event["tags"]["request_id"] == request_id
    assert event["request"] == {"method": "POST"}
    assert "user" not in event and "extra" not in event and "breadcrumbs" not in event


def test_a_cause_chain_arrives_as_separate_redacted_exceptions(
    transport: CapturingTransport,
) -> None:
    (event,) = _capture_one(_boom_app(transport), transport, "/boom/chain-cause")
    values = event["exception"]["values"]
    # The chain survives (that is what makes the report useful) ...
    assert [v["type"] for v in values][-2:] == ["ValueError", "RuntimeError"]
    # ... and no exception in it carries a message.
    assert {v["value"] for v in values} == {REDACTED}
    assert not any(secret in json.dumps(event, ensure_ascii=False) for secret in ALL_SECRETS)


def test_an_implicit_context_chain_is_redacted_too(transport: CapturingTransport) -> None:
    # Over HTTP the SDK wraps what the middleware stack raises in an ExceptionGroup
    # and does not always follow `__context__` into it, so the context chain is
    # also checked directly: `raise` inside `except` without `from`.
    client = _boom_app(transport)
    client.post("/boom/chain-context", **_LEAKY)
    _enabled_context_chain()
    assert not any(secret in transport.dump() for secret in ALL_SECRETS)
    assert {
        v["value"] for event in transport.events for v in event["exception"]["values"]
    } == {REDACTED}
    direct = transport.events[-1]["exception"]["values"]
    assert [v["type"] for v in direct] == ["KeyError", "RuntimeError"]


def _enabled_context_chain() -> None:
    def fail() -> None:
        try:
            raise KeyError(CONTEXT)
        except KeyError:
            raise RuntimeError(f"then {ANSWER}")  # noqa: B904

    try:
        fail()
    except RuntimeError as exc:
        sentry_sdk.capture_exception(exc)


def _capture_one(
    client: TestClient, transport: CapturingTransport, path: str
) -> list[dict[str, Any]]:
    client.post(path, **_LEAKY)
    assert transport.kinds() == ["event"]
    return transport.events


def test_system_failure_is_captured_exactly_once(transport: CapturingTransport) -> None:
    client = _boom_app(transport)
    response = client.post("/boom/system", **_LEAKY)

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
    assert "store down" not in response.text

    assert transport.kinds() == ["event"]
    (event,) = transport.events
    assert event["tags"] == {
        "request_id": response.headers[REQUEST_ID_HEADER],
        "component": "DATABASE",
    }
    types = [v["type"] for v in event["exception"]["values"]]
    assert types == ["ConnectionError", "SystemFailure"]  # cause first, then the failure
    assert {v["value"] for v in event["exception"]["values"]} == {REDACTED}
    assert "LEAK-DBPASSWORD" not in transport.dump()


def test_one_of_each_gives_exactly_one_event_each(transport: CapturingTransport) -> None:
    client = _boom_app(transport)
    client.post("/boom/system", **_LEAKY)
    client.post("/boom/chain-cause", **_LEAKY)
    assert len(transport.events) == 2
    systems = [e for e in transport.events if e["tags"].get("component") == "DATABASE"]
    others = [e for e in transport.events if "component" not in e["tags"]]
    assert len(systems) == 1 and len(others) == 1
    assert systems[0]["tags"]["request_id"] != others[0]["tags"]["request_id"]


def test_client_errors_are_not_reported(transport: CapturingTransport) -> None:
    client = _boom_app(transport)
    assert client.post("/boom/request-error", **_LEAKY).status_code == 400
    assert client.get("/no-such-route").status_code == 404
    assert client.get("/boom/system").status_code == 405
    assert transport.items == []


def _grouping_key(event: dict[str, Any]) -> list[Any]:
    """What Sentry groups an error by: exception types and their stacks.

    Sentry's default grouping hashes the stack trace and falls back to type and
    message only when there is no stack. With no source text collected, a frame is
    identified here by module, function and line number. This shows the inputs are
    preserved and discriminating; it does not reproduce Sentry's server-side hash.
    """
    return [
        (
            v["type"],
            v.get("module"),
            [
                (f.get("module"), f.get("function"), f.get("lineno"))
                for f in v["stacktrace"]["frames"]
            ],
        )
        for v in event["exception"]["values"]
    ]


def test_grouping_follows_type_and_stack_not_the_redacted_message(
    transport: CapturingTransport,
) -> None:
    settings = _enabled(transport)
    assert settings
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)

    @app.get("/same/{n}")
    async def _same(n: str) -> None:
        raise RuntimeError(f"message differs per request: {n} {QUESTION}-{n}")

    @app.get("/other")
    async def _other() -> None:
        raise RuntimeError("same type, different place")

    @app.get("/other-type")
    async def _other_type() -> None:
        raise LookupError("different type, different place")

    client = TestClient(app, raise_server_exceptions=False)
    client.get("/same/1")
    client.get("/same/2")
    client.get("/other")
    client.get("/other-type")
    first, second, other, other_type = transport.events

    # Frames are really there: a stack-based group needs them.
    frames = [f for v in first["exception"]["values"] for f in v["stacktrace"]["frames"]]
    assert frames and all(f["function"] and f["lineno"] for f in frames)
    assert any(f["function"] == "_same" for f in frames)
    assert not any(f.keys() & {"context_line", "pre_context", "post_context", "vars"} for f in frames)

    assert _grouping_key(first) == _grouping_key(second)
    assert _grouping_key(first) != _grouping_key(other)
    assert _grouping_key(other) != _grouping_key(other_type)
    assert first["exception"]["values"][-1]["type"] == "RuntimeError"
    assert other_type["exception"]["values"][-1]["type"] == "LookupError"


def test_no_source_text_leaves_the_process(transport: CapturingTransport) -> None:
    client = _boom_app(transport)
    client.post("/boom/chain-cause", **_LEAKY)
    client.post("/boom/system", **_LEAKY)
    assert len(transport.events) == 2
    for event in transport.events:
        for value in event["exception"]["values"]:
            for frame in value["stacktrace"]["frames"]:
                assert not frame.keys() & {"context_line", "pre_context", "post_context", "vars"}
    # The failing lines of the routes above, and any `raise` statement, are absent.
    assert "raise RuntimeError" not in transport.dump()
    assert "raise SystemFailure" not in transport.dump()
    assert sentry_sdk.get_client().options["data_collection"]["frame_context_lines"] == 0


def test_errors_only_no_transactions_sessions_or_logs(transport: CapturingTransport) -> None:
    client = _boom_app(transport)
    client.post("/boom/chain-cause", **_LEAKY)
    client.post("/boom/system", **_LEAKY)
    logging.getLogger("dask.api.error").error("an error log line %s", QUESTION)
    # `kinds()` flushes first: session aggregates are queued by the SDK and only reach
    # the transport on a flush, so a check made before it cannot see them.
    assert transport.kinds() == ["event", "event"]
    assert '"sessions"' not in transport.wire()
    assert QUESTION not in transport.dump()


_NETWORK_HEADERS = {
    "X-Forwarded-For": FORWARDED_IP,
    "X-Real-IP": REAL_IP,
    "Forwarded": f"for={FORWARDED_IP}",
}


def test_the_whole_envelope_carries_no_network_identity(
    transport: CapturingTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Headers and payloads of every envelope, after a flush, searched for markers.

    The control is the input of `before_send`: the user the scope holds really reaches
    it, so an empty result at the wire is the scrubber's doing and not a test that
    could not have seen the value.
    """
    before_scrub: list[dict[str, Any]] = []

    def spy(event: dict[str, Any], hint: dict[str, Any] | None = None) -> dict[str, Any] | None:
        before_scrub.append(json.loads(json.dumps(event, default=str)))
        return scrub_event(event, hint)

    monkeypatch.setattr("dask.observability.scrub_event", spy)
    client = _boom_app(transport, client_address=(CLIENT_IP, 4242))
    global_scope = sentry_sdk.get_global_scope()
    global_scope.set_user(
        {
            "id": OWNER,
            "email": USER_EMAIL,
            "ip_address": CLIENT_IP,
            "geo": {"country_code": "KR", "city": GEO_CITY, "subdivision": GEO_REGION},
        }
    )
    try:
        response = client.post(
            "/boom/chain-cause", headers={**_LEAKY["headers"], **_NETWORK_HEADERS}, json=_LEAKY["json"]
        )
        wire = transport.wire()
    finally:
        global_scope.set_user(None)

    assert response.status_code == 500
    assert any(GEO_CITY in json.dumps(e.get("user")) for e in before_scrub), "control: user reached before_send"

    for marker in (*ALL_SECRETS, *NETWORK_MARKERS):
        assert marker not in wire, marker
    for key in ('"user"', '"geo"', '"ip_address"', '"sessions"', "REMOTE_ADDR", "X-Forwarded-For"):
        assert key not in wire, key
    # Envelope headers are an allowlist too: a new one (trace, dsn, ...) fails here.
    assert transport.kinds() == ["event"]
    for headers in transport.envelope_headers:
        assert set(headers) <= {"event_id", "sent_at"}, headers

    # What diagnosis and grouping need survives the same envelope.
    (event,) = transport.events
    assert event["tags"]["request_id"] == response.headers[REQUEST_ID_HEADER]
    assert event["request"] == {"method": "POST"}
    values = event["exception"]["values"]
    assert [v["type"] for v in values][-2:] == ["ValueError", "RuntimeError"]
    assert {v["value"] for v in values} == {REDACTED}
    frames = [f for v in values for f in v["stacktrace"]["frames"]]
    assert any(f["function"] == "_cause" and f["lineno"] for f in frames)


def test_who_called_does_not_change_the_group(transport: CapturingTransport) -> None:
    first_client = _boom_app(transport, client_address=("203.0.113.1", 1111))
    second_client = _boom_app(transport, client_address=("203.0.113.2", 2222))
    first = first_client.post("/boom/chain-cause", headers=_NETWORK_HEADERS, json=_LEAKY["json"])
    second = second_client.post(
        "/boom/chain-cause",
        headers={"X-Forwarded-For": "198.51.100.99", "X-Real-IP": "192.0.2.99"},
        json={"query": "a different question"},
    )
    one, two = transport.events
    assert _grouping_key(one) == _grouping_key(two)
    assert one["tags"]["request_id"] == first.headers[REQUEST_ID_HEADER]
    assert two["tags"]["request_id"] == second.headers[REQUEST_ID_HEADER]
    assert one["tags"]["request_id"] != two["tags"]["request_id"]
    assert not any(ip in transport.wire() for ip in ("203.0.113.1", "203.0.113.2", "198.51.100.99"))


# ------------------------------------------------------ end to end, real app


class _RaisingChat:
    """A chat use case whose pipeline fails after receiving the question."""

    generation_configured = True

    def __init__(self, failure: str) -> None:
        self._failure = failure

    def ask(self, *, conversation_id: str, owner_id: str, turn_id: str, query: str) -> Any:
        question = query  # noqa: F841 — a local holding the question
        if self._failure == "system":
            raise SystemFailure(FailedComponent.LLM, f"provider timeout: {query}")
        raise RuntimeError(f"unexpected: {query}")


def _chat(
    client: TestClient, conversation_id: str, headers: dict[str, str]
) -> Any:
    return client.post(
        "/api/v1/chat",
        headers=headers,
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": QUESTION},
    )


@pytest.mark.parametrize("failure", ["system", "unhandled"])
def test_the_real_app_reports_a_failed_chat_without_the_question(
    transport: CapturingTransport,
    conversations: ConversationService,
    failure: str,
) -> None:
    settings = _enabled(transport)
    client = TestClient(
        create_app(settings, conversations=conversations, chat=_RaisingChat(failure)),
        raise_server_exceptions=False,
    )
    headers = {OWNER_ID_HEADER: OWNER, "Authorization": f"Bearer {TOKEN}", "Cookie": COOKIE}
    created = client.post("/api/v1/conversations", headers=headers)
    assert created.status_code == 201

    response = _chat(client, created.json()["conversation_id"], headers)

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
    assert response.headers[REQUEST_ID_HEADER] == response.json()["error"]["request_id"]
    assert transport.kinds() == ["event"]
    (event,) = transport.events
    for secret in ALL_SECRETS:
        assert secret not in transport.dump()
    # The sync route runs in a worker thread; the request id tag still arrives.
    assert event["tags"]["request_id"] == response.headers[REQUEST_ID_HEADER]
    assert event["transaction"].endswith("chat")  # endpoint name, not the URL
    assert event["environment"] == "test"
    if failure == "system":
        assert event["tags"]["component"] == "LLM"


def test_responses_are_identical_with_and_without_reporting(
    transport: CapturingTransport, conversations: ConversationService
) -> None:
    def run(settings: Settings) -> tuple[int, dict[str, Any], set[str]]:
        client = TestClient(
            create_app(settings, conversations=conversations, chat=_RaisingChat("unhandled")),
            raise_server_exceptions=False,
        )
        headers = {OWNER_ID_HEADER: OWNER}
        conversation_id = client.post("/api/v1/conversations", headers=headers).json()[
            "conversation_id"
        ]
        response = _chat(client, conversation_id, headers)
        body = response.json()
        body["error"]["request_id"] = "-"
        return response.status_code, body, set(response.headers)

    without = run(_settings(None))
    with_reporting = run(_enabled(transport))
    assert without == with_reporting
    assert len(transport.events) == 1


# ----------------------------------------------------- start-up (init phase)


def test_a_failure_while_assembling_the_app_is_reported_without_its_message(
    transport: CapturingTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_store(_: Settings) -> Any:
        raise RuntimeError(f"cannot connect to {DB_URL}")

    monkeypatch.setattr("dask.api.app.build_conversation_store", broken_store)
    settings = _settings()
    assert init_sentry(settings, transport=transport)

    with pytest.raises(RuntimeError):
        create_app(settings)

    (event,) = transport.events
    assert event["tags"] == {"phase": "startup"}
    assert event["exception"]["values"][0]["type"] == "RuntimeError"
    assert event["exception"]["values"][0]["value"] == REDACTED
    assert "LEAK-DBPASSWORD" not in transport.dump()


def test_the_first_assembly_step_is_inside_the_reporting_boundary(
    transport: CapturingTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(_: Settings) -> None:
        raise ValueError(f"retrieval_mode refused {QUESTION}")

    monkeypatch.setattr("dask.api.app.require_assemblable_retrieval_mode", refuse)
    settings = _settings()
    assert init_sentry(settings, transport=transport)
    with pytest.raises(ValueError):
        create_app(settings)
    (event,) = transport.events
    assert event["tags"]["phase"] == "startup"
    assert event["exception"]["values"][-1]["type"] == "ValueError"
    assert QUESTION not in transport.dump()


def test_a_start_failure_that_passes_through_two_layers_is_reported_once(
    transport: CapturingTransport,
) -> None:
    _enabled(transport)
    with pytest.raises(RuntimeError):
        with report_startup_failure():  # create_openai_app
            with report_startup_failure():  # create_app
                raise RuntimeError(f"corpus load failed for {QUESTION}")
    assert len(transport.events) == 1
    assert QUESTION not in transport.dump()


def test_start_up_reporting_flushes_before_the_process_can_exit(
    transport: CapturingTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    _enabled(transport)
    flushed: list[float | None] = []
    monkeypatch.setattr(sentry_sdk, "flush", lambda timeout=None, callback=None: flushed.append(timeout))
    with pytest.raises(ValueError):
        with report_startup_failure():
            raise ValueError("x")
    assert flushed and flushed[0] is not None


def test_a_settings_failure_happens_before_reporting_exists(
    transport: CapturingTransport,
) -> None:
    # Documented limitation (deploy/README.md "Error reporting"): the DSN is one of
    # the settings, so a failure in load_settings cannot be reported.
    with pytest.raises(ValueError):
        load_settings({"DASK_SENTRY_DSN": DSN, "DASK_LOG_LEVEL": "LOUD"})
    assert not sentry_sdk.get_client().dsn
    assert transport.items == []


def test_without_a_dsn_a_startup_failure_is_just_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(_: Settings) -> None:
        raise ValueError("refused")

    monkeypatch.setattr("dask.api.app.require_assemblable_retrieval_mode", refuse)
    with pytest.raises(ValueError, match="refused"):
        create_app(_settings(None))


# ------------------------------------------------------------ the smoke script


def _smoke() -> Any:
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parent.parent / "scripts" / "sentry_smoke.py"
    spec = importlib.util.spec_from_file_location("sentry_smoke", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_smoke_script_dry_run_finds_no_marker(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = _smoke()
    monkeypatch.setattr(smoke, "load_settings", lambda: _settings(None))
    assert smoke.main([]) == 0
    out = capsys.readouterr().out
    assert "ok: 2 events, no marker present" in out
    assert "SMOKE-LEAK" not in out


def test_the_smoke_script_fails_when_a_marker_leaks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = _smoke()
    monkeypatch.setattr(smoke, "load_settings", lambda: _settings(None))
    monkeypatch.setattr("dask.observability.scrub_event", lambda event, hint=None: event)
    assert smoke.main([]) == 1
    assert "LEAK" in capsys.readouterr().err


def test_the_smoke_script_refuses_to_send_from_production(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = _smoke()
    monkeypatch.setattr(
        smoke, "load_settings", lambda: _settings(DSN, environment="production")
    )
    assert smoke.main(["--send"]) == 2
    assert "production" in capsys.readouterr().err
    assert not sentry_sdk.get_client().dsn


def test_the_smoke_script_send_needs_a_dsn(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = _smoke()
    monkeypatch.setattr(smoke, "load_settings", lambda: _settings(None))
    assert smoke.main(["--send"]) == 2
    assert "DASK_SENTRY_DSN" in capsys.readouterr().err


def test_the_smoke_script_send_does_not_claim_delivery(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = _smoke()
    monkeypatch.setattr(smoke, "load_settings", lambda: _settings(DSN))
    # Keep the "send" path off the network: same code, a capturing transport.
    monkeypatch.setattr(
        smoke,
        "init_sentry",
        lambda settings, transport=None: init_sentry(settings, transport=CapturingTransport()),
    )
    assert smoke.main(["--send"]) == 0
    out = capsys.readouterr().out
    assert "NOT verified" in out
    assert "request_id" in out
    # It must not read as a completed delivery.
    for claim in ("sent 2", "delivered", "received", "success"):
        assert claim not in out.lower()
