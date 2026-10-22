"""M10 lightweight chat latency record — `dask.latency` (ADR-020, Proposed).

What is pinned here:

* one `chat latency` record per `POST /api/v1/chat`, and none when the flag is off;
* its `request_id` / `e2e_ms` are the ones the existing `request completed` record and the
  `X-Request-ID` header already carry;
* it holds numbers and fixed words only — no question, answer, document, identifier or key;
* a failure of the instrumentation never changes what the caller gets;
* with the flag off the logs are the ones the application wrote before M10.

Stack: the production wiring with the deterministic stand-ins `test_api_v1` uses.
"""

from __future__ import annotations

import ast
import asyncio
import contextvars
import dataclasses
import json
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request

import dask.latency as latency
from dask.api.errors import install_exception_handlers
from dask.api.middleware import REQUEST_ID_HEADER, RequestCorrelationMiddleware
from dask.composition_root import Settings, load_settings
from dask.errors import FailedComponent, SystemFailure
from dask.latency import RequestLatency, record_chat_outcome
from dask.log import JsonFormatter, configure_logging
from dask.observability import init_sentry

from tests_app.test_api_v1 import (
    PDF_ENTRY,
    FakeChunk,
    ScriptedLLM,
    build_client,
    new_conversation,
    owner,
)
from tests_app.test_observability import CapturingTransport, _reset_sdk, _settings
from tests_app.test_structured_meal_chat import make_client as make_structured_client
from tests_app.test_structured_meal_chat import make_service as make_structured_service
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
BASE_KEYS = {"timestamp", "level", "logger", "message", "request_id", "http_status", "e2e_ms"}
STAGE_KEYS = {"contextualize_ms", "retrieval_ms", "sufficiency_ms", "generation_ms"}
ALLOWED_KEYS = BASE_KEYS | {"chat_outcome"} | STAGE_KEYS
# A grounded first question runs these three stages: no history, so no contextualization call.
RAG_STAGES = {"retrieval_ms", "sufficiency_ms", "generation_ms"}
OUTCOMES = {"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE", "STRUCTURED", "REPLAYED"}


# ----------------------------------------------------------------- helpers


class Capture(logging.Handler):
    """Every `dask.*` record, formatted by the application's own `JsonFormatter`."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.setFormatter(JsonFormatter())
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))

    @property
    def records(self) -> list[dict]:
        return [json.loads(line) for line in self.lines]

    def latency(self) -> list[dict]:
        return [r for r in self.records if r["message"] == latency.MESSAGE]

    def named(self, message: str) -> list[dict]:
        return [r for r in self.records if r["message"] == message]


@pytest.fixture
def capture() -> Capture:
    handler = Capture()
    parent = logging.getLogger("dask")
    parent.addHandler(handler)
    yield handler
    parent.removeHandler(handler)
    # `configure_logging` leaves `dask.latency` at INFO after an enabled app; do not
    # let that leak into other test modules.
    logging.getLogger(latency.LOGGER_NAME).setLevel(logging.NOTSET)


@pytest.fixture
def on(settings: Settings) -> Settings:
    return dataclasses.replace(settings, log_level="INFO", latency_log_enabled=True)


@pytest.fixture
def off(settings: Settings) -> Settings:
    # Same verbosity as `on`, so a record that should not exist would be visible.
    return dataclasses.replace(settings, log_level="INFO")


def post(
    client: TestClient,
    conversation_id: str,
    query: str = "귀사 시간",
    *,
    turn_id: str | None = None,
    who: str | None = None,
):
    return client.post(
        CHAT,
        headers=owner() if who is None else owner(who),
        json={
            "conversation_id": conversation_id,
            "turn_id": turn_id or new_turn_id(),
            "query": query,
        },
    )


def leaks(lines: list[str], canaries: list[str]) -> list[str]:
    return [c for c in canaries if any(c in line for line in lines)]


@pytest.fixture
def _clean_sentry():
    _reset_sdk()
    yield
    _reset_sdk()


# ------------------------------------------------------- unit: the module


def _in_fresh_context(fn) -> None:
    contextvars.copy_context().run(fn)


def test_outcome_is_a_no_op_outside_a_request() -> None:
    record_chat_outcome("GROUNDED_ANSWER")  # nothing opened a record: nothing to fail
    record_chat_outcome(None, replayed=True)


def test_outcomes_are_fixed_words_only() -> None:
    def body() -> None:
        record = RequestLatency.start()
        assert record is not None
        for given, expected in [
            ("GROUNDED_ANSWER", "GROUNDED_ANSWER"),
            ("INSUFFICIENT_EVIDENCE", "INSUFFICIENT_EVIDENCE"),
            ("STRUCTURED_ANSWER", "STRUCTURED"),
        ]:
            record_chat_outcome(given)
            assert record.chat_outcome == expected
        record_chat_outcome("GROUNDED_ANSWER", replayed=True)
        assert record.chat_outcome == "REPLAYED"
        # Anything else is dropped, never echoed: free text cannot become a field.
        for unknown in ["a question", "", None, 7, object()]:
            record_chat_outcome(unknown)
            assert record.chat_outcome is None
        record.close()

    _in_fresh_context(body)


def test_close_detaches_the_record_and_is_idempotent() -> None:
    def body() -> None:
        assert latency._current.get() is None
        record = RequestLatency.start()
        assert latency._current.get() is record
        record.close()
        record.close()
        assert latency._current.get() is None

    _in_fresh_context(body)


@pytest.fixture
def latency_info(capture: Capture) -> None:
    logging.getLogger(latency.LOGGER_NAME).setLevel(logging.INFO)


def test_emit_writes_only_the_allowed_fields(latency_info, capture: Capture) -> None:
    def body() -> None:
        record = RequestLatency.start()
        record.chat_outcome = "GROUNDED_ANSWER"
        record.emit(http_status=200, e2e_ms=12.34567)
        record.close()

    _in_fresh_context(body)
    (line,) = capture.latency()
    assert set(line) - {"timestamp", "level", "logger", "message", "request_id"} == {
        "http_status",
        "e2e_ms",
        "chat_outcome",
    }
    assert line["logger"] == "dask.latency" and line["level"] == "INFO"
    assert line["http_status"] == 200
    assert line["e2e_ms"] == 12.346  # three decimals, like `duration_ms`


def test_an_unset_outcome_is_omitted_not_null(latency_info, capture: Capture) -> None:
    RequestLatency().emit(http_status=404, e2e_ms=1.0)
    (line,) = capture.latency()
    assert "chat_outcome" not in line


def test_emit_swallows_a_logging_failure(monkeypatch) -> None:
    def boom(*args, **kwargs):
        raise RuntimeError("log sink down")

    monkeypatch.setattr(latency._logger, "info", boom)
    RequestLatency().emit(http_status=200, e2e_ms=1.0)  # must not raise


def test_emit_swallows_bad_values() -> None:
    RequestLatency().emit(http_status="not a number", e2e_ms=object())  # type: ignore[arg-type]


def test_start_returns_none_instead_of_raising(monkeypatch) -> None:
    class Broken:
        def set(self, *_):
            raise RuntimeError("context unavailable")

        def get(self, *_):
            raise RuntimeError("context unavailable")

        def reset(self, *_):
            raise RuntimeError("context unavailable")

    monkeypatch.setattr(latency, "_current", Broken())
    assert RequestLatency.start() is None
    record_chat_outcome("GROUNDED_ANSWER")  # must not raise either
    RequestLatency().close()


def test_the_module_uses_only_the_standard_library() -> None:
    tree = ast.parse(Path(latency.__file__).read_text(encoding="utf-8"))
    imported = {
        (alias.name if isinstance(node, ast.Import) else node.module).split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in (node.names if isinstance(node, ast.Import) else [None])
        if not (isinstance(node, ast.ImportFrom) and node.level)
    }
    assert imported <= set(sys.stdlib_module_names), imported - set(sys.stdlib_module_names)


# ----------------------------------------------------------- settings


def test_the_flag_defaults_to_off() -> None:
    assert Settings().latency_log_enabled is False
    assert load_settings({}).latency_log_enabled is False


@pytest.mark.parametrize("raw,expected", [("true", True), ("1", True), ("false", False), ("0", False)])
def test_the_flag_reads_the_environment(raw: str, expected: bool) -> None:
    assert load_settings({"DASK_LATENCY_LOG_ENABLED": raw}).latency_log_enabled is expected


def test_a_malformed_flag_stops_startup() -> None:
    with pytest.raises(ValueError, match="DASK_LATENCY_LOG_ENABLED"):
        load_settings({"DASK_LATENCY_LOG_ENABLED": "yes"})


# ----------------------------------------------- HTTP: success and outcomes


def test_a_grounded_answer_writes_one_record_joined_to_the_request(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations)
    response = post(client, new_conversation(client))
    assert response.status_code == 200 and response.json()["result_type"] == "GROUNDED_ANSWER"

    (record,) = capture.latency()
    assert set(record) == BASE_KEYS | {"chat_outcome"} | RAG_STAGES
    assert record["http_status"] == 200
    assert record["chat_outcome"] == "GROUNDED_ANSWER"
    assert record["logger"] == "dask.latency"
    # Joined by the id the JsonFormatter attaches, the header, and the existing record.
    (completed,) = [
        r for r in capture.named("request completed") if r["http_path"] == CHAT
    ]
    assert record["request_id"] == response.headers[REQUEST_ID_HEADER] == completed["request_id"]
    # Not a second reading of the clock: the very value `request completed` carries.
    assert record["e2e_ms"] == completed["duration_ms"]
    assert isinstance(record["e2e_ms"], float) and record["e2e_ms"] > 0


def test_insufficient_evidence_is_a_200_outcome_not_a_failure(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations, entries=())
    post(client, new_conversation(client))
    (record,) = capture.latency()
    assert record["http_status"] == 200
    assert record["chat_outcome"] == "INSUFFICIENT_EVIDENCE"


def test_a_replayed_turn_is_marked_replayed(on, conversations, capture: Capture) -> None:
    client = build_client(on, conversations)
    cid = new_conversation(client)
    turn_id = new_turn_id()
    first = post(client, cid, turn_id=turn_id)
    again = post(client, cid, turn_id=turn_id)
    assert first.json() == again.json()
    outcomes = [r["chat_outcome"] for r in capture.latency()]
    assert outcomes == ["GROUNDED_ANSWER", "REPLAYED"]


def test_a_structured_answer_is_marked_structured(
    on, conversations, tmp_path, capture: Capture
) -> None:
    service, _ = make_structured_service(tmp_path)
    client = make_structured_client(on, conversations, service)
    response = post(client, new_conversation(client), "오늘 급식 알려줘")
    assert response.json()["result_type"] == "STRUCTURED_ANSWER"
    (record,) = capture.latency()
    assert record["chat_outcome"] == "STRUCTURED"
    assert client.llm.calls == 0  # nothing about the record involved a model call


# ------------------------------------------------------- HTTP: failures


def test_a_rejected_request_still_gets_a_record_without_an_outcome(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations)
    cid = new_conversation(client)
    unknown = post(client, "conv_" + "0" * 32)
    foreign = post(client, cid, who="owner_456")
    no_owner = client.post(
        CHAT, json={"conversation_id": cid, "turn_id": new_turn_id(), "query": "귀사 시간"}
    )
    assert [unknown.status_code, foreign.status_code, no_owner.status_code] == [404, 403, 400]
    records = capture.latency()
    assert [r["http_status"] for r in records] == [404, 403, 400]
    assert all("chat_outcome" not in r for r in records)
    assert [r["request_id"] for r in records] == [
        r.headers[REQUEST_ID_HEADER] for r in (unknown, foreign, no_owner)
    ]


def test_a_provider_failure_is_a_500_record_without_an_outcome(
    on, conversations, capture: Capture
) -> None:
    class Failing(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            raise SystemFailure(FailedComponent.LLM, "CANARY-PROVIDER-ERROR")

    client = build_client(on, conversations, llm=Failing())
    response = post(client, new_conversation(client))
    assert response.status_code == 500
    (record,) = capture.latency()
    assert record["http_status"] == 500
    assert "chat_outcome" not in record
    assert record["request_id"] == response.headers[REQUEST_ID_HEADER]
    assert record["e2e_ms"] > 0
    assert "CANARY-PROVIDER-ERROR" not in json.dumps(record)


def test_an_unhandled_exception_is_recorded_with_the_id_of_request_failed(
    capture: Capture,
) -> None:
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware, latency_enabled=True)
    install_exception_handlers(app)

    @app.post(CHAT)
    async def _boom() -> None:
        raise RuntimeError("CANARY-UNHANDLED")

    logging.getLogger(latency.LOGGER_NAME).setLevel(logging.INFO)
    response = TestClient(app, raise_server_exceptions=False).post(CHAT)
    assert response.status_code == 500

    (record,) = capture.latency()
    (failed,) = capture.named("request failed")
    assert record["http_status"] == 500 and "chat_outcome" not in record
    assert record["request_id"] == failed["request_id"] == response.headers[REQUEST_ID_HEADER]
    assert record["e2e_ms"] == failed["duration_ms"]
    assert "CANARY-UNHANDLED" not in json.dumps(record)


def test_a_cancelled_request_writes_no_record_and_releases_the_context(
    capture: Capture,
) -> None:
    # Task cancellation is a BaseException: the middleware catches `Exception` only, so
    # neither `request completed` nor `request failed` exists for it, and the latency
    # record follows suit. What must still hold is that nothing leaks into the next
    # request on the same task context, and that the cancellation is not swallowed.
    middleware = RequestCorrelationMiddleware(app=None, latency_enabled=True)  # type: ignore[arg-type]
    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": CHAT,
            "headers": [],
            "query_string": b"",
            "scheme": "http",
            "server": ("testserver", 80),
        }
    )
    opened_during_call: list[bool] = []

    async def call_next(_: Request):
        opened_during_call.append(latency._current.get() is not None)
        raise asyncio.CancelledError

    async def main() -> None:
        logging.getLogger(latency.LOGGER_NAME).setLevel(logging.INFO)
        with pytest.raises(asyncio.CancelledError):
            await middleware.dispatch(request, call_next)
        assert latency._current.get() is None  # released by `finally`

    asyncio.run(main())
    assert opened_during_call == [True]
    assert capture.latency() == []
    assert capture.named("request completed") == [] and capture.named("request failed") == []


# ------------------------------------------------------ HTTP: scope


def test_only_chat_requests_are_recorded(on, conversations, capture: Capture) -> None:
    client = build_client(on, conversations)
    cid = new_conversation(client)
    client.get("/health")
    client.get(f"/api/v1/conversations/{cid}", headers=owner())
    client.get(f"/api/v1/conversations/{cid}/messages", headers=owner())
    assert client.get(CHAT, headers=owner()).status_code == 405  # a GET is not a chat turn
    assert capture.latency() == []
    # ...while the request log still covers them, so the scope is the flag's, not the logger's.
    assert len(capture.named("request completed")) >= 4


def test_concurrent_requests_each_get_their_own_record(
    on, conversations, capture: Capture
) -> None:
    # 60 conversations and 60 chats would trip the public rate limit.
    unthrottled = dataclasses.replace(on, public_rate_limit_requests=10_000)
    client = build_client(unthrottled, conversations)
    n = 60
    with client:  # one event loop, as in a single-worker server
        cases = []
        for i in range(n):
            cid = new_conversation(client)
            turn_id = new_turn_id()
            if i % 2:  # an already completed turn: this request will be a replay
                assert post(client, cid, turn_id=turn_id).status_code == 200
            cases.append((cid, turn_id, "REPLAYED" if i % 2 else "GROUNDED_ANSWER"))
        capture.lines.clear()

        def run(case):
            cid, turn_id, expected = case
            response = post(client, cid, turn_id=turn_id)
            return response.status_code, response.headers[REQUEST_ID_HEADER], expected

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(run, cases))

    assert all(status == 200 for status, _, _ in results)
    records = capture.latency()
    assert len(records) == n
    assert len({r["request_id"] for r in records}) == n
    by_id = {r["request_id"]: r for r in records}
    assert set(by_id) == {request_id for _, request_id, _ in results}
    # No record picked up another request's outcome through the shared ContextVar.
    for _, request_id, expected in results:
        assert by_id[request_id]["chat_outcome"] == expected
    assert {r["chat_outcome"] for r in records} == {"GROUNDED_ANSWER", "REPLAYED"}


# ------------------------------------------------------------- privacy


def test_no_question_answer_document_identifier_or_key_reaches_the_record(
    on, conversations, monkeypatch, capture: Capture
) -> None:
    canaries = {
        "question": "CANARY-QUESTION-7f3a",
        "answer": "CANARY-ANSWER-91b2",
        "owner": "CANARY-OWNER-55e1",
        "title": "CANARY-TITLE-aa10",
        "document": "CANARY-DOCUMENT-3c44",
        "key": "sk-CANARY-KEY-0d9e",
        "error": "CANARY-ERROR-b7c8",
    }
    monkeypatch.setenv("OPENAI_API_KEY", canaries["key"])
    chunk, meta = PDF_ENTRY
    entry = (
        FakeChunk(chunk.chunk_id, chunk.document_id, f"{canaries['document']} 생활관 귀사 시간은 오후 10시이다"),
        {**meta, "source": dataclasses.replace(meta["source"], title=canaries["title"])},
    )

    class Failing(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            raise SystemFailure(FailedComponent.LLM, canaries["error"])

    ids: list[str] = []
    for llm in (ScriptedLLM(f"{canaries['answer']} 귀사 시간은 오후 10시입니다."), Failing()):
        client = build_client(on, conversations, entries=(entry,), llm=llm)
        cid = new_conversation(client, canaries["owner"])
        turn_id = new_turn_id()
        response = post(
            client, cid, f"귀사 시간 {canaries['question']}", turn_id=turn_id, who=canaries["owner"]
        )
        ids += [cid, turn_id]
    # Replay as well: the stored answer is returned, and it is the riskiest text to log.
    post(client, cid, f"귀사 시간 {canaries['question']}", turn_id=turn_id, who=canaries["owner"])

    lines = [line for line in capture.lines if json.loads(line)["message"] == latency.MESSAGE]
    assert len(lines) == 3
    assert leaks(lines, [*canaries.values(), *ids]) == []
    for record in map(json.loads, lines):
        assert set(record) <= ALLOWED_KEYS
        # Stage values are numbers, never text.
        assert all(isinstance(record[k], float) for k in STAGE_KEYS & set(record))
        assert record.get("chat_outcome", "GROUNDED_ANSWER") in OUTCOMES
    # The detector is not vacuous: it does see a canary in a tampered line.
    tampered = json.loads(lines[0]) | {"query": canaries["question"]}
    assert leaks([json.dumps(tampered)], list(canaries.values())) == [canaries["question"]]


# ------------------------------------------------- failure isolation


def _chat_body(settings: Settings, conversations, capture: Capture | None = None) -> dict:
    client = build_client(settings, conversations)
    response = post(client, new_conversation(client), turn_id="turn_fixed_for_comparison")
    assert response.status_code == 200 and REQUEST_ID_HEADER in response.headers
    body = response.json()
    body.pop("conversation_id")
    return body


def test_a_failing_log_sink_does_not_change_the_response(
    on, off, conversations, monkeypatch, capture: Capture
) -> None:
    expected = _chat_body(off, conversations)

    def boom(*args, **kwargs):
        raise RuntimeError("log sink down")

    monkeypatch.setattr(latency._logger, "info", boom)
    assert _chat_body(on, conversations) == expected
    # The rest of the request log is unaffected.
    assert capture.named("request completed")


def test_an_unusable_context_does_not_change_the_response(
    on, off, conversations, monkeypatch, capture: Capture
) -> None:
    expected = _chat_body(off, conversations)

    class Broken:
        def set(self, *_):
            raise RuntimeError("context unavailable")

        def get(self, *_):
            raise RuntimeError("context unavailable")

        def reset(self, *_):
            raise RuntimeError("context unavailable")

    monkeypatch.setattr(latency, "_current", Broken())
    assert _chat_body(on, conversations) == expected
    assert capture.latency() == []  # no record, but the request was served


# ----------------------------------------------------------- default OFF


def _scenario(settings: Settings, conversations) -> None:
    client = build_client(settings, conversations)
    cid = new_conversation(client)
    turn_id = new_turn_id()
    post(client, cid, turn_id=turn_id)
    post(client, cid, turn_id=turn_id)  # replay
    post(client, "conv_" + "0" * 32)  # 404
    client.get("/health")


def _shape(capture: Capture) -> list[tuple[str, str, str, tuple[str, ...]]]:
    return [
        (r["logger"], r["level"], r["message"], tuple(sorted(r)))
        for r in capture.records
        if r["logger"] != latency.LOGGER_NAME
    ]


def test_the_default_is_off_and_the_logs_equal_the_enabled_logs_minus_one_logger(
    on, off, conversations, capture: Capture
) -> None:
    assert Settings().latency_log_enabled is False
    _scenario(off, conversations)
    off_shape = _shape(capture)
    assert not [r for r in capture.records if r["logger"] == latency.LOGGER_NAME]
    assert logging.getLogger(latency.LOGGER_NAME).level == logging.NOTSET

    capture.lines.clear()
    _scenario(on, conversations)
    assert _shape(capture) == off_shape  # the existing records are untouched by the flag
    assert len(capture.latency()) == 3  # two chat turns + one 404; health is not a chat


def test_off_never_opens_a_record(off, conversations, monkeypatch) -> None:
    opened = []
    monkeypatch.setattr(RequestLatency, "start", classmethod(lambda cls: opened.append(1)))
    client = build_client(off, conversations)
    assert post(client, new_conversation(client)).status_code == 200
    assert opened == []


def test_a_bare_middleware_is_off(capture: Capture) -> None:
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)  # no flag, as every earlier caller wrote it
    install_exception_handlers(app)

    @app.post(CHAT)
    async def _ok() -> dict:
        return {}

    logging.getLogger(latency.LOGGER_NAME).setLevel(logging.INFO)
    assert TestClient(app).post(CHAT).status_code == 200
    assert capture.latency() == []


# ------------------------------------------------- the logger is separate


def _stderr_records(capsys) -> list[dict]:
    return [json.loads(line) for line in capsys.readouterr().err.splitlines() if line.startswith("{")]


def test_the_latency_logger_is_held_at_info_whatever_the_root_level(
    settings, conversations, capsys, capture: Capture
) -> None:
    # `settings` is log_level=WARNING: `request completed` (INFO) is not written, the
    # latency record — managed on its own logger — still is.
    enabled = dataclasses.replace(settings, latency_log_enabled=True)
    client = build_client(enabled, conversations)
    capsys.readouterr()
    post(client, new_conversation(client))
    records = _stderr_records(capsys)
    assert [r["message"] for r in records] == ["chat latency"]
    assert records[0]["request_id"] and records[0]["logger"] == "dask.latency"

    quiet = build_client(settings, conversations)  # flag off, same root level
    capsys.readouterr()
    post(quiet, new_conversation(quiet))
    assert _stderr_records(capsys) == []


def test_reconfiguring_with_the_flag_off_restores_inheritance() -> None:
    configure_logging(level="WARNING", latency_enabled=True)
    assert logging.getLogger(latency.LOGGER_NAME).level == logging.INFO
    configure_logging(level="WARNING")
    assert logging.getLogger(latency.LOGGER_NAME).level == logging.NOTSET


# ----------------------------------------------------------------- Sentry


def test_the_record_creates_no_sentry_event_breadcrumb_or_session(
    settings, conversations, _clean_sentry, capture: Capture
) -> None:
    transport = CapturingTransport()
    sentry_settings = dataclasses.replace(
        _settings(), latency_log_enabled=True, log_level="INFO"
    )
    assert init_sentry(sentry_settings, transport=transport)
    client = build_client(sentry_settings, conversations)
    post(client, new_conversation(client))
    post(client, new_conversation(client), "zzzz")
    assert len(capture.latency()) == 2
    # A chat request that succeeds is not an error report: the new INFO record
    # adds nothing to what Sentry sends (ADR-018: errors only, no breadcrumbs).
    assert transport.items == []
    assert sentry_settings.log_level == "INFO"


def test_a_failing_chat_reports_the_same_event_with_or_without_the_record(
    settings, conversations, _clean_sentry, capture: Capture
) -> None:
    class Failing(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            raise SystemFailure(FailedComponent.LLM, "provider timeout")

    shapes = []
    for enabled in (False, True):
        _reset_sdk()
        transport = CapturingTransport()
        cfg = dataclasses.replace(_settings(), latency_log_enabled=enabled, log_level="INFO")
        assert init_sentry(cfg, transport=transport)
        client = build_client(cfg, conversations, llm=Failing())
        assert post(client, new_conversation(client)).status_code == 500
        (event,) = transport.events
        # The INFO record is neither a breadcrumb nor a log item on the event, and its
        # text appears nowhere in what would be sent.
        assert not event.get("breadcrumbs", {}).get("values")
        assert "chat latency" not in transport.wire()
        shapes.append(
            (
                sorted(event),
                sorted(event["tags"]),
                [i for i, _ in transport.items],
                event["exception"]["values"][0]["type"],
            )
        )
    assert shapes[0] == shapes[1]  # same event shape, same tag keys, same envelope items
    assert len(capture.latency()) == 1  # and the record did exist in the enabled run


# =============================================================== stage timing (M10-L2)
#
# `build_stack` hands the pipeline timed stand-ins only when the flag is on. The
# clock these tests drive is the one `dask.latency` reads, so the numbers are exact.


class FakeClock:
    """Replaces `dask.latency.time`: only provider calls move it, by a scripted amount."""

    def __init__(self) -> None:
        self.now = 1000.0

    def perf_counter(self) -> float:
        return self.now


class ClockedLLM(ScriptedLLM):
    """A scripted provider whose calls take a fixed, different time per stage."""

    CONTEXTUALIZE_S = 0.25
    GENERATE_S = 0.5

    def __init__(self, clock: FakeClock, **kwargs) -> None:
        super().__init__(**kwargs)
        self.clock = clock

    def generate(self, prompt: str) -> str:
        from tests_app.test_api_v1 import CONTEXTUALIZATION_PROMPT_PREFIX

        self.clock.now += (
            self.CONTEXTUALIZE_S
            if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX)
            else self.GENERATE_S
        )
        return super().generate(prompt)


@pytest.fixture
def clock(monkeypatch) -> FakeClock:
    fake = FakeClock()
    monkeypatch.setattr(latency, "time", fake)
    return fake


def _two_turns(client: TestClient, query_2: str = "그럼 몇 시야?") -> None:
    cid = new_conversation(client)
    assert post(client, cid).status_code == 200
    assert post(client, cid, query_2).status_code == 200


def test_a_first_question_records_retrieval_sufficiency_and_generation_only(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations)
    post(client, new_conversation(client))
    (record,) = capture.latency()
    assert STAGE_KEYS & set(record) == RAG_STAGES  # no history: no contextualization call
    assert all(isinstance(record[k], float) and record[k] >= 0 for k in RAG_STAGES)


def test_a_follow_up_adds_contextualize_ms_without_double_counting(
    on, conversations, clock: FakeClock, capture: Capture
) -> None:
    llm = ClockedLLM(clock, contextualized="귀사 시간")
    client = build_client(on, conversations, llm=llm)
    _two_turns(client)
    first, second = capture.latency()
    assert STAGE_KEYS & set(first) == RAG_STAGES
    assert STAGE_KEYS & set(second) == STAGE_KEYS
    # Each stage is its own provider call: 0.25 s and 0.5 s, not 0.75 s each. Retrieval and
    # sufficiency make no provider call, so on this clock they take no time at all.
    assert second["contextualize_ms"] == 250.0
    assert second["generation_ms"] == 500.0
    assert first["generation_ms"] == 500.0 and "contextualize_ms" not in first
    assert second["retrieval_ms"] == second["sufficiency_ms"] == 0.0


def test_insufficient_evidence_records_no_generation_time(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations, entries=())
    post(client, new_conversation(client))
    (record,) = capture.latency()
    assert STAGE_KEYS & set(record) == {"retrieval_ms", "sufficiency_ms"}
    assert record["chat_outcome"] == "INSUFFICIENT_EVIDENCE"
    assert client.llm.calls == 0  # N/A because the provider was never called


def test_structured_and_replayed_requests_record_no_stage(
    on, conversations, tmp_path, capture: Capture
) -> None:
    service, _ = make_structured_service(tmp_path)
    client = make_structured_client(on, conversations, service)
    cid = new_conversation(client)
    turn_id = new_turn_id()
    post(client, cid, "오늘 급식 알려줘", turn_id=turn_id)  # structured
    post(client, cid, "오늘 급식 알려줘", turn_id=turn_id)  # replay of it
    post(client, cid, "귀사 시간")  # a RAG question in the same conversation
    structured, replayed, rag = capture.latency()
    assert (structured["chat_outcome"], replayed["chat_outcome"]) == ("STRUCTURED", "REPLAYED")
    assert not STAGE_KEYS & set(structured) and not STAGE_KEYS & set(replayed)
    assert RAG_STAGES <= set(rag)  # a RAG question after them still records its own stages


def test_a_replay_of_a_rag_turn_records_no_stage(on, conversations, capture: Capture) -> None:
    client = build_client(on, conversations)
    cid, turn_id = new_conversation(client), new_turn_id()
    post(client, cid, turn_id=turn_id)
    post(client, cid, turn_id=turn_id)
    first, replay = capture.latency()
    assert RAG_STAGES <= set(first) and replay["chat_outcome"] == "REPLAYED"
    assert not STAGE_KEYS & set(replay)


def test_a_rejected_request_records_no_stage(on, conversations, capture: Capture) -> None:
    client = build_client(on, conversations)
    post(client, "conv_" + "0" * 32)
    (record,) = capture.latency()
    assert record["http_status"] == 404 and not STAGE_KEYS & set(record)


def test_a_generation_failure_keeps_the_stages_that_ran(
    on, conversations, capture: Capture
) -> None:
    class Failing(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            raise SystemFailure(FailedComponent.LLM, "CANARY-STAGE-ERROR")

    client = build_client(on, conversations, llm=Failing())
    response = post(client, new_conversation(client))
    assert response.status_code == 500
    (record,) = capture.latency()
    # Retrieval and sufficiency completed; the generation call ran and failed, so it has
    # a time (until the failure) but the request has no outcome and a 5xx status.
    assert STAGE_KEYS & set(record) == RAG_STAGES
    assert record["http_status"] == 500 and "chat_outcome" not in record
    assert "CANARY-STAGE-ERROR" not in json.dumps(record)
    assert "contextualize_ms" not in record


def test_a_contextualization_failure_stops_before_retrieval(
    on, conversations, capture: Capture
) -> None:
    class FailsOnFollowUp(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            from tests_app.test_api_v1 import CONTEXTUALIZATION_PROMPT_PREFIX

            if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX):
                raise SystemFailure(FailedComponent.LLM, "CANARY-CONTEXT-ERROR")
            return super().generate(prompt)

    client = build_client(on, conversations, llm=FailsOnFollowUp())
    cid = new_conversation(client)
    assert post(client, cid).status_code == 200
    assert post(client, cid, "그럼 몇 시야?").status_code == 500
    _, failed = capture.latency()
    assert STAGE_KEYS & set(failed) == {"contextualize_ms"}
    assert "CANARY-CONTEXT-ERROR" not in json.dumps(failed)


def test_stage_times_fit_inside_e2e(on, conversations, capture: Capture) -> None:
    client = build_client(on, conversations, llm=ScriptedLLM(contextualized="귀사 시간"))
    _two_turns(client)
    for record in capture.latency():
        assert sum(record[k] for k in STAGE_KEYS & set(record)) <= record["e2e_ms"]


def test_concurrent_requests_keep_their_own_stages(
    on, conversations, capture: Capture
) -> None:
    unthrottled = dataclasses.replace(on, public_rate_limit_requests=10_000)
    client = build_client(unthrottled, conversations)
    n = 60
    with client:
        cases = []
        for i in range(n):
            cid, turn_id = new_conversation(client), new_turn_id()
            if i % 2:
                assert post(client, cid, turn_id=turn_id).status_code == 200
            cases.append((cid, turn_id, bool(i % 2)))
        capture.lines.clear()

        def run(case):
            cid, turn_id, replay = case
            response = post(client, cid, turn_id=turn_id)
            return response.headers[REQUEST_ID_HEADER], replay

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(run, cases))

    by_id = {r["request_id"]: r for r in capture.latency()}
    assert len(by_id) == n
    for request_id, replay in results:
        stages = STAGE_KEYS & set(by_id[request_id])
        # A replay ran nothing; a fresh turn ran all three. Nobody got another's stages.
        assert stages == (set() if replay else RAG_STAGES)


def test_stage_values_are_numbers_only_in_every_record(
    on, conversations, capture: Capture
) -> None:
    client = build_client(on, conversations, llm=ScriptedLLM(contextualized="귀사 시간"))
    _two_turns(client)
    for record in capture.latency():
        assert set(record) <= ALLOWED_KEYS
        assert all(isinstance(record[k], float) for k in STAGE_KEYS & set(record))


# ------------------------------------------------ wiring: what the pipeline holds


def _stack(settings: Settings):
    from dask.composition_root.wiring import build_stack
    from tests_app.test_api_v1 import HashEmbedding
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    index = InMemoryExactSearchIndex()
    stack = build_stack(settings, embedding=HashEmbedding(), search_index=index, llm=ScriptedLLM())
    chunk, meta = PDF_ENTRY
    index.index([chunk], HashEmbedding().embed_documents([chunk.content]), [meta])
    index.mark_ready()
    return stack


def test_off_hands_the_pipeline_the_stacks_own_objects(off) -> None:
    stack = _stack(off)
    pipeline = stack.pipeline
    # Exactly the composition `test_runtime_composition` pins: nothing wrapped.
    assert pipeline._retrieval is stack.retrieval
    assert pipeline._sufficiency is stack.sufficiency
    assert pipeline._generation is stack.generation
    assert type(pipeline._contextualizer).__name__ == "QueryContextualizer"
    assert type(pipeline._contextualizer._llm) is ScriptedLLM


def test_on_keeps_the_stacks_fields_real_and_wraps_only_the_pipelines_copies(on) -> None:
    from dask.ai.generation.service import GenerationService
    from dask.ai.retrieval.service import RetrievalService

    stack = _stack(on)
    # What benchmarks and `test_wiring` inspect is untouched.
    assert type(stack.retrieval) is RetrievalService
    assert type(stack.generation) is GenerationService
    assert type(stack.generation._llm) is ScriptedLLM
    pipeline = stack.pipeline
    assert pipeline._retrieval is not stack.retrieval
    assert type(pipeline._generation) is GenerationService  # a real service over a timed provider
    assert type(pipeline._generation._llm) is not ScriptedLLM
    # Attributes still read through to the real objects.
    assert pipeline._retrieval.mode == stack.retrieval.mode
    assert pipeline._generation._llm is not pipeline._contextualizer._llm  # one wrapper per stage


def test_the_pipeline_returns_the_same_result_with_or_without_stage_timing(on, off) -> None:
    from dask.ai.input import AIInput

    results = [_stack(s).pipeline.answer_question(AIInput(original_query="귀사 시간")) for s in (off, on)]
    assert results[0] == results[1]


# ----------------------------------------------------- timed_stage, unit


def test_timed_stage_passes_values_exceptions_and_attributes_through(latency_info, capture: Capture) -> None:
    class Target:
        mode = "DENSE"

        def work(self, x, *, y=0):
            if x < 0:
                raise KeyError("boom")
            return {"x": x, "y": y}

        def other(self):
            return "untimed"

    proxy = latency.timed_stage(Target(), "work", "retrieval_ms")
    assert proxy.mode == "DENSE" and proxy.other() == "untimed"
    # Outside a request: delegates, records nothing.
    assert proxy.work(1, y=2) == {"x": 1, "y": 2}

    def body() -> None:
        record = RequestLatency.start()
        assert proxy.work(3) == {"x": 3, "y": 0}
        proxy.work(4)
        with pytest.raises(KeyError):
            proxy.work(-1)  # the target's own exception, unchanged
        proxy.other()  # not the timed method
        assert set(record.stages) == {"retrieval_ms"}  # repeated calls add up under one key
        record.close()

    _in_fresh_context(body)


def test_timed_stage_refuses_an_unknown_stage() -> None:
    with pytest.raises(ValueError):
        latency.timed_stage(object(), "x", "question_text")


def test_an_unknown_stage_key_is_dropped_by_the_record() -> None:
    record = RequestLatency()
    record.add_stage("anything", 1.0)
    record.add_stage("generation_ms", 2.0)
    assert record.stages == {"generation_ms": 2.0}


def test_timed_does_not_swallow_what_passes_through_it() -> None:
    def body() -> None:
        RequestLatency.start()
        with pytest.raises(asyncio.CancelledError):
            with latency.timed("generation_ms"):
                raise asyncio.CancelledError
        assert "generation_ms" in latency._current.get().stages
        latency._current.get().close()

    _in_fresh_context(body)


# ------------------------------------------- stage instrumentation failures


def test_a_failing_clock_in_the_stage_timers_does_not_change_the_response(
    on, off, conversations, monkeypatch, capture: Capture
) -> None:
    expected = _chat_body(off, conversations)

    class BrokenClock:
        def perf_counter(self) -> float:
            raise RuntimeError("clock unavailable")

    monkeypatch.setattr(latency, "time", BrokenClock())
    assert _chat_body(on, conversations) == expected
    # The request's own clock (the middleware's) is a different module and still works.
    (record,) = capture.latency()
    assert record["http_status"] == 200 and record["e2e_ms"] > 0
    assert not STAGE_KEYS & set(record)


def test_a_failing_stage_record_does_not_change_the_response(
    on, off, conversations, monkeypatch
) -> None:
    expected = _chat_body(off, conversations)

    def boom(self, key, elapsed_ms):
        raise RuntimeError("record unavailable")

    monkeypatch.setattr(RequestLatency, "add_stage", boom)
    assert _chat_body(on, conversations) == expected
