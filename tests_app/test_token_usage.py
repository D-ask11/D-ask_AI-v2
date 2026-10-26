"""M11-2 token usage collection — `dask.usage`, `openai_usage`, wiring (ADR-021, Proposed).

What is pinned here:

* the provider adapter reports `usage.input_tokens`, `usage.output_tokens` and
  `usage.input_tokens_details.cached_tokens` — checked against the installed SDK's own
  models, not only stand-ins — and `LLMPort.generate -> str` does not move;
* unknown is not zero: a call with no response, a response without usable counts, and a
  response with counts are three different recorded states, and token fields exist only
  for the last;
* a response that arrived and then failed (truncated, refused) is still counted;
* the slot (`ContextVar`) is isolated: nested calls, exceptions and concurrent requests
  never see one another's counts;
* instrumentation never changes what the caller gets — the result, the exception, the
  HTTP status;
* the log record holds numbers and fixed words only, and with the flag off nothing is
  installed.

No test calls the OpenAI API: the client is always a stand-in.
"""

from __future__ import annotations

import ast
import dataclasses
import json
import logging
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import dask.latency as latency
import dask.usage as usage_module
from dask.composition_root import Settings, load_settings
from dask.composition_root.wiring import build_stack
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM
from dask.infrastructure.llm.openai_usage import extract_usage
from dask.latency import _TimedStage
from dask.log import JsonFormatter, configure_logging
from dask.usage import (
    CallOutcome,
    LoggingUsageSink,
    TokenUsage,
    UsagePurpose,
    UsageRecord,
    UsageRecordingLLM,
    UsageSink,
    UsageStatus,
    capture_usage,
    report_usage,
)
from tests_app.test_api_v1 import (
    CONTEXTUALIZATION_PROMPT_PREFIX,
    PDF_ENTRY,
    HashEmbedding,
    ScriptedLLM,
    build_client,
    new_conversation,
    owner,
)
from tests_app.test_openai_adapter import StubClient, message, text_part
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
BASE_KEYS = {"timestamp", "level", "logger", "message", "request_id"}
USAGE_KEYS = {
    "call_id",
    "purpose",
    "model",
    "outcome",
    "usage_status",
    "input_tokens",
    "output_tokens",
    "cached_tokens",
}
TOKEN_KEYS = {"input_tokens", "output_tokens", "cached_tokens"}


# ----------------------------------------------------------------- helpers


class ListSink:
    def __init__(self) -> None:
        self.records: list[UsageRecord] = []
        self._lock = threading.Lock()

    def record(self, record: UsageRecord) -> None:
        with self._lock:
            self.records.append(record)


def usage_obj(input_tokens=100, output_tokens=20, cached_tokens: int | None = 40):
    details = None if cached_tokens is None else SimpleNamespace(cached_tokens=cached_tokens)
    return SimpleNamespace(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=None,
        input_tokens_details=details,
    )


def response_with(usage, *parts, **kwargs):
    response = message(*(parts or (text_part("완성"),)), **kwargs)
    response.usage = usage
    return response


def openai_llm(response=None, error: Exception | None = None, **overrides):
    client = StubClient(response if response is not None else response_with(usage_obj()), error)
    settings = {
        "model": "some-openai-model",
        "max_output_tokens": 1024,
        "timeout_seconds": 30.0,
        **overrides,
    }
    return OpenAIResponsesLLM(client=client, **settings)


def recorded(llm, purpose=UsagePurpose.GENERATION) -> tuple[UsageRecordingLLM, ListSink]:
    sink = ListSink()
    return UsageRecordingLLM(llm, purpose, sink), sink


def one(sink: ListSink) -> UsageRecord:
    assert len(sink.records) == 1, sink.records
    return sink.records[0]


# ------------------------------------------------------ extract_usage (unit)


def test_a_complete_usage_is_read() -> None:
    assert extract_usage(SimpleNamespace(usage=usage_obj(100, 20, 40))) == TokenUsage(100, 20, 40)


def test_cached_tokens_of_zero_is_zero_not_unknown() -> None:
    assert extract_usage(SimpleNamespace(usage=usage_obj(100, 20, 0))).cached_tokens == 0


def test_missing_cached_details_leave_cached_unknown_but_keep_the_pair() -> None:
    assert extract_usage(SimpleNamespace(usage=usage_obj(100, 20, None))) == TokenUsage(
        100, 20, None
    )


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(),  # no `usage` attribute
        SimpleNamespace(usage=None),  # `Response.usage` is Optional in the SDK
        SimpleNamespace(usage="120 tokens"),
        SimpleNamespace(usage=SimpleNamespace(output_tokens=5)),  # only half the pair
        SimpleNamespace(usage=SimpleNamespace(input_tokens=5)),
        SimpleNamespace(usage=usage_obj(-1, 5)),
        SimpleNamespace(usage=usage_obj(5, -1)),
        SimpleNamespace(usage=usage_obj(True, 5)),  # a bool is not a count
        SimpleNamespace(usage=usage_obj(5, False)),
        SimpleNamespace(usage=usage_obj("100", 5)),
        SimpleNamespace(usage=usage_obj(1.5, 5)),
        SimpleNamespace(usage=usage_obj(None, None)),
        None,
    ],
)
def test_unusable_usage_is_unknown_never_zero(response) -> None:
    assert extract_usage(response) is None


def test_a_usage_that_raises_on_access_is_unknown() -> None:
    class Exploding:
        @property
        def usage(self):
            raise RuntimeError("boom")

    assert extract_usage(Exploding()) is None


@pytest.mark.parametrize("cached", [-1, True, "40", 40.0, None, 101])
def test_a_bad_cached_count_drops_only_the_cached_field(cached) -> None:
    got = extract_usage(SimpleNamespace(usage=usage_obj(100, 20, cached)))
    assert got == TokenUsage(100, 20, None)  # 101 > 100: a subset cannot exceed its whole


def test_cached_details_that_raise_drop_only_the_cached_field() -> None:
    class Usage:
        input_tokens = 100
        output_tokens = 20

        @property
        def input_tokens_details(self):
            raise RuntimeError("boom")

    assert extract_usage(SimpleNamespace(usage=Usage())) == TokenUsage(100, 20, None)


# ----------------------------------------- the installed SDK's own models


def sdk_response(usage, *, status: str = "completed", incomplete_reason: str | None = None):
    responses = pytest.importorskip(
        "openai.types.responses", reason="the generation-openai extra is not installed"
    )
    from openai.types.responses.response import IncompleteDetails

    output = responses.ResponseOutputMessage(
        id="msg_1",
        type="message",
        role="assistant",
        status="completed",
        content=[responses.ResponseOutputText(type="output_text", text="완성", annotations=[])],
    )
    return responses.Response(
        id="resp_1",
        created_at=0.0,
        model="some-openai-model",
        object="response",
        output=[output],
        parallel_tool_calls=False,
        tool_choice="auto",
        tools=[],
        status=status,
        incomplete_details=(
            None if incomplete_reason is None else IncompleteDetails(reason=incomplete_reason)
        ),
        usage=usage,
    )


def sdk_usage(input_tokens=120, output_tokens=30, cached_tokens=50):
    from openai.types.responses.response_usage import (
        InputTokensDetails,
        OutputTokensDetails,
        ResponseUsage,
    )

    # `cache_write_tokens` is required by newer SDKs and absent from older ones the
    # `openai>=2.9,<3` range allows; build only what the installed model declares.
    details = {"cached_tokens": cached_tokens}
    if "cache_write_tokens" in InputTokensDetails.model_fields:
        details["cache_write_tokens"] = 0
    return ResponseUsage(
        input_tokens=input_tokens,
        input_tokens_details=InputTokensDetails(**details),
        output_tokens=output_tokens,
        output_tokens_details=OutputTokensDetails(reasoning_tokens=0),
        total_tokens=input_tokens + output_tokens,
    )


def test_the_sdk_still_names_the_fields_we_read() -> None:
    # If a future SDK renames one, this fails here instead of every call quietly
    # becoming UNAVAILABLE in production.
    pytest.importorskip("openai")
    from openai.types.responses import Response
    from openai.types.responses.response_usage import InputTokensDetails, ResponseUsage

    assert {"input_tokens", "output_tokens", "input_tokens_details"} <= set(
        ResponseUsage.model_fields
    )
    assert "cached_tokens" in InputTokensDetails.model_fields
    assert "usage" in Response.model_fields


def test_a_real_sdk_response_is_read() -> None:
    assert extract_usage(sdk_response(sdk_usage(120, 30, 50))) == TokenUsage(120, 30, 50)


def test_a_real_sdk_response_without_usage_is_unknown() -> None:
    assert sdk_response(None).usage is None
    assert extract_usage(sdk_response(None)) is None


def test_a_real_sdk_response_flows_through_the_adapter_and_the_wrapper() -> None:
    llm, sink = recorded(openai_llm(sdk_response(sdk_usage(120, 30, 50))))
    assert llm.generate("프롬프트") == "완성"
    record = one(sink)
    assert record.usage_status is UsageStatus.REPORTED
    assert record.usage == TokenUsage(120, 30, 50)
    assert record.model == "some-openai-model"


# ------------------------------------------------------------- UsageRecord


def test_a_record_cannot_pair_a_status_with_the_wrong_counts() -> None:
    with pytest.raises(ValueError):
        UsageRecord(UsagePurpose.GENERATION, CallOutcome.SUCCEEDED, UsageStatus.REPORTED)
    for status in (UsageStatus.UNAVAILABLE, UsageStatus.NO_RESPONSE):
        with pytest.raises(ValueError):
            UsageRecord(
                UsagePurpose.GENERATION, CallOutcome.SUCCEEDED, status, TokenUsage(1, 1)
            )


def test_each_record_has_its_own_call_id() -> None:
    a = UsageRecord(UsagePurpose.GENERATION, CallOutcome.FAILED, UsageStatus.NO_RESPONSE)
    b = UsageRecord(UsagePurpose.GENERATION, CallOutcome.FAILED, UsageStatus.NO_RESPONSE)
    assert a.call_id != b.call_id and len(a.call_id) == 32


# --------------------------------------------------------- the slot (unit)


def test_report_without_a_capture_is_a_no_op() -> None:
    report_usage(TokenUsage(1, 1))
    report_usage(None)
    assert usage_module._current.get() is None


def test_a_capture_collects_and_then_restores_the_outer_slot() -> None:
    assert usage_module._current.get() is None
    with capture_usage() as outer:
        report_usage(TokenUsage(1, 2))
        with capture_usage() as inner:
            report_usage(TokenUsage(3, 4))
            assert usage_module._current.get() is inner.slot
        assert usage_module._current.get() is outer.slot  # restored
        assert (inner.slot.usage, outer.slot.usage) == (TokenUsage(3, 4), TokenUsage(1, 2))
    assert usage_module._current.get() is None


def test_an_exception_still_restores_the_slot() -> None:
    with pytest.raises(RuntimeError, match="boom"):
        with capture_usage() as outer:
            with capture_usage():
                raise RuntimeError("boom")
    assert usage_module._current.get() is None
    assert outer.slot is not None and outer.slot.response_received is False


def test_the_slot_does_not_leak_into_the_next_capture() -> None:
    with capture_usage() as first:
        report_usage(TokenUsage(9, 9))
    with capture_usage() as second:
        pass
    assert first.slot.response_received and not second.slot.response_received
    assert second.slot.usage is None


def test_a_broken_context_variable_never_raises(monkeypatch) -> None:
    class Broken:
        def set(self, *_):
            raise RuntimeError("context unavailable")

        def get(self, *_):
            raise RuntimeError("context unavailable")

        def reset(self, *_):
            raise RuntimeError("context unavailable")

    monkeypatch.setattr(usage_module, "_current", Broken())
    with capture_usage() as capture:
        report_usage(TokenUsage(1, 1))
    assert capture.slot is None
    # The wrapper then records nothing rather than a guess, and the call is untouched.
    llm, sink = recorded(openai_llm())
    assert llm.generate("프롬프트") == "완성"
    assert sink.records == []


# ------------------------------------- the wrapper: states, never zero


def test_a_reported_call_is_recorded_with_its_counts() -> None:
    llm, sink = recorded(openai_llm(response_with(usage_obj(100, 20, 40))))
    assert llm.generate("프롬프트") == "완성"
    record = one(sink)
    assert (record.purpose, record.outcome, record.usage_status) == (
        UsagePurpose.GENERATION,
        CallOutcome.SUCCEEDED,
        UsageStatus.REPORTED,
    )
    assert record.usage == TokenUsage(100, 20, 40)


def test_a_response_without_usage_succeeds_as_unavailable_not_zero() -> None:
    llm, sink = recorded(openai_llm(response_with(None)))
    assert llm.generate("프롬프트") == "완성"
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.SUCCEEDED, UsageStatus.UNAVAILABLE)
    assert record.usage is None


def test_a_response_with_unusable_usage_is_unavailable() -> None:
    llm, sink = recorded(openai_llm(response_with(usage_obj(-5, 3))))
    llm.generate("프롬프트")
    assert one(sink).usage_status is UsageStatus.UNAVAILABLE


def test_a_truncated_response_with_usage_is_counted_and_still_fails() -> None:
    truncated = response_with(
        usage_obj(300, 1024, 0), status="incomplete", incomplete_reason="max_output_tokens"
    )
    llm, sink = recorded(openai_llm(truncated))
    with pytest.raises(SystemFailure, match="truncated") as caught:
        llm.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.REPORTED)
    assert record.usage == TokenUsage(300, 1024, 0)


def test_a_refused_response_with_usage_is_counted_and_still_fails() -> None:
    refusal = SimpleNamespace(type="refusal", refusal="declined")
    llm, sink = recorded(openai_llm(response_with(usage_obj(80, 5, 0), refusal)))
    with pytest.raises(SystemFailure, match="declined"):
        llm.generate("프롬프트")
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.REPORTED)


def test_a_failed_response_without_usage_is_unavailable_and_distinct_from_no_response() -> None:
    truncated = response_with(None, status="incomplete", incomplete_reason="content_filter")
    llm, sink = recorded(openai_llm(truncated))
    with pytest.raises(SystemFailure):
        llm.generate("프롬프트")
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.UNAVAILABLE)


def test_a_failure_before_any_response_is_no_response() -> None:
    llm, sink = recorded(openai_llm(error=TimeoutError("CANARY-PROVIDER-MESSAGE")))
    with pytest.raises(SystemFailure) as caught:
        llm.generate("프롬프트")
    assert "CANARY-PROVIDER-MESSAGE" not in str(caught.value)
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.NO_RESPONSE)
    assert record.usage is None


def test_a_provider_that_does_not_report_is_no_response_even_when_it_succeeds() -> None:
    llm, sink = recorded(ScriptedLLM())
    llm.generate("프롬프트")
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.SUCCEEDED, UsageStatus.NO_RESPONSE)
    assert record.model is None  # a fake with no `model` has none to write


@pytest.mark.parametrize(
    "response",
    [response_with(usage_obj()), response_with(None), None],
)
def test_the_adapter_returns_the_same_text_whatever_the_usage(response) -> None:
    # A `None` response is a protocol fault in both arms; usage must not change which.
    plain = openai_llm(response)
    wrapped, _ = recorded(openai_llm(response))
    try:
        expected = plain.generate("프롬프트")
    except SystemFailure as error:
        with pytest.raises(SystemFailure) as caught:
            wrapped.generate("프롬프트")
        assert str(caught.value) == str(error)
    else:
        assert wrapped.generate("프롬프트") == expected


def test_the_exception_object_is_the_providers_own_and_unchained() -> None:
    sentinel = SystemFailure(FailedComponent.LLM, "boom")

    class Failing:
        def generate(self, prompt: str) -> str:
            raise sentinel

    llm, sink = recorded(Failing())
    with pytest.raises(SystemFailure) as caught:
        llm.generate("프롬프트")
    assert caught.value is sentinel
    assert one(sink).outcome is CallOutcome.FAILED


def test_a_non_exception_unwind_is_recorded_as_failed_and_propagates() -> None:
    class Cancelled:
        def generate(self, prompt: str) -> str:
            raise KeyboardInterrupt

    llm, sink = recorded(Cancelled())
    with pytest.raises(KeyboardInterrupt):
        llm.generate("프롬프트")
    assert one(sink).outcome is CallOutcome.FAILED


def test_a_failing_sink_changes_neither_the_result_nor_the_exception() -> None:
    class BrokenSink:
        def record(self, record: UsageRecord) -> None:
            raise RuntimeError("ledger down")

    ok = UsageRecordingLLM(openai_llm(), UsagePurpose.GENERATION, BrokenSink())
    assert ok.generate("프롬프트") == "완성"
    failing = UsageRecordingLLM(
        openai_llm(error=TimeoutError()), UsagePurpose.GENERATION, BrokenSink()
    )
    with pytest.raises(SystemFailure, match="TimeoutError"):
        failing.generate("프롬프트")


def test_the_wrapper_leaves_the_slot_closed_after_every_outcome() -> None:
    for llm in (
        openai_llm(),
        openai_llm(error=TimeoutError()),
        openai_llm(response_with(None, status="incomplete", incomplete_reason="max_output_tokens")),
    ):
        wrapped, _ = recorded(llm)
        try:
            wrapped.generate("프롬프트")
        except SystemFailure:
            pass
        assert usage_module._current.get() is None


def test_the_wrapper_reads_attributes_through_to_the_provider() -> None:
    wrapped, _ = recorded(openai_llm())
    assert wrapped.model == "some-openai-model"
    with pytest.raises(AttributeError):
        wrapped.no_such_attribute  # noqa: B018


@pytest.mark.parametrize("model", ["", "bad model", "x\nforged=1", "a" * 101, "한글"])
def test_a_model_that_does_not_look_like_a_model_name_is_not_written(model) -> None:
    class Odd:
        def __init__(self, name):
            self.model = name

        def generate(self, prompt: str) -> str:
            return "x"

    llm, sink = recorded(Odd(model))
    llm.generate("프롬프트")
    assert one(sink).model is None


# ---------------------------------------- nesting, isolation, concurrency


def test_a_nested_wrapped_call_keeps_its_own_counts() -> None:
    inner_sink = ListSink()
    inner = UsageRecordingLLM(
        openai_llm(response_with(usage_obj(7, 3, 0))), UsagePurpose.CONTEXTUALIZE, inner_sink
    )

    class Composite:
        """A provider that makes another wrapped call mid-way, then reports its own."""

        def generate(self, prompt: str) -> str:
            inner.generate("안쪽")
            report_usage(TokenUsage(100, 50, None))
            return "바깥"

    outer, outer_sink = recorded(Composite())
    assert outer.generate("바깥 프롬프트") == "바깥"
    assert one(inner_sink).usage == TokenUsage(7, 3, 0)
    assert one(outer_sink).usage == TokenUsage(100, 50, None)  # not the inner call's
    assert usage_module._current.get() is None


def test_an_inner_failure_does_not_poison_the_outer_slot() -> None:
    inner, inner_sink = recorded(openai_llm(error=TimeoutError()), UsagePurpose.CONTEXTUALIZE)

    class Composite:
        def generate(self, prompt: str) -> str:
            with pytest.raises(SystemFailure):
                inner.generate("안쪽")
            report_usage(TokenUsage(11, 22))
            return "바깥"

    outer, outer_sink = recorded(Composite())
    outer.generate("바깥")
    assert one(inner_sink).usage_status is UsageStatus.NO_RESPONSE
    assert one(outer_sink).usage == TokenUsage(11, 22)


def test_concurrent_calls_never_see_each_others_counts() -> None:
    workers = 16
    barrier = threading.Barrier(workers)

    class Reporting:
        def generate(self, prompt: str) -> str:
            index = int(prompt)
            report_usage(TokenUsage(index, index + 1000, index // 2))
            barrier.wait(timeout=10)  # every call is mid-flight, slot open, at once
            return f"answer-{index}"

    results: dict[int, tuple[str, ListSink]] = {}

    def run(index: int) -> None:
        wrapped, sink = recorded(Reporting())
        results[index] = (wrapped.generate(str(index)), sink)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(run, range(workers)))

    for index, (answer, sink) in results.items():
        assert answer == f"answer-{index}"
        assert one(sink).usage == TokenUsage(index, index + 1000, index // 2)


def test_a_shared_wrapper_and_sink_keep_concurrent_calls_apart() -> None:
    workers = 16
    barrier = threading.Barrier(workers)

    class Reporting:
        def generate(self, prompt: str) -> str:
            index = int(prompt)
            report_usage(TokenUsage(index, index, None))
            barrier.wait(timeout=10)
            return str(index)

    shared, sink = recorded(Reporting())
    with ThreadPoolExecutor(max_workers=workers) as pool:
        answers = list(pool.map(lambda i: shared.generate(str(i)), range(workers)))
    assert answers == [str(i) for i in range(workers)]
    # Each record's count matches exactly one call: nothing doubled, nothing crossed.
    assert sorted(r.usage.input_tokens for r in sink.records) == list(range(workers))
    assert all(r.usage.input_tokens == r.usage.output_tokens for r in sink.records)


# --------------------------------------------------------- the log sink


class LogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.setFormatter(JsonFormatter())
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))

    def named(self, message: str) -> list[dict]:
        return [r for r in (json.loads(line) for line in self.lines) if r["message"] == message]

    def usage(self) -> list[dict]:
        return self.named(usage_module.MESSAGE)


@pytest.fixture
def capture() -> LogCapture:
    handler = LogCapture()
    parent = logging.getLogger("dask")
    parent.addHandler(handler)
    yield handler
    parent.removeHandler(handler)
    logging.getLogger(usage_module.LOGGER_NAME).setLevel(logging.NOTSET)
    logging.getLogger(latency.LOGGER_NAME).setLevel(logging.NOTSET)


@pytest.fixture
def usage_info(capture: LogCapture) -> None:
    logging.getLogger(usage_module.LOGGER_NAME).setLevel(logging.INFO)


def test_the_log_sink_writes_only_the_allowed_fields(usage_info, capture) -> None:
    LoggingUsageSink().record(
        UsageRecord(
            UsagePurpose.CONTEXTUALIZE,
            CallOutcome.SUCCEEDED,
            UsageStatus.REPORTED,
            TokenUsage(100, 20, 40),
            "some-openai-model",
        )
    )
    (line,) = capture.usage()
    assert set(line) - BASE_KEYS == USAGE_KEYS
    assert line["logger"] == "dask.usage" and line["level"] == "INFO"
    assert (line["purpose"], line["outcome"], line["usage_status"]) == (
        "CONTEXTUALIZE",
        "SUCCEEDED",
        "REPORTED",
    )
    assert (line["input_tokens"], line["output_tokens"], line["cached_tokens"]) == (100, 20, 40)


@pytest.mark.parametrize(
    ("status", "usage"),
    [(UsageStatus.UNAVAILABLE, None), (UsageStatus.NO_RESPONSE, None)],
)
def test_unknown_usage_has_no_token_fields_at_all(status, usage, usage_info, capture) -> None:
    LoggingUsageSink().record(UsageRecord(UsagePurpose.GENERATION, CallOutcome.FAILED, status))
    (line,) = capture.usage()
    assert not TOKEN_KEYS & set(line)  # omitted — never 0, never null
    assert line["usage_status"] == status.value


def test_unknown_cached_tokens_is_omitted_not_zero(usage_info, capture) -> None:
    LoggingUsageSink().record(
        UsageRecord(
            UsagePurpose.GENERATION,
            CallOutcome.SUCCEEDED,
            UsageStatus.REPORTED,
            TokenUsage(10, 5, None),
        )
    )
    (line,) = capture.usage()
    assert (line["input_tokens"], line["output_tokens"]) == (10, 5)
    assert "cached_tokens" not in line


def test_the_log_sink_swallows_a_logging_failure(monkeypatch) -> None:
    def boom(*args, **kwargs):
        raise RuntimeError("log sink down")

    monkeypatch.setattr(usage_module._logger, "info", boom)
    LoggingUsageSink().record(
        UsageRecord(UsagePurpose.GENERATION, CallOutcome.FAILED, UsageStatus.NO_RESPONSE)
    )


def test_the_sinks_satisfy_the_protocol() -> None:
    assert isinstance(LoggingUsageSink(), UsageSink)
    assert isinstance(ListSink(), UsageSink)


def test_the_module_uses_only_the_standard_library() -> None:
    tree = ast.parse(Path(usage_module.__file__).read_text(encoding="utf-8"))
    imported = {
        (alias.name if isinstance(node, ast.Import) else node.module).split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in (node.names if isinstance(node, ast.Import) else [None])
        if not (isinstance(node, ast.ImportFrom) and node.level)
    }
    assert imported <= set(sys.stdlib_module_names), imported - set(sys.stdlib_module_names)


def test_the_adapter_holds_no_usage_state_of_its_own() -> None:
    # Counts travel through the ContextVar slot; an attribute on a shared adapter would
    # be shared by every concurrent request.
    llm = openai_llm()
    llm.generate("프롬프트")
    assert not [name for name in vars(llm) if "usage" in name.lower() or "token" in name.lower()
                if name != "_max_output_tokens"]


# ------------------------------------------------------------ settings


def test_the_flag_is_off_by_default() -> None:
    assert Settings().usage_log_enabled is False
    assert load_settings({}).usage_log_enabled is False


@pytest.mark.parametrize(
    ("raw", "expected"), [("true", True), ("1", True), ("false", False), ("0", False)]
)
def test_the_flag_reads_the_environment(raw, expected) -> None:
    assert load_settings({"DASK_USAGE_LOG_ENABLED": raw}).usage_log_enabled is expected


def test_an_unrecognised_flag_value_refuses_to_start() -> None:
    with pytest.raises(ValueError, match="DASK_USAGE_LOG_ENABLED"):
        load_settings({"DASK_USAGE_LOG_ENABLED": "yes"})


def test_the_flag_is_independent_of_the_latency_flag() -> None:
    settings = load_settings({"DASK_USAGE_LOG_ENABLED": "true"})
    assert settings.usage_log_enabled and not settings.latency_log_enabled


def test_configure_logging_holds_the_usage_logger_at_info_only_when_enabled() -> None:
    logger = logging.getLogger(usage_module.LOGGER_NAME)
    try:
        configure_logging(level="WARNING", fmt="json", usage_enabled=True)
        assert logger.level == logging.INFO
        configure_logging(level="WARNING", fmt="json", usage_enabled=False)
        assert logger.level == logging.NOTSET
    finally:
        logger.setLevel(logging.NOTSET)
        logging.getLogger().handlers.clear()


# -------------------------------------------------------------- wiring


def _stack(settings: Settings, **kwargs):
    index = _stack_index()
    return build_stack(
        settings, embedding=HashEmbedding(), search_index=index, llm=ScriptedLLM(), **kwargs
    )


def _stack_index():
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    index = InMemoryExactSearchIndex()
    chunk, meta = PDF_ENTRY
    index.index([chunk], HashEmbedding().embed_documents([chunk.content]), [meta])
    index.mark_ready()
    return index


@pytest.fixture
def usage_on(settings: Settings) -> Settings:
    return dataclasses.replace(settings, log_level="INFO", usage_log_enabled=True)


@pytest.fixture
def latency_on(usage_on: Settings) -> Settings:
    return dataclasses.replace(usage_on, latency_log_enabled=True)


def test_off_installs_nothing(settings) -> None:
    stack = _stack(settings)
    pipeline = stack.pipeline
    assert pipeline._generation is stack.generation
    assert type(pipeline._generation._llm) is ScriptedLLM
    assert type(pipeline._contextualizer._llm) is ScriptedLLM


def test_off_ignores_an_injected_sink(settings) -> None:
    sink = ListSink()
    stack = _stack(settings, usage_sink=sink)
    assert type(stack.pipeline._generation._llm) is ScriptedLLM


def test_usage_only_wraps_each_stage_once_with_its_own_purpose(usage_on) -> None:
    from dask.ai.generation.service import GenerationService

    stack = _stack(usage_on)
    pipeline = stack.pipeline
    # The stack's own fields stay the real objects; so do retrieval and sufficiency.
    assert type(stack.generation._llm) is ScriptedLLM
    assert pipeline._retrieval is stack.retrieval and pipeline._sufficiency is stack.sufficiency
    assert type(pipeline._generation) is GenerationService
    generation_llm, context_llm = pipeline._generation._llm, pipeline._contextualizer._llm
    assert type(generation_llm) is UsageRecordingLLM and type(context_llm) is UsageRecordingLLM
    assert generation_llm is not context_llm
    assert (generation_llm._purpose, context_llm._purpose) == (
        UsagePurpose.GENERATION,
        UsagePurpose.CONTEXTUALIZE,
    )
    assert type(generation_llm._llm) is ScriptedLLM  # no latency wrapper underneath
    assert isinstance(generation_llm._sink, LoggingUsageSink)


def test_an_injected_sink_replaces_the_log_sink(usage_on) -> None:
    sink = ListSink()
    stack = _stack(usage_on, usage_sink=sink)
    assert stack.pipeline._generation._llm._sink is sink
    assert stack.pipeline._contextualizer._llm._sink is sink


def test_with_both_flags_usage_is_the_outer_wrapper_over_the_timed_provider(latency_on) -> None:
    stack = _stack(latency_on)
    pipeline = stack.pipeline
    for llm, purpose, key in (
        (pipeline._generation._llm, UsagePurpose.GENERATION, "generation_ms"),
        (pipeline._contextualizer._llm, UsagePurpose.CONTEXTUALIZE, "contextualize_ms"),
    ):
        assert type(llm) is UsageRecordingLLM and llm._purpose is purpose
        assert type(llm._llm) is _TimedStage and llm._llm._key == key
        assert type(llm._llm._target) is ScriptedLLM
    assert pipeline._retrieval is not stack.retrieval  # latency still wraps retrieval


def test_with_only_latency_nothing_of_usage_is_installed(latency_on) -> None:
    only_latency = dataclasses.replace(latency_on, usage_log_enabled=False)
    pipeline = _stack(only_latency).pipeline
    assert type(pipeline._generation._llm) is _TimedStage
    assert type(pipeline._contextualizer._llm) is _TimedStage


# ------------------------------------- end to end through the real adapter


class RoutedResponses:
    """Answers like the Responses API: text from a scripted model, usage by purpose."""

    GENERATION_USAGE = (500, 50, 300)
    CONTEXTUALIZE_USAGE = (200, 10, 0)

    def __init__(self, scripted: ScriptedLLM, *, drop_usage: bool = False) -> None:
        self.scripted = scripted
        self.drop_usage = drop_usage
        self.error: Exception | None = None
        self.prompts: list[str] = []

    def create(self, **kwargs):
        prompt = kwargs["input"][0]["content"]
        self.prompts.append(prompt)
        if self.error is not None:
            raise self.error
        counts = (
            self.CONTEXTUALIZE_USAGE
            if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX)
            else self.GENERATION_USAGE
        )
        usage = None if self.drop_usage else usage_obj(*counts)
        return response_with(usage, text_part(self.scripted.generate(prompt)))


def provider(*, contextualized: str | None = None, drop_usage: bool = False):
    routed = RoutedResponses(ScriptedLLM(contextualized=contextualized), drop_usage=drop_usage)
    llm = OpenAIResponsesLLM(
        model="some-openai-model",
        max_output_tokens=1024,
        timeout_seconds=30.0,
        client=SimpleNamespace(responses=routed),
    )
    return llm, routed


def post(client: TestClient, conversation_id: str, query: str = "귀사 시간"):
    return client.post(
        CHAT,
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    )


def test_a_first_question_records_one_generation_call(usage_on, conversations, capture) -> None:
    llm, _ = provider()
    client = build_client(usage_on, conversations, llm=llm)
    assert post(client, new_conversation(client)).status_code == 200
    (line,) = capture.usage()
    assert line["purpose"] == "GENERATION" and line["usage_status"] == "REPORTED"
    assert (line["input_tokens"], line["output_tokens"], line["cached_tokens"]) == (500, 50, 300)
    assert line["model"] == "some-openai-model" and line["outcome"] == "SUCCEEDED"
    assert line["request_id"] != "-"  # joined to the request by the formatter


def test_a_follow_up_keeps_contextualize_and_generation_apart(
    latency_on, conversations, capture
) -> None:
    llm, _ = provider(contextualized="귀사 시간")
    client = build_client(latency_on, conversations, llm=llm)
    cid = new_conversation(client)
    assert post(client, cid).status_code == 200
    assert post(client, cid, "그럼 몇 시야?").status_code == 200

    first, context, generation = capture.usage()
    assert first["purpose"] == "GENERATION"
    assert (context["purpose"], generation["purpose"]) == ("CONTEXTUALIZE", "GENERATION")
    assert (context["input_tokens"], context["output_tokens"], context["cached_tokens"]) == (
        200,
        10,
        0,
    )
    assert (generation["input_tokens"], generation["cached_tokens"]) == (500, 300)
    # The follow-up's two calls share a request id and have distinct call ids.
    assert context["request_id"] == generation["request_id"] != first["request_id"]
    assert len({first["call_id"], context["call_id"], generation["call_id"]}) == 3

    # Both instruments ran together: the latency record still carries its four stages.
    stages = capture.named(latency.MESSAGE)
    assert {"contextualize_ms", "generation_ms"} <= set(stages[1])
    assert "contextualize_ms" not in stages[0]


def test_insufficient_evidence_makes_no_call_and_records_none(
    usage_on, conversations, capture
) -> None:
    llm, routed = provider()
    client = build_client(usage_on, conversations, entries=(), llm=llm)
    response = post(client, new_conversation(client))
    assert response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert routed.prompts == [] and capture.usage() == []


def test_a_replay_makes_no_call_and_records_none(usage_on, conversations, capture) -> None:
    llm, routed = provider()
    client = build_client(usage_on, conversations, llm=llm)
    cid, turn_id = new_conversation(client), new_turn_id()
    payload = {"conversation_id": cid, "turn_id": turn_id, "query": "귀사 시간"}
    assert client.post(CHAT, headers=owner(), json=payload).status_code == 200
    assert client.post(CHAT, headers=owner(), json=payload).status_code == 200
    assert len(routed.prompts) == 1 and len(capture.usage()) == 1


def test_a_response_without_usage_is_recorded_as_unavailable_and_the_answer_is_unchanged(
    usage_on, off_settings, conversations, capture
) -> None:
    llm, _ = provider(drop_usage=True)
    client = build_client(usage_on, conversations, llm=llm)
    on_body = post(client, new_conversation(client)).json()
    (line,) = capture.usage()
    assert line["usage_status"] == "UNAVAILABLE" and line["outcome"] == "SUCCEEDED"
    assert not TOKEN_KEYS & set(line)

    # Same provider behaviour with the instrumentation off: the same answer.
    capture.lines.clear()
    plain_llm, _ = provider(drop_usage=True)
    plain = build_client(off_settings, conversations, llm=plain_llm)
    off_body = post(plain, new_conversation(plain)).json()
    assert capture.usage() == []
    assert on_body["answer"] == off_body["answer"]
    assert on_body["result_type"] == off_body["result_type"]


@pytest.fixture
def off_settings(settings: Settings) -> Settings:
    return dataclasses.replace(settings, log_level="INFO")


def test_a_provider_failure_is_recorded_and_the_http_result_is_unchanged(
    usage_on, off_settings, conversations, capture
) -> None:
    statuses = {}
    for name, cfg in (("on", usage_on), ("off", off_settings)):
        llm, routed = provider()
        routed.error = TimeoutError("CANARY-PROVIDER-MESSAGE")
        client = build_client(cfg, conversations, llm=llm)
        statuses[name] = post(client, new_conversation(client)).status_code
        if name == "on":
            (line,) = capture.usage()
    assert (line["outcome"], line["usage_status"]) == ("FAILED", "NO_RESPONSE")
    assert not TOKEN_KEYS & set(line)
    assert "CANARY" not in json.dumps(line)
    assert statuses == {"on": 500, "off": 500}
    assert len(capture.usage()) == 1  # the `off` arm wrote nothing


def test_off_writes_no_usage_record(off_settings, conversations, capture) -> None:
    llm, _ = provider()
    client = build_client(off_settings, conversations, llm=llm)
    assert post(client, new_conversation(client)).status_code == 200
    assert capture.usage() == []


def test_concurrent_requests_keep_their_own_usage(usage_on, conversations, capture) -> None:
    unthrottled = dataclasses.replace(usage_on, public_rate_limit_requests=10_000)
    llm, routed = provider()
    client = build_client(unthrottled, conversations, llm=llm)
    n = 40
    with client:
        cids = [new_conversation(client) for _ in range(n)]
        capture.lines.clear()

        def run(cid: str) -> str:
            return post(client, cid).headers["X-Request-ID"]

        with ThreadPoolExecutor(max_workers=16) as pool:
            request_ids = list(pool.map(run, cids))

    by_request: dict[str, list[dict]] = {}
    for line in capture.usage():
        by_request.setdefault(line["request_id"], []).append(line)
    assert sorted(by_request) == sorted(request_ids)
    for lines in by_request.values():
        (line,) = lines  # exactly one call per request, none borrowed from a neighbour
        assert (line["input_tokens"], line["output_tokens"], line["cached_tokens"]) == (
            RoutedResponses.GENERATION_USAGE
        )
    assert len({r["call_id"] for rs in by_request.values() for r in rs}) == n


def test_no_record_carries_a_question_a_prompt_an_answer_or_a_key(
    latency_on, conversations, capture, monkeypatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-CANARY-API-KEY")
    llm, routed = provider(contextualized="CANARY-REWRITTEN-QUERY")
    client = build_client(latency_on, conversations, llm=llm)
    cid = new_conversation(client)
    post(client, cid, "첫 질문")
    post(client, cid, "CANARY-QUESTION 그럼 몇 시야?")
    routed.error = TimeoutError("CANARY-PROVIDER-MESSAGE")
    post(client, cid, "CANARY-FAILING-QUESTION")

    lines = [line for line in capture.lines if usage_module.MESSAGE in line]
    assert len(lines) >= 3
    for line in lines:
        record = json.loads(line)
        assert set(record) <= BASE_KEYS | USAGE_KEYS
        for value in record.values():
            assert isinstance(value, (str, int))
    blob = "\n".join(lines)
    canaries = [
        "CANARY",
        "sk-",
        "귀사 시간은 오후 10시입니다.",  # the scripted answer
        *routed.prompts[:1],  # a whole prompt
    ]
    assert [c for c in canaries if c in blob] == []
