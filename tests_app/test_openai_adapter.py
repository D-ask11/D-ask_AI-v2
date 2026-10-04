"""OpenAI Responses adapter — §18, §19, §31, §32, NFR-R02.

Asserted against a stub client rather than the network: the port shape holds, no
provider feature beyond text generation is requested, and **every** provider
fault leaves as `SystemFailure(LLM)` — which a live call cannot demonstrate on
demand. The real-provider counterpart is `test_generation_smoke.py`.

What the "no provider feature" tests protect is the port, not a comparison: §18
keeps `LLMPort` at "prompt → text" so that the Phase 3 local adapter can satisfy
the same contract.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from dask.ai.ports import LLMPort
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM
from dask.log import JsonFormatter


class StubResponses:
    def __init__(self, response=None, error: Exception | None = None):
        self.calls: list[dict] = []
        self._response = response
        self._error = error

    def create(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response


class StubClient:
    def __init__(self, response=None, error: Exception | None = None):
        self.responses = StubResponses(response, error)


def message(*parts, status: str = "completed", incomplete_reason: str | None = None):
    """A Responses-shaped object: output → items → content parts."""
    return SimpleNamespace(
        status=status,
        incomplete_details=(
            None if incomplete_reason is None else SimpleNamespace(reason=incomplete_reason)
        ),
        output=[SimpleNamespace(type="message", role="assistant", content=list(parts))],
    )


def text_part(value: str):
    return SimpleNamespace(type="output_text", text=value)


def refusal_part(value: str = "declined"):
    return SimpleNamespace(type="refusal", refusal=value)


def reasoning_item():
    # A reasoning item carries no `content`; it must not be mistaken for an answer.
    return SimpleNamespace(type="reasoning", content=None)


def adapter(response=None, error: Exception | None = None, **overrides):
    client = StubClient(response if response is not None else message(text_part("완성")), error)
    settings = {
        "model": "some-openai-model",
        "max_output_tokens": 1024,
        "timeout_seconds": 30.0,
        **overrides,
    }
    return OpenAIResponsesLLM(client=client, **settings), client


# ------------------------------------------------------------------- contract


def test_the_adapter_satisfies_the_llm_port() -> None:
    instance, _ = adapter()
    assert isinstance(instance, LLMPort)


def test_a_successful_generation_returns_the_completion_text() -> None:
    instance, _ = adapter(message(text_part('{"answer": "답", "evidence_ids": ["ev-001"]}')))
    assert instance.generate("프롬프트") == '{"answer": "답", "evidence_ids": ["ev-001"]}'


def test_the_prompt_is_sent_as_the_request_input() -> None:
    instance, client = adapter()
    instance.generate("전체 grounded prompt")
    call = client.responses.calls[0]
    assert call["model"] == "some-openai-model"
    assert call["max_output_tokens"] == 1024
    assert call["input"] == [{"role": "user", "content": "전체 grounded prompt"}]


def test_no_provider_feature_beyond_text_generation_is_requested() -> None:
    # §18 keeps the port at the Phase 1 capability, and port symmetry keeps a
    # future provider comparison from measuring the adapters: the JSON-schema
    # structured-output feature (`text`) is deliberately unused, as is
    # `instructions`, which would split the versioned prompt artifact.
    instance, client = adapter()
    instance.generate("프롬프트")
    call = client.responses.calls[0]
    for forbidden in ("stream", "tools", "tool_choice", "text", "instructions", "temperature"):
        assert forbidden not in call


def test_the_prompt_is_not_left_with_the_provider() -> None:
    # The prompt carries school-document content; nothing here asks a provider to
    # retain it, and no canonical document authorizes provider-side retention.
    instance, client = adapter()
    instance.generate("프롬프트")
    assert client.responses.calls[0]["store"] is False


def test_multiple_text_parts_are_joined() -> None:
    instance, _ = adapter(message(text_part('{"answer": "가'), text_part('나"}')))
    assert instance.generate("프롬프트") == '{"answer": "가나"}'


def test_non_text_items_are_not_treated_as_the_answer() -> None:
    response = SimpleNamespace(
        status="completed",
        incomplete_details=None,
        output=[
            reasoning_item(),
            SimpleNamespace(type="message", content=[text_part('{"answer": "답"}')]),
        ],
    )
    instance, _ = adapter(response)
    assert instance.generate("프롬프트") == '{"answer": "답"}'


# ------------------------------------------------------------ failure mapping


def test_a_timeout_becomes_a_system_failure() -> None:
    openai = pytest.importorskip(
        "openai", reason="the generation-openai extra is not installed"
    )
    import httpx

    timeout = openai.APITimeoutError(request=httpx.Request("POST", "https://example.invalid"))
    instance, _ = adapter(error=timeout)
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_an_authentication_failure_becomes_a_system_failure() -> None:
    # A bad or missing credential is an LLM-component failure, never a domain
    # result, and never a message that quotes the credential.
    openai = pytest.importorskip(
        "openai", reason="the generation-openai extra is not installed"
    )
    import httpx

    request = httpx.Request("POST", "https://example.invalid")
    error = openai.AuthenticationError(
        "invalid api key",
        response=httpx.Response(401, request=request),
        body=None,
    )
    instance, _ = adapter(error=error)
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_a_rate_limit_becomes_a_system_failure_not_a_retry_loop() -> None:
    openai = pytest.importorskip(
        "openai", reason="the generation-openai extra is not installed"
    )
    import httpx

    request = httpx.Request("POST", "https://example.invalid")
    error = openai.RateLimitError(
        "slow down", response=httpx.Response(429, request=request), body=None
    )
    instance, client = adapter(error=error)
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    # NFR-R02: the adapter performs no retries, so the wait stays the timeout.
    assert len(client.responses.calls) == 1


def test_a_connection_failure_becomes_a_system_failure() -> None:
    instance, _ = adapter(error=OSError("connection reset"))
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_no_raw_provider_exception_escapes_the_adapter() -> None:
    class ProviderSpecific(Exception):
        pass

    instance, _ = adapter(error=ProviderSpecific("internal provider detail"))
    with pytest.raises(SystemFailure):
        instance.generate("프롬프트")


def test_a_truncated_generation_is_a_failure_not_a_partial_answer() -> None:
    instance, _ = adapter(
        message(text_part('{"answer": "부분'), status="incomplete",
                incomplete_reason="max_output_tokens")
    )
    with pytest.raises(SystemFailure, match="truncated") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_a_content_filter_stop_is_a_failure_and_not_insufficient_evidence() -> None:
    instance, _ = adapter(
        message(text_part(""), status="incomplete", incomplete_reason="content_filter")
    )
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    assert "INSUFFICIENT" not in str(caught.value)


def test_a_refusal_is_a_failure_and_not_insufficient_evidence() -> None:
    # A policy decline says nothing about whether school documents contain the
    # answer (§31).
    instance, _ = adapter(message(refusal_part()))
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    assert "INSUFFICIENT" not in str(caught.value)


def test_an_unknown_incomplete_reason_still_fails_closed() -> None:
    instance, _ = adapter(
        message(text_part("무언가"), status="incomplete", incomplete_reason="something_new")
    )
    with pytest.raises(SystemFailure, match="incomplete"):
        instance.generate("프롬프트")


@pytest.mark.parametrize("status", ["failed", "in_progress", "queued"])
def test_a_non_completed_status_is_a_system_failure(status: str) -> None:
    instance, _ = adapter(message(text_part("무언가"), status=status))
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(status="completed", incomplete_details=None, output=None),
        SimpleNamespace(status="completed", incomplete_details=None, output=[]),
        message(text_part("   ")),
        SimpleNamespace(
            status="completed", incomplete_details=None, output=[reasoning_item()]
        ),
    ],
)
def test_a_response_without_usable_text_is_a_system_failure(response) -> None:
    instance, _ = adapter(response)
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_the_error_message_carries_no_provider_internals() -> None:
    # NFR-U03 / NFR-S05: the operator gets the exception type, not the provider's
    # message, which may echo request content or a credential.
    instance, _ = adapter(error=RuntimeError("Incorrect API key provided: sk-secret-value"))
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert "sk-secret-value" not in str(caught.value)


# ----------------------------------------- provider cause must not be loggable

# A safe `str(SystemFailure)` is not enough. `raise ... from exc` keeps the
# provider exception reachable as `__cause__`, and the `text` log format uses the
# standard `logging.Formatter`, which prints the chained traceback for any record
# carrying `exc_info` — which `dask.api.errors` supplies (`exc_info=exc`). These
# tests exercise the formatters that `dask.log.configure_logging` installs.

SENTINEL = "SECRET_SENTINEL_DO_NOT_LOG"


def raised_system_failure(error: Exception) -> SystemFailure:
    instance, _ = adapter(error=error)
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    return caught.value


def formatted(record_exc: SystemFailure, fmt: logging.Formatter) -> str:
    record = logging.LogRecord(
        "dask.api.error", logging.ERROR, __file__, 1, "system failure", None,
        (type(record_exc), record_exc, record_exc.__traceback__),
    )
    return fmt.format(record)


def text_formatter() -> logging.Formatter:
    # The exact formatter `configure_logging(fmt="text")` installs.
    return logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError(f"Incorrect API key provided: {SENTINEL}"),
        ValueError(f"request body was {SENTINEL}"),
    ],
)
def test_no_log_format_can_print_the_provider_message(error: Exception) -> None:
    failure = raised_system_failure(error)
    assert SENTINEL not in str(failure)
    for fmt in (text_formatter(), JsonFormatter()):
        assert SENTINEL not in formatted(failure, fmt)


def test_the_provider_exception_is_not_chained_at_all() -> None:
    # The mechanism, pinned directly: no `__cause__`, and the implicit context is
    # suppressed, so `traceback` cannot reach the provider's wording.
    failure = raised_system_failure(RuntimeError(f"boom {SENTINEL}"))
    assert failure.__cause__ is None
    assert failure.__suppress_context__ is True


def test_a_rendered_traceback_carries_no_provider_message() -> None:
    import traceback

    failure = raised_system_failure(RuntimeError(f"boom {SENTINEL}"))
    rendered = "".join(
        traceback.format_exception(type(failure), failure, failure.__traceback__)
    )
    assert SENTINEL not in rendered
    # The attribution an operator actually needs survives: the exception type.
    assert "RuntimeError" in str(failure)


def test_the_installed_text_handler_does_not_emit_the_provider_message(capsys) -> None:
    # End to end through `configure_logging`, the real installed handler.
    from dask.log import configure_logging

    failure = raised_system_failure(RuntimeError(f"boom {SENTINEL}"))
    configure_logging(level="ERROR", fmt="text")
    try:
        logging.getLogger("dask.api.error").error(
            "system failure", exc_info=failure, extra={"outcome": "SYSTEM_FAILURE"}
        )
    finally:
        configure_logging(level="WARNING", fmt="json")
    captured = capsys.readouterr()
    assert SENTINEL not in captured.err + captured.out


def test_a_client_construction_failure_also_hides_the_provider_message() -> None:
    # The same rule on the other raise site: a credential problem surfaces at
    # construction, and its message must not be reachable either.
    import openai

    pytest.importorskip("openai", reason="the generation-openai extra is not installed")
    original = openai.OpenAI

    def exploding(*args, **kwargs):
        raise openai.OpenAIError(f"api_key must be set: {SENTINEL}")

    openai.OpenAI = exploding
    try:
        with pytest.raises(SystemFailure) as caught:
            OpenAIResponsesLLM(model="m", max_output_tokens=64, timeout_seconds=5.0)
    finally:
        openai.OpenAI = original
    failure = caught.value
    assert failure.component is FailedComponent.LLM
    assert SENTINEL not in str(failure)
    assert failure.__cause__ is None
    assert SENTINEL not in formatted(failure, text_formatter())


# ------------------------------------------- extraction is inside the boundary


def test_a_non_iterable_output_is_a_system_failure() -> None:
    # The official schema defines `output` as an array; anything else is a
    # provider protocol fault, not a defect to crash on.
    instance, _ = adapter(
        SimpleNamespace(status="completed", incomplete_details=None, output=1)
    )
    with pytest.raises(SystemFailure, match="unusable response shape") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    assert caught.value.__cause__ is None


def test_a_non_iterable_content_is_a_system_failure() -> None:
    instance, _ = adapter(
        SimpleNamespace(
            status="completed",
            incomplete_details=None,
            output=[SimpleNamespace(type="message", content=1)],
        )
    )
    with pytest.raises(SystemFailure, match="unusable response shape") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_an_output_that_is_not_a_sequence_at_all_is_a_system_failure() -> None:
    instance, _ = adapter(
        SimpleNamespace(status="completed", incomplete_details=None, output=object())
    )
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


@pytest.mark.parametrize(
    "response",
    [
        # A malformed item or content part carries no text, which the canonical
        # "no text content" path already covers — pinned so the new boundary does
        # not change that message.
        SimpleNamespace(status="completed", incomplete_details=None, output=[1]),
        SimpleNamespace(
            status="completed",
            incomplete_details=None,
            output=[SimpleNamespace(type="message", content=[1])],
        ),
    ],
)
def test_a_malformed_item_keeps_the_canonical_no_text_failure(response) -> None:
    instance, _ = adapter(response)
    with pytest.raises(SystemFailure, match="no text content") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_a_none_response_is_a_system_failure() -> None:
    # Built directly rather than through `adapter(...)`, whose `None` means "use
    # the default response" and so cannot express this case.
    instance = OpenAIResponsesLLM(
        model="some-openai-model", max_output_tokens=1024, timeout_seconds=30.0,
        client=StubClient(None),
    )
    with pytest.raises(SystemFailure) as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM
    assert caught.value.__cause__ is None


def test_an_extraction_failure_is_not_wrapped_twice() -> None:
    # `_extract_text` already attributes truncation, refusal and missing text, so
    # the new boundary must pass those through with their own message rather than
    # relabelling them as a shape problem.
    truncated = adapter(
        message(text_part('{"answer": "부분'), status="incomplete",
                incomplete_reason="max_output_tokens")
    )[0]
    with pytest.raises(SystemFailure, match="truncated") as caught:
        truncated.generate("프롬프트")
    assert "unusable response shape" not in str(caught.value)


# ------------------------------------------------------------- configuration


@pytest.mark.parametrize("timeout", [0, -1.0, float("inf"), float("nan")])
def test_an_unbounded_timeout_cannot_be_configured(timeout) -> None:
    with pytest.raises(ValueError, match="finite positive"):
        adapter(timeout_seconds=timeout)


@pytest.mark.parametrize("tokens", [0, -5, True, 1.5])
def test_an_invalid_output_ceiling_is_refused_at_construction(tokens) -> None:
    with pytest.raises(ValueError, match="max_output_tokens"):
        adapter(max_output_tokens=tokens)


def test_an_empty_model_is_refused_at_construction() -> None:
    with pytest.raises(ValueError, match="model must be non-empty"):
        adapter(model="   ")


def test_an_empty_prompt_is_refused_before_the_provider_is_called() -> None:
    instance, client = adapter()
    with pytest.raises(ValueError, match="prompt must be"):
        instance.generate("   ")
    assert client.responses.calls == []


def test_no_credential_is_held_by_the_application() -> None:
    # NFR-S04 / NFR-S05: `OPENAI_API_KEY` is resolved by the SDK from the
    # environment, so it cannot reach a `Settings` repr, a log record or a
    # traceback frame.
    from dask.composition_root import Settings

    instance, _ = adapter()
    assert not [name for name in vars(instance) if "key" in name.lower()]
    # ADR-007's administrator bearer is application access configuration and
    # deliberately lives in Settings with repr=False. The provider credential
    # remains absent and SDK-owned.
    assert not [
        name
        for name in Settings.__dataclass_fields__
        if name != "admin_bearer_secret"
        if any(
            secret in name.lower()
            for secret in ("api_key", "auth_token", "secret", "credential", "password")
        )
    ]


# ------------------------------------------------- real SDK response shapes

# The stubs above keep the failure matrix cheap, but they cannot catch a wrong
# field name: a `SimpleNamespace` answers to anything. These build the provider
# SDK's own response models, so the extraction path is verified against the shape
# the API actually returns.


def real_response(*content, status: str = "completed", incomplete_reason: str | None = None):
    responses = pytest.importorskip(
        "openai.types.responses", reason="the generation-openai extra is not installed"
    )
    message = responses.ResponseOutputMessage(
        id="msg_1", type="message", role="assistant", status="completed", content=list(content)
    )
    from openai.types.responses.response import IncompleteDetails

    return responses.Response(
        id="resp_1",
        created_at=0.0,
        model="some-openai-model",
        object="response",
        output=[message],
        parallel_tool_calls=False,
        tool_choice="auto",
        tools=[],
        status=status,
        incomplete_details=(
            None if incomplete_reason is None else IncompleteDetails(reason=incomplete_reason)
        ),
    )


def real_text(value: str):
    responses = pytest.importorskip("openai.types.responses")
    return responses.ResponseOutputText(type="output_text", text=value, annotations=[])


def real_refusal(value: str = "declined"):
    responses = pytest.importorskip("openai.types.responses")
    return responses.ResponseOutputRefusal(type="refusal", refusal=value)


def test_a_real_sdk_response_model_is_read_correctly() -> None:
    envelope = '{"answer": "3월 2일입니다.", "evidence_ids": ["ev-001"]}'
    instance, _ = adapter(real_response(real_text(envelope)))
    assert instance.generate("프롬프트") == envelope


def test_a_real_sdk_refusal_is_a_system_failure() -> None:
    instance, _ = adapter(real_response(real_refusal()))
    with pytest.raises(SystemFailure, match="declined") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_a_real_sdk_truncation_is_a_system_failure() -> None:
    instance, _ = adapter(
        real_response(
            real_text('{"answer": "부분'), status="incomplete",
            incomplete_reason="max_output_tokens",
        )
    )
    with pytest.raises(SystemFailure, match="truncated") as caught:
        instance.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM


def test_a_real_sdk_response_reaches_the_generation_contract_end_to_end() -> None:
    # The adapter's output is consumed by the unchanged M2-4 validator, so the
    # OpenAI response shape lands on `GeneratedAnswer` without the contract moving.
    from dask.ai.generation.parsing import parse_generation_output

    instance, _ = adapter(
        real_response(real_text('{"answer": "3월 2일입니다.", "evidence_ids": ["ev-002", "ev-001"]}'))
    )
    generated = parse_generation_output(instance.generate("프롬프트"), ("ev-001", "ev-002"))
    assert generated.answer == "3월 2일입니다."
    assert generated.evidence_ids == ("ev-001", "ev-002")
