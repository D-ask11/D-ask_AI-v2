"""The monthly budget guard in the composition root (M11-4 S9, ADR-023 §3.1, §3.5.1).

No database and no network: the reserver is a stand-in, the provider a scripted double that refuses to answer
without an admission exactly as the real adapter does, and the OpenAI SDK client a stub. What is pinned:

    OFF          the objects are what they were: no wrapper anywhere, the adapter built with its legacy request
                 shape; `build_budget_guard` returns `None` without touching a database;
    guarded      both provider-backed stages (`CONTEXTUALIZE`, `GENERATION`) are reserved before the provider
                 is reached, in the pipeline `build_stack` assembles, whatever else wraps them; a refusal means
                 the provider is not called; a provider that could also be called directly is refused;
    the adapter  `build_openai_llm` is the one place it is constructed (an AST test holds that and the one
                 place the SDK is imported); under SHADOW/ENFORCE it demands an admission and the declared
                 service tier, and the stack's own `generation` cannot send around the guard;
    production   a process that talks to a provider without the guard does not start.
"""

from __future__ import annotations

import ast
import dataclasses
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from dask.ai.generation.service import GenerationService
from dask.budget import (
    BlockReason,
    BudgetBlocked,
    BudgetConfig,
    BudgetGuardedLLM,
    GuardMode,
    GuardState,
)
from dask.composition_root import Settings, wiring
from dask.composition_root.config import DEFAULT_GENERATION_MAX_OUTPUT_TOKENS
from dask.composition_root.wiring import (
    BudgetGuardHandle,
    build_budget_guard,
    build_openai_llm,
    build_stack,
    require_budget_guard_for_serving,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM, ServiceTierPolicy
from dask.usage import UsagePurpose, UsageRecordingLLM, current_binding
from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
from tests_app.test_openai_adapter import StubClient, message, text_part
from tests_app.test_token_usage import ListSink

SRC = Path(__file__).resolve().parents[1] / "src" / "dask"
PG = dict(
    conversation_store="postgres",
    database_url="postgresql+psycopg://dask_app:pw@127.0.0.1:5433/dask",
    usage_ledger_enabled=True,
    generation_model="gpt-test-model",
    budget_krw_per_usd_ceiling=Decimal(1500),
    budget_unknown_call_penalty_usd=Decimal("0.05"),
    budget_service_tier_policy="PINNED_DEFAULT",
)


def guarded_settings(**over) -> Settings:
    return Settings(**{"environment": "test", "budget_guard_mode": "ENFORCE", **PG, **over})


@pytest.fixture(autouse=True)
def no_real_client(monkeypatch):
    def boom(*_a, **_k):
        raise AssertionError("a wiring test built the real SDK client")

    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", boom)


# ------------------------------------------------------------------------------ doubles


class Reserver:
    """A `BudgetReserver` that records what it was asked and refuses on demand."""

    service_tier_policy = "PINNED_DEFAULT"

    def __init__(self, *, block: bool = False) -> None:
        self.block = block
        self.calls: list[dict] = []

    def reserve(self, **kwargs):
        self.calls.append(kwargs)
        if self.block:
            raise BudgetBlocked((BlockReason.BUDGET_EXHAUSTED,), state=GuardState.ENFORCE)
        return None


class AdmittedLLM(ScriptedLLM):
    """A provider that, like the guarded adapter, sends nothing without an admission."""

    model = "gpt-test-model"
    max_output_tokens = DEFAULT_GENERATION_MAX_OUTPUT_TOKENS
    admission_required = True
    service_tier_policy = "PINNED_DEFAULT"

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.sent = 0

    def generate(self, prompt: str) -> str:
        if current_binding() is None:
            raise SystemFailure(FailedComponent.LLM, "no admission")
        self.sent += 1
        return super().generate(prompt)


def handle(reserver: Reserver | None = None, **config) -> BudgetGuardHandle:
    reserver = Reserver() if reserver is None else reserver
    return BudgetGuardHandle(
        guard=reserver,
        config=BudgetConfig(
            krw_per_usd_ceiling=Decimal(1500),
            max_output_tokens=DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
            unknown_call_penalty_usd=Decimal("0.05"),
            **config,
        ),
        mode=GuardMode.ENFORCE,
        close=lambda: None,
    )


def stack_for(llm, budget=None, settings=None):
    settings = Settings() if settings is None else settings
    # (a ledger-enabled configuration is given the sink `build_chat_runtime` would build from the database)
    sink = ListSink() if settings.usage_ledger_enabled else None
    return build_stack(settings, embedding=HashEmbedding(), llm=llm, budget_guard=budget, usage_sink=sink)


def stage_llms(stack):
    return stack.pipeline._generation._llm, stack.pipeline._contextualizer._llm


# -------------------------------------------------------------------------------------- OFF


def test_with_the_guard_off_the_pipeline_holds_the_providers_own_objects() -> None:
    llm = ScriptedLLM()
    stack = stack_for(llm)
    generation, contextualizer = stage_llms(stack)

    assert generation is llm and contextualizer is llm  # no wrapper of any kind
    assert isinstance(stack.generation, GenerationService)


def test_with_the_guard_off_the_adapter_is_built_with_its_legacy_request_shape(monkeypatch) -> None:
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: StubClient())
    llm = build_openai_llm(Settings(generation_model="gpt-test-model"))
    assert (llm.admission_required, llm.service_tier_policy) == (False, ServiceTierPolicy.UNSPECIFIED)


def test_with_the_guard_off_nothing_is_built_and_no_database_is_touched(monkeypatch) -> None:
    import dask.infrastructure.persistence.postgres_budget_guard as module

    monkeypatch.setattr(module, "open_budget_guard", lambda *a, **k: pytest.fail("a database was opened"))
    assert build_budget_guard(Settings()) is None


def test_a_handle_passed_to_an_off_stack_is_still_honoured_explicitly() -> None:
    # (the stack follows the handle it is given; `build_chat_runtime` is what derives one from the settings)
    reserver = Reserver()
    stack = stack_for(AdmittedLLM(), handle(reserver))
    assert all(isinstance(llm, BudgetGuardedLLM) for llm in stage_llms(stack))


# ----------------------------------------------------------------------------- guarded stages


def test_both_provider_backed_stages_are_reserved_for_their_own_purpose() -> None:
    reserver = Reserver()
    stack = stack_for(AdmittedLLM(), handle(reserver))
    generation, contextualizer = stage_llms(stack)

    generation.generate("질문입니다")
    contextualizer.generate("맥락화")

    assert [c["purpose"] for c in reserver.calls] == [UsagePurpose.GENERATION, UsagePurpose.CONTEXTUALIZE]
    assert {c["model"] for c in reserver.calls} == {"gpt-test-model"}
    assert reserver.calls[0]["prompt_bytes"] == len("질문입니다".encode("utf-8"))


def test_the_guard_is_outermost_over_the_usage_and_latency_wrappers() -> None:
    settings = Settings(latency_log_enabled=True)
    stack = stack_for(AdmittedLLM(), handle(), settings)
    generation, _ = stage_llms(stack)
    assert isinstance(generation, BudgetGuardedLLM)
    assert not isinstance(generation._llm, BudgetGuardedLLM)  # (one reservation per call, not two)


def test_a_refused_reservation_means_the_provider_is_not_called_at_either_stage() -> None:
    llm = AdmittedLLM()
    stack = stack_for(llm, handle(Reserver(block=True)))
    generation, contextualizer = stage_llms(stack)

    for stage in (generation, contextualizer):
        with pytest.raises(BudgetBlocked):
            stage.generate("질문")

    assert llm.sent == 0 and llm.calls == 0


def test_an_admitted_call_reaches_the_provider_exactly_once_under_its_admission() -> None:
    llm = AdmittedLLM()
    generation, _ = stage_llms(stack_for(llm, handle()))
    generation.generate("질문")
    assert llm.sent == 1


def test_the_stacks_own_generation_cannot_send_around_the_guard() -> None:
    llm = AdmittedLLM()
    stack = stack_for(llm, handle())

    with pytest.raises(SystemFailure):  # the provider itself refuses: no admission was bound
        stack.generation._llm.generate("질문")

    assert llm.sent == 0


def test_a_provider_that_could_also_be_called_directly_is_refused_at_assembly() -> None:
    class Open(AdmittedLLM):
        admission_required = False

    with pytest.raises(ValueError, match="admission_required"):
        stack_for(Open(), handle())


def test_a_plain_double_without_the_attributes_the_reservation_needs_is_refused() -> None:
    with pytest.raises(ValueError, match="admission_required"):
        stack_for(ScriptedLLM(), handle())


def test_an_adapter_whose_service_tier_policy_is_not_the_one_declared_is_refused() -> None:
    class Attested(AdmittedLLM):
        service_tier_policy = "PROJECT_ATTESTED_DEFAULT"

    with pytest.raises(ValueError, match="service tier policy"):
        stack_for(Attested(), handle(Reserver()))


def test_an_adapter_capped_differently_from_the_reservation_is_refused() -> None:
    class Capped(AdmittedLLM):
        max_output_tokens = DEFAULT_GENERATION_MAX_OUTPUT_TOKENS + 1

    with pytest.raises(ValueError, match="max_output_tokens"):
        stack_for(Capped(), handle())


# ------------------------------------------------------------------------ the real adapter


def answer_response():
    response = message(text_part("완성"))
    response.usage = SimpleNamespace(
        input_tokens=10, output_tokens=5, input_tokens_details=SimpleNamespace(cached_tokens=0)
    )
    response.service_tier = "default"
    response.model = "gpt-test-model-2026-03-17"
    return response


def adapter_for(settings: Settings, client=None) -> OpenAIResponsesLLM:
    client = StubClient(answer_response()) if client is None else client
    real = OpenAIResponsesLLM
    return real(
        model=settings.generation_model,
        max_output_tokens=settings.generation_max_output_tokens,
        timeout_seconds=settings.generation_timeout_seconds,
        client=client,
        admission_required=True,
        service_tier_policy=ServiceTierPolicy(settings.budget_service_tier_policy),
    )


def test_under_a_guard_build_openai_llm_demands_an_admission_and_pins_the_tier(monkeypatch) -> None:
    client = StubClient(answer_response())
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: client)

    llm = build_openai_llm(guarded_settings())

    assert (llm.admission_required, llm.service_tier_policy) == (True, ServiceTierPolicy.PINNED_DEFAULT)
    with pytest.raises(SystemFailure):
        llm.generate("질문")  # no admission
    assert client.responses.calls == []


def test_the_pinned_tier_reaches_the_request_only_under_an_admission(monkeypatch) -> None:
    from dask.usage import bind_call
    from datetime import datetime, timezone

    client = StubClient(answer_response())
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: client)
    llm = build_openai_llm(guarded_settings(budget_guard_mode="SHADOW"))

    with bind_call("ab" * 16, datetime(2026, 10, 10, tzinfo=timezone.utc)):
        assert llm.generate("질문") == "완성"

    (request,) = client.responses.calls
    assert request["service_tier"] == "default"


def attested_settings(checked_at):
    return guarded_settings(
        budget_service_tier_policy="PROJECT_ATTESTED_DEFAULT",
        budget_tier_attestation_by="operator",
        budget_tier_attestation_checked_at=checked_at,
        budget_tier_attestation_evidence_urls=("https://example.org/e",),
    )


def test_an_attested_policy_builds_an_attested_adapter_and_an_attestation_that_expires_later_refuses_the_call(
    monkeypatch,
) -> None:
    """Built while the statement is usable; the adapter keeps judging it on every call (it can expire while running)."""
    from dask.infrastructure.llm import openai_responses
    from dask.usage import bind_call
    from datetime import datetime, timedelta, timezone

    client = StubClient(answer_response())
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: client)
    real_now = datetime.now(timezone.utc)
    llm = build_openai_llm(attested_settings(real_now - timedelta(days=34, hours=23)))
    assert llm.service_tier_policy is ServiceTierPolicy.PROJECT_ATTESTED_DEFAULT

    class TwoHoursLater(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(hours=2)

    monkeypatch.setattr(openai_responses, "datetime", TwoHoursLater)  # (what the adapter's default clock reads)
    with bind_call("cd" * 16, datetime.now(timezone.utc)):
        with pytest.raises(SystemFailure):  # past 35 days now: refused before any request
            llm.generate("질문")
    assert client.responses.calls == []


@pytest.mark.parametrize("age", [timedelta(days=35), timedelta(days=60), timedelta(days=-1)], ids=["35 days", "60 days", "future"])
def test_an_attestation_that_is_already_expired_or_dated_ahead_stops_the_start(monkeypatch, age) -> None:
    """The adapter is not even built: a process that could not make its first call does not start (M11-4 R3)."""
    from datetime import datetime, timezone

    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: StubClient(answer_response()))
    with pytest.raises(ValueError, match="DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT"):
        build_openai_llm(attested_settings(datetime.now(timezone.utc) - age))


def test_the_whole_chain_with_the_real_adapter_reserves_first_and_sends_once(monkeypatch) -> None:
    settings = guarded_settings()
    client = StubClient(answer_response())
    adapter = adapter_for(settings, client)
    reserver = Reserver()
    stack = stack_for(adapter, handle(reserver), settings)
    generation, _ = stage_llms(stack)

    assert generation.generate("질문") == "완성"

    assert len(reserver.calls) == 1 and len(client.responses.calls) == 1


def test_a_refusal_with_the_real_adapter_sends_nothing() -> None:
    settings = guarded_settings()
    client = StubClient(answer_response())
    stack = stack_for(adapter_for(settings, client), handle(Reserver(block=True)), settings)
    generation, _ = stage_llms(stack)

    with pytest.raises(BudgetBlocked):
        generation.generate("질문")

    assert client.responses.calls == []


def test_the_real_adapters_429_is_an_ordinary_system_failure_not_a_budget_block(monkeypatch) -> None:
    openai = pytest.importorskip("openai")
    import httpx

    response = httpx.Response(429, request=httpx.Request("POST", "https://api.openai.com/v1/responses"))
    error = openai.RateLimitError("rate limited", response=response, body=None)
    client = StubClient(None, error)
    settings = guarded_settings()
    stack = stack_for(adapter_for(settings, client), handle(Reserver()), settings)
    generation, _ = stage_llms(stack)

    with pytest.raises(SystemFailure) as caught:
        generation.generate("질문")

    assert not isinstance(caught.value, BudgetBlocked)  # (P-20: the provider's own limit is not the guard's)
    assert caught.value.component is FailedComponent.LLM


# ----------------------------------------------------------------------------- production


@pytest.mark.parametrize("environment", ["local", "test"])
def test_outside_production_a_provider_without_the_guard_is_allowed(environment) -> None:
    require_budget_guard_for_serving(Settings(environment=environment))


def production(**over) -> Settings:
    return Settings(
        environment="production", admin_bearer_secret="A" * 43, cors_allow_origins=("https://example.org",), **over
    )


def test_production_with_a_provider_and_the_guard_off_does_not_start() -> None:
    with pytest.raises(ValueError, match="DASK_BUDGET_GUARD_MODE"):
        require_budget_guard_for_serving(production())


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_production_with_the_guard_on_may_start(mode) -> None:
    require_budget_guard_for_serving(
        production(
            budget_guard_mode=mode, budget_monthly_krw=Decimal(5000),
            **{**PG, "database_url": "postgresql+psycopg://dask_app@127.0.0.1:5433/dask"},
        )
    )


# ---------------------------------------------------------------- single exit (ADR-023 P-3)


def python_files():
    return [p for p in SRC.rglob("*.py") if "__pycache__" not in p.parts]


def test_the_provider_sdk_is_imported_only_by_the_adapter() -> None:
    importers = set()
    for path in python_files():
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            if any(name == "openai" or name.startswith("openai.") for name in names):
                importers.add(str(path.relative_to(SRC)))
    assert importers <= {"infrastructure/llm/openai_responses.py", "infrastructure/llm/openai_usage.py"}, importers


def test_the_adapter_is_constructed_only_by_build_openai_llm() -> None:
    constructors = []
    for path in python_files():
        tree = ast.parse(path.read_text())
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) == "OpenAIResponsesLLM":
                scope = node
                while scope in parents and not isinstance(scope, ast.FunctionDef):
                    scope = parents[scope]
                constructors.append((str(path.relative_to(SRC)), getattr(scope, "name", "<module>")))
    assert sorted(set(constructors)) == [("composition_root/wiring.py", "build_openai_llm")], constructors


def test_the_guard_wrapper_is_applied_only_where_the_pipeline_is_assembled() -> None:
    appliers = []
    for path in python_files():
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "BudgetGuardedLLM":
                appliers.append(str(path.relative_to(SRC)))
    assert set(appliers) == {"composition_root/wiring.py"}
    assert appliers.count("composition_root/wiring.py") == 2  # CONTEXTUALIZE and GENERATION, nothing else


# ------------------------------------------------------------------------------ lifecycle


def test_a_runtime_given_a_handle_does_not_close_it_but_one_it_built_is_closed_first(monkeypatch) -> None:
    order: list[str] = []
    settings = Settings(environment="test", corpus_manifest_path=None, admin_bearer_secret="A" * 43)
    monkeypatch.setattr(wiring, "build_embedding", lambda s: HashEmbedding())

    injected = dataclasses.replace(handle(), close=lambda: order.append("injected"))
    runtime = wiring.build_chat_runtime(settings, llm=AdmittedLLM(), budget_guard=injected)
    runtime.close()
    assert order == []  # the caller who passed it in owns closing it

    built = dataclasses.replace(handle(), close=lambda: order.append("built"))
    monkeypatch.setattr(wiring, "build_budget_guard", lambda s: built)
    runtime = wiring.build_chat_runtime(settings, llm=AdmittedLLM())
    runtime.close()
    assert order == ["built"] and runtime.budget_guard is built


def test_a_start_that_fails_after_the_guard_was_built_closes_it(monkeypatch) -> None:
    closed: list[str] = []
    settings = Settings(environment="test", corpus_manifest_path=None)
    monkeypatch.setattr(wiring, "build_embedding", lambda s: HashEmbedding())
    built = dataclasses.replace(handle(), close=lambda: closed.append("guard"))
    monkeypatch.setattr(wiring, "build_budget_guard", lambda s: built)

    class Open(AdmittedLLM):
        admission_required = False  # refused at assembly: the start fails after the guard exists

    with pytest.raises(ValueError):
        wiring.build_chat_runtime(settings, llm=Open())

    assert closed == ["guard"]
