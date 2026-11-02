"""`BudgetGuardedLLM`, the check groups, the configuration fingerprint (M11-4 S5, ADR-023 §3.1).

No database here: the reserver is a stand-in, so what is pinned is the wrapper's own contract —

    order       the call is reserved *before* the provider is reached, and the provider sees the
                admission (`bind_call`) of exactly that reservation;
    fail closed a refusal, a reserver that raises anything, a clock that fails: the provider is not
                called, the caller gets `BudgetBlocked`, and no exception text leaks;
    unchanged   the provider's own result and exception pass through; the wrapped LLM's attributes read through;
    refuses     a configuration it cannot trust: an LLM that names no model, or whose output cap is not the
                one the reservation is computed with.

The PostgreSQL reservation transaction is `test_postgres_budget_guard.py`.
"""

from __future__ import annotations

import logging
import re
import socket
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

import dask.budget as budget
from dask.budget import (
    ALL_CHECKS,
    BudgetBlocked,
    BudgetConfig,
    BudgetGuardedLLM,
    BudgetReserver,
    CheckGroup,
    GuardState,
    BlockReason,
    config_fingerprint,
    decide,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM
from dask.usage import CallOutcome, UsagePurpose, UsageRecordingLLM, current_binding
from tests_app.test_budget_admission import PINNED, answer, build, recorded
from tests_app.test_budget_policy import CFG, MODEL, PRICE, T0, make_facts
from tests_app.test_token_usage import ListSink, one

UTC = timezone.utc
HEX32 = re.compile(r"[0-9a-f]{32}")


@pytest.fixture(autouse=True)
def no_network_and_no_real_client(monkeypatch):
    def boom(*_a, **_k):
        raise AssertionError("a wrapper test reached the network or built the real client")

    monkeypatch.setattr(socket.socket, "connect", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", boom)


class Reserver:
    """Records what it was asked to reserve; refuses or fails on demand."""

    def __init__(self, *, error: BaseException | None = None) -> None:
        self.calls: list[dict] = []
        self.error = error

    def reserve(self, **kwargs):
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return SimpleNamespace(**kwargs)


class Provider:
    """A stand-in LLM that names its model and output cap, and counts how often it is reached."""

    model = MODEL
    max_output_tokens = CFG.max_output_tokens

    def __init__(self, result: str = "답", error: BaseException | None = None) -> None:
        self.prompts: list[str] = []
        self.bindings: list = []
        self.result = result
        self.error = error

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        self.bindings.append(current_binding())
        if self.error is not None:
            raise self.error
        return self.result


def clock():
    return T0


def guarded(provider=None, reserver=None, *, config=CFG, now=clock, purpose=UsagePurpose.GENERATION):
    provider = Provider() if provider is None else provider
    reserver = Reserver() if reserver is None else reserver
    return BudgetGuardedLLM(provider, purpose, reserver, config=config, clock=now), provider, reserver


# ------------------------------------------------------------------------- the order


def test_the_call_is_reserved_before_the_provider_and_the_provider_sees_that_admission():
    llm, provider, reserver = guarded()

    assert llm.generate("질문입니다") == "답"

    (reserved,) = reserver.calls
    assert HEX32.fullmatch(reserved["call_id"])
    assert reserved["occurred_at"] == T0
    assert reserved["purpose"] is UsagePurpose.GENERATION
    assert reserved["model"] == MODEL
    assert reserved["prompt_bytes"] == len("질문입니다".encode("utf-8")) == 15  # bytes, not characters
    (binding,) = provider.bindings
    assert binding is not None
    assert (binding.call_id, binding.occurred_at) == (reserved["call_id"], T0)


def test_the_binding_does_not_outlive_the_call():
    llm, provider, _ = guarded()
    llm.generate("q")
    assert current_binding() is None


def test_each_call_is_a_new_call_id():
    llm, _, reserver = guarded()
    for _ in range(5):
        llm.generate("q")
    ids = [c["call_id"] for c in reserver.calls]
    assert len(set(ids)) == 5


def test_the_clock_is_read_once_per_call_and_its_time_is_the_one_reserved_and_bound():
    seen = []

    def ticking():
        seen.append(T0 + timedelta(seconds=len(seen)))
        return seen[-1]

    llm, provider, reserver = guarded(now=ticking)
    llm.generate("a")
    llm.generate("b")

    assert len(seen) == 2
    assert [c["occurred_at"] for c in reserver.calls] == seen
    assert [b.occurred_at for b in provider.bindings] == seen


# --------------------------------------------------------------------- fail closed


def blocked(*reasons, state=GuardState.ENFORCE):
    return BudgetBlocked(reasons or (BlockReason.BUDGET_EXHAUSTED,), state=state)


def test_a_refusal_never_reaches_the_provider_and_is_not_rewrapped():
    refusal = blocked(BlockReason.BUDGET_EXHAUSTED)
    llm, provider, _ = guarded(reserver=Reserver(error=refusal))

    with pytest.raises(BudgetBlocked) as caught:
        llm.generate("q")

    assert caught.value is refusal  # the reasons the reserver found are the reasons the caller sees
    assert provider.prompts == []


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("password=hunter2 postgresql://u:p@host/db"),
        OSError("connection refused"),
        TimeoutError(),
        KeyError("x"),
        ValueError("bad"),
    ],
)
def test_any_failure_to_reserve_blocks_as_guard_unavailable_and_leaks_nothing(error, caplog):
    llm, provider, _ = guarded(reserver=Reserver(error=error))

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(BudgetBlocked) as caught:
            llm.generate("q")

    assert provider.prompts == []
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
    assert caught.value.state is GuardState.ENFORCE
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    text = caplog.text + str(caught.value) + repr(caught.value)
    assert "hunter2" not in text and "postgresql://" not in text  # class name only (NFR-S05)
    (record,) = [r for r in caplog.records if r.name == "dask.budget"]
    assert record.error_type == type(error).__name__
    assert record.purpose == "GENERATION"


def test_a_clock_that_fails_blocks_the_call_too():
    def broken():
        raise RuntimeError("clock")

    llm, provider, reserver = guarded(now=broken)

    with pytest.raises(BudgetBlocked) as caught:
        llm.generate("q")

    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
    assert reserver.calls == [] and provider.prompts == []


def test_a_naive_clock_value_blocks_rather_than_reserving_against_an_unknown_month():
    llm, provider, reserver = guarded(reserver=BadTimeReserver(), now=lambda: datetime(2026, 10, 10, 3, 0))

    with pytest.raises(BudgetBlocked):
        llm.generate("q")
    assert provider.prompts == []


class BadTimeReserver:
    """Stands for the real reserver, which rejects a naive instant (`month_of` raises)."""

    def reserve(self, *, occurred_at, **_):
        budget.month_of(occurred_at)


def test_a_blocked_error_is_the_llm_system_failure_with_a_fixed_message():
    error = blocked()
    assert isinstance(error, SystemFailure)
    assert error.component is FailedComponent.LLM
    assert "budget" in str(error) and "gpt" not in str(error)


@pytest.mark.parametrize("bad", ["", "   ", "\n\t", None, 7, b"bytes"])
def test_a_prompt_the_adapter_would_refuse_is_refused_before_anything_is_reserved(bad):
    llm, provider, reserver = guarded()
    with pytest.raises(ValueError):
        llm.generate(bad)
    assert reserver.calls == [] and provider.prompts == []


# -------------------------------------------------------------- nothing else changes


def test_the_providers_failure_passes_through_untouched():
    boom = RuntimeError("provider down")
    llm, _, reserver = guarded(provider=Provider(error=boom))

    with pytest.raises(RuntimeError) as caught:
        llm.generate("q")

    assert caught.value is boom
    assert len(reserver.calls) == 1  # the reservation stands: it is settled by the ledger or kept


def test_a_budget_error_raised_by_the_provider_side_is_not_mistaken_for_a_refusal():
    # BudgetBlocked from *inside* the provider call is the provider's own exception: it passes through.
    inner = blocked(BlockReason.PRICE_MISSING)
    llm, _, _ = guarded(provider=Provider(error=inner))
    with pytest.raises(BudgetBlocked) as caught:
        llm.generate("q")
    assert caught.value is inner


def test_the_wrapped_llms_attributes_read_through():
    llm, provider, _ = guarded()
    assert llm.model == MODEL
    assert llm.max_output_tokens == CFG.max_output_tokens
    with pytest.raises(AttributeError):
        llm.no_such_attribute


def test_a_wrapper_whose_inner_is_not_set_raises_attribute_error_not_recursion():
    ghost = BudgetGuardedLLM.__new__(BudgetGuardedLLM)
    with pytest.raises(AttributeError):
        ghost.model


# ------------------------------------------------------------ construction refusals


def test_construction_refuses_what_it_cannot_trust():
    class NoModel(Provider):
        model = None

    class BlankModel(Provider):
        model = "  "

    class NoCap(Provider):
        max_output_tokens = None

    class OtherCap(Provider):
        max_output_tokens = CFG.max_output_tokens + 1

    class BoolCap(Provider):
        max_output_tokens = True

    class NoGenerate:
        model = MODEL
        max_output_tokens = CFG.max_output_tokens

    for bad in (NoModel(), BlankModel(), NoCap(), OtherCap(), BoolCap()):
        with pytest.raises(ValueError):
            BudgetGuardedLLM(bad, UsagePurpose.GENERATION, Reserver(), config=CFG, clock=clock)
    with pytest.raises(TypeError):
        BudgetGuardedLLM(NoGenerate(), UsagePurpose.GENERATION, Reserver(), config=CFG, clock=clock)
    with pytest.raises(TypeError):
        BudgetGuardedLLM(Provider(), "GENERATION", Reserver(), config=CFG, clock=clock)
    with pytest.raises(TypeError):
        BudgetGuardedLLM(Provider(), UsagePurpose.GENERATION, object(), config=CFG, clock=clock)
    with pytest.raises(TypeError):
        BudgetGuardedLLM(Provider(), UsagePurpose.GENERATION, Reserver(), config=CFG, clock=None)


def test_the_reserver_protocol_is_structural():
    assert isinstance(Reserver(), BudgetReserver)
    assert not isinstance(object(), BudgetReserver)


# ------------------------------------------------- the real chain: guard → ledger → adapter


def chain(*, reserver=None, response=None, error=None, config=CFG):
    adapter, client = build(response, error, max_output_tokens=config.max_output_tokens)
    sink = ListSink()
    recording = UsageRecordingLLM(adapter, UsagePurpose.GENERATION, sink)
    reserver = Reserver() if reserver is None else reserver
    llm = BudgetGuardedLLM(recording, UsagePurpose.GENERATION, reserver, config=config, clock=clock)
    return llm, client, sink, reserver


def test_the_ledger_row_and_the_reservation_are_one_call():
    llm, client, sink, reserver = chain()

    assert llm.generate("질문") == "완성"

    (reserved,) = reserver.calls
    record = one(sink)
    assert record.call_id == reserved["call_id"]
    assert record.occurred_at == T0
    assert record.outcome is CallOutcome.SUCCEEDED
    assert len(client.responses.calls) == 1


def test_a_refused_call_leaves_no_ledger_row_and_sends_nothing():
    llm, client, sink, _ = chain(reserver=Reserver(error=blocked()))

    with pytest.raises(BudgetBlocked):
        llm.generate("질문")

    assert client.responses.calls == [] and sink.records == []


def test_the_adapter_refuses_to_send_without_the_guard_even_if_the_guard_is_bypassed():
    adapter, client = build(max_output_tokens=CFG.max_output_tokens)
    unguarded = UsageRecordingLLM(adapter, UsagePurpose.GENERATION, ListSink())

    with pytest.raises(Exception):
        unguarded.generate("질문")

    assert client.responses.calls == []


def test_a_provider_failure_still_writes_its_ledger_row_under_the_reserved_call_id():
    llm, client, sink, reserver = chain(error=RuntimeError("down"))

    with pytest.raises(Exception):
        llm.generate("질문")

    assert one(sink).call_id == reserver.calls[0]["call_id"]


# --------------------------------------------------------------------- check groups


def test_a_partial_guard_is_never_ready_and_says_so():
    facts = make_facts()
    full = decide(facts, CFG, state=GuardState.ENFORCE)
    core = decide(facts, CFG, state=GuardState.ENFORCE, checks=frozenset({CheckGroup.CORE}))

    assert full.ready and full.complete and full.checks == ALL_CHECKS
    assert core.admit and not core.ready and not core.complete
    assert core.checks == frozenset({CheckGroup.CORE})
    assert core.quote == full.quote  # the reservation itself does not depend on the groups


@pytest.mark.parametrize(
    "checks",
    [
        frozenset({CheckGroup.CORE}),
        frozenset({CheckGroup.CORE, CheckGroup.ASSUMPTIONS}),
        frozenset({CheckGroup.CORE, CheckGroup.CONTINUITY}),
    ],
)
def test_no_proper_subset_of_the_groups_is_ever_ready(checks):
    assert not decide(make_facts(), CFG, state=GuardState.ENFORCE, checks=checks).ready


def test_the_core_checks_cannot_be_left_out():
    with pytest.raises(ValueError):
        decide(make_facts(), CFG, state=GuardState.ENFORCE, checks=frozenset({CheckGroup.CONTINUITY}))


def test_the_core_group_alone_ignores_the_attestation_and_the_continuity_facts():
    # S5 has no attestation or checkpoint to read; it must not pretend to, nor be blocked for lack of them.
    facts = make_facts(price=budget.PriceFacts(PRICE, T0 - timedelta(days=1), None), continuity_start=None)
    core = decide(facts, CFG, state=GuardState.ENFORCE, checks=frozenset({CheckGroup.CORE}))
    assert core.admit and core.reasons == ()
    assert not decide(facts, CFG, state=GuardState.ENFORCE).admit  # the full set does look


def test_the_core_group_still_blocks_what_it_owns():
    stale = make_facts(price=budget.PriceFacts(PRICE, T0 - timedelta(days=99), None))
    missing = make_facts(price=None)
    big = make_facts(prompt_bytes=CFG.max_prompt_bytes + 1)
    core = frozenset({CheckGroup.CORE})
    assert BlockReason.PRICE_STALE in decide(stale, CFG, state=GuardState.ENFORCE, checks=core).reasons
    assert BlockReason.PRICE_MISSING in decide(missing, CFG, state=GuardState.ENFORCE, checks=core).reasons
    assert BlockReason.PROMPT_TOO_LARGE in decide(big, CFG, state=GuardState.ENFORCE, checks=core).reasons


def test_an_incomplete_status_never_reads_as_ready():
    for state in (GuardState.SHADOW, GuardState.ENFORCE, GuardState.SHADOW_EXPIRED):
        for ready in (True, False):
            line = budget.status_line(state, ready, (), complete=False)
            assert "ready=true" not in line and "enforce_ready=true" not in line
            assert "INCOMPLETE" in line
            message = budget.startup_message(state, ready, (), complete=False)
            assert "ready=true" not in message.text and "budget guard ready" not in message.text
            assert message.level == "WARNING"
    assert budget.status_line(GuardState.OFF, True, (), complete=False) == "OFF"


def test_a_complete_status_is_unchanged():
    assert budget.status_line(GuardState.ENFORCE, True) == "ENFORCE ready=true"
    assert budget.startup_message(GuardState.ENFORCE, True).text == "budget guard ready: state=ENFORCE ready=true"


# ------------------------------------------------------------------- the fingerprint


def test_the_fingerprint_is_stable_and_hex():
    one_ = config_fingerprint(CFG, model=MODEL)
    assert re.fullmatch(r"[0-9a-f]{64}", one_)
    assert one_ == config_fingerprint(CFG, model=MODEL)
    assert one_ == config_fingerprint(
        BudgetConfig(
            krw_per_usd_ceiling=Decimal("1500.00"),  # 1500 == 1500.00: one configuration
            max_output_tokens=CFG.max_output_tokens,
            unknown_call_penalty_usd=Decimal("0.0500"),
        ),
        model=MODEL,
    )


@pytest.mark.parametrize(
    "change",
    [
        dict(krw_per_usd_ceiling=Decimal(1501)),
        dict(max_output_tokens=CFG.max_output_tokens + 1),
        dict(unknown_call_penalty_usd=Decimal("0.06")),
        dict(monthly_budget_krw=Decimal(4999)),
        dict(usable_ratio=Decimal("0.8")),
        dict(input_overhead_tokens=257),
        dict(max_prompt_bytes=65537),
        dict(shadow_max_days=6),
        dict(observation_settle_hours=23),
        dict(reconciliation_warn_days=9),
        dict(reconciliation_block_days=15),
        dict(price_max_age_days=34),
        dict(assumption_max_age_days=34),
        dict(provider_timeout_seconds=61),
        dict(grace_seconds=31),
    ],
)
def test_every_setting_changes_the_fingerprint(change):
    import dataclasses

    other = dataclasses.replace(CFG, **change)
    assert config_fingerprint(other, model=MODEL) != config_fingerprint(CFG, model=MODEL)


def test_the_model_changes_the_fingerprint_and_nothing_secret_is_in_it():
    assert config_fingerprint(CFG, model="gpt-5.4") != config_fingerprint(CFG, model=MODEL)
    assert config_fingerprint(CFG, model=None) != config_fingerprint(CFG, model=MODEL)


# ----------------------------------------------------- a call that goes out by design without a reservation


class UnreservedReserver(Reserver):
    """`OFF`, or `SHADOW` and a call that cannot be priced: the guard lets it out and reserves nothing."""

    def reserve(self, **kwargs):
        self.calls.append(kwargs)
        return None


def test_a_call_the_guard_lets_out_unreserved_still_goes_out_with_its_admission():
    llm, provider, reserver = guarded(reserver=UnreservedReserver())

    assert llm.generate("질문") == "답"

    (reserved,) = reserver.calls
    (binding,) = provider.bindings
    assert binding is not None and binding.call_id == reserved["call_id"]  # the adapter still sends only under it


def test_the_none_of_an_unreserved_call_is_not_mistaken_for_a_failure():
    llm, provider, _ = guarded(reserver=UnreservedReserver())
    for _ in range(3):
        llm.generate("q")
    assert len(provider.prompts) == 3
