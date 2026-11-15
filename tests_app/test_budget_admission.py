"""M11-4 S3 — the admitted call: binding, `admission_required`, the service tier, response checks.

What is pinned here (ADR-023 §3.1, §3.3.1):

* with `admission_required`, the adapter never reaches the provider unless the budget guard
  bound this call — and one binding lets one request out, whatever happens to it;
* the reservation and the ledger row are the same call: the same `call_id`, the same
  `occurred_at`;
* the binding lives in a `ContextVar`: it is restored on every exit, and concurrent requests
  never see each other's;
* a response that does not say it ran on a verified tier, or that a model other than the
  configured one served it, is recorded as unverified — it is never taken at its word, and the
  caller still gets its answer;
* nothing that builds the adapter today sends a different request or sees a different record.

No test calls the OpenAI API: the client is a stand-in, and an autouse fixture makes any attempt
to open a socket or to build the real client fail the test.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import re
import socket
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import dask.budget as budget
import dask.usage as usage_module
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import (
    OpenAIResponsesLLM,
    ServiceTierAttestation,
    ServiceTierPolicy,
)
from dask.infrastructure.llm.openai_usage import extract_response_meta
from dask.usage import (
    KNOWN_SERVICE_TIERS,
    VERIFIED_SERVICE_TIERS,
    CallBinding,
    CallOutcome,
    LoggingUsageSink,
    ResponseCheck,
    ResponseMeta,
    TokenUsage,
    UnverifiedReason,
    UsagePurpose,
    UsageRecord,
    UsageRecordingLLM,
    UsageStatus,
    bind_call,
    current_binding,
    report_usage,
    response_model_matches,
)
from tests_app.test_openai_adapter import StubClient, message, text_part
from tests_app.test_token_usage import ListSink, one, sdk_response, sdk_usage

UTC = timezone.utc
MODEL = "gpt-5.4-mini"
SNAPSHOT = "gpt-5.4-mini-2026-03-17"
START = datetime(2026, 10, 10, 3, 0, tzinfo=UTC)
CALL_ID = "ab" * 16
HEX32 = re.compile(r"[0-9a-f]{32}")
PINNED = ServiceTierPolicy.PINNED_DEFAULT
ATTESTED = ServiceTierPolicy.PROJECT_ATTESTED_DEFAULT


@pytest.fixture(autouse=True)
def no_network_and_no_real_client(monkeypatch):
    def boom(*_a, **_k):
        raise AssertionError("an admission test reached the network or built the real client")

    monkeypatch.setattr(socket.socket, "connect", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", boom)


# ------------------------------------------------------------------------------ helpers


def answer(*, tier: object = "default", model: object = SNAPSHOT, usage: bool = True):
    """A provider response that says what tier and model served it (or does not)."""
    response = message(text_part("완성"))
    response.usage = (
        SimpleNamespace(input_tokens=100, output_tokens=20, input_tokens_details=SimpleNamespace(cached_tokens=0))
        if usage
        else None
    )
    if tier != "absent":
        response.service_tier = tier
    if model != "absent":
        response.model = model
    return response


def attestation(checked_at: datetime = START - timedelta(days=1), **over) -> ServiceTierAttestation:
    fields = dict(attested_by="operator", checked_at=checked_at, evidence_urls=("https://example.test/evidence",))
    fields.update(over)
    return ServiceTierAttestation(**fields)


def build(response=None, error: Exception | None = None, *, policy=PINNED, admission=True, **over):
    client = StubClient(answer() if response is None else response, error)
    fields = dict(model=MODEL, max_output_tokens=1024, timeout_seconds=30.0, client=client)
    if policy is ATTESTED and "tier_attestation" not in over:
        over["tier_attestation"] = attestation()
    over.setdefault("now", lambda: START)  # the adapter's clock is injected, never the machine's (the dates here are fixed)
    fields.update(over)
    llm = OpenAIResponsesLLM(admission_required=admission, service_tier_policy=policy, **fields)
    return llm, client


def recorded(llm, purpose=UsagePurpose.GENERATION):
    sink = ListSink()
    return UsageRecordingLLM(llm, purpose, sink), sink


def admitted(call_id: str = CALL_ID, at: datetime = START):
    return bind_call(call_id, at)


# ------------------------------------------------------------------------ the binding


@pytest.mark.parametrize("bad", ["", "ab" * 15, "AB" * 16, "zz" * 16, "ab" * 16 + "0", None, 7, b"ab" * 16])
def test_a_malformed_call_id_is_refused(bad):
    with pytest.raises((ValueError, TypeError)):
        bind_call(bad, START)


@pytest.mark.parametrize("bad", [datetime(2026, 10, 10, 3, 0), "2026-10-10", None, 0])
def test_a_naive_or_non_datetime_start_is_refused(bad):
    with pytest.raises((ValueError, TypeError)):
        bind_call(CALL_ID, bad)


def test_the_binding_is_visible_inside_the_block_only():
    assert current_binding() is None
    with admitted() as binding:
        assert current_binding() is binding
        assert isinstance(binding, CallBinding)
        assert (binding.call_id, binding.occurred_at) == (CALL_ID, START)
    assert current_binding() is None


def test_each_use_of_a_binding_can_be_taken_once_and_independently():
    binding = CallBinding(CALL_ID, START)
    assert [binding.claim_for_send(), binding.claim_for_send()] == [True, False]
    assert [binding.claim_for_record(), binding.claim_for_record()] == [True, False]  # a different turn


def test_a_binding_hands_out_each_claim_to_exactly_one_of_many_threads():
    binding = CallBinding(CALL_ID, START)
    with ThreadPoolExecutor(32) as pool:
        sends = list(pool.map(lambda _: binding.claim_for_send(), range(64)))
        records = list(pool.map(lambda _: binding.claim_for_record(), range(64)))
    assert (sends.count(True), records.count(True)) == (1, 1)


# -------------------------------------------------- 1. no admission, no provider request


def test_without_a_binding_the_provider_is_never_reached():
    llm, client = build()
    with pytest.raises(SystemFailure) as caught:
        llm.generate("프롬프트")
    assert caught.value.component is FailedComponent.LLM and client.responses.calls == []
    assert "admitted" in caught.value.message and CALL_ID not in caught.value.message


def test_an_admitted_call_reaches_the_provider_once():
    llm, client = build()
    with admitted():
        assert llm.generate("프롬프트") == "완성"
    assert len(client.responses.calls) == 1


def test_one_admission_lets_one_request_out_even_if_the_first_failed():
    llm, client = build(error=RuntimeError("provider down"))
    with admitted():
        with pytest.raises(SystemFailure):
            llm.generate("첫 번째")  # sent, and failed
        with pytest.raises(SystemFailure) as caught:
            llm.generate("두 번째")  # a retry is a new call: it needs its own admission
    assert len(client.responses.calls) == 1 and "admitted" in caught.value.message


def test_a_finished_admission_admits_nothing():
    llm, client = build()
    with admitted():
        llm.generate("프롬프트")
    with pytest.raises(SystemFailure):
        llm.generate("프롬프트")
    assert len(client.responses.calls) == 1


def test_an_invalid_prompt_is_refused_without_using_up_the_admission():
    llm, client = build()
    with admitted() as binding:
        with pytest.raises(ValueError):
            llm.generate("   ")
        assert llm.generate("프롬프트") == "완성"  # the admission was still there
        assert not binding.claim_for_send()  # ...and is now spent
    assert len(client.responses.calls) == 1


def test_a_thread_started_inside_the_block_does_not_inherit_the_admission():
    llm, client = build()
    outcome: list[object] = []

    def worker():
        try:
            llm.generate("프롬프트")
            outcome.append("sent")
        except SystemFailure:
            outcome.append("refused")

    with admitted():
        thread = threading.Thread(target=worker)
        thread.start()
        thread.join()
    assert outcome == ["refused"] and client.responses.calls == []


def test_a_shared_admission_lets_only_one_of_many_concurrent_senders_out():
    llm, client = build()
    results: list[str] = []
    lock = threading.Lock()
    with admitted():
        ctx = contextvars.copy_context()  # every worker below runs inside the same admission

    def attempt(_):
        try:
            ctx.run(llm.generate, "프롬프트")
            outcome = "sent"
        except SystemFailure:
            outcome = "refused"
        with lock:
            results.append(outcome)

    with ThreadPoolExecutor(24) as pool:
        list(pool.map(attempt, range(24)))
    assert results.count("sent") == 1 and results.count("refused") == 23
    assert len(client.responses.calls) == 1


def test_the_whole_chain_wrapper_over_adapter_needs_and_uses_the_admission():
    llm, client = build()
    wrapper, sink = recorded(llm)
    with pytest.raises(SystemFailure):
        wrapper.generate("프롬프트")  # no admission: refused before the provider, and recorded as a failed call NOT SENT
    assert client.responses.calls == []
    refused = one(sink)
    # (M11-4 R3: the adapter said it refused before any request existed, so this is "not sent", not "no response")
    assert (refused.outcome, refused.usage_status) == (CallOutcome.FAILED, UsageStatus.NOT_SENT)
    with admitted():
        assert wrapper.generate("프롬프트") == "완성"
    assert len(client.responses.calls) == 1


# ----------------------------------------------------------- adapter construction rules


def test_a_guarded_adapter_must_pin_or_attest_a_tier():
    with pytest.raises(ValueError):
        OpenAIResponsesLLM(
            model=MODEL, max_output_tokens=1, timeout_seconds=1.0, client=StubClient(), admission_required=True
        )  # the default policy is UNSPECIFIED


@pytest.mark.parametrize(
    "bad",
    [dict(admission_required=1), dict(service_tier_policy="PINNED_DEFAULT"), dict(attestation_max_age=timedelta(0)),
     dict(attestation_max_age=35)],
)
def test_bad_constructor_values_are_refused(bad):
    with pytest.raises(ValueError):
        OpenAIResponsesLLM(model=MODEL, max_output_tokens=1, timeout_seconds=1.0, client=StubClient(), **bad)


def test_the_adapter_exposes_what_the_guard_needs_to_read():
    llm, _ = build(max_output_tokens=2048)
    assert (llm.max_output_tokens, llm.service_tier_policy, llm.admission_required) == (2048, PINNED, True)
    assert llm.model == MODEL
    default = OpenAIResponsesLLM(model=MODEL, max_output_tokens=7, timeout_seconds=1.0, client=StubClient())
    assert (default.service_tier_policy, default.admission_required) == (ServiceTierPolicy.UNSPECIFIED, False)


def test_the_policy_names_match_the_strings_a_price_attestation_carries():
    assert {p.value for p in ServiceTierPolicy} - {"UNSPECIFIED"} == set(budget.SERVICE_TIER_POLICIES)


# ------------------------------------------------------------------- the service tier


def test_a_pinned_adapter_asks_for_the_default_tier_and_nothing_else_new():
    llm, client = build()
    with admitted():
        llm.generate("프롬프트")
    call = client.responses.calls[0]
    assert call["service_tier"] == "default"
    assert set(call) == {"model", "input", "max_output_tokens", "store", "service_tier"}
    assert call["store"] is False and call["max_output_tokens"] == 1024


def test_an_attested_adapter_asks_for_no_tier_and_says_what_it_relies_on():
    llm, client = build(policy=ATTESTED)
    with admitted():
        llm.generate("프롬프트")
    assert "service_tier" not in client.responses.calls[0]


def test_an_attestation_is_a_dated_statement_with_evidence_not_a_flag():
    for bad in (
        dict(attested_by=""), dict(attested_by="  "), dict(attested_by=None),
        dict(evidence_urls=()), dict(evidence_urls=["https://example.test/x"]),  # a list, not a tuple
        dict(evidence_urls=("http://example.test/x",)), dict(evidence_urls=("https://",)),
        dict(evidence_urls=("https://example.test/a b",)), dict(evidence_urls=("https://ok.test/x", "ftp://no")),
        dict(checked_at=datetime(2026, 10, 9)), dict(checked_at="2026-10-09"),
    ):
        with pytest.raises(ValueError):
            attestation(**bad)


def test_attesting_needs_the_attestation_and_only_attesting_takes_one():
    with pytest.raises(ValueError):
        build(policy=ATTESTED, tier_attestation=None)
    with pytest.raises(ValueError):
        build(policy=ATTESTED, tier_attestation=True)
    for policy in (PINNED, ServiceTierPolicy.UNSPECIFIED):
        with pytest.raises(ValueError):
            build(policy=policy, admission=False, tier_attestation=attestation())


@pytest.mark.parametrize(
    ("age", "ok"),
    [
        (timedelta(days=35) - timedelta(seconds=1), True),
        (timedelta(days=35), False),  # exactly the limit is already over
        (timedelta(days=90), False),
        (timedelta(0), True),
        (timedelta(seconds=-1), False),  # dated in the future
    ],
)
def test_an_expired_or_future_dated_attestation_fails_the_call_before_any_request(age, ok):
    llm, client = build(policy=ATTESTED, tier_attestation=attestation(START - age), now=lambda: START)
    with admitted() as binding:
        if ok:
            assert llm.generate("프롬프트") == "완성"
        else:
            with pytest.raises(SystemFailure) as caught:
                llm.generate("프롬프트")
            assert "attestation" in caught.value.message and client.responses.calls == []
            assert binding.claim_for_send()  # a call that could not be sent did not burn its admission


def test_the_attestation_is_judged_on_every_call_not_once_at_construction():
    clock = [START]
    llm, client = build(policy=ATTESTED, tier_attestation=attestation(START - timedelta(days=30)),
                        now=lambda: clock[0], admission=False)
    assert llm.generate("프롬프트") == "완성"
    clock[0] = START + timedelta(days=6)  # now 36 days old
    with pytest.raises(SystemFailure):
        llm.generate("프롬프트")
    assert len(client.responses.calls) == 1


def test_a_custom_age_limit_is_honoured():
    llm, client = build(policy=ATTESTED, tier_attestation=attestation(START - timedelta(days=8)),
                        attestation_max_age=timedelta(days=7), now=lambda: START, admission=False)
    with pytest.raises(SystemFailure):
        llm.generate("프롬프트")
    assert client.responses.calls == []


def test_changing_the_policy_does_not_make_an_unverified_response_look_verified():
    llm, _ = build(response=answer(tier="flex"), policy=ATTESTED)
    wrapper, sink = recorded(llm)
    with admitted():
        assert wrapper.generate("프롬프트") == "완성"
    record = one(sink)
    assert record.response_check is ResponseCheck.UNVERIFIED and record.service_tier == "flex"
    assert UnverifiedReason.SERVICE_TIER in record.unverified_reasons


# ------------------------------------------------ 2. one call: the same id and the same start


def test_the_ledger_record_carries_the_admitted_call_id_and_start():
    wrapper, sink = recorded(build()[0])
    with admitted():
        wrapper.generate("프롬프트")
    record = one(sink)
    assert (record.call_id, record.occurred_at) == (CALL_ID, START)  # not a new id, not "now"
    assert record.response_check is ResponseCheck.VERIFIED


def test_a_failed_admitted_call_is_settled_under_the_same_id_and_start():
    wrapper, sink = recorded(build(error=RuntimeError("boom"))[0])
    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("프롬프트")
    record = one(sink)
    assert (record.call_id, record.occurred_at) == (CALL_ID, START)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.NO_RESPONSE)


def test_a_call_with_no_admission_keeps_the_old_behaviour_a_fresh_id_and_the_present_time():
    wrapper, sink = recorded(build(admission=False, policy=ServiceTierPolicy.UNSPECIFIED)[0])
    before = datetime.now(UTC)
    wrapper.generate("프롬프트")
    wrapper.generate("프롬프트")
    first, second = sink.records
    assert HEX32.fullmatch(first.call_id) and first.call_id != second.call_id
    assert before <= first.occurred_at <= datetime.now(UTC)


def test_a_second_call_under_one_admission_gets_an_id_of_its_own():
    wrapper, sink = recorded(build(admission=False, policy=PINNED)[0])
    with admitted():
        wrapper.generate("하나")
        wrapper.generate("둘")  # no admission of its own: it must not reuse the first one's key
    first, second = sink.records
    assert first.call_id == CALL_ID
    assert second.call_id != CALL_ID and HEX32.fullmatch(second.call_id)
    assert second.occurred_at != START


def test_two_wrappers_over_one_admission_settle_it_once():
    llm, _ = build(admission=False, policy=PINNED)
    contextualize, sink_c = recorded(llm, UsagePurpose.CONTEXTUALIZE)
    generate, sink_g = recorded(llm, UsagePurpose.GENERATION)
    with admitted():
        contextualize.generate("맥락화")
        generate.generate("생성")
    assert one(sink_c).call_id == CALL_ID and one(sink_g).call_id != CALL_ID


# --------------------------------------------------- 3. the context variable is restored


def test_the_binding_is_restored_after_an_exception_inside_the_block():
    with pytest.raises(RuntimeError):
        with admitted():
            raise RuntimeError("inside")
    assert current_binding() is None


def test_the_binding_is_restored_after_the_adapter_raises_inside_the_block():
    wrapper, _ = recorded(build(error=RuntimeError("boom"))[0])
    with pytest.raises(SystemFailure):
        with admitted():
            wrapper.generate("프롬프트")
    assert current_binding() is None


def test_the_binding_is_restored_after_a_base_exception():
    class Interrupt(BaseException):
        pass

    with pytest.raises(Interrupt):
        with admitted():
            raise Interrupt
    assert current_binding() is None


def test_nested_bindings_each_restore_the_one_outside():
    other = "cd" * 16
    with admitted() as outer:
        with bind_call(other, START + timedelta(seconds=1)) as inner:
            assert current_binding() is inner is not outer
            with pytest.raises(RuntimeError):
                with bind_call("ef" * 16, START):
                    raise RuntimeError
            assert current_binding() is inner  # the exception did not unwind past its own block
        assert current_binding() is outer
    assert current_binding() is None


def test_a_wrapper_leaves_the_binding_for_its_owner_to_close():
    wrapper, _ = recorded(build()[0])
    with admitted() as binding:
        wrapper.generate("프롬프트")
        assert current_binding() is binding
    assert current_binding() is None


def test_a_binding_that_cannot_be_reset_never_raises_from_the_block(monkeypatch):
    class Broken:
        def reset(self, _token):
            raise ValueError("token from another context")

        def set(self, _value):
            return object()

        def get(self):
            return None

    monkeypatch.setattr(usage_module, "_binding", Broken())
    with admitted():
        pass  # leaving the block must not raise


# ------------------------------------------------------------ 4. concurrent requests stay apart


def test_concurrent_requests_each_settle_their_own_admission():
    workers = 16
    barrier = threading.Barrier(workers)

    class Meeting:
        """A provider that holds every call until all of them are inside it at once."""

        calls = 0

        class responses:  # noqa: N801
            @staticmethod
            def create(**_kwargs):
                barrier.wait(timeout=10)
                return answer()

    llm = OpenAIResponsesLLM(
        model=MODEL, max_output_tokens=64, timeout_seconds=5.0, client=Meeting(),
        admission_required=True, service_tier_policy=PINNED,
    )
    ids = [f"{i:02x}" * 16 for i in range(workers)]
    starts = [START + timedelta(minutes=i) for i in range(workers)]

    def work(i):
        sink = ListSink()
        with bind_call(ids[i], starts[i]):
            UsageRecordingLLM(llm, UsagePurpose.GENERATION, sink).generate(f"질문 {i}")
        return one(sink)

    with ThreadPoolExecutor(workers) as pool:
        records = list(pool.map(work, range(workers)))
    assert [(r.call_id, r.occurred_at) for r in records] == list(zip(ids, starts, strict=True))
    assert all(r.response_check is ResponseCheck.VERIFIED for r in records)


def test_a_shared_wrapper_and_sink_keep_concurrent_admissions_apart():
    llm, _ = build()
    wrapper, sink = recorded(llm)
    ids = [f"{i:02x}" * 16 for i in range(20)]

    def work(i):
        with bind_call(ids[i], START + timedelta(minutes=i)):
            wrapper.generate(f"질문 {i}")

    with ThreadPoolExecutor(10) as pool:
        list(pool.map(work, range(20)))
    by_id = {r.call_id: r.occurred_at for r in sink.records}
    assert by_id == {ids[i]: START + timedelta(minutes=i) for i in range(20)}  # each id with its own start


def test_asynchronous_tasks_each_see_only_their_own_admission():
    llm, _ = build()
    wrapper, sink = recorded(llm)

    async def task(i):
        with bind_call(f"{i:02x}" * 16, START + timedelta(minutes=i)):
            await asyncio.sleep(0)  # every task is now inside its own block at once
            assert current_binding().call_id == f"{i:02x}" * 16
            await asyncio.sleep(0)
            wrapper.generate(f"질문 {i}")

    async def main():
        await asyncio.gather(*(task(i) for i in range(12)))

    asyncio.run(main())
    assert {r.call_id for r in sink.records} == {f"{i:02x}" * 16 for i in range(12)}
    assert all(r.occurred_at == START + timedelta(minutes=int(r.call_id[:2], 16)) for r in sink.records)


# --------------------------------- 5. what a response says about itself: verified or not


def check(response, *, configured=MODEL, usage_present=True):
    llm, _ = build(response=response, model=configured)
    wrapper, sink = recorded(llm)
    with admitted():
        text = wrapper.generate("프롬프트")
    return text, one(sink)


@pytest.mark.parametrize("model", [SNAPSHOT, MODEL, "gpt-5.4-mini-2030-12-31"])
def test_the_configured_model_or_a_dated_snapshot_of_it_with_the_default_tier_is_verified(model):
    text, record = check(answer(model=model))
    assert text == "완성"
    assert (record.response_check, record.unverified_reasons, record.service_tier) == (
        ResponseCheck.VERIFIED, (), "default",
    )
    assert record.response_model == model  # what the provider said, not what was configured
    assert record.usage == TokenUsage(100, 20, 0)


@pytest.mark.parametrize("tier", ["priority", "flex", "auto", "scale", "fast"])
def test_a_tier_whose_pricing_is_not_verified_is_unverified_and_is_written_down(tier):
    text, record = check(answer(tier=tier))
    assert text == "완성"  # the caller still gets the answer
    assert record.response_check is ResponseCheck.UNVERIFIED
    assert record.unverified_reasons == (UnverifiedReason.SERVICE_TIER,) and record.service_tier == tier


@pytest.mark.parametrize("tier", ["absent", None, "", "DEFAULT", "turbo", 5, "default\nforged=1"])
def test_an_absent_or_unrecognised_tier_is_unverified_and_not_written(tier):
    _, record = check(answer(tier=tier))
    assert record.response_check is ResponseCheck.UNVERIFIED
    assert record.unverified_reasons == (UnverifiedReason.SERVICE_TIER,) and record.service_tier is None


@pytest.mark.parametrize(
    "model",
    ["gpt-5.4", "gpt-5.4-mini-evil", "gpt-5.4-mini-2026-3-17", "gpt-5.4-mini-2026-03-17-x", "gpt-5.4-minimal",
     "other-model", "absent", None, "", "a b", 7],
)
def test_a_response_from_a_model_that_is_not_the_configured_one_is_unverified(model):
    text, record = check(answer(model=model))
    assert text == "완성"
    assert record.response_check is ResponseCheck.UNVERIFIED
    assert record.unverified_reasons == (UnverifiedReason.RESPONSE_MODEL,) and record.service_tier == "default"
    # what was observed is kept even when it is wrong, if it is a model name at all
    said = model if isinstance(model, str) and model != "absent" else None  # "absent" is the helper's "no field"
    assert record.response_model == (said if said and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}", said) else None)


def test_both_things_wrong_names_both_in_a_fixed_order():
    _, record = check(answer(tier="priority", model="gpt-5.4"))
    assert record.unverified_reasons == (UnverifiedReason.SERVICE_TIER, UnverifiedReason.RESPONSE_MODEL)


def test_a_dated_configured_model_matches_only_itself():
    _, same = check(answer(model=SNAPSHOT), configured=SNAPSHOT)
    assert same.response_check is ResponseCheck.VERIFIED
    _, other = check(answer(model="gpt-5.4-mini-2026-04-01"), configured=SNAPSHOT)
    assert other.unverified_reasons == (UnverifiedReason.RESPONSE_MODEL,)


def test_when_the_configured_model_is_unknown_nothing_can_be_verified_against_it():
    class Silent:  # reports, but carries no `model`
        def generate(self, prompt):
            report_usage(TokenUsage(1, 1, 0), meta=ResponseMeta("default", MODEL))
            return "ok"

    sink = ListSink()
    UsageRecordingLLM(Silent(), UsagePurpose.GENERATION, sink).generate("p")
    record = one(sink)
    assert record.model is None and record.unverified_reasons == (UnverifiedReason.RESPONSE_MODEL,)


def test_an_adapter_that_reports_no_meta_is_unverified_not_assumed_fine():
    class Old:
        model = MODEL

        def generate(self, prompt):
            report_usage(TokenUsage(1, 1, 0))  # the pre-S3 call shape
            return "ok"

    sink = ListSink()
    UsageRecordingLLM(Old(), UsagePurpose.GENERATION, sink).generate("p")
    assert one(sink).unverified_reasons == (UnverifiedReason.SERVICE_TIER, UnverifiedReason.RESPONSE_MODEL)


def test_a_call_with_no_response_has_nothing_to_verify():
    wrapper, sink = recorded(build(error=RuntimeError("boom"))[0])
    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("프롬프트")
    record = one(sink)
    assert (record.response_check, record.service_tier, record.unverified_reasons, record.response_model) == (
        ResponseCheck.NOT_APPLICABLE, None, (), None,
    )


def test_a_response_without_usage_is_still_checked_for_tier_and_model():
    _, record = check(answer(tier="priority", usage=False))
    assert record.usage_status is UsageStatus.UNAVAILABLE
    assert record.response_check is ResponseCheck.UNVERIFIED and record.service_tier == "priority"


def test_a_response_that_arrived_and_then_failed_is_still_judged():
    truncated = answer(tier="flex")
    truncated.status = "incomplete"
    truncated.incomplete_details = SimpleNamespace(reason="max_output_tokens")
    wrapper, sink = recorded(build(response=truncated)[0])
    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("프롬프트")
    record = one(sink)
    assert record.outcome is CallOutcome.FAILED and record.usage_status is UsageStatus.REPORTED
    assert record.response_check is ResponseCheck.UNVERIFIED and record.service_tier == "flex"


def test_a_real_sdk_response_reports_its_tier_and_model_through_the_whole_chain():
    response = sdk_response(sdk_usage(120, 30, 50)).model_copy(update={"service_tier": "default", "model": SNAPSHOT})
    _, record = check(response)
    assert (record.response_check, record.service_tier, record.usage) == (
        ResponseCheck.VERIFIED, "default", TokenUsage(120, 30, 50),
    )
    flexed = sdk_response(sdk_usage()).model_copy(update={"service_tier": "flex", "model": SNAPSHOT})
    assert check(flexed)[1].response_check is ResponseCheck.UNVERIFIED


def test_the_sdk_still_names_the_tiers_and_fields_we_read():
    pytest.importorskip("openai")
    from typing import get_args

    from openai.types.responses import Response

    assert {"service_tier", "model"} <= set(Response.model_fields)
    sdk_tiers = {t for arg in get_args(Response.model_fields["service_tier"].annotation) for t in get_args(arg)}
    assert "default" in sdk_tiers
    assert sdk_tiers <= KNOWN_SERVICE_TIERS, sdk_tiers - KNOWN_SERVICE_TIERS  # a new tier must be named here


# ---------------------------------------------------------------- the helpers, on their own


@pytest.mark.parametrize(
    ("configured", "observed", "expected"),
    [
        (MODEL, MODEL, True), (MODEL, SNAPSHOT, True), (SNAPSHOT, SNAPSHOT, True),
        (MODEL, "gpt-5.4", False), (MODEL, "gpt-5.4-mini-", False), (MODEL, "gpt-5.4-mini-20260317", False),
        (MODEL, "gpt-5.4-mini-2026-03-17-1", False), (SNAPSHOT, MODEL, False),
        ("gpt-5.4-mini.v2", "gpt-5.4-mini.v2-2026-03-17", True), ("a.b", "aXb-2026-03-17", False),  # no regex leaks
        (None, MODEL, False), (MODEL, None, False), (None, None, False),
    ],
)
def test_the_model_match_rule(configured, observed, expected):
    assert response_model_matches(configured, observed) is expected


def test_response_meta_keeps_only_words_of_the_expected_shape():
    ok = extract_response_meta(SimpleNamespace(service_tier="default", model=SNAPSHOT))
    assert ok == ResponseMeta("default", SNAPSHOT)
    assert extract_response_meta(SimpleNamespace(service_tier="x", model="a b")) == ResponseMeta(None, None)
    assert extract_response_meta(SimpleNamespace()) == ResponseMeta(None, None)

    class Raises:
        @property
        def service_tier(self):
            raise RuntimeError("no")

        @property
        def model(self):
            raise RuntimeError("no")

    assert extract_response_meta(Raises()) == ResponseMeta(None, None)


def test_the_verified_tier_set_is_one_definition():
    assert budget.ALLOWED_SERVICE_TIERS is VERIFIED_SERVICE_TIERS == frozenset({"default"})
    assert VERIFIED_SERVICE_TIERS <= KNOWN_SERVICE_TIERS


def usage_record(**over):
    fields = dict(purpose=UsagePurpose.GENERATION, outcome=CallOutcome.SUCCEEDED, usage_status=UsageStatus.REPORTED,
                  usage=TokenUsage(1, 1, 0))
    fields.update(over)
    return UsageRecord(**fields)


def test_a_record_built_the_old_way_is_unverified_and_a_record_with_no_response_is_not_applicable():
    legacy = usage_record()
    assert legacy.response_check is ResponseCheck.UNVERIFIED
    assert legacy.unverified_reasons == (UnverifiedReason.SERVICE_TIER, UnverifiedReason.RESPONSE_MODEL)
    none = usage_record(usage_status=UsageStatus.NO_RESPONSE, usage=None, outcome=CallOutcome.FAILED)
    assert (none.response_check, none.service_tier, none.unverified_reasons) == (ResponseCheck.NOT_APPLICABLE, None, ())
    assert usage_record(service_tier="default").unverified_reasons == (UnverifiedReason.RESPONSE_MODEL,)  # only the model is unknown


@pytest.mark.parametrize(
    "bad",
    [
        dict(response_check=ResponseCheck.VERIFIED),  # verified, but no verified tier
        dict(response_check=ResponseCheck.VERIFIED, service_tier="priority", response_model=SNAPSHOT),
        dict(response_check=ResponseCheck.VERIFIED, service_tier="default"),  # verified, but no model
        dict(response_check=ResponseCheck.VERIFIED, service_tier="default", response_model=SNAPSHOT,
             unverified_reasons=(UnverifiedReason.RESPONSE_MODEL,)),
        dict(response_model="a b"), dict(response_model=""), dict(response_model=5),
        dict(response_check=ResponseCheck.UNVERIFIED),  # unverified without saying why
        dict(response_check=ResponseCheck.NOT_APPLICABLE),  # a response was observed
        dict(service_tier="turbo"),
        dict(unverified_reasons=("SERVICE_TIER",)),
    ],
)
def test_a_record_cannot_contradict_itself_about_verification(bad):
    with pytest.raises(ValueError):
        usage_record(**bad)


@pytest.mark.parametrize("extra", [dict(service_tier="default"), dict(response_model=SNAPSHOT),
                                   dict(response_check=ResponseCheck.VERIFIED),
                                   dict(unverified_reasons=(UnverifiedReason.SERVICE_TIER,))])
def test_a_call_with_no_response_cannot_carry_a_verification(extra):
    with pytest.raises(ValueError):
        usage_record(usage_status=UsageStatus.NO_RESPONSE, usage=None, outcome=CallOutcome.FAILED, **extra)


# -------------------------------------------------- 6. what did not change for existing callers


def test_an_adapter_built_the_old_way_sends_the_old_request_and_needs_no_admission():
    llm = OpenAIResponsesLLM(model="m", max_output_tokens=9, timeout_seconds=1.0, client=(client := StubClient(answer())))
    assert llm.generate("프롬프트") == "완성"
    assert set(client.responses.calls[0]) == {"model", "input", "max_output_tokens", "store"}
    assert llm.admission_required is False


def test_the_old_report_call_still_works_and_carries_no_meta():
    sink = ListSink()

    class Old:
        model = "m"

        def generate(self, prompt):
            report_usage(TokenUsage(3, 4))
            return "ok"

    assert UsageRecordingLLM(Old(), UsagePurpose.GENERATION, sink).generate("p") == "ok"
    assert one(sink).usage == TokenUsage(3, 4)


def test_the_log_record_does_not_gain_the_new_fields():
    seen: list[logging.LogRecord] = []

    class Catch(logging.Handler):
        def emit(self, record):
            seen.append(record)

    logger = logging.getLogger("dask.usage")
    handler, old_level = Catch(), logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        LoggingUsageSink().record(
            usage_record(service_tier="default", response_check=ResponseCheck.VERIFIED, response_model=SNAPSHOT)
        )
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
    (record,) = seen
    for name in ("service_tier", "response_check", "unverified_reasons", "occurred_at", "response_model"):
        assert not hasattr(record, name)
    assert {"call_id", "purpose", "outcome", "usage_status", "input_tokens"} <= set(vars(record))


def test_the_usage_module_is_still_standard_library_only_and_the_sdk_is_not_imported_by_import():
    code = (
        "import sys, dask.usage, dask.infrastructure.llm.openai_usage, dask.infrastructure.llm.openai_responses, dask.budget;"
        "sys.exit(1 if 'openai' in sys.modules else 0)"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                            cwd=Path(__file__).resolve().parent.parent)
    assert result.returncode == 0, result.stderr


# -------------------------------------------------- 7. no real API in this file


def test_the_tests_cannot_build_the_real_client_or_open_a_socket():
    with pytest.raises(AssertionError):
        OpenAIResponsesLLM(model="m", max_output_tokens=1, timeout_seconds=1.0)  # no client: would build the real one
    with pytest.raises(AssertionError):
        socket.create_connection(("127.0.0.1", 9))
