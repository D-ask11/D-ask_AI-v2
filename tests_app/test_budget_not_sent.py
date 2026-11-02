"""NOT_SENT — a call refused before any request existed costs nothing (M11-4 R3, review F-D, ADR-023 §3.8 R3 memo).

What "not sent" is. The provider adapter **reports** it (`report_not_sent`) at the three places where it can see that no
request was made — its own prompt check, its own attestation check, its own admission check — and the recorder believes the
report only if no request was ever begun (`report_send_started`), no response arrived and the call failed. It is never
inferred: not from an exception's class, not from a status code, not from the absence of a response. Everything that can
happen after a request left — a timeout, a 429, a 5xx, an authentication error, an unusable body — stays `NO_RESPONSE` (or
`REPORTED`/`UNAVAILABLE`), and the reservation of such a call stays at its worst case.

No database, no network, no OpenAI: the provider is a stub client that counts the requests it is handed.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from dask.budget import BudgetConfig, SpendBasis, call_spend
from dask.errors import SystemFailure
from dask.usage import (
    CallOutcome,
    ResponseCheck,
    UsagePurpose,
    UsageRecord,
    UsageRecordingLLM,
    UsageStatus,
    capture_usage,
    report_not_sent,
    report_send_started,
    report_usage,
    TokenUsage,
)
from dask.usage_ledger import CalendarMonth
from dask.usage_ledger import UsageGroup, call_cost_usd, summarize_month
from tests_app.test_budget_admission import (  # noqa: F401 - fixtures are used by name
    ATTESTED,
    CALL_ID,
    START,
    admitted,
    attestation,
    build,
    no_network_and_no_real_client,
    recorded,
)
from tests_app.test_token_usage import ListSink, one

UTC = timezone.utc
CFG = BudgetConfig(krw_per_usd_ceiling=Decimal(1500), max_output_tokens=1024, unknown_call_penalty_usd=Decimal("0.05"))


def expired_adapter(**over):
    """A guarded adapter whose attestation was made 36 days before `START`: every call it is asked for is refused."""
    return build(policy=ATTESTED, tier_attestation=attestation(START - timedelta(days=36)), now=lambda: START, **over)


# ============================================================ the adapter reports; the recorder believes it (or not)


def test_a_call_refused_for_an_expired_attestation_is_recorded_as_not_sent_and_reaches_no_provider() -> None:
    llm, client = expired_adapter()
    wrapper, sink = recorded(llm)

    with admitted():
        with pytest.raises(SystemFailure) as caught:
            wrapper.generate("질문")

    assert client.responses.calls == []  # not one request
    assert "attestation" in caught.value.message  # (the exception the caller sees is unchanged)
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.NOT_SENT)
    assert record.call_id == CALL_ID  # the ledger row is the settlement of the reservation made for this very call
    assert (record.usage, record.service_tier, record.response_model) == (None, None, None)
    assert record.response_check is ResponseCheck.NOT_APPLICABLE and record.unverified_reasons == ()


def test_a_call_with_no_admission_is_recorded_as_not_sent() -> None:
    llm, client = build()
    wrapper, sink = recorded(llm)
    with pytest.raises(SystemFailure):
        wrapper.generate("질문")
    assert client.responses.calls == [] and one(sink).usage_status is UsageStatus.NOT_SENT


@pytest.mark.parametrize("bad", ["", "   \n", None, 7])
def test_a_prompt_the_adapter_itself_refuses_is_recorded_as_not_sent(bad) -> None:
    llm, client = build()
    wrapper, sink = recorded(llm)
    with admitted():
        with pytest.raises(ValueError):
            wrapper.generate(bad)
    assert client.responses.calls == [] and one(sink).usage_status is UsageStatus.NOT_SENT


def test_the_second_attempt_under_one_admission_is_not_sent_and_the_first_stays_uncertain() -> None:
    """The first request left and failed (uncertain: it may have been billed); the retry is refused locally."""
    llm, client = build(error=RuntimeError("provider down"))
    wrapper, sink = recorded(llm)
    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("첫 번째")
        with pytest.raises(SystemFailure):
            wrapper.generate("두 번째")
    first, second = sink.records
    assert len(client.responses.calls) == 1
    assert first.usage_status is UsageStatus.NO_RESPONSE and first.call_id == CALL_ID  # the reservation's settlement
    assert second.usage_status is UsageStatus.NOT_SENT and second.call_id != CALL_ID  # a call of its own


# ============================================================ what can happen after a request left is never "not sent"


class WithStatus(Exception):
    def __init__(self, status_code: int) -> None:
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


@pytest.mark.parametrize(
    "error",
    [
        WithStatus(400), WithStatus(401), WithStatus(403), WithStatus(404), WithStatus(408), WithStatus(409),
        WithStatus(422), WithStatus(429), WithStatus(500), WithStatus(502), WithStatus(503), WithStatus(504),
        TimeoutError("timed out"), ConnectionError("reset"), OSError("unreachable"), RuntimeError("anything"),
    ],
    ids=lambda e: f"{type(e).__name__}-{getattr(e, 'status_code', '')}",
)
def test_a_failure_after_the_request_was_handed_to_the_client_is_never_not_sent(error) -> None:
    """Even a 4xx that sounds like \"your request was rejected\" is not proof that nothing was billed or sent: the status
    code is not evidence. The adapter began the request; the reservation stays."""
    llm, client = build(error=error)
    wrapper, sink = recorded(llm)

    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("질문")

    assert len(client.responses.calls) == 1
    record = one(sink)
    assert (record.outcome, record.usage_status) == (CallOutcome.FAILED, UsageStatus.NO_RESPONSE)


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(status="incomplete", incomplete_details=SimpleNamespace(reason="max_output_tokens"), output=[],
                        usage=None),
        SimpleNamespace(status="failed", incomplete_details=None, output=[], usage=None),
        SimpleNamespace(status="completed", incomplete_details=None, output=[], usage=None),  # no text at all
    ],
    ids=["incomplete", "failed status", "empty"],
)
def test_an_unusable_response_is_never_not_sent(response) -> None:
    llm, client = build(response)
    wrapper, sink = recorded(llm)
    with admitted():
        with pytest.raises(SystemFailure):
            wrapper.generate("질문")
    assert len(client.responses.calls) == 1
    assert one(sink).usage_status in (UsageStatus.REPORTED, UsageStatus.UNAVAILABLE, UsageStatus.NO_RESPONSE)
    assert one(sink).usage_status is not UsageStatus.NOT_SENT


def test_a_successful_call_is_a_successful_call() -> None:
    llm, client = build()
    wrapper, sink = recorded(llm)
    with admitted():
        assert wrapper.generate("질문") == "완성"
    assert one(sink).usage_status is UsageStatus.REPORTED and len(client.responses.calls) == 1


@pytest.mark.parametrize("error", [WithStatus(429), WithStatus(500), TimeoutError("t"), RuntimeError("x")], ids=lambda e: type(e).__name__)
def test_the_adapter_never_even_reports_not_sent_on_a_path_that_follows_the_request(monkeypatch, error) -> None:
    """The recorder's second rule would catch it, but the adapter must not say it: the report is a statement of fact."""
    from dask.infrastructure.llm import openai_responses

    said = []
    monkeypatch.setattr(openai_responses, "report_not_sent", lambda: said.append("not_sent"))
    llm, _ = build(error=error)
    with admitted(), pytest.raises(SystemFailure):
        llm.generate("질문")
    assert said == []
    ok, _ = build()
    with admitted():
        ok.generate("질문")
    assert said == []


def test_the_adapter_marks_the_request_as_begun_just_before_it_hands_it_to_the_client_and_never_on_a_refusal(monkeypatch) -> None:
    """`report_send_started` is the other half of the rule: from that call on nothing can be settled as not sent."""
    from dask.infrastructure.llm import openai_responses

    events: list[str] = []
    monkeypatch.setattr(openai_responses, "report_send_started", lambda: events.append("started"))
    llm, client = build()
    original = client.responses.create
    client.responses.create = lambda **kw: events.append("client") or original(**kw)
    with admitted():
        llm.generate("질문")
    assert events == ["started", "client"]  # marked first, then the client is reached

    events.clear()
    refused, refused_client = expired_adapter()
    refused_client.responses.create = lambda **kw: events.append("client")
    with admitted(), pytest.raises(SystemFailure):
        refused.generate("질문")
    assert events == []  # a refusal neither begins a request nor reaches the client


def test_the_adapter_says_it_exactly_once_and_before_it_raises_on_each_of_its_own_refusals(monkeypatch) -> None:
    from dask.infrastructure.llm import openai_responses

    said = []
    monkeypatch.setattr(openai_responses, "report_not_sent", lambda: said.append("not_sent"))
    for make, prompt, context in (
        (lambda: expired_adapter()[0], "질문", admitted),
        (lambda: build()[0], "질문", None),  # no admission
        (lambda: build()[0], "", admitted),  # a prompt it will not send
    ):
        said.clear()
        with (context() if context else admitted_nothing()), pytest.raises((SystemFailure, ValueError)):
            make().generate(prompt)
        assert said == ["not_sent"]


def admitted_nothing():
    import contextlib

    return contextlib.nullcontext()


# ============================================================ absence of a report is not a report


class Silent:
    """A provider that fails without saying anything about whether a request left (any adapter but ours)."""

    model = "gpt-5.4-mini"

    def __init__(self, error: Exception) -> None:
        self.error, self.calls = error, 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        raise self.error


@pytest.mark.parametrize("error", [SystemFailure.__new__(SystemFailure), ValueError("prompt"), RuntimeError("x")])
def test_a_failure_nobody_vouched_for_is_no_response_whatever_the_exception_looks_like(error) -> None:
    wrapper, sink = recorded(Silent(error))
    with pytest.raises(type(error)):
        wrapper.generate("질문")
    assert one(sink).usage_status is UsageStatus.NO_RESPONSE


class Reporting:
    """A provider that makes the reports in the order a test dictates."""

    model = "gpt-5.4-mini"

    def __init__(self, *steps: str, fail: bool = True) -> None:
        self.steps, self.fail = steps, fail

    def generate(self, prompt: str) -> str:
        for step in self.steps:
            {"not_sent": report_not_sent, "started": report_send_started,
             "usage": lambda: report_usage(TokenUsage(1, 1, 0))}[step]()
        if self.fail:
            raise SystemFailure.__new__(SystemFailure)
        return "ok"


def status_of(provider: Reporting) -> UsageStatus:
    wrapper, sink = recorded(provider)
    try:
        wrapper.generate("질문")
    except SystemFailure:
        pass
    return one(sink).usage_status


def test_only_a_report_without_a_begun_request_and_without_a_response_on_a_failed_call_counts() -> None:
    assert status_of(Reporting("not_sent")) is UsageStatus.NOT_SENT
    assert status_of(Reporting("started", "not_sent")) is UsageStatus.NO_RESPONSE  # a request began: uncertain for good
    assert status_of(Reporting("not_sent", "started")) is UsageStatus.NO_RESPONSE  # in either order
    assert status_of(Reporting("not_sent", fail=False)) is UsageStatus.NO_RESPONSE  # a call that succeeded was sent


def test_a_response_that_arrived_overrides_a_report_of_not_sent() -> None:
    provider = Reporting("not_sent", "usage")
    assert status_of(provider) is UsageStatus.REPORTED


def test_reports_outside_a_captured_call_do_nothing_and_never_raise() -> None:
    report_not_sent()
    report_send_started()  # (no slot: no-ops)
    with capture_usage() as capture:
        report_not_sent()
        assert capture.slot is not None and capture.slot.not_sent and not capture.slot.send_started
    report_not_sent()  # and after the block again nothing is open


def test_nested_captures_keep_their_own_reports() -> None:
    with capture_usage() as outer:
        report_send_started()
        with capture_usage() as inner:
            report_not_sent()
        assert inner.slot.not_sent and not inner.slot.send_started
        assert outer.slot.send_started and not outer.slot.not_sent


# ============================================================ the record itself


def test_a_not_sent_record_has_no_tokens_and_nothing_verified() -> None:
    record = UsageRecord(purpose=UsagePurpose.GENERATION, outcome=CallOutcome.FAILED, usage_status=UsageStatus.NOT_SENT)
    assert record.usage is None and record.response_check is ResponseCheck.NOT_APPLICABLE
    for bad in (
        dict(usage=TokenUsage(1, 1, 0)),
        dict(service_tier="default"),
        dict(response_model="gpt-5.4-mini"),
        dict(response_check=ResponseCheck.VERIFIED),
    ):
        with pytest.raises(ValueError):
            UsageRecord(purpose=UsagePurpose.GENERATION, outcome=CallOutcome.FAILED, usage_status=UsageStatus.NOT_SENT, **bad)


# ============================================================ cost: known zero, not unknown


def test_a_not_sent_call_costs_exactly_nothing_whatever_else_is_missing() -> None:
    assert call_cost_usd(usage_status="NOT_SENT", model=None, input_tokens=None, cached_tokens=None,
                         output_tokens=None, price=None) == Decimal(0)


def test_a_no_response_call_is_still_unknown_so_the_difference_is_the_whole_point() -> None:
    for status in ("NO_RESPONSE", "UNAVAILABLE"):
        assert not isinstance(
            call_cost_usd(usage_status=status, model="m", input_tokens=None, cached_tokens=None, output_tokens=None, price=None),
            Decimal,
        )


def ledger(status: str):
    from dask.budget import LedgerFacts

    return LedgerFacts(usage_status=status, model="gpt-5.4-mini", input_tokens=None, cached_tokens=None,
                       output_tokens=None, price=None)


def test_a_reservation_settled_as_not_sent_is_held_at_nothing_and_one_settled_any_other_way_is_not() -> None:
    reserved = Decimal("0.037806")
    settled = call_spend(reserved_usd=reserved, ledger=ledger("NOT_SENT"), config=CFG)
    assert (settled.amount_usd, settled.basis, settled.overrun) == (Decimal(0), SpendBasis.ACTUAL, False)
    for status in ("NO_RESPONSE", "UNAVAILABLE"):
        held = call_spend(reserved_usd=reserved, ledger=ledger(status), config=CFG)
        assert (held.amount_usd, held.basis) == (reserved, SpendBasis.RESERVED)  # unchanged: uncertain stays held
    assert call_spend(reserved_usd=reserved, ledger=None, config=CFG).amount_usd == reserved  # no row yet: held


def test_a_not_sent_row_nobody_reserved_costs_nothing_and_is_not_charged_the_penalty() -> None:
    assert call_spend(reserved_usd=None, ledger=ledger("NOT_SENT"), config=CFG).amount_usd == Decimal(0)
    assert call_spend(reserved_usd=None, ledger=ledger("NO_RESPONSE"), config=CFG).amount_usd == CFG.unknown_call_penalty_usd


def test_the_ledger_summary_counts_not_sent_calls_apart_and_adds_no_unknown_spend() -> None:
    month = CalendarMonth(2026, 10)
    groups = [
        UsageGroup(model="m", usage_status="NOT_SENT", price=None, calls=3, input_tokens=None, cached_tokens=None,
                   output_tokens=None),
        UsageGroup(model="m", usage_status="NO_RESPONSE", price=None, calls=2, input_tokens=None, cached_tokens=None,
                   output_tokens=None),
    ]
    spend = summarize_month(month, groups, first_recorded_at=month.start)
    assert (spend.calls_total, spend.calls_not_sent, spend.calls_no_response, spend.calls_unavailable) == (5, 3, 2, 0)
    assert spend.unknown_calls == 2 and spend.known_cost_usd == Decimal(0)  # only the no-response calls are unknown
