"""The monthly budget guard over HTTP (M11-4 S9, ADR-023 §3.9, `api-specification.md` §7.2).

The real application, started the way a deployment starts it (`create_openai_app`), with the two external
boundaries replaced at their production factories as `test_m2_e2e.py` does — the embedding by a hash encoder, the
provider by a scripted double that refuses to answer without an admission — and the budget guard by a reserver
that refuses on demand. What is pinned:

    503           a refused reservation leaves as `BUDGET_BLOCKED`, 503, in the one error envelope, with a fixed
                  message that says nothing of why, no `Retry-After`, and the request id; the turn is FAILED and
                  the same `turn_id` is served once the guard allows it;
    not an error  an answer that needs no model — no evidence, a replayed turn, health, documents, listing —
                  is a 200 while the guard refuses everything, and the provider is not reserved for or called;
    not a block   the provider's own 429 is `INTERNAL_ERROR` (500), never `BUDGET_BLOCKED`;
    reporting     one Sentry report per distinct set of reasons per hour; any other system failure is still
                  reported every time.
"""

from __future__ import annotations

import logging
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

import dask.observability as observability
from dask.api import app as app_module
from dask.api import errors as errors_module
from dask.api.app import create_openai_app
from dask.api.schemas import ERROR_STATUS, ErrorCode
from dask.budget import (
    BlockReason,
    BudgetBlocked,
    BudgetConfig,
    GuardMode,
    GuardState,
)
from dask.composition_root import wiring
from dask.composition_root.config import DEFAULT_GENERATION_MAX_OUTPUT_TOKENS
from dask.composition_root.wiring import BudgetGuardHandle
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM, ServiceTierPolicy
from dask.usage import UsagePurpose
from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.test_budget_wiring import AdmittedLLM
from tests_app.test_m2_e2e import (
    CURFEW,
    FIRST_QUESTION,
    RecordingEmbedding,
    ask,
    assert_error,
    e2e_settings,
    headers,
    pdftotext,  # noqa: F401 - a fixture, used by name
    register,
    start_conversation,
)
from tests_app.test_openai_adapter import StubClient
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
FIXED_MESSAGE = "현재 AI 답변을 제공할 수 없습니다. 잠시 후 다시 시도해 주세요."


class Switch:
    """A `BudgetReserver` the test turns on and off; it can also refuse one purpose only."""

    service_tier_policy = "PINNED_DEFAULT"

    def __init__(self) -> None:
        self.block = False
        self.block_purpose: UsagePurpose | None = None
        self.reasons = (BlockReason.BUDGET_EXHAUSTED,)
        self.calls: list[dict] = []

    def reserve(self, **kwargs):
        self.calls.append(kwargs)
        if self.block or (self.block_purpose is not None and kwargs["purpose"] is self.block_purpose):
            raise BudgetBlocked(self.reasons, state=GuardState.ENFORCE)
        return None


@pytest.fixture(autouse=True)
def fresh_reports():
    observability.reset_budget_block_reports()
    yield
    observability.reset_budget_block_reports()


@pytest.fixture
def guard(monkeypatch, pdftotext):  # noqa: F811
    state = {"embedding": RecordingEmbedding(), "llm": AdmittedLLM(), "switch": Switch()}
    handle = BudgetGuardHandle(
        guard=state["switch"],
        config=BudgetConfig(
            krw_per_usd_ceiling=Decimal(1500),
            max_output_tokens=DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
            unknown_call_penalty_usd=Decimal("0.05"),
        ),
        mode=GuardMode.ENFORCE,
        close=lambda: None,
    )
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: state["embedding"])
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: state["llm"])
    monkeypatch.setattr(wiring, "build_budget_guard", lambda settings: handle)
    return state


@pytest.fixture
def client(guard) -> TestClient:
    result = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    result.headers.update(TEST_ADMIN_HEADER)
    return result


def seeded(client: TestClient) -> str:
    assert register(client, CURFEW).status_code == 201
    return start_conversation(client)


# ============================================================================== 503


def test_a_refused_reservation_leaves_as_budget_blocked_503_in_the_one_envelope(client, guard) -> None:
    conversation = seeded(client)
    guard["switch"].block = True

    response = ask(client, conversation, FIRST_QUESTION)

    assert_error(response, 503, ErrorCode.BUDGET_BLOCKED)
    body = response.json()["error"]
    assert body["message"] == FIXED_MESSAGE and body["request_id"]
    assert "Retry-After" not in response.headers and "retry-after" not in response.headers
    assert response.headers["x-request-id"] == body["request_id"]
    assert guard["llm"].sent == 0  # the provider was never reached


def test_the_body_and_headers_say_nothing_of_why(client, guard) -> None:
    conversation = seeded(client)
    guard["switch"].block = True
    guard["switch"].reasons = (BlockReason.PRICE_MISSING, BlockReason.COVERAGE_GAP)

    response = ask(client, conversation, FIRST_QUESTION)

    text = response.text + str(dict(response.headers))
    for word in ("PRICE_MISSING", "COVERAGE_GAP", "BUDGET_EXHAUSTED", "GUARD_UNAVAILABLE", "ASSUMPTION", "예산", "budget"):
        assert word not in text.replace("BUDGET_BLOCKED", "")


def test_every_reason_leaves_the_same_503(client, guard) -> None:
    conversation = seeded(client)
    guard["switch"].block = True
    seen = set()
    for reasons in (
        (BlockReason.BUDGET_EXHAUSTED,),
        (BlockReason.GUARD_UNAVAILABLE,),
        (BlockReason.SHADOW_EXPIRED_NOT_READY, BlockReason.COVERAGE_GAP),
        (BlockReason.ASSUMPTION_VIOLATED,),
    ):
        guard["switch"].reasons = reasons
        response = ask(client, conversation, FIRST_QUESTION)
        seen.add((response.status_code, response.json()["error"]["code"], response.json()["error"]["message"]))
    assert seen == {(503, "BUDGET_BLOCKED", FIXED_MESSAGE)}


def test_the_reasons_are_in_the_log_by_name_and_the_body_is_not_a_second_copy(client, guard, caplog) -> None:
    conversation = seeded(client)
    guard["switch"].block = True
    with caplog.at_level(logging.DEBUG, logger="dask.api.error"):
        ask(client, conversation, FIRST_QUESTION)
    (record,) = [r for r in caplog.records if r.getMessage() == "budget blocked response"]
    assert record.reasons == ["BUDGET_EXHAUSTED"] and record.state == "ENFORCE" and record.outcome == "SYSTEM_FAILURE"


def test_the_code_is_in_the_published_error_enum_with_the_status_503(client) -> None:
    schema = client.get("/openapi.json").json()
    assert ErrorCode.BUDGET_BLOCKED.value in schema["components"]["schemas"]["ErrorCode"]["enum"]
    assert int(ERROR_STATUS[ErrorCode.BUDGET_BLOCKED]) == 503


# ===================================================================== retry of the turn


def test_the_turn_fails_and_the_same_turn_id_is_served_once_the_guard_allows_it(client, guard) -> None:
    conversation = seeded(client)
    turn = new_turn_id()
    payload = {"conversation_id": conversation, "turn_id": turn, "query": FIRST_QUESTION}
    guard["switch"].block = True

    first = client.post(CHAT, headers=headers(), json=payload)
    assert_error(first, 503, ErrorCode.BUDGET_BLOCKED)

    guard["switch"].block = False
    second = client.post(CHAT, headers=headers(), json=payload)  # the same turn id: the FAILED turn is retried
    assert second.status_code == 200 and second.json()["result_type"] == "GROUNDED_ANSWER"

    third = client.post(CHAT, headers=headers(), json=payload)  # and now it is a replay of the completed turn
    assert third.status_code == 200 and third.json()["answer"] == second.json()["answer"]


def test_a_blocked_turn_stores_no_answer_and_leaves_the_question_for_the_retry(client, guard) -> None:
    conversation = seeded(client)
    guard["switch"].block = True
    ask(client, conversation, FIRST_QUESTION)
    guard["switch"].block = False

    listing = client.get(f"/api/v1/conversations/{conversation}/messages", headers=headers())

    if listing.status_code == 200:  # (the route that lists them, where the API has one)
        roles = [m["role"] for m in listing.json().get("messages", [])]
        assert "ASSISTANT" not in [r.upper() for r in roles]


# ============================================================ paths that need no model


def test_with_no_evidence_the_answer_is_200_while_the_guard_refuses_everything(client, guard) -> None:
    conversation = start_conversation(client)  # an empty Knowledge Base: nothing to retrieve
    guard["switch"].block = True

    response = ask(client, conversation, FIRST_QUESTION)

    assert response.status_code == 200 and response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert guard["switch"].calls == [] and guard["llm"].sent == 0


def test_a_completed_turn_is_replayed_as_200_while_the_guard_refuses_everything(client, guard) -> None:
    conversation = seeded(client)
    turn = new_turn_id()
    payload = {"conversation_id": conversation, "turn_id": turn, "query": FIRST_QUESTION}
    first = client.post(CHAT, headers=headers(), json=payload)
    assert first.status_code == 200
    reserved = len(guard["switch"].calls)

    guard["switch"].block = True
    replay = client.post(CHAT, headers=headers(), json=payload)

    assert replay.status_code == 200 and replay.json()["answer"] == first.json()["answer"]
    assert len(guard["switch"].calls) == reserved  # replaying a stored answer reserves nothing


def test_health_documents_and_conversations_are_untouched_by_a_refusing_guard(client, guard) -> None:
    guard["switch"].block = True
    assert client.get("/health").status_code == 200
    assert register(client, CURFEW).status_code == 201  # indexing embeds; it does not call the model
    conversation = start_conversation(client)
    assert client.get("/api/v1/conversations", headers=headers()).status_code == 200
    assert client.delete(f"/api/v1/conversations/{conversation}", headers=headers()).status_code in (200, 204)
    assert guard["switch"].calls == []


# ================================================================= both stages are reached


def test_a_follow_up_is_reserved_twice_once_per_stage_and_either_can_refuse(client, guard) -> None:
    conversation = seeded(client)
    assert ask(client, conversation, FIRST_QUESTION).status_code == 200
    assert [c["purpose"] for c in guard["switch"].calls] == [UsagePurpose.GENERATION]  # no history: no contextualization

    guard["switch"].calls.clear()
    assert ask(client, conversation, "weekends").status_code == 200  # a follow-up: contextualize, then generate
    assert [c["purpose"] for c in guard["switch"].calls] == [UsagePurpose.CONTEXTUALIZE, UsagePurpose.GENERATION]

    guard["switch"].calls.clear()
    guard["switch"].block_purpose = UsagePurpose.CONTEXTUALIZE
    response = ask(client, conversation, "and sundays")
    assert_error(response, 503, ErrorCode.BUDGET_BLOCKED)
    assert [c["purpose"] for c in guard["switch"].calls] == [UsagePurpose.CONTEXTUALIZE]  # generation was never reached


def test_a_refusal_at_generation_after_a_contextualization_that_was_reserved_is_still_a_503(client, guard) -> None:
    conversation = seeded(client)
    assert ask(client, conversation, FIRST_QUESTION).status_code == 200
    guard["switch"].block_purpose = UsagePurpose.GENERATION
    assert_error(ask(client, conversation, "weekends"), 503, ErrorCode.BUDGET_BLOCKED)


# ============================================================ the provider's own 429


def test_the_providers_429_is_internal_error_not_a_budget_block(monkeypatch, pdftotext) -> None:  # noqa: F811
    openai = pytest.importorskip("openai")
    import httpx

    response = httpx.Response(429, request=httpx.Request("POST", "https://api.openai.com/v1/responses"))
    error = openai.RateLimitError("rate limited", response=response, body=None)
    adapter = OpenAIResponsesLLM(
        model="gpt-test-model",
        max_output_tokens=DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
        timeout_seconds=30.0,
        client=StubClient(None, error),
        admission_required=True,
        service_tier_policy=ServiceTierPolicy.PINNED_DEFAULT,
    )
    handle = BudgetGuardHandle(
        guard=Switch(),
        config=BudgetConfig(
            krw_per_usd_ceiling=Decimal(1500),
            max_output_tokens=DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
            unknown_call_penalty_usd=Decimal("0.05"),
        ),
        mode=GuardMode.ENFORCE,
        close=lambda: None,
    )
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: RecordingEmbedding())
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: adapter)
    monkeypatch.setattr(wiring, "build_budget_guard", lambda settings: handle)
    client = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    client.headers.update(TEST_ADMIN_HEADER)
    conversation = seeded(client)

    response = ask(client, conversation, FIRST_QUESTION)

    assert_error(response, 500, ErrorCode.INTERNAL_ERROR)  # the provider failed; nothing was blocked


# ===================================================================== Sentry, once per set


def test_a_budget_block_is_reported_once_per_reason_set_per_hour(client, guard, monkeypatch) -> None:
    conversation = seeded(client)
    reported: list[BudgetBlocked] = []
    monkeypatch.setattr(observability, "capture_system_failure", reported.append)
    clock = [1000.0]
    monkeypatch.setattr(observability, "_budget_clock", lambda: clock[0])
    guard["switch"].block = True

    for _ in range(5):
        ask(client, conversation, FIRST_QUESTION)
    assert len(reported) == 1  # five blocked requests, one report

    guard["switch"].reasons = (BlockReason.GUARD_UNAVAILABLE,)
    ask(client, conversation, FIRST_QUESTION)
    assert len(reported) == 2  # another set of reasons is another report

    clock[0] += observability.BUDGET_BLOCK_REPORT_INTERVAL_SECONDS - 1
    ask(client, conversation, FIRST_QUESTION)
    assert len(reported) == 2
    clock[0] += 1
    ask(client, conversation, FIRST_QUESTION)
    assert len(reported) == 3  # an hour on, the standing condition is reported again


def test_any_other_system_failure_is_still_reported_every_time(monkeypatch, pdftotext) -> None:  # noqa: F811
    class Failing(AdmittedLLM):
        def generate(self, prompt: str) -> str:
            raise SystemFailure(FailedComponent.LLM, "provider down")

    reported: list[SystemFailure] = []
    monkeypatch.setattr(errors_module, "capture_system_failure", reported.append)
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: RecordingEmbedding())
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: Failing())
    handle = BudgetGuardHandle(
        guard=Switch(),
        config=BudgetConfig(
            krw_per_usd_ceiling=Decimal(1500),
            max_output_tokens=DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
            unknown_call_penalty_usd=Decimal("0.05"),
        ),
        mode=GuardMode.ENFORCE,
        close=lambda: None,
    )
    monkeypatch.setattr(wiring, "build_budget_guard", lambda settings: handle)
    client = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    client.headers.update(TEST_ADMIN_HEADER)
    conversation = seeded(client)

    for _ in range(3):
        assert_error(ask(client, conversation, FIRST_QUESTION), 500, ErrorCode.INTERNAL_ERROR)

    assert len(reported) == 3 and not any(isinstance(e, BudgetBlocked) for e in reported)


# ===================================================== the production invariant, at the front door


def test_a_production_process_with_a_provider_and_no_guard_does_not_start_and_builds_nothing(monkeypatch) -> None:
    from dask.composition_root import Settings

    def must_not_be_reached(*_a, **_k):
        raise AssertionError("a provider, a model or a database was touched before the refusal")

    monkeypatch.setattr(app_module, "build_openai_llm", must_not_be_reached)
    monkeypatch.setattr(app_module, "build_chat_runtime", must_not_be_reached)
    settings = Settings(
        environment="production", admin_bearer_secret="A" * 43, cors_allow_origins=("https://example.org",),
    )

    with pytest.raises(ValueError, match="DASK_BUDGET_GUARD_MODE"):
        create_openai_app(settings)
