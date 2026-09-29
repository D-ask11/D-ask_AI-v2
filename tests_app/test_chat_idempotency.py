"""Chat logical-turn idempotency — NFR-R03, `api-specification.md` §4.3.

A Chat request is one logical turn named by the client's `turn_id`. Sending it
again must never duplicate a question, an answer or an AI run:

    new turn_id              question stored, AI runs
    FAILED, same query       same question reused, AI runs again
    PROCESSING               TURN_IN_PROGRESS (409) — the AI never runs twice
    COMPLETED                stored answer replayed — nothing runs or is stored
    same turn_id, new query  TURN_ID_CONFLICT (409) — nothing runs or is stored

Races are forced, not hoped for: the atomic-claim tests hold threads at a
barrier just outside the store's lock, which is where a real caller can be
pre-empted.
"""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from dask.api.middleware import REQUEST_ID_HEADER
from dask.api.schemas import ErrorCode
from dask.conversation.errors import TurnClaimLost, TurnIdConflict, TurnInProgress
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    MessageRole,
    ResultType,
    TurnStatus,
)
from dask.conversation.service import ConversationService
from dask.errors import FailedComponent, SystemFailure

from tests_app.test_api_v1 import (
    CONTEXTUALIZATION_PROMPT_PREFIX,
    HWP_ENTRY,
    OWNER,
    PDF_ENTRY,
    ScriptedLLM,
    build_client,
    new_conversation,
    owner,
)
from tests_app.test_conversation_concurrency import (
    BarrierGate,
    Gate,
    GatedRepository,
    Worker,
)
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
CONVERSATIONS = "/api/v1/conversations"


class CountingLLM(ScriptedLLM):
    """Scripted provider that counts generation attempts, and can fail them.

    `failures` generation calls raise a provider System Failure before the
    provider starts answering; `gate`, when set, holds every generation call.
    """

    def __init__(self, *, failures: int = 0, gate: Gate | None = None) -> None:
        super().__init__()
        self.failures = failures
        self.gate = gate
        self.generation_attempts = 0

    def generate(self, prompt: str) -> str:
        if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX):
            return super().generate(prompt)
        self.generation_attempts += 1
        if self.gate is not None:
            self.gate.hit()
        if self.failures > 0:
            self.failures -= 1
            raise SystemFailure(FailedComponent.LLM, "provider timeout")
        return super().generate(prompt)


def _chat(client: TestClient, conversation_id: str, turn_id: str, query: str = "귀사 시간"):
    return client.post(
        CHAT,
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": turn_id, "query": query},
    )


def _history(client: TestClient, conversation_id: str) -> list[dict]:
    response = client.get(f"{CONVERSATIONS}/{conversation_id}/messages", headers=owner())
    assert response.status_code == 200, response.text
    return response.json()["messages"]


def _roles(history: list[dict]) -> list[str]:
    return [message["role"] for message in history]


def _code(response) -> str:
    return response.json()["error"]["code"]


# ====================================================== 1 / 4. COMPLETED


def test_resending_a_completed_turn_replays_it(settings, conversations) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    first = _chat(client, conversation_id, turn_id)
    again = _chat(client, conversation_id, turn_id)

    assert first.status_code == again.status_code == 200
    assert again.json() == first.json()
    assert llm.generation_attempts == 1
    assert _roles(_history(client, conversation_id)) == ["USER", "ASSISTANT"]


def test_a_lost_response_is_recovered_without_duplicating_anything(
    settings, conversations, repository
) -> None:
    # The server completed the turn; the client never saw the response.
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id)  # response "lost"
    stored = repository.get(conversation_id)

    recovered = _chat(client, conversation_id, turn_id)

    assert recovered.status_code == 200
    assert recovered.json()["answer"] == llm.answer
    # No new question, no new answer, no new AI run: the store is unchanged.
    assert repository.get(conversation_id) == stored
    assert llm.generation_attempts == 1
    assert stored.turn(turn_id).status is TurnStatus.COMPLETED


def test_replay_live_and_history_carry_the_same_result(settings, conversations) -> None:
    client = build_client(settings, conversations, entries=(PDF_ENTRY, HWP_ENTRY))
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    live = _chat(client, conversation_id, turn_id, "귀사 시간과 수강료").json()
    replay = _chat(client, conversation_id, turn_id, "귀사 시간과 수강료").json()
    [_, answer] = _history(client, conversation_id)

    assert len(live["citations"]) == 2
    assert replay == live
    assert answer["citations"] == live["citations"]
    assert answer["result_type"] == live["result_type"]
    assert answer["content"] == live["answer"]


# ============================================================ 2 / 3. FAILED


def test_retrying_a_failed_turn_reuses_its_question(settings, conversations) -> None:
    llm = CountingLLM(failures=1)
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    failed = _chat(client, conversation_id, turn_id)
    assert failed.status_code == 500
    assert _code(failed) == ErrorCode.INTERNAL_ERROR
    [question] = _history(client, conversation_id)

    retried = _chat(client, conversation_id, turn_id)
    assert retried.status_code == 200

    history = _history(client, conversation_id)
    assert _roles(history) == ["USER", "ASSISTANT"]  # no second USER message
    assert history[0] == question  # the same question, same id and timestamp
    assert history[1]["reply_to"] == question["message_id"]
    assert llm.generation_attempts == 2


def test_a_new_turn_id_after_a_failure_is_a_new_turn(settings, conversations) -> None:
    llm = CountingLLM(failures=1)
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)

    assert _chat(client, conversation_id, new_turn_id()).status_code == 500
    assert _chat(client, conversation_id, new_turn_id()).status_code == 200

    history = _history(client, conversation_id)
    assert _roles(history) == ["USER", "USER", "ASSISTANT"]
    assert history[2]["reply_to"] == history[1]["message_id"]  # the first stays unanswered


def test_a_failure_marks_the_turn_failed(settings, conversations, repository) -> None:
    client = build_client(settings, conversations, llm=CountingLLM(failures=1))
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id)
    assert repository.get(conversation_id).turn(turn_id).status is TurnStatus.FAILED


# ==================================================== 7 / 8. query binding


def test_a_turn_id_reused_for_another_query_conflicts(settings, conversations, repository) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id, "귀사 시간")
    stored = repository.get(conversation_id)

    response = _chat(client, conversation_id, turn_id, "완전히 다른 질문")

    assert response.status_code == 409
    assert _code(response) == ErrorCode.TURN_ID_CONFLICT
    assert repository.get(conversation_id) == stored  # nothing stored
    assert llm.generation_attempts == 1  # nothing run
    assert "귀사 시간" not in response.text


def test_a_conflict_is_detected_on_a_failed_turn_too(settings, conversations, repository) -> None:
    llm = CountingLLM(failures=1)
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id, "귀사 시간")

    response = _chat(client, conversation_id, turn_id, "다른 질문")

    assert _code(response) == ErrorCode.TURN_ID_CONFLICT
    assert llm.generation_attempts == 1
    assert repository.get(conversation_id).turn(turn_id).status is TurnStatus.FAILED


def test_the_query_binding_is_exact(settings, conversations) -> None:
    # Not normalized: a differently spaced question is a different query.
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id, "귀사 시간")
    assert _code(_chat(client, conversation_id, turn_id, "귀사  시간")) == ErrorCode.TURN_ID_CONFLICT


def test_the_same_query_under_new_turn_ids_is_two_turns(settings, conversations) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)

    first = _chat(client, conversation_id, new_turn_id())
    second = _chat(client, conversation_id, new_turn_id())

    assert first.status_code == second.status_code == 200
    assert _roles(_history(client, conversation_id)) == ["USER", "ASSISTANT", "USER", "ASSISTANT"]
    assert llm.generation_attempts == 2


def test_turn_ids_are_scoped_to_their_conversation(settings, conversations) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    one, two = new_conversation(client), new_conversation(client)
    turn_id = new_turn_id()

    assert _chat(client, one, turn_id).status_code == 200
    assert _chat(client, two, turn_id, "다른 질문").status_code == 200
    assert llm.generation_attempts == 2


def test_the_request_id_is_not_the_turn_identity(settings, conversations) -> None:
    # X-Request-ID identifies an attempt. The server generates it per request
    # and ignores an inbound one, so it can neither merge two turns nor split
    # one.
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    body = {"conversation_id": conversation_id, "turn_id": turn_id, "query": "귀사 시간"}
    first = client.post(CHAT, headers={**owner(), REQUEST_ID_HEADER: "same"}, json=body)
    again = client.post(CHAT, headers={**owner(), REQUEST_ID_HEADER: "same"}, json=body)
    assert first.headers[REQUEST_ID_HEADER] != again.headers[REQUEST_ID_HEADER]
    assert again.json() == first.json()
    assert llm.generation_attempts == 1

    other = {**body, "turn_id": new_turn_id()}
    client.post(CHAT, headers={**owner(), REQUEST_ID_HEADER: "same"}, json=other)
    assert llm.generation_attempts == 2


# ================================================== 5 / 6. concurrency


def test_a_duplicate_while_processing_is_refused_and_runs_nothing(settings, conversations) -> None:
    gate = Gate()
    llm = CountingLLM(gate=gate)
    client = build_client(settings, conversations, llm=llm)
    turn_id = new_turn_id()

    with client:
        conversation_id = new_conversation(client)
        first = Worker("first", lambda: _chat(client, conversation_id, turn_id)).start()
        try:
            gate.wait_reached()  # the first request holds the turn, inside the AI
            duplicate = _chat(client, conversation_id, turn_id)
        finally:
            gate.release.set()
        first.join()

    assert duplicate.status_code == 409
    assert _code(duplicate) == ErrorCode.TURN_IN_PROGRESS
    assert first.result.status_code == 200
    assert llm.generation_attempts == 1
    # Once it completes, the same turn replays.
    assert _chat(client, conversation_id, turn_id).json() == first.result.json()
    assert llm.generation_attempts == 1


def _racing_claims(service: ConversationService, gated: GatedRepository, conversation_id, turn_id):
    """Two threads claim `turn_id` at once; both pass the barrier together."""
    gated.gates["before_begin_turn"] = BarrierGate(2)
    # Each racer is its own execution attempt, with its own claim token.
    workers = [
        Worker(
            name,
            lambda name=name: service.begin_turn(
                conversation_id, turn_id, "귀사 시간", claim_token=f"claim-{name}"
            ),
        ).start()
        for name in ("A", "B")
    ]
    for worker in workers:
        worker.join()
    del gated.gates["before_begin_turn"]
    return workers


def test_simultaneous_new_claims_admit_exactly_one(gated) -> None:
    service = ConversationService(gated)
    conversation_id = service.create(OWNER).conversation_id
    turn_id = new_turn_id()

    workers = _racing_claims(service, gated, conversation_id, turn_id)

    started = [w for w in workers if w.error is None]
    refused = [w for w in workers if w.error is not None]
    assert len(started) == 1 and len(refused) == 1
    assert started[0].result.outcome is ClaimOutcome.STARTED
    assert isinstance(refused[0].error, TurnInProgress)
    conversation = gated.inner.get(conversation_id)
    assert [m.role for m in conversation.messages] == [MessageRole.USER]
    assert conversation.turn(turn_id).status is TurnStatus.PROCESSING


def test_simultaneous_retries_of_a_failed_turn_admit_exactly_one(gated) -> None:
    service = ConversationService(gated)
    conversation_id = service.create(OWNER).conversation_id
    turn_id = new_turn_id()
    question = service.begin_turn(conversation_id, turn_id, "귀사 시간", claim_token="claim-1").user_message
    service.fail_turn(conversation_id, turn_id, claim_token="claim-1")

    workers = _racing_claims(service, gated, conversation_id, turn_id)

    resumed = [w for w in workers if w.error is None]
    refused = [w for w in workers if w.error is not None]
    assert len(resumed) == 1 and len(refused) == 1
    assert resumed[0].result.outcome is ClaimOutcome.RESUMED
    assert resumed[0].result.user_message == question
    assert isinstance(refused[0].error, TurnInProgress)
    conversation = gated.inner.get(conversation_id)
    assert conversation.messages == (question,)
    assert conversation.turn(turn_id).status is TurnStatus.PROCESSING


def test_concurrent_http_duplicates_run_the_ai_at_most_once(settings, conversations) -> None:
    gate = Gate()
    llm = CountingLLM(gate=gate)
    client = build_client(settings, conversations, llm=llm)
    turn_id = new_turn_id()
    results: list = []
    lock = threading.Lock()

    def send() -> None:
        response = _chat(client, conversation_id, turn_id)
        with lock:
            results.append(response)

    with client:
        conversation_id = new_conversation(client)
        holder = Worker("holder", send).start()
        gate.wait_reached()
        others = [Worker(f"dup-{i}", send).start() for i in range(4)]
        for worker in others:
            worker.join()
        gate.release.set()
        holder.join()

    codes = sorted(r.status_code for r in results)
    assert codes == [200, 409, 409, 409, 409]
    assert {_code(r) for r in results if r.status_code == 409} == {ErrorCode.TURN_IN_PROGRESS}
    assert llm.generation_attempts == 1


# ============================================================ 9. context


def test_a_failed_turn_is_context_only_after_its_retry_succeeds(
    settings, conversations, repository
) -> None:
    llm = CountingLLM(failures=1)
    llm.contextualized = None  # Case C: context seen but not used
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    first_turn = new_turn_id()

    assert _chat(client, conversation_id, first_turn, "생활관 귀사 시간이 언제야?").status_code == 500
    # The unanswered question is not a completed exchange …
    assert repository.get(conversation_id).completed_exchanges() == ()
    # … so the next question has no context and needs no contextualization.
    _chat(client, conversation_id, new_turn_id(), "급식 메뉴")
    assert llm.contextualization_prompts == []

    # The retry of the first turn succeeds; its question and answer now form
    # an exchange, and a later follow-up is contextualized against it.
    assert _chat(client, conversation_id, first_turn, "생활관 귀사 시간이 언제야?").status_code == 200
    exchanges = repository.get(conversation_id).completed_exchanges()
    assert [e.user.content for e in exchanges] == ["생활관 귀사 시간이 언제야?", "급식 메뉴"]

    _chat(client, conversation_id, new_turn_id(), "주말에는?")
    assert llm.contextualization_prompts, "the follow-up was contextualized"


def test_a_retried_turn_selects_context_from_where_it_was_asked(
    settings, conversations
) -> None:
    # A resumed turn keeps its original store position, so an exchange that
    # completed after it was first asked does not become its context.
    llm = CountingLLM(failures=1)
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    first_turn = new_turn_id()
    _chat(client, conversation_id, first_turn, "첫 질문")  # fails
    _chat(client, conversation_id, new_turn_id(), "둘째 질문")  # completes, no context

    _chat(client, conversation_id, first_turn, "첫 질문")  # retry

    # The retry saw nothing before its own position: still no contextualization.
    assert llm.contextualization_prompts == []


# ============================================================ 11. delete


def test_deleting_a_conversation_removes_its_turns(settings, conversations, repository) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    _chat(client, conversation_id, turn_id)
    assert client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=owner()).status_code == 204

    assert repository.get(conversation_id) is None
    resend = _chat(client, conversation_id, turn_id)
    assert resend.status_code == 404  # not a replay of the deleted turn
    assert _code(resend) == ErrorCode.CONVERSATION_NOT_FOUND
    assert llm.generation_attempts == 1


def test_a_delete_during_processing_leaves_no_turn_behind(settings, gated) -> None:
    service = ConversationService(gated)
    gate = Gate()
    llm = CountingLLM(gate=gate)
    client = build_client(settings, service, llm=llm)
    turn_id = new_turn_id()
    with client:
        conversation_id = new_conversation(client)
        worker = Worker("chat", lambda: _chat(client, conversation_id, turn_id)).start()
        gate.wait_reached()
        service.delete_owned(conversation_id, OWNER)
        gate.release.set()
        worker.join()
    assert worker.result.status_code == 404
    assert gated.inner.get(conversation_id) is None
    assert len(gated.inner) == 0


# ============================================================== validation


@pytest.mark.parametrize("turn_id", ["", "   ", "x" * 129, 7, None])
def test_an_invalid_turn_id_is_refused_before_anything_runs(
    settings, conversations, repository, turn_id
) -> None:
    llm = CountingLLM()
    client = build_client(settings, conversations, llm=llm)
    conversation_id = new_conversation(client)
    response = client.post(
        CHAT,
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": turn_id, "query": "질문"},
    )
    assert response.status_code == 400
    assert _code(response) == ErrorCode.INVALID_REQUEST
    assert repository.get(conversation_id).messages == ()
    assert llm.generation_attempts == 0


def test_the_turn_id_is_required(settings, conversations, repository) -> None:
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    response = client.post(
        CHAT, headers=owner(), json={"conversation_id": conversation_id, "query": "질문"}
    )
    assert response.status_code == 400
    assert repository.get(conversation_id).messages == ()


def test_a_uuid_and_the_maximum_length_are_accepted(settings, conversations) -> None:
    client = build_client(settings, conversations)
    conversation_id = new_conversation(client)
    assert _chat(client, conversation_id, "0b8f7c2e-6d1a-4c3e-9f4b-2a7d5e8c1b90").status_code == 200
    assert _chat(client, conversation_id, "t" * 128, "다른 질문").status_code == 200


# ================================================================ OpenAPI


def test_the_schema_requires_turn_id_and_publishes_the_turn_errors(client) -> None:
    schema = client.get("/openapi.json").json()
    request = schema["components"]["schemas"]["ChatRequest"]
    assert set(request["required"]) == {"conversation_id", "turn_id", "query"}
    assert request["properties"]["turn_id"]["maxLength"] == 128

    conflict = schema["paths"]["/api/v1/chat"]["post"]["responses"]["409"]
    assert "TURN_IN_PROGRESS" in conflict["description"]
    assert "TURN_ID_CONFLICT" in conflict["description"]
    assert conflict["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ErrorResponse"
    }
    codes = schema["components"]["schemas"]["ErrorCode"]["enum"]
    assert {"TURN_IN_PROGRESS", "TURN_ID_CONFLICT"} <= set(codes)


# ========================================================= service level


def test_the_service_refuses_a_conflict_without_writing(conversations, repository) -> None:
    conversation = conversations.create(OWNER)
    conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1")
    before = repository.get(conversation.conversation_id)
    with pytest.raises(TurnIdConflict):
        conversations.begin_turn(conversation.conversation_id, "turn-1", "다른 질문", claim_token="claim-1")
    assert repository.get(conversation.conversation_id) is before


def test_failing_a_completed_turn_leaves_it_completed(conversations, repository) -> None:
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1").user_message
    conversations.complete_turn(
        conversation.conversation_id,
        "turn-1",
        "답",
        reply_to=question.message_id,
        result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE),
        claim_token="claim-1",
    )
    conversations.fail_turn(conversation.conversation_id, "turn-1", claim_token="claim-1")
    stored = repository.get(conversation.conversation_id)
    assert stored.turn("turn-1").status is TurnStatus.COMPLETED


def test_only_a_processing_turn_can_be_completed(conversations, repository) -> None:
    conversation = conversations.create(OWNER)
    question = conversations.begin_turn(conversation.conversation_id, "turn-1", "질문", claim_token="claim-1").user_message
    conversations.fail_turn(conversation.conversation_id, "turn-1", claim_token="claim-1")
    before = repository.get(conversation.conversation_id)
    # A released claim can no longer finish the turn: refused as a lost claim,
    # not as a store fault, and nothing is written.
    with pytest.raises(TurnClaimLost):
        conversations.complete_turn(
            conversation.conversation_id,
            "turn-1",
            "답",
            reply_to=question.message_id,
            result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE),
            claim_token="claim-1",
        )
    assert repository.get(conversation.conversation_id) is before


@pytest.fixture
def gated() -> GatedRepository:
    return GatedRepository()
