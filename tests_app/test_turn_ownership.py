"""Turn claim ownership and domain deep immutability — NFR-R03, System-Architecture §33.

Claim ownership. Only the execution attempt that claimed a PROCESSING turn —
identified by the claim token it minted before claiming — may complete or fail
it. The faults below are injected around the real in-memory store, at the one
place a real store can fail ambiguously: after the write is published and
before the call returns.

Deep immutability. A domain object that was built successfully shares no
mutable object with the code that built it, so nothing outside the store's
lock can change what the store holds.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from dask.conversation.errors import ConversationNotFound, TurnClaimLost, TurnInProgress
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultType,
    Turn,
    TurnStatus,
)
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

from tests_app.test_api_v1 import OWNER, build_client, new_conversation, owner
from tests_app.test_chat_idempotency import CountingLLM
from tests_app.test_conversation_concurrency import BarrierGate, Gate, GatedRepository, Worker
from tests_app.turns import new_turn_id

CHAT = "/api/v1/chat"
NOW = datetime(2026, 9, 29, 9, tzinfo=UTC)
RESULT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


class FaultyRepository(InMemoryConversationRepository):
    """The real store, made to raise around one chosen write while armed.

    `before` raises without writing — the write never happened. `after` lets
    the write publish and then raises — the caller cannot tell it happened.
    Each armed fault fires once.
    """

    def __init__(self, operation: str, when: str, *, armed: bool = True) -> None:
        super().__init__()
        self.operation = operation
        self.when = when
        self.armed = armed

    def _maybe(self, operation: str, when: str) -> None:
        if self.armed and operation == self.operation and when == self.when:
            self.armed = False
            raise RuntimeError(f"injected fault {when} {operation}")

    def begin_turn(self, *args):
        self._maybe("begin_turn", "before")
        claim = super().begin_turn(*args)
        self._maybe("begin_turn", "after")
        return claim

    def complete_turn(self, *args):
        self._maybe("complete_turn", "before")
        stored = super().complete_turn(*args)
        self._maybe("complete_turn", "after")
        return stored


def _chat(client, conversation_id: str, turn_id: str, query: str = "귀사 시간"):
    return client.post(
        CHAT,
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": turn_id, "query": query},
    )


def _faulty_client(settings, operation: str, when: str, *, armed: bool = True, failures: int = 0):
    repository = FaultyRepository(operation, when, armed=armed)
    llm = CountingLLM(failures=failures)
    return build_client(settings, ConversationService(repository), llm=llm), repository, llm


# ============================================ A / B. begin_turn fault window


def test_a_fault_before_the_claim_is_published_leaves_nothing(settings) -> None:
    client, repository, llm = _faulty_client(settings, "begin_turn", "before")
    conversation_id = new_conversation(client)

    response = _chat(client, conversation_id, new_turn_id())

    assert response.status_code == 500
    stored = repository.get(conversation_id)
    assert stored.messages == () and stored.turns == ()  # no partial state
    assert llm.generation_attempts == 0


def test_a_fault_after_the_claim_is_published_does_not_strand_the_turn(settings) -> None:
    # The store wrote U1 + PROCESSING and the call then raised, so the use case
    # never received the claim. It still releases the claim it would own.
    client, repository, llm = _faulty_client(settings, "begin_turn", "after")
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    first = _chat(client, conversation_id, turn_id)
    assert first.status_code == 500
    turn = repository.get(conversation_id).turn(turn_id)
    assert turn.status is TurnStatus.FAILED  # not PROCESSING forever
    assert turn.claim_token is None
    assert llm.generation_attempts == 0

    retried = _chat(client, conversation_id, turn_id)
    assert retried.status_code == 200  # not TURN_IN_PROGRESS
    stored = repository.get(conversation_id)
    assert [m.role for m in stored.messages] == [MessageRole.USER, MessageRole.ASSISTANT]
    assert stored.turn(turn_id).status is TurnStatus.COMPLETED
    assert llm.generation_attempts == 1


def test_a_fault_after_a_resumed_claim_is_published_is_released_too(settings) -> None:
    client, repository, llm = _faulty_client(
        settings, "begin_turn", "after", armed=False, failures=1
    )
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()
    assert _chat(client, conversation_id, turn_id).status_code == 500  # AI failure → FAILED

    repository.armed = True  # the retry's RESUMED claim publishes, then raises
    assert _chat(client, conversation_id, turn_id).status_code == 500
    assert repository.get(conversation_id).turn(turn_id).status is TurnStatus.FAILED

    assert _chat(client, conversation_id, turn_id).status_code == 200
    assert len(repository.get(conversation_id).messages) == 2  # still U1, A1
    assert llm.generation_attempts == 2


def test_a_fault_after_completion_is_published_replays_on_retry(settings) -> None:
    # The answer was stored and the turn COMPLETED; the caller saw an error.
    # Releasing must not undo the completion, and the retry replays it.
    client, repository, llm = _faulty_client(settings, "complete_turn", "after")
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    assert _chat(client, conversation_id, turn_id).status_code == 500
    assert repository.get(conversation_id).turn(turn_id).status is TurnStatus.COMPLETED

    replay = _chat(client, conversation_id, turn_id)
    assert replay.status_code == 200
    assert llm.generation_attempts == 1
    assert len(repository.get(conversation_id).messages) == 2


def test_a_fault_before_completion_is_written_fails_the_turn(settings) -> None:
    client, repository, llm = _faulty_client(settings, "complete_turn", "before")
    conversation_id = new_conversation(client)
    turn_id = new_turn_id()

    assert _chat(client, conversation_id, turn_id).status_code == 500
    stored = repository.get(conversation_id)
    assert stored.turn(turn_id).status is TurnStatus.FAILED
    assert [m.role for m in stored.messages] == [MessageRole.USER]

    assert _chat(client, conversation_id, turn_id).status_code == 200
    assert llm.generation_attempts == 2


# ================================================= C–H. stale claimants


@pytest.fixture
def store() -> InMemoryConversationRepository:
    return InMemoryConversationRepository()


@pytest.fixture
def service(store) -> ConversationService:
    return ConversationService(store)


def _stale_and_current(service: ConversationService, store) -> tuple[str, str, str]:
    """Attempt `claim-old` claimed and released; `claim-new` now holds the turn."""
    conversation_id = service.create(OWNER).conversation_id
    claim = service.begin_turn(conversation_id, "turn-1", "질문", claim_token="claim-old")
    service.fail_turn(conversation_id, "turn-1", "claim-old")
    service.begin_turn(conversation_id, "turn-1", "질문", claim_token="claim-new")
    turn = store.get(conversation_id).turn("turn-1")
    assert (turn.status, turn.claim_token) == (TurnStatus.PROCESSING, "claim-new")
    return conversation_id, "turn-1", claim.user_message.message_id


def _complete(service, conversation_id, turn_id, reply_to, token):
    return service.complete_turn(
        conversation_id, turn_id, "답", reply_to=reply_to, result=RESULT, claim_token=token
    )


def test_a_stale_claimant_cannot_fail_the_current_claim(service, store) -> None:
    conversation_id, turn_id, _ = _stale_and_current(service, store)
    before = store.get(conversation_id)
    service.fail_turn(conversation_id, turn_id, "claim-old")
    assert store.get(conversation_id) is before
    assert store.get(conversation_id).turn(turn_id).claim_token == "claim-new"


def test_a_stale_claimant_cannot_complete_the_current_claim(service, store) -> None:
    conversation_id, turn_id, question_id = _stale_and_current(service, store)
    before = store.get(conversation_id)
    with pytest.raises(TurnClaimLost):
        _complete(service, conversation_id, turn_id, question_id, "claim-old")
    assert store.get(conversation_id) is before  # nothing written


def test_an_attempt_that_never_held_the_turn_changes_nothing(service, store) -> None:
    conversation_id, turn_id, question_id = _stale_and_current(service, store)
    before = store.get(conversation_id)
    service.fail_turn(conversation_id, turn_id, "claim-never")
    with pytest.raises(TurnClaimLost):
        _complete(service, conversation_id, turn_id, question_id, "claim-never")
    assert store.get(conversation_id) is before


def test_the_current_claimant_can_fail_its_turn(service, store) -> None:
    conversation_id, turn_id, _ = _stale_and_current(service, store)
    service.fail_turn(conversation_id, turn_id, "claim-new")
    turn = store.get(conversation_id).turn(turn_id)
    assert (turn.status, turn.claim_token) == (TurnStatus.FAILED, None)


def test_the_current_claimant_completes_with_exactly_one_answer(service, store) -> None:
    conversation_id, turn_id, question_id = _stale_and_current(service, store)
    _complete(service, conversation_id, turn_id, question_id, "claim-new")
    stored = store.get(conversation_id)
    assert stored.turn(turn_id).status is TurnStatus.COMPLETED
    assert stored.turn(turn_id).claim_token is None
    assert [m.role for m in stored.messages] == [MessageRole.USER, MessageRole.ASSISTANT]
    # A second completion — by anyone — is refused.
    with pytest.raises(TurnClaimLost):
        _complete(service, conversation_id, turn_id, question_id, "claim-new")
    assert len(store.get(conversation_id).messages) == 2


@pytest.mark.parametrize("token", ["claim-new", "claim-old", "claim-never"])
def test_a_completed_turn_is_never_failed(service, store, token) -> None:
    conversation_id, turn_id, question_id = _stale_and_current(service, store)
    _complete(service, conversation_id, turn_id, question_id, "claim-new")
    service.fail_turn(conversation_id, turn_id, token)
    assert store.get(conversation_id).turn(turn_id).status is TurnStatus.COMPLETED


def test_after_a_delete_no_turn_write_resurrects_the_conversation(service, store) -> None:
    conversation_id, turn_id, question_id = _stale_and_current(service, store)
    service.delete_owned(conversation_id, OWNER)

    service.fail_turn(conversation_id, turn_id, "claim-new")  # no-op
    with pytest.raises(ConversationNotFound):
        _complete(service, conversation_id, turn_id, question_id, "claim-new")
    with pytest.raises(ConversationNotFound):
        service.begin_turn(conversation_id, turn_id, "질문", claim_token="claim-late")
    assert store.get(conversation_id) is None
    assert len(store) == 0


# ============================================ I / J. concurrent claimants


def test_a_refused_duplicate_does_not_release_the_holders_claim(settings) -> None:
    # The duplicate's use case runs its failure path after TURN_IN_PROGRESS.
    # With its own token, that release must leave the holder's claim alone.
    store = InMemoryConversationRepository()
    gate = Gate()
    llm = CountingLLM(gate=gate)
    client = build_client(settings, ConversationService(store), llm=llm)
    turn_id = new_turn_id()
    with client:
        conversation_id = new_conversation(client)
        holder = Worker("holder", lambda: _chat(client, conversation_id, turn_id)).start()
        try:
            gate.wait_reached()
            holding = store.get(conversation_id).turn(turn_id)
            duplicate = _chat(client, conversation_id, turn_id)
            after = store.get(conversation_id).turn(turn_id)
        finally:
            gate.release.set()
        holder.join()

    assert duplicate.status_code == 409
    assert holding.status is TurnStatus.PROCESSING
    assert after == holding  # still PROCESSING under the holder's token
    assert holder.result.status_code == 200
    assert llm.generation_attempts == 1


def test_racing_retries_of_a_failed_turn_leave_one_owner() -> None:
    gated = GatedRepository()
    service = ConversationService(gated)
    conversation_id = service.create(OWNER).conversation_id
    service.begin_turn(conversation_id, "turn-1", "질문", claim_token="claim-0")
    service.fail_turn(conversation_id, "turn-1", "claim-0")

    gated.gates["before_begin_turn"] = BarrierGate(2)
    workers = {
        name: Worker(
            name,
            lambda name=name: service.begin_turn(
                conversation_id, "turn-1", "질문", claim_token=f"claim-{name}"
            ),
        ).start()
        for name in ("A", "B")
    }
    for worker in workers.values():
        worker.join()
    del gated.gates["before_begin_turn"]

    [winner] = [name for name, w in workers.items() if w.error is None]
    [loser] = [name for name, w in workers.items() if w.error is not None]
    assert isinstance(workers[loser].error, TurnInProgress)
    turn = gated.inner.get(conversation_id).turn("turn-1")
    assert turn.claim_token == f"claim-{winner}"
    # The loser's release is a no-op; the winner still owns the turn.
    service.fail_turn(conversation_id, "turn-1", f"claim-{loser}")
    assert gated.inner.get(conversation_id).turn("turn-1") == turn


# ================================================ deep immutability probes


def _question(**overrides) -> Message:
    values = {
        "message_id": "m1",
        "role": MessageRole.USER,
        "content": "질문",
        "created_at": NOW,
    }
    return Message(**{**values, **overrides})


@pytest.mark.parametrize("created_at", [[2026, 9, 29], {"y": 2026}, "2026-09-29T09:00:00Z", 0])
def test_a_message_timestamp_must_be_a_datetime(created_at) -> None:
    with pytest.raises(TypeError):
        _question(created_at=created_at)


def test_a_message_timestamp_must_carry_its_offset() -> None:
    # api-specification.md §4.1 publishes created_at with an offset.
    with pytest.raises(ValueError):
        _question(created_at=datetime(2026, 9, 29, 9))


@pytest.mark.parametrize(
    ("created_at", "error"),
    [([2026], TypeError), ({"y": 2026}, TypeError), (datetime(2026, 9, 29), ValueError)],
)
def test_a_conversation_timestamp_must_be_an_aware_datetime(created_at, error) -> None:
    with pytest.raises(error):
        Conversation("conv_x", OWNER, created_at)


@pytest.mark.parametrize("sequence", [True, False, 1.0, "1", [1]])
def test_a_sequence_must_be_a_strict_int(sequence) -> None:
    with pytest.raises(TypeError):
        _question(sequence=sequence)


def test_a_sequence_is_one_based() -> None:
    with pytest.raises(ValueError):
        _question(sequence=0)


@pytest.mark.parametrize("role", ["USER", "ASSISTANT", None, 1])
def test_a_role_must_be_the_enum(role) -> None:
    with pytest.raises(TypeError):
        _question(role=role)


@pytest.mark.parametrize("status", ["PROCESSING", "FAILED", None])
def test_a_turn_status_must_be_the_enum(status) -> None:
    with pytest.raises(TypeError):
        Turn("turn-1", "m1", status)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"message_id": 123}, TypeError),
        ({"message_id": "  "}, ValueError),
        ({"content": ["질문"]}, TypeError),
        ({"content": b"bytes"}, TypeError),
        ({"reply_to": ["m0"]}, TypeError),
        ({"reply_to": ""}, ValueError),
    ],
)
def test_message_scalars_cannot_be_bypassed(overrides, error) -> None:
    with pytest.raises(error):
        _question(**overrides)


def test_an_assistant_reply_link_is_a_string() -> None:
    with pytest.raises(TypeError):
        Message("a1", MessageRole.ASSISTANT, "답", NOW, reply_to=["m1"], result=RESULT)


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (("conv_x", None, NOW), TypeError),
        ((b"conv_x", OWNER, NOW), TypeError),
        (("conv_x", " ", NOW), ValueError),
    ],
)
def test_conversation_scalars_cannot_be_bypassed(args, error) -> None:
    with pytest.raises(error):
        Conversation(*args)


@pytest.mark.parametrize(
    ("status", "token"),
    [
        (TurnStatus.PROCESSING, None),  # a claim with no owner
        (TurnStatus.FAILED, "claim-1"),  # an owner of nothing
        (TurnStatus.COMPLETED, "claim-1"),
    ],
)
def test_a_claim_token_exists_exactly_while_processing(status, token) -> None:
    with pytest.raises(ValueError):
        Turn("turn-1", "m1", status, token)


@pytest.mark.parametrize(("token", "error"), [(["claim"], TypeError), (7, TypeError), ("  ", ValueError)])
def test_a_claim_token_is_a_non_empty_string(token, error) -> None:
    with pytest.raises(error):
        Turn("turn-1", "m1", TurnStatus.PROCESSING, token)


def test_mutating_the_messages_input_does_not_change_the_conversation() -> None:
    first = _question(sequence=1)
    messages = [first]
    conversation = Conversation(
        "conv_x", OWNER, NOW, messages, [Turn("turn-1", "m1", TurnStatus.FAILED)]
    )

    messages.append(_question(message_id="m2", sequence=2))
    messages.clear()

    assert conversation.messages == (first,)


def test_mutating_the_turns_input_does_not_change_the_conversation() -> None:
    turns = [Turn("turn-1", "m1", TurnStatus.FAILED)]
    conversation = Conversation("conv_x", OWNER, NOW, [_question(sequence=1)], turns)

    turns[0] = Turn("turn-x", "m1", TurnStatus.FAILED)
    turns.clear()

    assert [t.turn_id for t in conversation.turns] == ["turn-1"]


@pytest.mark.parametrize("bad", [["m1"], [None], "m1"])
def test_collection_elements_are_type_checked(bad) -> None:
    with pytest.raises(TypeError):
        Conversation("conv_x", OWNER, NOW, bad)


def test_a_stored_conversation_does_not_follow_its_constructor_inputs(store) -> None:
    first = _question(sequence=1)
    messages = [first]
    turns = [Turn("turn-1", "m1", TurnStatus.FAILED)]
    store.create(Conversation("conv_x", OWNER, NOW, messages, turns))

    messages.clear()
    turns.clear()

    read_back = store.get("conv_x")
    assert read_back.messages == (first,)
    assert [t.turn_id for t in read_back.turns] == ["turn-1"]
    # A later write builds on the stored state, not on the caller's lists.
    claim = ConversationService(store).begin_turn(
        "conv_x", "turn-1", "질문", claim_token="claim-1"
    )
    assert claim.user_message == first
