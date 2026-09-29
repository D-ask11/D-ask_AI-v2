"""Conversation concurrency — NFR-P03, System-Architecture §6 / §33,
`api-specification.md` §4.7, service baseline §2.8.

Every interleaving here is **forced**, not hoped for. Threads are real, and the
points where one must stop for another are gates — `threading.Event` pairs and
a `Barrier` — placed either in the clock the service reads or in a thin wrapper
around the real in-memory repository. No test sleeps and none repeats a race to
catch it: each one runs the exact schedule it names, every time.

The model under test (service baseline §2.8):

    begin_turn       atomic; stores the question (assigning `sequence`) and
                     claims the turn under the store lock
    complete_turn    atomic; stores the answer and completes the turn
    delete           atomic; totally ordered against every turn write
    Chat completion  = the `complete_turn` write
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest

from tests_app.turns import new_turn_id
from dask.application.chat import ChatResult, ExecutedTurn
from dask.conversation.errors import ConversationNotFound
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultType,
)
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.service import ConversationService
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)

from tests_app.test_api_v1 import OWNER, ScriptedLLM
from tests_app.test_conversation_context import (
    ANSWER,
    FIRST,
    FOLLOW_UP,
    REWRITTEN,
    _prompt_input,
    build_chat,
)


# The smallest valid stored result. These tests are about ordering, linking and
# ownership, not about what an answer returned.
RESULT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)

# A ceiling, not a delay: every wait returns as soon as its event fires. It only
# turns a broken schedule into a failure instead of a hung test run.
WAIT = 5.0

T0 = datetime(2026, 9, 24, 9, tzinfo=UTC)


# ----------------------------------------------------------------- harness


class Worker:
    """Run `fn` on a named thread and keep its result or exception."""

    def __init__(self, name: str, fn: Callable[[], object]) -> None:
        self.result: object = None
        self.error: BaseException | None = None
        self._fn = fn
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)

    def _run(self) -> None:
        try:
            self.result = self._fn()
        except BaseException as exc:  # noqa: BLE001 — reported by the test
            self.error = exc

    def start(self) -> Worker:
        self._thread.start()
        return self

    def join(self) -> Worker:
        self._thread.join(WAIT)
        assert not self._thread.is_alive(), "schedule deadlocked"
        return self


class Gate:
    """A one-shot stop: the first thread to arrive signals, then waits."""

    def __init__(self) -> None:
        self.reached = threading.Event()
        self.release = threading.Event()
        self._used = False

    def hit(self) -> None:
        if self._used:
            return
        self._used = True
        self.reached.set()
        assert self.release.wait(WAIT), "gate never released"

    def wait_reached(self) -> None:
        assert self.reached.wait(WAIT), "gate never reached"


class BarrierGate:
    """Holds `parties` threads until all have arrived."""

    def __init__(self, parties: int) -> None:
        self._barrier = threading.Barrier(parties, timeout=WAIT)

    def hit(self) -> None:
        self._barrier.wait()


class GatedRepository(ConversationRepositoryPort):
    """The real in-memory store, with named stopping points around its calls.

    Gates sit *outside* the store's lock, which is exactly where a real caller
    can be pre-empted: after deciding to write, before the write is atomic.
    """

    def __init__(self) -> None:
        self.inner = InMemoryConversationRepository()
        self.gates: dict[str, Gate | BarrierGate] = {}

    def gate(self, point: str) -> Gate:
        self.gates[point] = gate = Gate()
        return gate

    def _pass(self, point: str) -> None:
        gate = self.gates.get(point)
        if gate is not None:
            gate.hit()

    def create(self, conversation: Conversation) -> None:
        self.inner.create(conversation)

    def get(self, conversation_id: str) -> Conversation | None:
        snapshot = self.inner.get(conversation_id)
        self._pass("after_get")
        return snapshot

    def list_by_owner(self, owner_id: str) -> tuple[Conversation, ...]:
        snapshot = self.inner.list_by_owner(owner_id)
        self._pass("after_list")
        return snapshot

    def begin_turn(self, conversation_id: str, turn_id: str, question: Message, claim_token: str):
        self._pass("before_begin_turn")
        claim = self.inner.begin_turn(conversation_id, turn_id, question, claim_token)
        self._pass("after_begin_turn")
        return claim

    def complete_turn(self, conversation_id: str, turn_id: str, answer: Message, claim_token: str):
        self._pass("before_complete_turn")
        stored = self.inner.complete_turn(conversation_id, turn_id, answer, claim_token)
        self._pass("after_complete_turn")
        return stored

    def fail_turn(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        self._pass("before_fail_turn")
        self.inner.fail_turn(conversation_id, turn_id, claim_token)

    def delete(self, conversation_id: str) -> bool:
        self._pass("before_delete")
        return self.inner.delete(conversation_id)


class SteppedClock:
    """Per-thread timestamps, with one thread paused *after* reading its time.

    The paused thread's timestamp is fixed before the other thread runs, which
    is the P1-1 schedule: stamp T1, get pre-empted, another turn stamps T2 and
    stores, then the first turn stores. Its clock read returns only once
    `resume` fires, so its timestamp is earlier and its append is later.
    """

    def __init__(self, times: dict[str, list[datetime]], *, pause: str | None = None):
        self._times = {name: iter(values) for name, values in times.items()}
        self._pause = pause
        self.paused = threading.Event()
        self.resume = threading.Event()

    def __call__(self) -> datetime:
        name = threading.current_thread().name
        value = next(self._times[name]) if name in self._times else T0
        if name == self._pause and not self.paused.is_set():
            self.paused.set()
            assert self.resume.wait(WAIT), "paused clock never resumed"
        return value


def _at(minutes: int) -> datetime:
    return T0 + timedelta(minutes=minutes)


# ============================================== P1-1 concurrent append order


def test_concurrent_user_appends_with_reversed_timestamps_both_succeed() -> None:
    # A stamps T1 and is pre-empted; B stamps T2 > T1 and stores first. Under
    # timestamp ordering A's legitimate append was a DATABASE System Failure.
    clock = SteppedClock({"A": [_at(1)], "B": [_at(2)]}, pause="A")
    repository = InMemoryConversationRepository()
    service = ConversationService(repository, clock=clock)
    conversation_id = service.create(OWNER).conversation_id

    a = Worker(
        "A", lambda: service.begin_turn(conversation_id, "turn-a", "A 질문", claim_token="claim-1").user_message
    ).start()
    assert clock.paused.wait(WAIT)
    b = Worker(
        "B", lambda: service.begin_turn(conversation_id, "turn-b", "B 질문", claim_token="claim-1").user_message
    ).start()
    b.join()
    clock.resume.set()
    a.join()

    assert a.error is None and b.error is None
    stored = repository.get(conversation_id).messages
    # Store order is append order, and it is what `sequence` says …
    assert [m.content for m in stored] == ["B 질문", "A 질문"]
    assert [m.sequence for m in stored] == [1, 2]
    # … even though the wall clock says A was produced first.
    assert stored[1].created_at < stored[0].created_at
    # The returned message is the stored one, sequence included.
    assert a.result == stored[1] and b.result == stored[0]


def test_concurrent_assistant_appends_with_reversed_timestamps_pair_correctly() -> None:
    clock = SteppedClock({"A": [_at(3)], "B": [_at(4)]}, pause="A")
    repository = InMemoryConversationRepository()
    service = ConversationService(repository, clock=clock)
    conversation_id = service.create(OWNER).conversation_id
    u1 = service.begin_turn(conversation_id, "turn-1", "첫 질문", claim_token="claim-1").user_message
    u2 = service.begin_turn(conversation_id, "turn-2", "둘째 질문", claim_token="claim-1").user_message

    a = Worker(
        "A",
        lambda: service.complete_turn(
            conversation_id, "turn-1", "첫 답변", reply_to=u1.message_id, result=RESULT,
            claim_token="claim-1",
        ),
    ).start()
    assert clock.paused.wait(WAIT)
    b = Worker(
        "B",
        lambda: service.complete_turn(
            conversation_id, "turn-2", "둘째 답변", reply_to=u2.message_id, result=RESULT,
            claim_token="claim-1",
        ),
    ).start()
    b.join()
    clock.resume.set()
    a.join()

    assert a.error is None and b.error is None
    conversation = repository.get(conversation_id)
    assert [m.content for m in conversation.messages] == [
        "첫 질문",
        "둘째 질문",
        "둘째 답변",
        "첫 답변",
    ]
    assert [m.sequence for m in conversation.messages] == [1, 2, 3, 4]
    # The reply link, not adjacency or time, pairs each answer with its question.
    assert [
        (exchange.user.content, exchange.assistant.content)
        for exchange in conversation.completed_exchanges()
    ] == [("첫 질문", "첫 답변"), ("둘째 질문", "둘째 답변")]


def test_two_chats_whose_clock_and_store_orders_disagree_both_complete(
    settings,
) -> None:
    # The whole UC-001 path: chat A reads its clock first and is pre-empted
    # before storing its question; chat B runs to completion; A then stores its
    # question and answer. Both turns succeed and pair by reply link.
    clock = SteppedClock(
        {"A": [_at(1), _at(6)], "B": [_at(2), _at(3)]}, pause="A"
    )
    repository = InMemoryConversationRepository()
    service = ConversationService(repository, clock=clock)
    chat, _, _ = build_chat(settings, service)
    conversation_id = service.create(OWNER).conversation_id

    a = Worker(
        "A", lambda: chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="A 질문")
    ).start()
    assert clock.paused.wait(WAIT)
    b = Worker(
        "B", lambda: chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="B 질문")
    ).start()
    b.join()
    clock.resume.set()
    a.join()

    assert a.error is None and b.error is None
    conversation = repository.get(conversation_id)
    assert [m.sequence for m in conversation.messages] == [1, 2, 3, 4]
    assert [
        exchange.user.content for exchange in conversation.completed_exchanges()
    ] == ["B 질문", "A 질문"]


# ============================= context is read after the User Message is stored


def test_a_turn_that_waited_sees_the_exchange_completed_meanwhile(
    settings, gated, gated_service
) -> None:
    """§33 / §34 / §42.2: select context *after* storing the question.

        A: initial snapshot read (empty)  → paused
        B: User append → AI → Assistant append → complete
        A: resumed → User append → context selection

    B's exchange completed before A's question was stored, so it is prior
    conversation for A. Selecting from A's first, empty snapshot would miss it.
    """
    chat, llm, embedding = build_chat(settings, gated_service)
    llm.contextualized = REWRITTEN
    conversation_id = gated_service.create(OWNER).conversation_id
    gate = gated.gate("after_get")  # one-shot: only A's first read stops

    a = Worker(
        "A",
        lambda: chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FOLLOW_UP),
    ).start()
    gate.wait_reached()
    assert gated.inner.get(conversation_id).messages == ()  # A's snapshot is empty

    b = Worker("B", _ask(chat, conversation_id)).start().join()
    assert b.error is None
    assert llm.contextualization_prompts == []  # B had no prior conversation

    gate.release.set()
    a.join()
    assert a.error is None

    # A's contextualizer saw B's completed exchange, and only that …
    [prompt] = llm.contextualization_prompts
    assert _prompt_input(prompt) == {
        "history": [
            {"role": "USER", "content": FIRST},
            {"role": "ASSISTANT", "content": ANSWER},
        ],
        "current_question": FOLLOW_UP,
    }
    # … and A's retrieval embedded the query that context produced.
    query_context = a.result.execution.query_context
    assert query_context.context_usage.semantic_context_used is True
    assert query_context.effective_retrieval_query == REWRITTEN
    assert embedding.queries == [FIRST, REWRITTEN]
    # Store order: B's exchange, then A's.
    assert [m.content for m in gated.inner.get(conversation_id).messages][:3] == [
        FIRST,
        ANSWER,
        FOLLOW_UP,
    ]


# ================================================= P1-2 Chat versus DELETE


@pytest.fixture
def gated() -> GatedRepository:
    return GatedRepository()


@pytest.fixture
def gated_service(gated: GatedRepository) -> ConversationService:
    return ConversationService(gated)


class PausingLLM(ScriptedLLM):
    """Stops inside the first provider call until released."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = Gate()

    def generate(self, prompt: str) -> str:
        self.gate.hit()
        return super().generate(prompt)


def _ask(chat, conversation_id: str) -> Callable[[], ChatResult]:
    return lambda: chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)


def _assert_gone(gated: GatedRepository, conversation_id: str) -> None:
    # No resurrection, no orphan: the store holds nothing for this id.
    assert gated.inner.get(conversation_id) is None
    assert len(gated.inner) == 0


def test_delete_before_the_user_message_stores_nothing_and_runs_no_ai(
    settings, gated, gated_service
) -> None:
    chat, llm, _ = build_chat(settings, gated_service)
    conversation_id = gated_service.create(OWNER).conversation_id
    gate = gated.gate("before_begin_turn")

    worker = Worker("chat", _ask(chat, conversation_id)).start()
    gate.wait_reached()  # ownership checked, User Message not yet stored
    gated_service.delete_owned(conversation_id, OWNER)
    gate.release.set()
    worker.join()

    assert isinstance(worker.error, ConversationNotFound)
    assert llm.calls == 0
    _assert_gone(gated, conversation_id)


def test_delete_while_the_ai_runs_returns_no_answer(settings, gated, gated_service) -> None:
    # snapshot → User Message stored → DELETE → AI completes.
    llm = PausingLLM()
    chat, _, _ = build_chat(settings, gated_service, llm=llm)
    conversation_id = gated_service.create(OWNER).conversation_id

    worker = Worker("chat", _ask(chat, conversation_id)).start()
    llm.gate.wait_reached()
    assert [m.role for m in gated.inner.get(conversation_id).messages] == [MessageRole.USER]
    gated_service.delete_owned(conversation_id, OWNER)
    llm.gate.release.set()
    worker.join()

    assert isinstance(worker.error, ConversationNotFound)
    assert worker.result is None
    _assert_gone(gated, conversation_id)


def test_delete_just_before_the_assistant_append_wins(settings, gated, gated_service) -> None:
    chat, llm, _ = build_chat(settings, gated_service)
    conversation_id = gated_service.create(OWNER).conversation_id
    gate = gated.gate("before_complete_turn")

    worker = Worker("chat", _ask(chat, conversation_id)).start()
    gate.wait_reached()  # the answer exists; the completing write has not run
    gated_service.delete_owned(conversation_id, OWNER)
    gate.release.set()
    worker.join()

    # Delete ordered first: no answer is returned and none is stored.
    assert isinstance(worker.error, ConversationNotFound)
    assert llm.generation_prompts, "the AI did run; its answer was not returned"
    _assert_gone(gated, conversation_id)


def test_delete_just_after_the_assistant_append_does_not_undo_the_chat(
    settings, gated, gated_service
) -> None:
    # The Chat completed at its append (api-specification.md §4.7), so the
    # delete that follows removes a finished turn; it does not retract it.
    chat, _, _ = build_chat(settings, gated_service)
    conversation_id = gated_service.create(OWNER).conversation_id
    gate = gated.gate("after_complete_turn")

    worker = Worker("chat", _ask(chat, conversation_id)).start()
    gate.wait_reached()
    gated_service.delete_owned(conversation_id, OWNER)
    gate.release.set()
    worker.join()

    assert worker.error is None
    assert isinstance(worker.result, ExecutedTurn)
    assert worker.result.execution.response.content == ANSWER
    # The delete removed everything, including the completed turn …
    _assert_gone(gated, conversation_id)
    # … and nothing can write into the deleted conversation afterwards.
    with pytest.raises(ConversationNotFound):
        gated_service.begin_turn(conversation_id, new_turn_id(), "삭제 후 질문", claim_token="claim-1")
    _assert_gone(gated, conversation_id)


def test_simultaneous_deletes_have_exactly_one_winner(gated, gated_service) -> None:
    conversation_id = gated_service.create(OWNER).conversation_id
    # Both deletes pass the ownership lookup before either removes anything.
    gated.gates["before_delete"] = BarrierGate(2)

    first = Worker("D1", lambda: gated_service.delete_owned(conversation_id, OWNER)).start()
    second = Worker("D2", lambda: gated_service.delete_owned(conversation_id, OWNER)).start()
    first.join()
    second.join()

    outcomes = sorted(
        "not_found" if isinstance(w.error, ConversationNotFound) else "deleted"
        for w in (first, second)
    )
    assert outcomes == ["deleted", "not_found"]
    assert all(w.error is None or isinstance(w.error, ConversationNotFound) for w in (first, second))
    _assert_gone(gated, conversation_id)


def test_a_list_taken_before_a_delete_is_a_consistent_snapshot(gated, gated_service) -> None:
    kept = gated_service.create(OWNER).conversation_id
    deleted = gated_service.create(OWNER).conversation_id
    gate = gated.gate("after_list")

    lister = Worker("list", lambda: gated_service.list_owned(OWNER)).start()
    gate.wait_reached()  # the snapshot is taken
    gated_service.delete_owned(deleted, OWNER)
    gate.release.set()
    lister.join()

    # The list linearized before the delete: it shows both, whole.
    assert lister.error is None
    assert {c.conversation_id for c in lister.result} == {kept, deleted}
    # A list after the delete does not.
    assert [c.conversation_id for c in gated_service.list_owned(OWNER)] == [kept]


def test_a_list_after_a_concurrent_delete_never_shows_it(gated, gated_service) -> None:
    conversation_id = gated_service.create(OWNER).conversation_id
    gate = gated.gate("before_delete")

    deleter = Worker("delete", lambda: gated_service.delete_owned(conversation_id, OWNER)).start()
    gate.wait_reached()
    # Delete not yet applied: the conversation is still listed.
    assert [c.conversation_id for c in gated_service.list_owned(OWNER)] == [conversation_id]
    gate.release.set()
    deleter.join()

    assert deleter.error is None
    assert gated_service.list_owned(OWNER) == ()
