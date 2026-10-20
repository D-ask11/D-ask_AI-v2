"""`ConversationRepositoryPort` contract — one suite, every implementation (M8-4).

Each test runs against `InMemoryConversationRepository` and, when
`DASK_TEST_DATABASE_URL` names a disposable `*_test` PostgreSQL, against
`PostgresConversationRepository`. Passing on both is the evidence that the two
stores are interchangeable behind the port; the in-memory store is the reference
because it is the behaviour the rest of the system was built and tested on.

`test_random_operation_sequences_agree` goes further: it feeds identical random
operation sequences to both stores and compares every return value, every raised
exception type and the whole stored conversation after every step.

Known, intended differences (ADR-016 §9) are tested by name at the end, so they
are recorded as facts instead of being silently different.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone

import pytest

from dask.conversation.errors import TurnClaimLost
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    StructuredResult,
    TurnStatus,
)
from dask.conversation.structured import StructuredSource
from dask.conversation.repository import ConversationRepositoryPort
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)
from tests_app import pg_support

T0 = datetime(2026, 10, 14, 9, 0, tzinfo=timezone.utc)
KST = timezone(timedelta(hours=9))

SOURCES = (
    ResultSource("가정통신문", "notice.pdf", "PDF", "https://example.test/n", 3, "근거 문장 하나"),
    ResultSource("학사일정", "calendar.hwp", "HWP", None, None, "근거  \n 두 줄\t"),
)
GROUNDED = AssistantResult(ResultType.GROUNDED_ANSWER, SOURCES)
INSUFFICIENT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)
STRUCTURED = AssistantResult(
    ResultType.STRUCTURED_ANSWER,
    (),
    StructuredResult(
        schema_version=1,
        kind="MEAL",
        status="OK",
        source=StructuredSource(
            "NEIS_OPENAPI",
            "NEIS 급식식단정보",
            "대덕소프트웨어마이스터고등학교",
            {"document_id": "academic-calendar-2026-0618", "reviewed": True},
        ),
        as_of=datetime(2026, 10, 19, 6, 0, 0, 123456, tzinfo=timezone.utc),
        freshness="STALE_WARNING",
        query={"date": "2026-10-19", "meal_type": None, "weeks": [1, 2]},
        data={
            "meals": [
                {"meal_type": "조식", "calories": "1167.9 Kcal", "ratio": 0.5, "n": 3,
                 "dishes": [{"name": "갈릭버터볶음밥", "allergens": [1, 2, 5]}, {"name": "미니사과", "allergens": []}]},
            ],
            "note": "한글 😀 \\ \" '",
            "flag": False,
        },
    ),
)
# A second structured answer that carries no organization and no cross-check.
STRUCTURED_MINIMAL = AssistantResult(
    ResultType.STRUCTURED_ANSWER,
    (),
    StructuredResult(1, "SCHEDULE", "NO_DATA", StructuredSource("NEIS_OPENAPI", "NEIS 학사일정"),
                     T0, "FRESH", {}, {"items": []}),
)


# ----------------------------------------------------------------- fixtures


@pytest.fixture(scope="module")
def _pg_engine() -> Iterator[object]:
    if not pg_support.URL:
        pytest.skip("DASK_TEST_DATABASE_URL is not set")
    yield from pg_support.migrated_engine()


def _make(kind: str, request: pytest.FixtureRequest) -> ConversationRepositoryPort:
    if kind == "memory":
        return InMemoryConversationRepository()
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
    )

    engine = request.getfixturevalue("_pg_engine")
    pg_support.truncate(engine)
    return PostgresConversationRepository(engine)


@pytest.fixture(params=["memory", "postgres"])
def repo(request: pytest.FixtureRequest) -> ConversationRepositoryPort:
    return _make(request.param, request)


class Ids:
    """Globally unique message ids (the PostgreSQL key is global, ADR-016 §6.3)."""

    def __init__(self) -> None:
        self._n = 0

    def __call__(self, prefix: str = "m") -> str:
        self._n += 1
        return f"{prefix}{self._n}"


def question(mid: str, content: str = "질문입니다", at: datetime = T0) -> Message:
    return Message(mid, MessageRole.USER, content, at)


def answer(
    mid: str, reply_to: str, result: AssistantResult = INSUFFICIENT, at: datetime = T0
) -> Message:
    return Message(mid, MessageRole.ASSISTANT, "답변", at, reply_to=reply_to, result=result)


def new_conversation(repo: ConversationRepositoryPort, cid: str = "c1", owner: str = "o1"):
    conversation = Conversation(cid, owner, T0)
    repo.create(conversation)
    return conversation


# ------------------------------------------------------------------- shape


def test_the_adapter_satisfies_the_port(repo) -> None:
    assert isinstance(repo, ConversationRepositoryPort)


def test_a_created_conversation_round_trips(repo) -> None:
    created = new_conversation(repo)
    assert repo.get("c1") == created


def test_absence_is_none_or_false_never_a_failure(repo) -> None:
    assert repo.get("nope") is None
    assert repo.list_by_owner("nobody") == ()
    assert repo.begin_turn("nope", "t1", question("u1"), "k1") is None
    assert repo.complete_turn("nope", "t1", answer("a1", "u1"), "k1") is None
    assert repo.fail_turn("nope", "t1", "k1") is None
    assert repo.delete("nope") is False
    assert repo.get("nope") is None  # nothing was resurrected


def test_duplicate_creation_is_a_database_system_failure(repo) -> None:
    new_conversation(repo)
    with pytest.raises(SystemFailure) as caught:
        repo.create(Conversation("c1", "o1", T0))
    assert caught.value.component is FailedComponent.DATABASE


def test_a_conversation_created_with_content_round_trips(repo) -> None:
    ids = Ids()
    u1, a1, u2 = ids("u"), ids("a"), ids("u")
    messages = (
        Message(u1, MessageRole.USER, "첫 질문", T0, sequence=1),
        Message(a1, MessageRole.ASSISTANT, "첫 답", T0, reply_to=u1, sequence=2, result=GROUNDED),
        Message(u2, MessageRole.USER, "둘째 질문", T0, sequence=3),
    )
    from dask.conversation.models import Turn

    created = Conversation(
        "c1",
        "o1",
        T0,
        messages=messages,
        turns=(
            Turn("t1", u1, TurnStatus.COMPLETED),
            Turn("t2", u2, TurnStatus.PROCESSING, "tok"),
        ),
    )
    repo.create(created)
    assert repo.get("c1") == created


# ------------------------------------------------------------- turn claims


def test_a_new_turn_stores_the_question_and_is_started(repo) -> None:
    new_conversation(repo)
    claim = repo.begin_turn("c1", "t1", question("u1"), "k1")
    assert claim.outcome is ClaimOutcome.STARTED and claim.may_execute
    assert claim.user_message.sequence == 1 and claim.answer is None
    stored = repo.get("c1")
    assert [m.message_id for m in stored.messages] == ["u1"]
    turn = stored.turn("t1")
    assert (turn.status, turn.claim_token, turn.user_message_id) == (
        TurnStatus.PROCESSING, "k1", "u1")


def test_the_same_turn_again_is_in_progress_for_any_token(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    for token in ("k1", "k2"):
        claim = repo.begin_turn("c1", "t1", question("u2"), token)
        assert claim.outcome is ClaimOutcome.IN_PROGRESS and not claim.may_execute
        assert claim.user_message.message_id == "u1"
    assert len(repo.get("c1").messages) == 1  # the retry stored no second question


def test_a_different_query_under_the_same_turn_id_conflicts(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1", "하나"), "k1")
    claim = repo.begin_turn("c1", "t1", question("u2", "둘"), "k2")
    assert claim.outcome is ClaimOutcome.CONFLICT
    assert claim.user_message.content == "하나"
    assert len(repo.get("c1").messages) == 1


def test_a_failed_turn_is_resumed_reusing_its_question(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.fail_turn("c1", "t1", "k1")
    assert repo.get("c1").turn("t1").status is TurnStatus.FAILED
    claim = repo.begin_turn("c1", "t1", question("u2"), "k2")
    assert claim.outcome is ClaimOutcome.RESUMED
    assert claim.user_message.message_id == "u1"
    stored = repo.get("c1")
    assert len(stored.messages) == 1
    assert (stored.turn("t1").status, stored.turn("t1").claim_token) == (
        TurnStatus.PROCESSING, "k2")


def test_a_completed_turn_replays_its_stored_answer(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    stored_answer = repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "k1")
    assert stored_answer.sequence == 2
    claim = repo.begin_turn("c1", "t1", question("u9"), "k9")
    assert claim.outcome is ClaimOutcome.COMPLETED and not claim.may_execute
    assert claim.answer == stored_answer
    assert claim.answer.result.sources == SOURCES  # citation snapshot preserved, in order


def test_an_empty_claim_token_is_refused_before_anything_is_stored(repo) -> None:
    new_conversation(repo)
    with pytest.raises(SystemFailure):
        repo.begin_turn("c1", "t1", question("u1"), " ")
    assert repo.get("c1").messages == ()


# --------------------------------------------------------- completion


def test_completion_stores_answer_result_and_status_together(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "k1")
    stored = repo.get("c1")
    assert [(m.sequence, m.role) for m in stored.messages] == [
        (1, MessageRole.USER), (2, MessageRole.ASSISTANT)]
    assert stored.messages[1].reply_to == "u1"
    assert stored.messages[1].result == GROUNDED
    assert (stored.turn("t1").status, stored.turn("t1").claim_token) == (
        TurnStatus.COMPLETED, None)


@pytest.mark.parametrize("result", [STRUCTURED, STRUCTURED_MINIMAL], ids=["full", "minimal"])
def test_a_structured_answer_round_trips_exactly(repo, result) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    returned = repo.complete_turn("c1", "t1", answer("a1", "u1", result), "k1")
    stored = repo.get("c1").messages[1]
    assert returned == stored and stored.result == result
    assert stored.result.sources == () and stored.result.structured == result.structured
    # Not only equal: the very same fields, so what the API serializes is identical.
    assert stored.result.structured.source == result.structured.source
    assert list(stored.result.structured.data) == list(result.structured.data)


def test_a_structured_answer_is_replayed_for_the_same_turn_and_never_stored_twice(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", STRUCTURED), "k1")
    claim = repo.begin_turn("c1", "t1", question("u1"), "k2")
    assert claim.outcome is ClaimOutcome.COMPLETED
    assert claim.answer.result == STRUCTURED
    assert [m.message_id for m in repo.get("c1").messages] == ["u1", "a1"]


def test_structured_answers_stay_with_their_owner(repo) -> None:
    for cid, owner in (("c1", "a"), ("c2", "b")):
        new_conversation(repo, cid, owner)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", STRUCTURED), "k1")
    assert repo.list_by_owner("b")[0].messages == ()
    assert [m.result for c in repo.list_by_owner("a") for m in c.messages if m.result] == [STRUCTURED]


def test_the_three_result_types_coexist_in_one_conversation(repo) -> None:
    new_conversation(repo)
    for n, result in enumerate((GROUNDED, STRUCTURED, INSUFFICIENT, STRUCTURED_MINIMAL), start=1):
        repo.begin_turn("c1", f"t{n}", question(f"u{n}"), f"k{n}")
        repo.complete_turn("c1", f"t{n}", answer(f"a{n}", f"u{n}", result), f"k{n}")
    stored = [m.result for m in repo.get("c1").messages if m.role is MessageRole.ASSISTANT]
    assert stored == [GROUNDED, STRUCTURED, INSUFFICIENT, STRUCTURED_MINIMAL]


def test_an_insufficient_evidence_answer_keeps_no_sources(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", INSUFFICIENT), "k1")
    assert repo.get("c1").messages[1].result == INSUFFICIENT


def test_a_wrong_claim_token_cannot_complete_and_stores_nothing(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    before = repo.get("c1")
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "other")
    assert repo.get("c1") == before


def test_completing_twice_or_after_failure_is_claim_lost(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1"), "k1")
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t1", answer("a2", "u1"), "k1")
    repo.begin_turn("c1", "t2", question("u2"), "k2")
    repo.fail_turn("c1", "t2", "k2")
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t2", answer("a3", "u2"), "k2")
    assert len(repo.get("c1").messages) == 3


def test_a_stale_attempt_cannot_complete_after_the_turn_was_resumed(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "old")
    repo.fail_turn("c1", "t1", "old")
    repo.begin_turn("c1", "t1", question("u1"), "new")
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t1", answer("a1", "u1"), "old")
    assert repo.get("c1").turn("t1").claim_token == "new"
    repo.complete_turn("c1", "t1", answer("a2", "u1"), "new")
    assert repo.get("c1").turn("t1").status is TurnStatus.COMPLETED


def test_an_unknown_turn_cannot_be_completed(repo) -> None:
    new_conversation(repo)
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "ghost", answer("a1", "u1"), "k1")


def test_an_answer_to_another_question_is_an_integrity_failure(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    before = repo.get("c1")
    with pytest.raises(SystemFailure) as caught:
        repo.complete_turn("c1", "t1", answer("a1", "u-other"), "k1")
    assert caught.value.component is FailedComponent.DATABASE
    assert repo.get("c1") == before


# ------------------------------------------------------------------ fail


def test_failing_without_the_claim_changes_nothing(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    before = repo.get("c1")
    repo.fail_turn("c1", "t1", "someone-else")
    repo.fail_turn("c1", "ghost", "k1")
    assert repo.get("c1") == before


def test_a_completed_turn_is_never_undone_by_fail(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "k1")
    before = repo.get("c1")
    repo.fail_turn("c1", "t1", "k1")
    assert repo.get("c1") == before


def test_failing_twice_is_idempotent(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.fail_turn("c1", "t1", "k1")
    repo.fail_turn("c1", "t1", "k1")
    assert repo.get("c1").turn("t1").status is TurnStatus.FAILED


# --------------------------------------------------------------- ordering


def test_sequence_follows_store_order_not_timestamps(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1", at=T0 + timedelta(minutes=5)), "k1")
    repo.begin_turn("c1", "t2", question("u2", at=T0), "k2")  # earlier clock, later store
    repo.complete_turn("c1", "t2", answer("a2", "u2", at=T0 - timedelta(hours=1)), "k2")
    repo.complete_turn("c1", "t1", answer("a1", "u1", at=T0 + timedelta(hours=1)), "k1")
    stored = repo.get("c1")
    assert [m.message_id for m in stored.messages] == ["u1", "u2", "a2", "a1"]
    assert [m.sequence for m in stored.messages] == [1, 2, 3, 4]
    assert [t.turn_id for t in stored.turns] == ["t1", "t2"]
    assert [e.assistant.message_id for e in stored.completed_exchanges()] == ["a1", "a2"]


def test_the_title_is_derived_from_the_first_question(repo) -> None:
    new_conversation(repo)
    assert repo.get("c1").title is None
    repo.begin_turn("c1", "t1", question("u1", "  첫   질문\n입니다  "), "k1")
    assert repo.get("c1").title == "첫 질문 입니다"


# ------------------------------------------------------ value preservation


@pytest.mark.parametrize(
    "content",
    [
        "  앞뒤 공백  ",
        "줄\r\n바꿈\t탭 nbsp　전각",
        "이모지 😀 결합 é ​제로폭",
        "x" * 200_000,
        "'; DROP TABLE messages; --",
        "100% :name %s ? \\ \"",
    ],
)
def test_content_is_stored_byte_for_byte(repo, content: str) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1", content), "k1")
    source = ResultSource(content, content, "PDF", content, 1, content)
    repo.complete_turn(
        "c1", "t1", Message("a1", MessageRole.ASSISTANT, content, T0, reply_to="u1",
                            result=AssistantResult(ResultType.GROUNDED_ANSWER, (source,))), "k1")
    stored = repo.get("c1")
    assert stored.messages[0].content == content
    assert stored.messages[1].content == content
    assert stored.messages[1].result.sources == (source,)


def test_a_timestamp_keeps_its_instant_microseconds_included(repo) -> None:
    moment = datetime(2026, 10, 14, 9, 30, 15, 123456, tzinfo=KST)
    repo.create(Conversation("c1", "o1", moment))
    repo.begin_turn("c1", "t1", question("u1", at=moment), "k1")
    stored = repo.get("c1")
    assert stored.created_at == moment
    assert stored.messages[0].created_at == moment


# ------------------------------------------------------ list / delete


def test_list_by_owner_returns_only_that_owners_conversations(repo) -> None:
    for cid, owner in (("c1", "a"), ("c2", "b"), ("c3", "a")):
        new_conversation(repo, cid, owner)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "k1")
    listed = {c.conversation_id: c for c in repo.list_by_owner("a")}
    assert set(listed) == {"c1", "c3"}
    assert listed["c1"] == repo.get("c1")
    assert listed["c1"].messages[1].result == GROUNDED
    assert repo.list_by_owner("zzz") == ()


def test_deleting_a_conversation_removes_its_structured_answers(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", STRUCTURED), "k1")
    assert repo.delete("c1") is True and repo.get("c1") is None
    new_conversation(repo)  # the same ids again: nothing of the old answer is left
    assert repo.get("c1").messages == ()
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", INSUFFICIENT), "k1")
    assert repo.get("c1").messages[1].result == INSUFFICIENT


def test_messages_stay_inside_their_conversation(repo) -> None:
    new_conversation(repo, "c1")
    new_conversation(repo, "c2")
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.begin_turn("c2", "t1", question("u2"), "k2")  # same turn_id, other conversation
    assert [m.message_id for m in repo.get("c1").messages] == ["u1"]
    assert [m.message_id for m in repo.get("c2").messages] == ["u2"]


def test_delete_removes_everything_and_blocks_resurrection(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.complete_turn("c1", "t1", answer("a1", "u1", GROUNDED), "k1")
    assert repo.delete("c1") is True
    assert repo.get("c1") is None
    assert repo.delete("c1") is False
    assert repo.begin_turn("c1", "t2", question("u2"), "k2") is None
    assert repo.complete_turn("c1", "t1", answer("a2", "u1"), "k1") is None
    repo.fail_turn("c1", "t1", "k1")
    assert repo.get("c1") is None


def test_a_deleted_id_can_be_created_again_cleanly(repo) -> None:
    new_conversation(repo)
    repo.begin_turn("c1", "t1", question("u1"), "k1")
    repo.delete("c1")
    new_conversation(repo)
    assert repo.get("c1").messages == () and repo.get("c1").turns == ()
    claim = repo.begin_turn("c1", "t1", question("u9"), "k9")
    assert claim.outcome is ClaimOutcome.STARTED and claim.user_message.sequence == 1


# --------------------------------------------- random differential testing


OWNERS = ("o1", "o2")
CONVERSATIONS = ("c1", "c2", "c3")
TURNS = ("t1", "t2", "t3")
TOKENS = ("k1", "k2", "k3")
CONTENTS = ("가", "나", "다")


def _call(operation: Callable[[], object]) -> tuple[str, object]:
    try:
        return "ok", operation()
    except Exception as exc:  # noqa: BLE001 — compared, not swallowed
        component = getattr(exc, "component", None)
        return "raised", (type(exc).__name__, component)


@pytest.mark.parametrize("seed", range(12))
def test_random_operation_sequences_agree(seed: int, request: pytest.FixtureRequest) -> None:
    if not pg_support.URL:
        pytest.skip("DASK_TEST_DATABASE_URL is not set")
    memory = _make("memory", request)
    postgres = _make("postgres", request)
    rng = random.Random(seed)
    ids = Ids()

    for step in range(80):
        cid = rng.choice(CONVERSATIONS)
        tid = rng.choice(TURNS)
        token = rng.choice(TOKENS)
        kind = rng.choices(
            ["create", "begin", "complete", "fail", "delete", "list"],
            weights=[2, 6, 5, 3, 1, 1],
        )[0]
        if kind == "create":
            conversation = Conversation(cid, rng.choice(OWNERS), T0)
            ops = lambda r: r.create(conversation)  # noqa: E731
        elif kind == "begin":
            q = question(ids("u"), rng.choice(CONTENTS), T0 + timedelta(seconds=step))
            ops = lambda r: r.begin_turn(cid, tid, q, token)  # noqa: E731
        elif kind == "complete":
            existing = memory.get(cid)
            turn = existing.turn(tid) if existing else None
            reply_to = turn.user_message_id if turn and rng.random() < 0.9 else "u-ghost"
            result = rng.choice((GROUNDED, INSUFFICIENT, STRUCTURED, STRUCTURED_MINIMAL))
            a = answer(ids("a"), reply_to, result, T0 + timedelta(seconds=step))
            ops = lambda r: r.complete_turn(cid, tid, a, token)  # noqa: E731
        elif kind == "fail":
            ops = lambda r: r.fail_turn(cid, tid, token)  # noqa: E731
        elif kind == "delete":
            ops = lambda r: r.delete(cid)  # noqa: E731
        else:
            owner = rng.choice(OWNERS)
            ops = lambda r: sorted(r.list_by_owner(owner), key=lambda c: c.conversation_id)  # noqa: E731

        label = f"seed={seed} step={step} {kind} {cid} {tid} {token}"
        assert _call(lambda: ops(postgres)) == _call(lambda: ops(memory)), label
        for name in CONVERSATIONS:
            assert postgres.get(name) == memory.get(name), f"{label} state of {name}"


# ------------------------------------------- recorded, intended differences


def test_difference_postgres_pins_the_stored_offset_to_the_same_instant(_pg_engine) -> None:
    """In-memory returns the caller's tzinfo; PostgreSQL returns the same instant in UTC."""
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
    )

    pg_support.truncate(_pg_engine)
    repo = PostgresConversationRepository(_pg_engine)
    moment = datetime(2026, 10, 14, 18, 0, tzinfo=KST)
    repo.create(Conversation("c1", "o1", moment))
    stored = repo.get("c1").created_at
    assert stored == moment and stored.utcoffset() == timedelta(0)
