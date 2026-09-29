"""In-process Conversation store — §19, provisional service baseline.

Implements `ConversationRepositoryPort` over a plain dict.

**This is not a database decision.** §42 leaves the Relational Database open and
ADR-003 §2.2 warns that picking Postgres would couple the search-store decision,
so M2-5 does what M2-3 did for search: run the path on the null-hypothesis
implementation and record it as provisional (`docs/m2-service-baseline.md` §2.8).
Adding an ORM or a driver here would settle an Open Decision by installing a
dependency, which is exactly the shortcut the decision procedure exists to
prevent.

Concurrency (NFR-P03).
    Writes serialize on one lock, and a conversation is published by a single
    dict assignment of an immutable `Conversation`. A concurrent reader
    therefore sees either the whole previous state or the whole next one, never
    a conversation whose message tuple is half-rebuilt. This mirrors the
    snapshot discipline in `infrastructure/search/in_memory_exact.py`.

Ordering (§6).
    The next `sequence` is assigned under the write lock, in the same critical
    section that publishes the message, so store order and sequence cannot
    disagree however callers' clocks interleave. `Conversation` validates the
    1..n sequence, the reply links and the turn records, so a violation is
    rejected by the domain type rather than by a check written twice.

Turns (NFR-R03).
    `begin_turn`, `complete_turn` and `fail_turn` each read the published
    conversation, apply one `Conversation` transition and publish the result,
    all under the write lock. The check of a turn's state and the write that
    claims it are therefore one step: two requests with the same `turn_id`
    cannot both be told to run the AI. Completing and failing check the claim
    token in the same step, so only the current claimant can finish a turn.

Linearization (NFR-P03, api-specification.md §4.7).
    Every write and `delete` take the write lock once, so every pair of them is
    totally ordered: a turn write after a delete finds nothing and returns
    `None` (no resurrection, no orphan), and of two deletes exactly one removes
    the conversation — with its messages and turns. Readers see a published
    snapshot on either side.

Known limitation, recorded rather than hidden: the store lives in the process.
Restarting the service empties it and every conversation is gone — and with it
every turn record, so the `turn_id` idempotency guarantee holds for the
lifetime of the process only. The search
index already has this property, so the deployment model does not change — but
"the conversation was saved" means "for the lifetime of this process" until the
RDB decision lands.
"""

from __future__ import annotations

import threading
from dask.conversation.models import Conversation, Message, TurnClaim
from dask.conversation.repository import ConversationRepositoryPort
from dask.errors import FailedComponent, SystemFailure

__all__ = ["InMemoryConversationRepository"]


def _store_failure(message: str) -> SystemFailure:
    """§31 / §32: a store fault is a System Failure attributed to the database."""
    return SystemFailure(FailedComponent.DATABASE, message)


class InMemoryConversationRepository(ConversationRepositoryPort):
    """`ConversationRepositoryPort` over one in-process dict."""

    def __init__(self) -> None:
        self._conversations: dict[str, Conversation] = {}
        self._write_lock = threading.Lock()

    def __len__(self) -> int:
        return len(self._conversations)

    # ---------------------------------------------------------------- write

    def create(self, conversation: Conversation) -> None:
        with self._write_lock:
            if conversation.conversation_id in self._conversations:
                # Ids are server-generated, so a collision is a fault in the
                # generator or the store — never something a caller did.
                raise _store_failure(
                    f"conversation already exists: {conversation.conversation_id}"
                )
            self._conversations[conversation.conversation_id] = conversation

    def _write(self, conversation_id: str, transition):
        """Apply one `Conversation` transition under the write lock.

        Returns `None` when the conversation is gone. A transition the domain
        refuses is an integrity fault — ids are server-generated and only a
        claim holder completes a turn — so it surfaces as a store failure.
        """
        with self._write_lock:
            conversation = self._conversations.get(conversation_id)
            if conversation is None:
                # Deleted after the use case looked it up: a normal answer, not
                # a store fault (see the port docstring).
                return None
            try:
                updated, outcome = transition(conversation)
            except ValueError as exc:
                raise _store_failure(f"conversation integrity violated: {exc}") from exc
            if updated is not conversation:
                self._conversations[conversation_id] = updated
            return outcome

    def begin_turn(
        self, conversation_id: str, turn_id: str, question: Message, claim_token: str
    ) -> TurnClaim | None:
        return self._write(
            conversation_id,
            lambda conversation: conversation.claim_turn(turn_id, question, claim_token),
        )

    def complete_turn(
        self, conversation_id: str, turn_id: str, answer: Message, claim_token: str
    ) -> Message | None:
        # `TurnClaimLost` is not a `ValueError`: a stale attempt is refused as
        # itself, not reported as a store integrity fault.
        return self._write(
            conversation_id,
            lambda conversation: conversation.complete_turn(turn_id, answer, claim_token),
        )

    def fail_turn(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        self._write(
            conversation_id,
            lambda conversation: (conversation.fail_turn(turn_id, claim_token), None),
        )

    def delete(self, conversation_id: str) -> bool:
        with self._write_lock:
            # One `pop`: the conversation and its messages leave together.
            return self._conversations.pop(conversation_id, None) is not None

    # ----------------------------------------------------------------- read

    def get(self, conversation_id: str) -> Conversation | None:
        # Absence is a normal answer, not a failure (see the port docstring).
        return self._conversations.get(conversation_id)

    def list_by_owner(self, owner_id: str) -> tuple[Conversation, ...]:
        # One read of the dict's values: each is an immutable snapshot.
        return tuple(
            conversation
            for conversation in list(self._conversations.values())
            if conversation.owned_by(owner_id)
        )
