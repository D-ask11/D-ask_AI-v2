"""ConversationRepositoryPort — §18 / §19.

The port Conversation persistence sits behind. §42 leaves the Relational
Database open and ADR-003 §2.2 warns that choosing Postgres couples the
search-store decision, so the Conversation domain has to work before a storage
technology is picked. That is what this port is for: the decision becomes a
Composition Root change rather than a rewrite.

Read and write are **not** split the way `SearchPort` / `SearchIndexPort` are.
§18 splits those because "사용 주체와 변경 이유가 다르다" — Knowledge writes,
AI Retrieval reads. Conversation storage and lookup are used by the same use
case, by the same caller, and change for the same reason, so the same split
would be a shape copied without its justification.

Failure attribution (§31 / §32): a store fault is
`SystemFailure(FailedComponent.DATABASE, ...)`. "Not found" is **not** a store
fault — it is a normal answer, returned as `None` / `False`, and turning it into
an exception here would let a working store look broken. Deciding what absence
means is `ConversationService`'s job.

Since conversations can be deleted (`api-specification.md` §4.7), absence can
also be observed *mid-use-case*: a turn that looked the conversation up can find
it gone when it writes. That is a race with a legitimate delete, not a store
inconsistency, so the turn operations report it the same way `get` does.

Writes are the three turn operations (NFR-R03). Each is one atomic step that
applies one `Conversation` transition, so the idempotency rules are the domain
type's and the store only makes them atomic. Messages are never appended any
other way — a question without a turn, or an answer without completing its
turn, cannot be stored.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from dask.conversation.models import Conversation, Message, TurnClaim

__all__ = ["ConversationRepositoryPort"]


@runtime_checkable
class ConversationRepositoryPort(Protocol):
    def create(self, conversation: Conversation) -> None:
        """Persist a new conversation.

        An already-present `conversation_id` is a store-level integrity
        violation, not a caller error: ids are server-generated, so a collision
        means the generator or the store is wrong. Implementations raise
        `SystemFailure(FailedComponent.DATABASE, ...)`.
        """
        ...

    def get(self, conversation_id: str) -> Conversation | None:
        """Return the conversation, or `None` if there is none with that id.

        Ownership is **not** filtered here. §6 gives Conversation the ownership
        concept, and the service applies it — a repository that silently hid
        other owners' rows would make "does not exist" and "is not yours"
        indistinguishable, which `api-specification.md` §7 requires to be two
        different answers.
        """
        ...

    def list_by_owner(self, owner_id: str) -> tuple[Conversation, ...]:
        """Every stored conversation whose `owner_id` equals `owner_id`.

        Filtering here — unlike `get` — hides nothing a caller is owed: a
        listing has no "exists but is not yours" answer to give. Order is not
        part of this contract; the service fixes it.
        """
        ...

    def begin_turn(
        self, conversation_id: str, turn_id: str, question: Message, claim_token: str
    ) -> TurnClaim | None:
        """Claim `turn_id` for the attempt `claim_token` in one atomic step (NFR-R03).

        Applies `Conversation.claim_turn`: checks the turn's existence, state
        and query binding, and — for a new turn — appends the unsequenced
        USER `question` and records the turn PROCESSING, all as one write. A
        FAILED turn is moved back to PROCESSING in the same way. Two concurrent
        claims of one `turn_id` are therefore ordered, and at most one of them
        can be allowed to run the AI. A claimed turn records `claim_token`.

        If this call raises, the caller cannot tell whether the claim was
        published. It releases it with `fail_turn(..., claim_token)`, which is
        a no-op unless that token really holds the turn.

        Returns `None`, storing nothing, when no conversation has that id —
        including one deleted after the caller looked it up. A deleted
        conversation is never recreated.

        An RDB adapter provides the same with a `(conversation_id, turn_id)`
        uniqueness constraint and one transaction around the check and the
        insert.
        """
        ...

    def complete_turn(
        self, conversation_id: str, turn_id: str, answer: Message, claim_token: str
    ) -> Message | None:
        """Append the unsequenced ASSISTANT `answer` and mark the turn COMPLETED, atomically.

        This is where a Chat turn completes (§33, `api-specification.md` §4.7).
        The answer and its `AssistantResult` are one message, so they are one
        write. Returns the stored answer, or `None` when the conversation no
        longer exists. Raises `TurnClaimLost`, writing nothing, when the turn is
        not PROCESSING under `claim_token`.
        """
        ...

    def fail_turn(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        """Move the turn to FAILED if `claim_token` holds it, atomically; otherwise do nothing.

        A missing conversation, a turn held by another attempt, or a turn in
        any other state is not an error: the conversation may have been
        deleted, the caller may never have obtained the claim, and a COMPLETED
        turn stays completed.
        """
        ...

    def delete(self, conversation_id: str) -> bool:
        """Remove the conversation with all of its messages and turns, atomically.

        Returns `False` when there was none with that id. Ownership is not
        checked here, for the reason `get` gives. `delete` and the turn
        operations are totally ordered against each other: a turn write ordered
        after a delete returns `None`, and of two deletes exactly one returns
        `True`.
        """
        ...
