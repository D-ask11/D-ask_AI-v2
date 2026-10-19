"""PROCESSING-turn recovery for the PostgreSQL Conversation store — ADR-017 (R2′ + R1), M8-6.

A turn is `PROCESSING` while an attempt holds its claim token. PostgreSQL keeps that
committed state when the attempt's process dies, or when the store fails under a
process that lives on (ADR-017 §2). Nothing in the domain ever moves such a turn: the
state machine already has `FAILED → PROCESSING` (RESUMED), so recovery only has to put
a turn *back to FAILED* and clear its claim. A retry of the same `turn_id` then reuses
the stored question and runs the AI again, through the unchanged claim path.

Two entry points, both of which change **only** `turns.status` and `turns.claim_token`:

    recover_orphaned_turns    R2′. Every PROCESSING turn, one transaction, at start-up.
    release_stranded_turn     R1.  One named turn, for the operator tool.

Neither is safe on its own. Each is correct only while **no other live process can
hold a claim on this database**, and that is not something a SQL statement can know.
It is what `InstanceLock` proves (`postgres_instance_lock`): the caller must hold it.
`release_stranded_turn` therefore *takes the lock as an argument and re-verifies it*;
`recover_orphaned_turns` is called by the Composition Root immediately after it takes
the lock and before anything can serve (`wiring.build_conversation_store`). Neither is
exposed over HTTP.

What is deliberately not touched: messages (the USER message stays; no ASSISTANT
message is ever created), COMPLETED and FAILED turns, citation snapshots, other turns.
The adapter's protocol is kept — a conversation's row lock is taken first, in a fixed
order — so recovery interleaves with `begin_turn`/`complete_turn` the way those
interleave with each other. No new table, column, revision or port method.

Idempotent: a second run finds no PROCESSING turn and changes nothing.

Logs and failures carry identifiers, counts and outcomes, never a question, an answer,
a claim token or a credential (NFR-S05). A token is compared in SQL through a
fingerprint and never leaves the database.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from sqlalchemy import text
from sqlalchemy.engine import Engine

from dask.infrastructure.persistence.postgres_conversations import (
    _DRIVER_ERRORS,
    _driver_failure,
    _store_failure,
)
from dask.infrastructure.persistence.postgres_instance_lock import (
    InstanceLock,
    InstanceLockUnavailable,
)

__all__ = [
    "RecoveryReport",
    "ReleaseOutcome",
    "TurnInspection",
    "inspect_turn",
    "recover_orphaned_turns",
    "release_stranded_turn",
]

# Hex characters of SHA-256 shown as a claim's fingerprint. 48 bits of a hash of a
# random token identify a claim for the operator without being a usable credential.
FINGERPRINT_LENGTH = 12

_FINGERPRINT_SQL = (
    f"substr(encode(sha256(convert_to(t.claim_token, 'UTF8')), 'hex'), 1, {FINGERPRINT_LENGTH})"
)


@dataclass(frozen=True, slots=True)
class RecoveryReport:
    """What a start-up recovery did. Counts and conversation ids only."""

    turns: int
    conversation_ids: tuple[str, ...]


def recover_orphaned_turns(engine: Engine) -> RecoveryReport:
    """R2′: fail every PROCESSING turn and clear its claim, in one transaction.

    The caller holds the instance lock (see module docstring). The transaction takes
    the affected conversations' row locks first, in `conversation_id` order, bounded by
    the engine's `lock_timeout` — a session that is stuck holding one stops start-up
    with a `SystemFailure` instead of hanging it. Any error rolls everything back:
    recovery either happens entirely or not at all, and a failure stops the service.
    """
    try:
        with engine.begin() as connection:
            locked = [
                row[0]
                for row in connection.execute(
                    text(
                        "SELECT c.conversation_id FROM conversations c"
                        " WHERE EXISTS (SELECT 1 FROM turns t"
                        "   WHERE t.conversation_id = c.conversation_id AND t.status = 'PROCESSING')"
                        " ORDER BY c.conversation_id FOR UPDATE OF c"
                    )
                )
            ]
            if not locked:
                return RecoveryReport(0, ())
            released = connection.execute(
                text(
                    "UPDATE turns SET status = 'FAILED', claim_token = NULL"
                    " WHERE status = 'PROCESSING' AND conversation_id = ANY(CAST(:ids AS text[]))"
                    " RETURNING conversation_id"
                ),
                {"ids": locked},
            ).all()
            return RecoveryReport(len(released), tuple(sorted({row[0] for row in released})))
    except _DRIVER_ERRORS as exc:
        raise _driver_failure(exc) from None


# --------------------------------------------------------------------------- R1


@dataclass(frozen=True, slots=True)
class TurnInspection:
    """What an operator may see of one turn. No question, answer or token."""

    conversation_id: str
    turn_id: str
    status: str
    has_claim: bool
    claim_fingerprint: str | None
    user_message_count: int
    assistant_message_count: int


class ReleaseOutcome(StrEnum):
    RELEASED = "RELEASED"
    NOT_FOUND = "NOT_FOUND"
    NOT_PROCESSING = "NOT_PROCESSING"
    CLAIM_CHANGED = "CLAIM_CHANGED"


def inspect_turn(engine: Engine, conversation_id: str, turn_id: str) -> TurnInspection | None:
    """Read one turn's state in a read-only snapshot; `None` if it does not exist."""
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(
                isolation_level="REPEATABLE READ", postgresql_readonly=True
            )
            with connection.begin():
                row = connection.execute(
                    text(
                        f"SELECT t.status, t.claim_token IS NOT NULL, {_FINGERPRINT_SQL},"
                        " (SELECT count(*) FROM messages m WHERE m.conversation_id = t.conversation_id"
                        "    AND m.message_id = t.user_message_id),"
                        " (SELECT count(*) FROM messages m WHERE m.conversation_id = t.conversation_id"
                        "    AND m.role = 'ASSISTANT' AND m.reply_to = t.user_message_id)"
                        " FROM turns t WHERE t.conversation_id = :c AND t.turn_id = :t"
                    ),
                    {"c": conversation_id, "t": turn_id},
                ).first()
    except _DRIVER_ERRORS as exc:
        raise _driver_failure(exc) from None
    if row is None:
        return None
    status, has_claim, fingerprint, users, assistants = row
    return TurnInspection(
        conversation_id, turn_id, status, bool(has_claim), fingerprint, int(users), int(assistants)
    )


def release_stranded_turn(
    engine: Engine,
    lock: InstanceLock,
    conversation_id: str,
    turn_id: str,
    *,
    expected_fingerprint: str,
) -> ReleaseOutcome:
    """R1: fail ONE PROCESSING turn, but only if it is exactly the one the operator saw.

    `lock` is the proof that no D-ask instance is running on this database; it is
    re-verified here, immediately before the transaction, and a lock that cannot be
    shown to be held refuses the call. The turn is changed by a conditional UPDATE that
    repeats every fact the operator confirmed — conversation, turn, `PROCESSING`, and
    the claim's fingerprint — so a status or claim that changed since `inspect_turn`
    changes nothing and reports `CLAIM_CHANGED`. One row at most is touched.
    """
    try:
        held = lock.verify()
    except Exception:  # a dead lock connection is "not held", whatever the driver calls it
        held = False
    if not held:
        raise InstanceLockUnavailable(
            "the instance lock is not held; refusing to change a turn without proof that "
            "no D-ask instance is running"
        )
    try:
        with engine.begin() as connection:
            conversation = connection.execute(
                text(
                    "SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"
                ),
                {"c": conversation_id},
            ).first()
            if conversation is None:
                return ReleaseOutcome.NOT_FOUND
            current = connection.execute(
                text(
                    f"SELECT t.status, {_FINGERPRINT_SQL} FROM turns t"
                    " WHERE t.conversation_id = :c AND t.turn_id = :t"
                ),
                {"c": conversation_id, "t": turn_id},
            ).first()
            if current is None:
                return ReleaseOutcome.NOT_FOUND
            if current[0] != "PROCESSING":
                return ReleaseOutcome.NOT_PROCESSING
            result = connection.execute(
                text(
                    "UPDATE turns AS t SET status = 'FAILED', claim_token = NULL"
                    " WHERE t.conversation_id = :c AND t.turn_id = :t AND t.status = 'PROCESSING'"
                    f" AND t.claim_token IS NOT NULL AND {_FINGERPRINT_SQL} = :fp"
                ),
                {"c": conversation_id, "t": turn_id, "fp": expected_fingerprint},
            )
            if result.rowcount == 0:
                return ReleaseOutcome.CLAIM_CHANGED
            if result.rowcount != 1:  # unreachable under the primary key; never go on
                raise _store_failure("recovery would have changed more than one turn")
            return ReleaseOutcome.RELEASED
    except _DRIVER_ERRORS as exc:
        raise _driver_failure(exc) from None
