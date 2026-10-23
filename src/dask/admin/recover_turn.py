"""Release one stranded PROCESSING turn — ADR-017 R1, M8-6.

    python -m dask.admin.recover_turn --conversation-id C --turn-id T
    python -m dask.admin.recover_turn --conversation-id C --turn-id T \\
        --execute --expect-claim-fingerprint FP

Configuration is the service's own: the same `DASK_*` environment (source
`/etc/dask/dask.env`), read by `load_settings`, so the same environment allow-list and
production URL rules, the same `dask.environment` database marker and the same schema
check apply. The database
URL is never a command-line argument (it would appear in `ps` and shell history).

**The default is a dry run.** It reads one turn, prints its status, whether it holds a
claim and the claim's *fingerprint*, and whether a service instance currently holds the
database's instance lock. It changes nothing and takes no lock.

**`--execute` changes one turn, and only if it can prove it is safe.** A turn is
PROCESSING while some attempt holds its claim, and nothing in the database says whether
that attempt is still running: the AI call runs between transactions, on no database
connection at all. A separate process can therefore never tell "stranded" from "slow".
What it *can* prove is that **no D-ask instance is running**: the service holds the
instance lock for its whole life (`postgres_instance_lock`), so this tool takes that
same lock, without waiting, and refuses if it cannot. Holding it, no live request can
exist, every PROCESSING turn is a dead attempt's, and the release is safe. That is why

    * with the service running (even healthy and idle) `--execute` is **refused** —
      stop it first (`systemctl stop dask`); there is no force option, by design;
    * the tool keeps the lock until it has finished, so the service cannot start under
      it and then fail the very turn a live request is just claiming.

The restart that must follow also runs the start-up recovery, which fails *every*
orphaned PROCESSING turn. This tool exists for the case where the operator wants to
fail exactly one and leave the others as they are (for example to inspect them first).

`--expect-claim-fingerprint` must be the value the dry run printed. The update repeats
it as a condition, so a turn whose status or claim changed in between is not touched
(`CLAIM_CHANGED`). It is a fingerprint of the token, never the token.

Exit status: 0 done (or a dry run that found the turn), 1 configuration or database
error, 2 usage, 3 nothing to recover (no such turn, or not PROCESSING), 4 refused (the
lock is held, the fingerprint is missing or no longer matches).

The audit record is one structured log line per action on stderr: identifiers
(conversation, turn), the OS user, the mode and the outcome. Never a question, an
answer, a claim token, a URL or a password (NFR-S05).
"""

from __future__ import annotations

import argparse
import getpass
import json
import logging
import os
import sys
from collections.abc import Mapping, Sequence

from dask.composition_root import load_settings
from dask.errors import SystemFailure
from dask.log import configure_logging

__all__ = ["EXIT_DONE", "EXIT_ERROR", "EXIT_NOTHING", "EXIT_REFUSED", "main"]

EXIT_DONE = 0
EXIT_ERROR = 1
EXIT_NOTHING = 3
EXIT_REFUSED = 4

_audit = logging.getLogger("dask.admin.recover_turn")


def _operator() -> str:
    try:
        return getpass.getuser()
    except Exception:  # no passwd entry, no controlling env: say so, do not fail
        return "unknown"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m dask.admin.recover_turn",
        description="Inspect (default) or release one stranded PROCESSING Conversation turn.",
    )
    parser.add_argument("--conversation-id", required=True)
    parser.add_argument("--turn-id", required=True)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="change the turn (default: dry run). Requires the service to be stopped.",
    )
    parser.add_argument(
        "--expect-claim-fingerprint",
        help="the claim_fingerprint printed by the dry run; required with --execute",
    )
    return parser


def _emit(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int:
    args = _parser().parse_args(argv)
    source = os.environ if environ is None else environ
    mode = "execute" if args.execute else "dry-run"
    ids = {"conversation_id": args.conversation_id, "turn_id": args.turn_id}

    try:
        settings = load_settings(source)
    except ValueError as exc:  # config messages never quote the URL (config.py)
        print(f"configuration error: {exc}", file=sys.stderr)
        return EXIT_ERROR
    # Before the first audit record, so every record — a refusal included — is structured.
    configure_logging(level=settings.log_level, fmt=settings.log_format)
    if args.execute and not args.expect_claim_fingerprint:
        _emit({"outcome": "REFUSED", "reason": "--execute requires --expect-claim-fingerprint "
               "(run without --execute first and pass the fingerprint it prints)"})
        _audit.warning("turn recovery refused", extra={**ids, "mode": mode, "operator": _operator(),
                                                         "outcome": "REFUSED", "reason": "no_fingerprint"})
        return EXIT_REFUSED
    if settings.conversation_store != "postgres" or settings.database_url is None:
        print(
            "configuration error: this tool needs DASK_CONVERSATION_STORE=postgres and "
            "DASK_DATABASE_URL (source the service's environment file)",
            file=sys.stderr,
        )
        return EXIT_ERROR

    # Imported here: the optional `postgres` extra, like the Composition Root's own import.
    try:
        from dask.infrastructure.persistence.postgres_conversations import (
            create_conversation_engine,
            verify_database_environment,
            verify_schema_revision,
        )
        from dask.infrastructure.persistence.postgres_instance_lock import (
            InstanceLock,
            InstanceLockUnavailable,
            instance_lock_holder_pid,
        )
        from dask.infrastructure.persistence.postgres_recovery import (
            ReleaseOutcome,
            inspect_turn,
            release_stranded_turn,
        )
    except ImportError:
        print("the optional `postgres` extra is not installed (uv sync --extra postgres)", file=sys.stderr)
        return EXIT_ERROR

    engine = create_conversation_engine(
        settings.database_url,
        lock_timeout_ms=settings.database_lock_timeout_ms,
        statement_timeout_ms=settings.database_statement_timeout_ms,
        connect_timeout_seconds=settings.database_connect_timeout_seconds,
        pool_size=2,
        max_overflow=0,
        pool_timeout=settings.database_pool_timeout_seconds,
    )
    lock = None
    try:
        verify_database_environment(engine, settings.environment)
        verify_schema_revision(engine)
        inspection = inspect_turn(engine, args.conversation_id, args.turn_id)
        holder = instance_lock_holder_pid(engine)

        report = {
            **ids,
            "mode": mode,
            "found": inspection is not None,
            "status": None if inspection is None else inspection.status,
            "has_claim": None if inspection is None else inspection.has_claim,
            "claim_fingerprint": None if inspection is None else inspection.claim_fingerprint,
            "user_message_count": None if inspection is None else inspection.user_message_count,
            "assistant_message_count": None if inspection is None else inspection.assistant_message_count,
            "instance_lock_held_by_pid": holder,
        }
        if inspection is None or inspection.status != "PROCESSING":
            _emit({**report, "outcome": "NOTHING_TO_RECOVER"})
            _audit.info("turn recovery inspected", extra={**ids, "mode": mode, "operator": _operator(),
                                                            "outcome": "NOTHING_TO_RECOVER"})
            return EXIT_NOTHING

        if not args.execute:
            _emit({**report, "outcome": "DRY_RUN",
                   "next": "stop the service, then re-run with --execute --expect-claim-fingerprint "
                           + str(inspection.claim_fingerprint)})
            _audit.info("turn recovery inspected", extra={**ids, "mode": mode, "operator": _operator(),
                                                            "outcome": "DRY_RUN"})
            return EXIT_DONE

        try:
            lock = InstanceLock.acquire(
                engine,
                connect_timeout_seconds=settings.database_connect_timeout_seconds,
                statement_timeout_ms=settings.database_statement_timeout_ms,
            )
        except InstanceLockUnavailable:
            _emit({**report, "outcome": "REFUSED",
                   "reason": "a D-ask instance (or another tool) holds the instance lock; there is "
                             "no proof that the turn's request is not running. Stop the service "
                             "(systemctl stop dask) and re-run. There is no force option."})
            _audit.warning("turn recovery refused", extra={**ids, "mode": mode, "operator": _operator(),
                                                             "outcome": "REFUSED", "reason": "instance_lock_held"})
            return EXIT_REFUSED

        outcome = release_stranded_turn(
            engine, lock, args.conversation_id, args.turn_id,
            expected_fingerprint=args.expect_claim_fingerprint,
        )
        _emit({**report, "outcome": outcome.value})
        _audit.warning("turn recovery executed", extra={**ids, "mode": mode, "operator": _operator(),
                                                          "outcome": outcome.value})
        if outcome is ReleaseOutcome.RELEASED:
            return EXIT_DONE
        return EXIT_REFUSED if outcome is ReleaseOutcome.CLAIM_CHANGED else EXIT_NOTHING
    except SystemFailure as exc:
        # The messages of this layer name a failure class and SQLSTATE, never a URL.
        print(f"error: {exc.message}", file=sys.stderr)
        _audit.error("turn recovery failed", extra={**ids, "mode": mode, "operator": _operator(),
                                                      "outcome": "ERROR"})
        return EXIT_ERROR
    finally:
        if lock is not None:
            lock.release()
        engine.dispose()


if __name__ == "__main__":  # pragma: no cover - exercised through subprocess in the tests
    sys.exit(main())
