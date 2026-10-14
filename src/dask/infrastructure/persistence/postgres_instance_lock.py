"""Single-instance enforcement for the PostgreSQL Conversation store — ADR-017 (R2′), M8-6.

One process may serve a conversation database at a time. The proof is a PostgreSQL
**session-level advisory lock** held on a connection that belongs to this module
alone, for the life of the process. Everything ADR-017 does with "no other live
process exists" — failing every `PROCESSING` turn at start-up, and the operator tool
that releases one turn — is sound only because holding this lock *is* that fact.

What the lock is, and is not.
    It is a **start-up and recovery** guard. It is *not* what keeps two answers from
    being stored for one turn: that is the claim token (NFR-R03), which is checked in
    the same transaction as every write and does not depend on this module. A lock
    that is lost without anyone noticing therefore costs wasted AI executions
    (a recovered turn whose original attempt is still alive gets `TurnClaimLost`),
    never a duplicated answer.

The connection is deliberately not from the SQLAlchemy pool.
    A pooled connection can be recycled, replaced by `pool_pre_ping`, or handed to
    another request — each of which would end the session and silently drop the lock
    while the process believed it still owned it. This connection is opened with the
    DBAPI directly, in autocommit mode, is never reconnected, and is closed only by
    `release`. If it dies the lock is gone, and nothing here pretends otherwise:
    `verify` fails and `InstanceLockMonitor` fails closed.

Ownership is checked, not assumed.
    After `pg_try_advisory_lock` returns true, and on every `verify`, the module asks
    `pg_locks` whether *this backend* (`pid = pg_backend_pid()`) holds that exact
    lock in this database. Beyond detecting loss, that is what makes a connection
    pooler in transaction mode fail loudly instead of quietly: there the statement
    that took the lock and the statement that checks it may run on different server
    sessions, the check fails, and start-up stops. This is best-effort detection, not
    a compatibility claim — a pooler in front of this connection is unsupported
    (ADR-017 §10).

Scope and collisions.
    Advisory locks are cooperative and per database: a lock in one database never
    conflicts with the same key in another. The two-integer key below is this
    service's own constant; any other program that takes the same two integers in
    the same database would collide with it. None is known; the operator tool in
    `dask.admin` uses the same key on purpose.

Detection limits (what `InstanceLockMonitor` cannot do).
    It notices a lost lock at the next check — up to `interval + check_timeout`
    later — and a connection that dies *silently* (no RST, no FIN: a cable pull, a
    dropped route) only when the kernel gives up on it, which `tcp_user_timeout`
    and the keepalive settings bound but do not make instant. During that window
    the process may still serve; a second instance could have started and recovered
    this one's turns. That is the wasted-execution case above, not a corruption.

Messages and logs name the failure class and SQLSTATE only, never the URL, host,
user or password (NFR-S05). Driver exceptions are not chained.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from sqlalchemy.engine import Engine

from dask.errors import FailedComponent, SystemFailure

__all__ = [
    "INSTANCE_LOCK_KEYS",
    "InstanceLock",
    "InstanceLockMonitor",
    "InstanceLockUnavailable",
    "instance_lock_holder_pid",
]

_logger = logging.getLogger("dask.persistence.instance_lock")

# ASCII "DASK" and "CONV" as two positive int32s — `pg_try_advisory_lock(int, int)`.
# Positive and below 2**31 so they are also the exact `pg_locks.classid/objid` values.
INSTANCE_LOCK_KEYS = (0x4441534B, 0x434F4E56)

# `pg_locks.objsubid` is 2 for the two-int4 key form and 1 for the single-bigint form.
_TWO_KEY_FORM = 2

LOCK_APPLICATION_NAME = "dask-instance-lock"

# libpq keepalive / user-timeout settings for the lock connection. A silently dead peer
# is the one failure no query can report; these make the kernel give up in bounded time.
# Provisional (nothing measured): idle 10s + 3 probes x 5s ~ 25s, user timeout 20s.
_KEEPALIVE = {
    "keepalives": 1,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 20_000,
}

_OWNERSHIP_SQL = (
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted"
    " AND pid = pg_backend_pid() AND objsubid = %s"
    " AND classid = %s::bigint::oid AND objid = %s::bigint::oid"
    " AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))"
)

_HOLDER_SQL = (
    "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = %s"
    " AND classid = %s::bigint::oid AND objid = %s::bigint::oid"
    " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
    " ORDER BY pid"
)

# The lock connection is a raw DBAPI connection, so its errors are the driver's own
# (`psycopg.Error`), not SQLAlchemy's. Every ordinary exception from it means the same
# thing here — the lock cannot be shown to be held — so none is singled out.


class InstanceLockUnavailable(SystemFailure):
    """The single-instance lock is held elsewhere, or could not be proven held here."""

    def __init__(self, message: str) -> None:
        super().__init__(FailedComponent.DATABASE, message)


def _describe(exc: BaseException) -> str:
    """Class and SQLSTATE only: a driver message can carry the host, user or a value."""
    original = getattr(exc, "orig", None) or exc
    state = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    return type(original).__name__ + (f" (SQLSTATE {state})" if state else "")


def _connect_kwargs(engine: Engine, connect_timeout_seconds: int, statement_timeout_ms: int) -> dict[str, Any]:
    """DBAPI keyword arguments for a connection to the engine's database.

    Taken from the engine's own URL through its dialect, so the lock connection reaches
    exactly the database the repository reaches, with the same credentials, and the
    password never passes through a string this module formats.
    """
    _, params = engine.dialect.create_connect_args(engine.url)
    params = dict(params)
    params.pop("options", None)
    params.update(_KEEPALIVE)
    params["connect_timeout"] = int(connect_timeout_seconds)
    params["application_name"] = LOCK_APPLICATION_NAME
    # Bound every statement on this session; never inherit a role default that would
    # kill an idle session (`idle_session_timeout`, PostgreSQL 14+) and with it the lock.
    params["options"] = f"-c statement_timeout={int(statement_timeout_ms)} -c timezone=UTC"
    return params


class InstanceLock:
    """The held advisory lock and the connection that holds it."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection
        self._guard = threading.Lock()
        self._released = False

    @classmethod
    def acquire(
        cls,
        engine: Engine,
        *,
        connect_timeout_seconds: int = 5,
        statement_timeout_ms: int = 5000,
    ) -> InstanceLock:
        """Take the lock without waiting, or raise `InstanceLockUnavailable`.

        Never blocks on another holder (`pg_try_advisory_lock`): a second instance
        must stop starting, not queue behind the first.
        """
        kwargs = _connect_kwargs(engine, connect_timeout_seconds, statement_timeout_ms)
        try:
            connection = engine.dialect.dbapi.connect(autocommit=True, **kwargs)
        except Exception as exc:
            raise InstanceLockUnavailable(
                f"could not open the instance-lock connection: {_describe(exc)}"
            ) from None
        lock = cls(connection)
        try:
            with connection.cursor() as cursor:
                # Version-gated: the parameter does not exist before PostgreSQL 14.
                cursor.execute("SHOW server_version_num")
                if int(cursor.fetchone()[0]) >= 140000:
                    cursor.execute("SET idle_session_timeout = 0")
                cursor.execute("SELECT pg_try_advisory_lock(%s, %s)", INSTANCE_LOCK_KEYS)
                acquired = bool(cursor.fetchone()[0])
            if not acquired:
                raise InstanceLockUnavailable(
                    "another process holds the conversation-store instance lock: only one "
                    "D-ask instance may serve this database (ADR-017). Stop the other "
                    "instance, or wait for the previous one to exit"
                )
            if not lock.verify():
                raise InstanceLockUnavailable(
                    "the instance lock was granted but this connection cannot be shown to "
                    "hold it; a connection pooler between D-ask and PostgreSQL is not "
                    "supported (ADR-017)"
                )
        except InstanceLockUnavailable:
            lock.release()
            raise
        except Exception as exc:
            lock.release()
            raise InstanceLockUnavailable(
                f"could not take the instance lock: {_describe(exc)}"
            ) from None
        except BaseException:
            lock.release()
            raise
        return lock

    def verify(self) -> bool:
        """True only if this very backend still holds the lock. Raises on a dead connection."""
        with self._guard:
            if self._released:
                return False
            with self._connection.cursor() as cursor:
                cursor.execute(_OWNERSHIP_SQL, (_TWO_KEY_FORM, *INSTANCE_LOCK_KEYS))
                return bool(cursor.fetchone()[0])

    @property
    def released(self) -> bool:
        return self._released

    def release(self) -> None:
        """Close the connection, which ends the session and so releases the lock. Idempotent."""
        with self._guard:
            if self._released:
                return
            self._released = True
            try:
                self._connection.close()
            except Exception as exc:  # the session ends with the process either way
                _logger.warning(
                    "instance lock connection did not close cleanly",
                    extra={"error": _describe(exc)},
                )


def instance_lock_holder_pid(engine: Engine) -> int | None:
    """Server PID of the session holding the instance lock, read without taking it.

    For the operator tool's dry-run: it must say whether a service instance is up
    without ever contending for the lock (a probe that took the lock would make a
    starting service fail). `None` means free at this instant — only the lock itself,
    taken and kept, is a proof; this is a report.
    """
    from sqlalchemy import text

    try:
        with engine.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted"
                    " AND objsubid = :sub AND classid = CAST(:a AS bigint)::oid"
                    " AND objid = CAST(:b AS bigint)::oid"
                    " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                    " ORDER BY pid LIMIT 1"
                ),
                {"sub": _TWO_KEY_FORM, "a": INSTANCE_LOCK_KEYS[0], "b": INSTANCE_LOCK_KEYS[1]},
            ).first()
    except Exception as exc:
        raise InstanceLockUnavailable(
            f"could not read the instance-lock holder: {_describe(exc)}"
        ) from None
    return None if row is None else int(row[0])


class InstanceLockMonitor:
    """Re-checks lock ownership on a timer and calls `on_lost` once if it cannot be proven.

    A failure of any kind — the backend no longer holds the lock, the connection
    raised, or a check did not return within `check_timeout_seconds` (a stuck socket) —
    is **loss**. There is no retry and no reconnect: a reconnect would be a new
    session, which does not own the old lock, and re-taking it could race another
    instance that has already started. The only safe continuation is to stop serving.
    """

    def __init__(
        self,
        lock: InstanceLock,
        *,
        interval_seconds: float,
        check_timeout_seconds: float,
        on_lost: Callable[[str], None],
    ) -> None:
        if interval_seconds <= 0 or check_timeout_seconds <= 0:
            raise ValueError("monitor intervals must be positive")
        self._lock = lock
        self._interval = interval_seconds
        self._check_timeout = check_timeout_seconds
        self._on_lost = on_lost
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_verified: float = time.monotonic()

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("monitor already started")
        self._thread = threading.Thread(
            target=self._run, name="dask-instance-lock-monitor", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        """Stop checking. Does not release the lock (the owner does, last)."""
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self._check_timeout + self._interval + 1)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            reason = self._check_once()
            if reason is None:
                self.last_verified = time.monotonic()
                continue
            if self._stop.is_set():
                return  # shutting down: the connection closing is expected
            self._on_lost(reason)
            return

    def _check_once(self) -> str | None:
        """None if ownership was proven; otherwise a reason that carries no secret."""
        outcome: list[str | None] = []

        def check() -> None:
            try:
                outcome.append(None if self._lock.verify() else "lock_not_held")
            except Exception as exc:
                outcome.append(f"check_failed: {_describe(exc)}")

        worker = threading.Thread(target=check, name="dask-instance-lock-check", daemon=True)
        worker.start()
        worker.join(self._check_timeout)
        if worker.is_alive():
            return "check_timed_out"
        return outcome[0] if outcome else "check_failed"
