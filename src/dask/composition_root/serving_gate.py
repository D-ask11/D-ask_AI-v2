"""Serving gate — whether this process may still accept requests (ADR-017, M8-6).

The gate is open from start-up. When the single-instance lock is lost
(`postgres_instance_lock`) the Composition Root closes it: from then on the API layer
refuses every new request, and counts the ones already running so the process can stop
as soon as they finish instead of waiting out a fixed delay. A closed gate never
reopens — a process that lost its lock restarts (ADR-017 §10), it does not heal.

Standard library only, so the Composition Root stays framework independent (NFR-M02);
the HTTP side (`dask.api.serving`) only asks `try_enter` and calls `leave`.
"""

from __future__ import annotations

import threading

__all__ = ["ServingGate"]


class ServingGate:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._open = True
        self._in_flight = 0

    @property
    def is_open(self) -> bool:
        return self._open

    @property
    def in_flight(self) -> int:
        with self._condition:
            return self._in_flight

    def enter(self) -> None:
        """Count one request in whether or not the gate is open.

        For the counter that spans the whole application (`dask.api.serving`): it must see
        a request through to the last byte the application hands its server, refused or not,
        and it is not the one that decides admission (`try_enter` is).
        """
        with self._condition:
            self._in_flight += 1

    def try_enter(self) -> bool:
        """Count one request in, unless the gate is closed (then refuse it)."""
        with self._condition:
            if not self._open:
                return False
            self._in_flight += 1
            return True

    def leave(self) -> None:
        with self._condition:
            self._in_flight -= 1
            if self._in_flight <= 0:
                self._condition.notify_all()

    def close(self) -> None:
        """Refuse new requests from now on. Idempotent."""
        with self._condition:
            self._open = False
            self._condition.notify_all()

    def wait_drained(self, timeout_seconds: float) -> bool:
        """Block until no request is in flight, or the timeout; True if drained."""
        with self._condition:
            return self._condition.wait_for(lambda: self._in_flight <= 0, timeout=timeout_seconds)
