"""Per-request chat latency record — M10 lightweight instrumentation (ADR-020, Proposed).

Standard library only. When enabled (`DASK_LATENCY_LOG_ENABLED`, off by default),
`POST /api/v1/chat` writes **one** structured log record per request on the
`dask.latency` logger:

    {"message": "chat latency", "request_id": "…", "http_status": 200,
     "e2e_ms": 812.345, "chat_outcome": "GROUNDED_ANSWER"}

`request_id` is not set here: `dask.log.JsonFormatter` attaches it from the same
ContextVar every other record uses, so this record joins `request completed`,
`X-Request-ID` and the Sentry tag without any extra plumbing.

Only the fields in `_FIELDS` can ever be written. Every value is a number or one
of a fixed set of words, and `emit` builds the record from that list instead of
accepting caller keywords, so a question, an answer, a document, an identifier,
a key or an exception message has no way in (NFR-S05).

Four stage times can be added to the record, each a float in milliseconds and each
present only if that stage actually ran for the request (N/A is a missing field,
never 0.0):

    contextualize_ms   the §34 contextualization provider call (follow-up questions)
    retrieval_ms       `RetrievalService.retrieve` (query embedding, search, fusion, rerank)
    sufficiency_ms     `EvidenceSufficiencyPolicy.decide`
    generation_ms      the grounded-answer provider call (not made on INSUFFICIENT_EVIDENCE)

The two provider-backed stages are timed at `LLMPort.generate` — one wrapper per
stage around the same provider — so a stage's time is the provider call alone, and
the two can never be counted twice. They are installed by the Composition Root on
the pipeline's own copies (`timed_stage`); `dask.ai` and `dask.application` are not
modified and the stack's own fields stay the real objects.

Instrumentation must never decide whether a chat request succeeds. Every public
entry point swallows its own failures and returns nothing that business code
branches on.
"""

from __future__ import annotations

import logging
import time
from contextvars import ContextVar, Token
from typing import Any

__all__ = [
    "LOGGER_NAME",
    "MESSAGE",
    "RequestLatency",
    "record_chat_outcome",
    "timed",
    "timed_stage",
]

LOGGER_NAME = "dask.latency"
MESSAGE = "chat latency"

_logger = logging.getLogger(LOGGER_NAME)

# The only domain results a record can name. `STRUCTURED_ANSWER` is the API
# spelling; the record uses the shorter route word, as the design fixes.
_RESULT_TYPE_TO_OUTCOME = {
    "GROUNDED_ANSWER": "GROUNDED_ANSWER",
    "INSUFFICIENT_EVIDENCE": "INSUFFICIENT_EVIDENCE",
    "STRUCTURED_ANSWER": "STRUCTURED",
}
_REPLAYED = "REPLAYED"

# Stage keys in pipeline order. A fixed set: a stage name is never taken from input.
_STAGES = ("contextualize_ms", "retrieval_ms", "sufficiency_ms", "generation_ms")

# Schema is additive-only: aggregation tools may depend on these names.
_FIELDS = ("http_status", "e2e_ms", "chat_outcome", *_STAGES)

_current: ContextVar[RequestLatency | None] = ContextVar("dask_latency", default=None)


class RequestLatency:
    """The mutable record of one chat request, shared through a ContextVar.

    The middleware creates it before `call_next`; the handler runs in a worker
    thread that sees the same object (the ContextVar value is copied by
    reference), so the handler can fill in the outcome and the middleware can
    read it back after the response exists.
    """

    __slots__ = ("chat_outcome", "stages", "_token")

    def __init__(self) -> None:
        self.chat_outcome: str | None = None
        # Milliseconds per stage that ran. One request's stages run one after another
        # on one thread, so no lock is needed; requests never share a record.
        self.stages: dict[str, float] = {}
        self._token: Token[RequestLatency | None] | None = None

    @classmethod
    def start(cls) -> RequestLatency | None:
        """Open a record for the current request, or `None` if that failed."""
        try:
            record = cls()
            record._token = _current.set(record)
            return record
        except Exception:
            return None

    def close(self) -> None:
        """Detach from the current context. Idempotent and never raises."""
        try:
            token, self._token = self._token, None
            if token is not None:
                _current.reset(token)
        except Exception:
            pass

    def add_stage(self, key: str, elapsed_ms: float) -> None:
        """Add time to a stage; an unknown key is dropped. Never raises."""
        try:
            if key in _STAGES:
                self.stages[key] = self.stages.get(key, 0.0) + elapsed_ms
        except Exception:
            pass

    def emit(self, *, http_status: int, e2e_ms: float) -> None:
        """Write the one `chat latency` record. Never raises."""
        try:
            fields: dict[str, object] = {
                "http_status": int(http_status),
                "e2e_ms": round(float(e2e_ms), 3),
            }
            if self.chat_outcome is not None:
                fields["chat_outcome"] = self.chat_outcome
            for key in _STAGES:
                if key in self.stages:
                    fields[key] = round(float(self.stages[key]), 3)
            # Defence in depth: the allow-list is applied again at the boundary.
            _logger.info(MESSAGE, extra={k: v for k, v in fields.items() if k in _FIELDS})
        except Exception:
            pass


def record_chat_outcome(result_type: object, *, replayed: bool = False) -> None:
    """Name the domain result of the current chat request.

    A no-op outside a request or when latency logging is off (no record was
    opened). Unknown values are dropped rather than written, so the field can
    only ever hold a word from the fixed set above.
    """
    try:
        record = _current.get()
        if record is None:
            return
        if replayed:
            record.chat_outcome = _REPLAYED
            return
        key = getattr(result_type, "value", result_type)
        record.chat_outcome = _RESULT_TYPE_TO_OUTCOME.get(key) if isinstance(key, str) else None
    except Exception:
        pass


class timed:
    """Time a block into the current request's record. A no-op outside a request.

    Always returns `False` from `__exit__`, so whatever passes through (a
    `SystemFailure`, a cancellation) propagates unchanged; the elapsed time is
    recorded either way. A failure of the clock or the record is swallowed.
    """

    __slots__ = ("_key", "_record", "_started")

    def __init__(self, key: str) -> None:
        self._key = key
        self._record: RequestLatency | None = None
        self._started = 0.0

    def __enter__(self) -> timed:
        try:
            self._record = _current.get()
            if self._record is not None:
                self._started = time.perf_counter()
        except Exception:
            self._record = None
        return self

    def __exit__(self, *exc_info: object) -> bool:
        try:
            if self._record is not None:
                self._record.add_stage(self._key, (time.perf_counter() - self._started) * 1000)
        except Exception:
            pass
        return False


class _TimedStage:
    """Stands in for `target`: delegates everything, and times one method.

    The return value and any exception of the timed method are the target's own.
    Attributes other than the timed method are read straight from the target, so a
    caller that inspects the object it was handed sees the real thing.
    """

    def __init__(self, target: Any, method: str, key: str) -> None:
        self._target = target
        self._method = method
        self._key = key
        self._call = getattr(target, method)

    def __getattr__(self, name: str) -> Any:
        # Only reached for names not found on the proxy itself.
        target = self.__dict__.get("_target")
        if target is None:
            raise AttributeError(name)
        if name == self.__dict__["_method"]:
            return self._timed
        return getattr(target, name)

    def _timed(self, *args: Any, **kwargs: Any) -> Any:
        with timed(self._key):
            return self._call(*args, **kwargs)


def timed_stage(target: Any, method: str, key: str) -> Any:
    """`target`, with `method` timed into the request's `key` stage.

    `key` must be one of the stage fields; the Composition Root calls this only
    when latency logging is enabled, so a disabled process holds the real objects.
    """
    if key not in _STAGES:
        raise ValueError(f"unknown latency stage: {key!r}")
    return _TimedStage(target, method, key)
