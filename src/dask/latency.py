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

Instrumentation must never decide whether a chat request succeeds. Every public
entry point swallows its own failures and returns nothing that business code
branches on. This slice measures end to end only; no retrieval or generation
stage is timed here.
"""

from __future__ import annotations

import logging
from contextvars import ContextVar, Token

__all__ = [
    "LOGGER_NAME",
    "MESSAGE",
    "RequestLatency",
    "record_chat_outcome",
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

# Schema is additive-only: aggregation tools may depend on these names.
_FIELDS = ("http_status", "e2e_ms", "chat_outcome")

_current: ContextVar[RequestLatency | None] = ContextVar("dask_latency", default=None)


class RequestLatency:
    """The mutable record of one chat request, shared through a ContextVar.

    The middleware creates it before `call_next`; the handler runs in a worker
    thread that sees the same object (the ContextVar value is copied by
    reference), so the handler can fill in the outcome and the middleware can
    read it back after the response exists.
    """

    __slots__ = ("chat_outcome", "_token")

    def __init__(self) -> None:
        self.chat_outcome: str | None = None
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

    def emit(self, *, http_status: int, e2e_ms: float) -> None:
        """Write the one `chat latency` record. Never raises."""
        try:
            fields: dict[str, object] = {
                "http_status": int(http_status),
                "e2e_ms": round(float(e2e_ms), 3),
            }
            if self.chat_outcome is not None:
                fields["chat_outcome"] = self.chat_outcome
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
