"""Provider token usage — M11-2 (ADR-021, Proposed).

Standard library only. When enabled (`DASK_USAGE_LOG_ENABLED`, off by default), every
`LLMPort.generate` call made for a chat request is followed by **one** `UsageRecord`
handed to a `UsageSink`. The first sink, `LoggingUsageSink`, writes it as a structured
log record on the `dask.usage` logger.

    {"message": "llm token usage", "request_id": "…", "call_id": "…",
     "purpose": "GENERATION", "model": "…", "outcome": "SUCCEEDED",
     "usage_status": "REPORTED", "input_tokens": 812, "output_tokens": 96,
     "cached_tokens": 512}

How a count travels without touching the port
---------------------------------------------
`LLMPort.generate(prompt) -> str` (§18) has no place for a count, and it is not given
one. The provider adapter, which alone knows the response shape, calls `report_usage`
right after the response arrives — before it reads any text, so a truncated or refused
response that was billed is still counted. `report_usage` writes into a slot that a
`UsageRecordingLLM` opened with `capture_usage` just before it delegated the call; with
no slot open (the adapter used outside a request, in a benchmark, by a test) it does
nothing. The slot lives in a `ContextVar`, so concurrent requests cannot see one another's
counts, and a nested capture restores the outer slot when it closes.

One wrapper per purpose, around the same provider, for the reason `timed_stage` is built
that way: generation and query contextualization share one `LLMPort`, and a count has to
land under the call that spent it.

Unknown is not zero
-------------------
A call can end in one of three usage states, and they are never merged:

    REPORTED     a response arrived and carried valid counts
    UNAVAILABLE  a response arrived but its counts are missing or unusable
    NO_RESPONSE  no response was observed — the call failed before one arrived, or the
                 provider adapter does not report (a SUCCEEDED call can be this too)

Token fields exist only under `REPORTED`; they are omitted, never written as 0, otherwise.
A later cost or budget calculation must treat `UNAVAILABLE` and `NO_RESPONSE` as *unknown
spend*, not as free.

Log is observability, not a ledger
-----------------------------------
`LoggingUsageSink` is best-effort: journald rate-limits and vacuums, a record can be lost,
and nothing here counts what was lost. It must not be the basis of a monthly spending
limit. `UsageSink` is the seam for a durable store; such a sink would also decide what a
failed write means (fail open or closed), which this module does not: `UsageRecordingLLM`
swallows a sink failure so that instrumentation never changes what the caller gets.
`UsageRecord.call_id` is unique per provider call so a durable sink can write idempotently.
A sink is called synchronously in the request's own context, so `dask.log.current_request_id`
is available to it.

Only the fields in `_FIELDS` can ever be written. Values are numbers or one of a fixed set
of words (plus the configured model name and a random call id), and `emit` builds the record
from a `UsageRecord` instead of accepting caller keywords, so a question, a prompt, an answer,
a document, a key or an exception message has no way in (NFR-S05).
"""

from __future__ import annotations

import logging
import re
import uuid
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Protocol, runtime_checkable

__all__ = [
    "LOGGER_NAME",
    "MESSAGE",
    "CallOutcome",
    "CompositeUsageSink",
    "LoggingUsageSink",
    "TokenUsage",
    "UsagePurpose",
    "UsageRecord",
    "UsageRecordingLLM",
    "UsageSink",
    "UsageSlot",
    "UsageStatus",
    "capture_usage",
    "report_usage",
]

LOGGER_NAME = "dask.usage"
MESSAGE = "llm token usage"

_logger = logging.getLogger(LOGGER_NAME)


class UsagePurpose(str, Enum):
    """Why the provider was called. A fixed set: a purpose is never taken from input."""

    GENERATION = "GENERATION"
    CONTEXTUALIZE = "CONTEXTUALIZE"


class CallOutcome(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


class UsageStatus(str, Enum):
    REPORTED = "REPORTED"
    UNAVAILABLE = "UNAVAILABLE"
    NO_RESPONSE = "NO_RESPONSE"


@dataclass(frozen=True, slots=True)
class TokenUsage:
    """Counts the provider reported for one call. Never an estimate.

    `cached_tokens` is `None` when the provider did not say; that is not 0.
    """

    input_tokens: int
    output_tokens: int
    cached_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class UsageRecord:
    """What one provider call spent, as far as it is known."""

    purpose: UsagePurpose
    outcome: CallOutcome
    usage_status: UsageStatus
    usage: TokenUsage | None = None
    model: str | None = None
    call_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    # When the call started (UTC). M11-3 (ADR-022): the instant a call is assigned to a
    # calendar month and to a price version. It is not written to the log record.
    occurred_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def __post_init__(self) -> None:
        # Token fields exist exactly under REPORTED; the pair can never disagree.
        if (self.usage_status is UsageStatus.REPORTED) != (self.usage is not None):
            raise ValueError("usage is present exactly when usage_status is REPORTED")
        if self.occurred_at.tzinfo is None or self.occurred_at.utcoffset() is None:
            raise ValueError("occurred_at must be timezone-aware")


@runtime_checkable
class UsageSink(Protocol):
    def record(self, record: UsageRecord) -> None:
        """Take one record. Called synchronously in the request's context."""
        ...


# ------------------------------------------------------------------ the slot


class UsageSlot:
    """What the provider adapter reported during one captured call."""

    __slots__ = ("response_received", "usage")

    def __init__(self) -> None:
        self.response_received = False
        self.usage: TokenUsage | None = None


_current: ContextVar[UsageSlot | None] = ContextVar("dask_usage_slot", default=None)


class capture_usage:
    """Open a slot for the call made inside the block; restore the outer slot after.

    Never raises. If the slot could not be installed, `slot` is `None` and the caller
    records nothing — an unknown state is not reported as a known one.
    """

    __slots__ = ("slot", "_token")

    def __init__(self) -> None:
        self.slot: UsageSlot | None = None
        self._token: Token[UsageSlot | None] | None = None

    def __enter__(self) -> capture_usage:
        try:
            slot = UsageSlot()
            self._token = _current.set(slot)
            self.slot = slot
        except Exception:
            self.slot = None
            self._token = None
        return self

    def __exit__(self, *exc_info: object) -> bool:
        try:
            token, self._token = self._token, None
            if token is not None:
                _current.reset(token)
        except Exception:
            pass
        return False


def report_usage(usage: TokenUsage | None) -> None:
    """Called by a provider adapter once a response has arrived.

    `None` means the response carried no usable counts. A no-op outside a captured
    call, and it never raises.
    """
    try:
        slot = _current.get()
        if slot is None:
            return
        slot.response_received = True
        slot.usage = usage
    except Exception:
        pass


# ------------------------------------------------------------------- wrapper

def _utc_now() -> datetime | None:
    try:
        return datetime.now(timezone.utc)
    except Exception:
        return None


# A model name is configuration, but it is only written if it looks like one.
_MODEL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}")


def _safe_model(llm: Any) -> str | None:
    try:
        model = getattr(llm, "model", None)
        if isinstance(model, str) and _MODEL_NAME.fullmatch(model):
            return model
    except Exception:
        pass
    return None


class UsageRecordingLLM:
    """Stands in for an `LLMPort`: same `generate(prompt) -> str`, plus one usage record.

    The return value and any exception are the wrapped provider's own, unchanged. The
    record is built in `finally`, so a failed call is recorded too, and every failure
    of the recording itself is swallowed.
    """

    def __init__(self, llm: Any, purpose: UsagePurpose, sink: UsageSink) -> None:
        self._llm = llm
        self._purpose = purpose
        self._sink = sink

    def __getattr__(self, name: str) -> Any:
        # Only reached for names not found on the wrapper itself.
        llm = self.__dict__.get("_llm")
        if llm is None:
            raise AttributeError(name)
        return getattr(llm, name)

    def generate(self, prompt: str) -> str:
        started_at = _utc_now()
        capture = capture_usage()
        capture.__enter__()
        succeeded = False
        try:
            completion = self._llm.generate(prompt)
            succeeded = True
            return completion
        finally:
            # Restore the outer slot first, so the sink never runs inside this call's
            # slot. Neither step can raise, so the provider's own exception (or its
            # return value) is what the caller gets.
            capture.__exit__(None, None, None)
            self._record(capture.slot, succeeded, started_at)

    def _record(
        self, slot: UsageSlot | None, succeeded: bool, started_at: datetime | None
    ) -> None:
        try:
            if slot is None:
                return
            if not slot.response_received:
                status, usage = UsageStatus.NO_RESPONSE, None
            elif slot.usage is None:
                status, usage = UsageStatus.UNAVAILABLE, None
            else:
                status, usage = UsageStatus.REPORTED, slot.usage
            self._sink.record(
                UsageRecord(
                    purpose=self._purpose,
                    outcome=CallOutcome.SUCCEEDED if succeeded else CallOutcome.FAILED,
                    usage_status=status,
                    usage=usage,
                    model=_safe_model(self._llm),
                    **({} if started_at is None else {"occurred_at": started_at}),
                )
            )
        except Exception:
            pass


# ---------------------------------------------------------------- log sink

# Schema is additive-only: aggregation tools may depend on these names.
_FIELDS = (
    "call_id",
    "purpose",
    "model",
    "outcome",
    "usage_status",
    "input_tokens",
    "output_tokens",
    "cached_tokens",
)


class LoggingUsageSink:
    """Observability only. Writes one `llm token usage` record per call. Never raises.

    Not a ledger (see the module docstring): do not derive spend limits from it.
    """

    def record(self, record: UsageRecord) -> None:
        try:
            fields: dict[str, object] = {
                "call_id": record.call_id,
                "purpose": record.purpose.value,
                "outcome": record.outcome.value,
                "usage_status": record.usage_status.value,
            }
            if record.model is not None:
                fields["model"] = record.model
            if record.usage is not None:
                fields["input_tokens"] = int(record.usage.input_tokens)
                fields["output_tokens"] = int(record.usage.output_tokens)
                if record.usage.cached_tokens is not None:
                    fields["cached_tokens"] = int(record.usage.cached_tokens)
            # Defence in depth: the allow-list is applied again at the boundary.
            _logger.info(MESSAGE, extra={k: v for k, v in fields.items() if k in _FIELDS})
        except Exception:
            pass


# ----------------------------------------------------------- composite sink


class CompositeUsageSink:
    """Hands one record to several sinks; one sink failing never stops the others.

    M11-3 (ADR-022): the durable ledger sink and the observability log sink receive the
    same record. Never raises.
    """

    def __init__(self, sinks: "tuple[UsageSink, ...] | list[UsageSink]") -> None:
        self._sinks = tuple(sinks)

    def record(self, record: UsageRecord) -> None:
        for sink in self._sinks:
            try:
                sink.record(record)
            except Exception:
                pass
