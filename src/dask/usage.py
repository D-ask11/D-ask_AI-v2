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
A call can end in one of four usage states, and they are never merged:

    REPORTED     a response arrived and carried valid counts
    UNAVAILABLE  a response arrived but its counts are missing or unusable
    NO_RESPONSE  no response was observed — the call failed before one arrived, or the
                 provider adapter does not report (a SUCCEEDED call can be this too)
    NOT_SENT     the adapter **positively reported** that it refused the call before any request
                 existed (M11-4 R3): a local check failed ahead of the point of no return. The one
                 state in which "no response" is known to mean "no spend"

Token fields exist only under `REPORTED`; they are omitted, never written as 0, otherwise.
A later cost or budget calculation must treat `UNAVAILABLE` and `NO_RESPONSE` as *unknown
spend*, not as free. `NOT_SENT` is not unknown: nothing reached the provider, so it cost
nothing. It is never inferred — from an exception type, a status code or the absence of a
response — only reported by the adapter at the places where it can see that no request was
made (`report_not_sent`), and never once a request was begun (`report_send_started`).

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
import threading
import uuid
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Protocol, runtime_checkable

__all__ = [
    "KNOWN_SERVICE_TIERS",
    "LOGGER_NAME",
    "MESSAGE",
    "VERIFIED_SERVICE_TIERS",
    "CallBinding",
    "CallOutcome",
    "CompositeUsageSink",
    "LoggingUsageSink",
    "ResponseCheck",
    "ResponseMeta",
    "TokenUsage",
    "UnverifiedReason",
    "UsagePurpose",
    "UsageRecord",
    "UsageRecordingLLM",
    "UsageSink",
    "UsageSlot",
    "UsageStatus",
    "bind_call",
    "capture_usage",
    "current_binding",
    "new_call_id",
    "report_not_sent",
    "report_send_started",
    "report_usage",
    "response_model_matches",
    "sanitize_model_name",
    "sanitize_service_tier",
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
    NOT_SENT = "NOT_SENT"


@dataclass(frozen=True, slots=True)
class TokenUsage:
    """Counts the provider reported for one call. Never an estimate.

    `cached_tokens` is `None` when the provider did not say; that is not 0.
    """

    input_tokens: int
    output_tokens: int
    cached_tokens: int | None = None


# ----------------------------------------------------- what a response may say about itself
#
# M11-4 S3 (ADR-023 §3.3.1). The budget guard prices a call at the **standard** tier of the
# **configured** model. A response that says it was served on another tier, or by a model that
# is not the configured one, was possibly priced differently: it is recorded as *unverified*,
# never silently accepted. The words below are the provider's; this module never invents one.

# Every service-tier word the SDK names (openai 2.54.0). A tier outside this set is not written
# down at all (recorded as absent), so a provider cannot put free text into a record.
KNOWN_SERVICE_TIERS = frozenset({"auto", "default", "flex", "scale", "priority", "fast"})

# The tiers whose pricing has been verified. `ALLOWED_SERVICE_TIERS` of `dask.budget` is this set.
VERIFIED_SERVICE_TIERS = frozenset({"default"})

_CALL_ID = re.compile(r"[0-9a-f]{32}")


def new_call_id() -> str:
    """A fresh call id: 32 lowercase hex characters, the shape the ledger's CHECK demands."""
    return uuid.uuid4().hex


def sanitize_service_tier(value: object) -> str | None:
    """The tier word if it is one the SDK names, else `None` (absent or unrecognised)."""
    if isinstance(value, str) and value in KNOWN_SERVICE_TIERS:
        return value
    return None


def sanitize_model_name(value: object) -> str | None:
    """The model name if it looks like one, else `None`."""
    if isinstance(value, str) and _MODEL_NAME.fullmatch(value):
        return value
    return None


def response_model_matches(configured: str | None, observed: str | None) -> bool:
    """Is `observed` the model that was configured, or a dated snapshot of it?

    The provider answers an alias (`gpt-5.4-mini`) with the snapshot it currently points to
    (`gpt-5.4-mini-2026-03-17`), so a dated suffix is the one difference allowed. Anything else —
    another family, a longer or different suffix, an absent name — is a mismatch, and so is not
    knowing the configured name: nothing can be verified against nothing.
    """
    if configured is None or observed is None:
        return False
    if observed == configured:
        return True
    return re.fullmatch(re.escape(configured) + r"-\d{4}-\d{2}-\d{2}", observed) is not None


class ResponseCheck(str, Enum):
    """Whether what a response said about itself matches what the guard priced it as."""

    NOT_APPLICABLE = "NOT_APPLICABLE"  # no response was observed
    VERIFIED = "VERIFIED"  # a verified tier, and the configured model (or a dated snapshot of it)
    UNVERIFIED = "UNVERIFIED"


class UnverifiedReason(str, Enum):
    SERVICE_TIER = "SERVICE_TIER"  # absent, unrecognised, or a tier whose pricing is not verified
    RESPONSE_MODEL = "RESPONSE_MODEL"  # absent, or not the configured model / a snapshot of it


@dataclass(frozen=True, slots=True)
class ResponseMeta:
    """What a provider response reported about itself, as words. `None` = it did not say."""

    service_tier: str | None = None
    model: str | None = None


@dataclass(frozen=True, slots=True)
class UsageRecord:
    """What one provider call spent, as far as it is known."""

    purpose: UsagePurpose
    outcome: CallOutcome
    usage_status: UsageStatus
    usage: TokenUsage | None = None
    model: str | None = None
    call_id: str = field(default_factory=new_call_id)
    # When the call started (UTC). M11-3 (ADR-022): the instant a call is assigned to a
    # calendar month and to a price version. It is not written to the log record.
    occurred_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    # M11-4 S3 (ADR-023 §3.3.1). Neither is written to the log record.
    service_tier: str | None = None  # the tier the response reported; None = absent or unrecognised
    response_check: ResponseCheck | None = None  # None: resolved below
    unverified_reasons: tuple[UnverifiedReason, ...] = ()
    # M11-4 S4 (ADR-023 P-21): the model the response said served it, as a name; None = it did
    # not say (or said something that is not a model name). Kept even when it does not match the
    # configured model — what was observed is what the ledger stores.
    response_model: str | None = None

    def __post_init__(self) -> None:
        # Token fields exist exactly under REPORTED; the pair can never disagree.
        if (self.usage_status is UsageStatus.REPORTED) != (self.usage is not None):
            raise ValueError("usage is present exactly when usage_status is REPORTED")
        if self.occurred_at.tzinfo is None or self.occurred_at.utcoffset() is None:
            raise ValueError("occurred_at must be timezone-aware")
        if self.service_tier is not None and self.service_tier not in KNOWN_SERVICE_TIERS:
            raise ValueError("service_tier must be a tier word the SDK names, or None")
        if not all(isinstance(r, UnverifiedReason) for r in self.unverified_reasons):
            raise ValueError("unverified_reasons must be UnverifiedReason values")
        if self.response_model is not None and sanitize_model_name(self.response_model) is None:
            raise ValueError("response_model must look like a model name, or be None")
        check, reasons = self.response_check, self.unverified_reasons
        if self.usage_status in (UsageStatus.NO_RESPONSE, UsageStatus.NOT_SENT):
            # Nothing was observed, so nothing can be (un)verified.
            if (
                check not in (None, ResponseCheck.NOT_APPLICABLE)
                or self.service_tier
                or self.response_model
                or reasons
            ):
                raise ValueError("a call with no response carries no tier, no model and no verification")
            object.__setattr__(self, "response_check", ResponseCheck.NOT_APPLICABLE)
            return
        if check is ResponseCheck.NOT_APPLICABLE:
            raise ValueError("a response was observed: it is verified or unverified")
        if check is None:
            # Built without a verdict (a stand-in, an older caller): nothing was verified.
            reasons = (
                *((UnverifiedReason.SERVICE_TIER,) if self.service_tier not in VERIFIED_SERVICE_TIERS else ()),
                UnverifiedReason.RESPONSE_MODEL,
            )
            object.__setattr__(self, "response_check", ResponseCheck.UNVERIFIED)
            object.__setattr__(self, "unverified_reasons", reasons)
        elif check is ResponseCheck.VERIFIED:
            if reasons or self.service_tier not in VERIFIED_SERVICE_TIERS or self.response_model is None:
                raise ValueError("a verified response has a verified tier, a model and no reasons")
        elif not reasons:
            raise ValueError("an unverified response names why")


@runtime_checkable
class UsageSink(Protocol):
    def record(self, record: UsageRecord) -> None:
        """Take one record. Called synchronously in the request's context."""
        ...


# ------------------------------------------------------------------ the slot


class UsageSlot:
    """What the provider adapter reported during one captured call."""

    __slots__ = ("response_received", "usage", "meta", "not_sent", "send_started")

    def __init__(self) -> None:
        self.response_received = False
        self.not_sent = False  # the adapter said: no request existed when it refused (see `report_not_sent`)
        self.send_started = False  # the adapter began a request: from here nothing is known not to have been sent
        self.usage: TokenUsage | None = None
        self.meta: ResponseMeta | None = None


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


def report_usage(usage: TokenUsage | None, *, meta: ResponseMeta | None = None) -> None:
    """Called by a provider adapter once a response has arrived.

    `None` means the response carried no usable counts. `meta` is what the response said about
    itself (its tier and model); an adapter that does not say leaves it out, and the call is then
    recorded as unverified. A no-op outside a captured call, and it never raises.
    """
    try:
        slot = _current.get()
        if slot is None:
            return
        slot.response_received = True
        slot.usage = usage
        slot.meta = meta
    except Exception:
        pass


def report_send_started() -> None:
    """Called by a provider adapter immediately before it hands a request to the provider's client.

    From this point the call may have reached the provider whatever happens next, so the call can never be
    recorded as `NOT_SENT`. A no-op outside a captured call, and it never raises.
    """
    try:
        slot = _current.get()
        if slot is not None:
            slot.send_started = True
    except Exception:
        pass


def report_not_sent() -> None:
    """Called by a provider adapter at a place where it **knows** no request was made, just before it raises.

    The adapter's own refusal — a check of its own that failed before any request existed — is the only
    thing that may call this. It is not "the call failed": a timeout, a 429, a 5xx, an authentication error
    or an unusable response can all happen after a request left, and are never reported here. The recorder
    additionally ignores the report if a send was begun (`report_send_started`) or a response arrived. A
    no-op outside a captured call, and it never raises.
    """
    try:
        slot = _current.get()
        if slot is not None:
            slot.not_sent = True
    except Exception:
        pass


# ------------------------------------------------------------------ the admitted call
#
# M11-4 S3 (ADR-023 §3.1). The budget guard reserves a call *before* the provider is reached, and
# the ledger row written *after* it must be the same call: the same `call_id` (the settlement
# key) and the same `occurred_at` (what assigns it to a month and a price). The guard binds both
# for the duration of one call; the usage wrapper and the provider adapter read them. Like the
# usage slot, the binding lives in a `ContextVar`, so concurrent requests cannot see each
# other's.


class CallBinding:
    """One admitted call: its id, its start, and whether each user of it has taken its turn.

    A binding is the admission for **one** provider call. The adapter may send once under it
    (`claim_for_send`) and the usage wrapper may record once under it (`claim_for_record`); a
    second attempt is refused, so one reservation can never stand behind two calls, nor one ledger
    key behind two rows.
    """

    __slots__ = ("call_id", "occurred_at", "_lock", "_sent", "_recorded")

    def __init__(self, call_id: str, occurred_at: datetime) -> None:
        if not isinstance(call_id, str) or not _CALL_ID.fullmatch(call_id):
            raise ValueError("call_id must be 32 lowercase hex characters")
        if not isinstance(occurred_at, datetime):
            raise TypeError("occurred_at must be a datetime")
        if occurred_at.tzinfo is None or occurred_at.utcoffset() is None:
            raise ValueError("occurred_at must be timezone-aware")
        self.call_id = call_id
        self.occurred_at = occurred_at
        self._lock = threading.Lock()
        self._sent = False
        self._recorded = False

    def claim_for_send(self) -> bool:
        """True the first time only: the provider may be called once under this admission."""
        with self._lock:
            taken, self._sent = self._sent, True
            return not taken

    def claim_for_record(self) -> bool:
        """True the first time only: one ledger row may carry this id and start."""
        with self._lock:
            taken, self._recorded = self._recorded, True
            return not taken


_binding: ContextVar[CallBinding | None] = ContextVar("dask_call_binding", default=None)


def current_binding() -> CallBinding | None:
    """The admission in force for the call being made, or `None`."""
    return _binding.get()


class bind_call:
    """Make `call_id` / `occurred_at` the admitted call inside the block; restore the outer one after.

    Unlike `capture_usage`, a bad argument raises (`ValueError` / `TypeError`) — a malformed
    admission is a bug in the guard, not a failure of instrumentation. Leaving the block never
    raises, whether it ends normally or with an exception.
    """

    __slots__ = ("binding", "_token")

    def __init__(self, call_id: str, occurred_at: datetime) -> None:
        self.binding = CallBinding(call_id, occurred_at)
        self._token: Token[CallBinding | None] | None = None

    def __enter__(self) -> CallBinding:
        self._token = _binding.set(self.binding)
        return self.binding

    def __exit__(self, *exc_info: object) -> bool:
        try:
            token, self._token = self._token, None
            if token is not None:
                _binding.reset(token)
        except Exception:
            pass
        return False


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
        # M11-4: a call the budget guard admitted brings its own id and start, so the ledger
        # row is the settlement of the reservation. The first use of an admission takes it; a
        # second call under the same admission gets an id of its own (it has no reservation,
        # and the ledger will say so) instead of a second row on the same key.
        admitted = _admitted_for_record()
        started_at = _utc_now() if admitted is None else admitted.occurred_at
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
            self._record(capture.slot, succeeded, started_at, None if admitted is None else admitted.call_id)

    def _verdict(
        self, slot: UsageSlot, status: UsageStatus
    ) -> tuple[str | None, str | None, ResponseCheck, tuple[UnverifiedReason, ...]]:
        """The tier and model a response reported, and whether that is what was priced.

        Verified means a verified tier **and** the configured model (or a dated snapshot of it).
        A response that did not say, said something unrecognised, or said something else is
        unverified; a call with no response has nothing to verify.
        """
        if status in (UsageStatus.NO_RESPONSE, UsageStatus.NOT_SENT):
            return None, None, ResponseCheck.NOT_APPLICABLE, ()
        meta = slot.meta
        tier = sanitize_service_tier(None if meta is None else meta.service_tier)
        observed = sanitize_model_name(None if meta is None else meta.model)
        reasons: list[UnverifiedReason] = []
        if tier not in VERIFIED_SERVICE_TIERS:
            reasons.append(UnverifiedReason.SERVICE_TIER)
        if not response_model_matches(_safe_model(self._llm), observed):
            reasons.append(UnverifiedReason.RESPONSE_MODEL)
        if reasons:
            return tier, observed, ResponseCheck.UNVERIFIED, tuple(reasons)
        return tier, observed, ResponseCheck.VERIFIED, ()

    def _record(
        self,
        slot: UsageSlot | None,
        succeeded: bool,
        started_at: datetime | None,
        call_id: str | None = None,
    ) -> None:
        try:
            if slot is None:
                return
            if not slot.response_received:
                # NOT_SENT needs the adapter's positive report, no request ever begun in this captured call, and a
                # failed call. Anything else is NO_RESPONSE: no response is not the same as no request.
                certain = slot.not_sent and not slot.send_started and not succeeded
                status, usage = (UsageStatus.NOT_SENT if certain else UsageStatus.NO_RESPONSE), None
            elif slot.usage is None:
                status, usage = UsageStatus.UNAVAILABLE, None
            else:
                status, usage = UsageStatus.REPORTED, slot.usage
            tier, observed_model, check, reasons = self._verdict(slot, status)
            self._sink.record(
                UsageRecord(
                    purpose=self._purpose,
                    outcome=CallOutcome.SUCCEEDED if succeeded else CallOutcome.FAILED,
                    usage_status=status,
                    usage=usage,
                    model=_safe_model(self._llm),
                    service_tier=tier,
                    response_check=check,
                    unverified_reasons=reasons,
                    response_model=observed_model,
                    **({} if started_at is None else {"occurred_at": started_at}),
                    **({} if call_id is None else {"call_id": call_id}),
                )
            )
        except Exception:
            pass


def _admitted_for_record() -> CallBinding | None:
    """The admission this record settles, if there is one and it has not been used for a record."""
    try:
        binding = _binding.get()
        if binding is not None and binding.claim_for_record():
            return binding
    except Exception:
        pass
    return None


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
