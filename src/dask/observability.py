"""Error reporting to Sentry — ADR-018 (M9).

Off unless `DASK_SENTRY_DSN` is set. When on, it reports **errors only**: no
tracing, no profiling, no log forwarding, no breadcrumbs, no sessions. What an event may
contain is decided by an allowlist (`scrub_event`), not by a list of things to
remove, so a field a later SDK version adds is dropped until someone allows it.

NFR-S05 forbids secrets in logs and the product keeps school Q&A out of third
parties, so the starting point is "an event is a stack trace and a request id":

    kept     event id / time / level / environment / sdk version, exception type
             and module, frames (file, function, module, line number, in_app;
             no source text), the HTTP method, the endpoint function name, and the tags
             `request_id`, `component`, `phase`.
    removed  every exception *message* (replaced by `REDACTED`, for every
             exception in a `__cause__` / `__context__` chain too), frame local
             variables, source lines, request URL / query / headers / cookies / body, user,
             extra, log records, breadcrumbs, server name, installed modules.

Why exception messages go: they are written by library code and by D-ask for
operators, and a message can carry a query, a model answer, a provider response
body or a connection URL. The operator log still has them (`error_message` in the
JSON log line), joined to the Sentry event by `request_id`.

Grouping in Sentry uses the exception type and the stack, which survive. The
redaction therefore costs diagnosis detail, not grouping. No source text leaves the
process either (`context_line` is not collected), so a frame is identified by file,
function and line number: a code change that moves a line starts a new issue.

What this module cannot control: Sentry derives `user.geo` (country, city) on its
server from the address of the connection that delivers the event, even with
"Prevent Storing of IP Addresses" on. The SDK sends no address and no `user`; removing
the derived geo is a Sentry project setting (ADR-018 §3.11), not code.

Reporting never decides availability: an invalid DSN, an SDK failure or a failing
`before_send` leaves the service running (and an event that cannot be proven clean
is dropped, not sent). What is *not* reported, and why, is in `deploy/README.md`
("Error reporting").
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import sentry_sdk
from sentry_sdk.integrations.fastapi import FastApiIntegration
from sentry_sdk.integrations.logging import LoggingIntegration
from sentry_sdk.integrations.starlette import StarletteIntegration
from sentry_sdk.transport import Transport

from dask.composition_root.config import Settings
from dask.errors import SystemFailure
from dask.log import current_request_id

__all__ = [
    "BUDGET_BLOCK_REPORT_INTERVAL_SECONDS",
    "REDACTED",
    "capture_budget_blocked",
    "capture_system_failure",
    "init_sentry",
    "report_startup_failure",
    "reset_budget_block_reports",
    "scrub_event",
    "tag_request_id",
]

REDACTED = "[redacted]"

_logger = logging.getLogger("dask.observability")


def _reporting() -> bool:
    # `Client.is_active()` is true for a client with no DSN, so ask for the DSN.
    return bool(sentry_sdk.get_client().dsn)

# Seconds to wait for the queue to drain when the process is about to die.
_STARTUP_FLUSH_SECONDS = 2.0

_TAGS = frozenset({"request_id", "component", "phase"})
_FRAME_KEYS = ("filename", "function", "module", "lineno", "in_app")
_MECHANISM_KEYS = ("type", "handled", "exception_id", "parent_id", "source", "is_exception_group")


def _scrub_frame(frame: dict[str, Any]) -> dict[str, Any]:
    return {key: frame[key] for key in _FRAME_KEYS if key in frame}


def _scrub_exception(value: dict[str, Any]) -> dict[str, Any]:
    scrubbed: dict[str, Any] = {"type": value.get("type"), "value": REDACTED}
    if "module" in value:
        scrubbed["module"] = value["module"]
    mechanism = value.get("mechanism")
    if isinstance(mechanism, dict):
        scrubbed["mechanism"] = {k: mechanism[k] for k in _MECHANISM_KEYS if k in mechanism}
    frames = (value.get("stacktrace") or {}).get("frames")
    if isinstance(frames, list):
        scrubbed["stacktrace"] = {"frames": [_scrub_frame(f) for f in frames if isinstance(f, dict)]}
    return scrubbed


def scrub_event(event: dict[str, Any], hint: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """Build the event that may leave the process, from an allowlist.

    Returns `None` (drop) if the event cannot be rebuilt: an event that is not
    proven clean is not sent.
    """
    try:
        clean: dict[str, Any] = {
            key: event[key]
            for key in (
                "event_id",
                "timestamp",
                "platform",
                "level",
                "environment",
                "release",
                "transaction",
                "transaction_info",
                "fingerprint",
            )
            if key in event
        }
        sdk = event.get("sdk")
        if isinstance(sdk, dict):
            clean["sdk"] = {k: sdk[k] for k in ("name", "version") if k in sdk}
        tags = event.get("tags")
        if isinstance(tags, dict):
            clean["tags"] = {k: v for k, v in tags.items() if k in _TAGS}
        runtime = (event.get("contexts") or {}).get("runtime")
        if isinstance(runtime, dict):
            clean["contexts"] = {
                "runtime": {k: runtime[k] for k in ("name", "version") if k in runtime}
            }
        request = event.get("request")
        if isinstance(request, dict) and "method" in request:
            clean["request"] = {"method": request["method"]}
        exception = event.get("exception")
        if isinstance(exception, dict):
            # One entry per exception in the chain, so __cause__ / __context__ are
            # covered by the same loop.
            clean["exception"] = {
                "values": [
                    _scrub_exception(v) for v in exception.get("values", []) if isinstance(v, dict)
                ]
            }
        return clean
    except Exception:
        return None


def _drop(_event: dict[str, Any], _hint: dict[str, Any] | None = None) -> None:
    return None


def init_sentry(settings: Settings, *, transport: type[Transport] | Transport | None = None) -> bool:
    """Start error reporting if `settings.sentry_dsn` is set. Returns whether it is on.

    Idempotent: both application factories call it and the first call wins. A
    malformed DSN leaves reporting off and the service up; only the exception
    class is logged, never the DSN.
    """
    if not settings.sentry_dsn:
        return False
    if _reporting():
        return True
    try:
        sentry_sdk.init(
            dsn=settings.sentry_dsn,
            environment=settings.environment,
            transport=transport,
            # Errors only. None is the SDK default; it is spelled out so a later
            # SDK default cannot switch these on, and the test pins them.
            traces_sample_rate=None,
            profiles_sample_rate=None,
            profile_session_sample_rate=None,
            enable_logs=False,
            # The SDK's own switchboard, closed everywhere. `scrub_event` is the
            # second wall: whatever this misses (or a later SDK adds) is not on its
            # allowlist. `send_default_pii` is not set: `data_collection` replaces it.
            data_collection={
                "user_info": False,
                "cookies": {"mode": "off"},
                "http_headers": {"request": {"mode": "off"}},
                "http_bodies": [],
                "url_query_params": {"mode": "off"},
                "graphql": {"document": False, "variables": False},
                "gen_ai": {"inputs": False, "outputs": False},
                "database_query_data": False,
                "queues": False,
                "stack_frame_variables": False,
                # No source text at all. `scrub_event` does not allow `context_line`
                # either, so this is the first wall and that the second.
                "frame_context_lines": 0,
            },
            max_request_body_size="never",
            include_local_variables=False,
            max_breadcrumbs=0,
            # Request sessions (release health) are a second envelope type: one is
            # aggregated per ASGI request, error or not, and `before_send` never
            # sees it. Nothing but an error leaves the process (ADR-018 §3.1).
            auto_session_tracking=False,
            # Only what a FastAPI error needs. Auto-enabled integrations (OpenAI,
            # SQLAlchemy, httpx, huggingface_hub …) are exactly the ones that could
            # carry prompts or SQL parameters.
            auto_enabling_integrations=False,
            integrations=[
                StarletteIntegration(transaction_style="endpoint"),
                FastApiIntegration(transaction_style="endpoint"),
                # No log records as events (the handlers already capture, so every
                # failure would be reported twice) and no log breadcrumbs.
                LoggingIntegration(level=None, event_level=None),
            ],
            in_app_include=["dask"],
            before_send=scrub_event,
            before_send_transaction=_drop,
            before_breadcrumb=_drop,
        )
    except Exception as exc:
        _logger.warning(
            "error reporting disabled: invalid configuration",
            extra={"error_type": type(exc).__name__},
        )
        return False
    _logger.info("error reporting enabled", extra={"environment": settings.environment})
    return True


def tag_request_id(request_id: str) -> None:
    """Join this request's events to the operator log line (NFR-O01)."""
    sentry_sdk.set_tag("request_id", request_id)


def capture_system_failure(exc: SystemFailure) -> None:
    """Report a `SystemFailure` the HTTP layer has already turned into a 500.

    The SDK captures an unhandled exception by itself, but this one is handled by
    its exception handler and never reaches the SDK: it has no `status_code`, so the
    SDK does not treat it as a server error. LLM, database and search-store failures
    are the errors an operator most needs, so they are captured here, once.
    """
    if not _reporting():
        return
    try:
        with sentry_sdk.new_scope() as scope:
            scope.set_tag("component", str(exc.component))
            scope.set_tag("request_id", current_request_id())
            sentry_sdk.capture_exception(exc)
    except Exception as failure:
        _logger.warning(
            "error reporting failed", extra={"error_type": type(failure).__name__}
        )


# A budget block is the guard doing its job, and during a spent month every chat request that needs the model
# would be one. One report per distinct set of reasons per interval is enough to know it is happening; the log
# has every one (`budget blocked`), with the reasons.
BUDGET_BLOCK_REPORT_INTERVAL_SECONDS = 3600.0
_budget_reported: dict[tuple[str, ...], float] = {}
_budget_report_lock = threading.Lock()
_budget_clock = time.monotonic  # replaceable, for the interval only


def reset_budget_block_reports() -> None:
    """Forget what was reported (tests, and a process that re-initializes reporting)."""
    with _budget_report_lock:
        _budget_reported.clear()


def capture_budget_blocked(exc: SystemFailure) -> bool:
    """Report a `BudgetBlocked` the HTTP layer turned into a 503 — once per reason set per hour.

    Returns whether a report was made. The event carries the exception type and stack and the `component`
    tag like any other system failure; the message is redacted by `scrub_event` as always, and the reasons
    stay in the operator log (they are not an allowed tag).
    """
    reasons = tuple(sorted(str(getattr(r, "value", r)) for r in getattr(exc, "reasons", ())))
    now = _budget_clock()
    with _budget_report_lock:
        last = _budget_reported.get(reasons)
        if last is not None and now - last < BUDGET_BLOCK_REPORT_INTERVAL_SECONDS:
            return False
        _budget_reported[reasons] = now
    capture_system_failure(exc)
    return True


@contextmanager
def report_startup_failure() -> Iterator[None]:
    """Report an exception that stops the application factory, then re-raise it.

    A process that dies during start-up serves no request, so nothing else would
    carry the failure to Sentry before the SDK's queue is lost. Nested uses (the
    OpenAI factory wraps `create_app`) report the exception once: the SDK's
    dedupe integration recognises the same exception object.
    """
    try:
        yield
    except Exception as exc:
        if _reporting():
            try:
                with sentry_sdk.new_scope() as scope:
                    scope.set_tag("phase", "startup")
                    sentry_sdk.capture_exception(exc)
                sentry_sdk.flush(timeout=_STARTUP_FLUSH_SECONDS)
            except Exception as failure:
                _logger.warning(
                    "error reporting failed", extra={"error_type": type(failure).__name__}
                )
        raise
