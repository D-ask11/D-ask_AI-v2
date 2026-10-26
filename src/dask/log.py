"""Structured logging and request correlation — NFR-O01 / NFR-O02 / NFR-S05.

Standard library only. NFR-O01 requires every stage of one user request to be
correlatable; NFR-O02 fixes the minimum error fields; NFR-S05 forbids writing
secrets or credentials in clear text. The observability stack is still an open
decision (System-Architecture §42), so nothing here depends on a vendor. The one
optional exception, error reporting to Sentry, lives in `dask.observability`
(ADR-018, Proposed); this module only supplies it the request id. The two channels
hold different halves of a failure: this log keeps the exception message and no
frames, a Sentry event keeps the frames and no message.

The correlation id lives in a `ContextVar` rather than being threaded through
domain signatures, so that `dask.ai` / `dask.conversation` stay free of
transport concerns.
"""

from __future__ import annotations

import json
import logging
import uuid
from contextvars import ContextVar
from typing import Any

from dask.latency import LOGGER_NAME as _LATENCY_LOGGER_NAME
from dask.usage import LOGGER_NAME as _USAGE_LOGGER_NAME

__all__ = [
    "REQUEST_ID_UNSET",
    "JsonFormatter",
    "bind_request_id",
    "configure_logging",
    "current_request_id",
    "new_request_id",
]

REQUEST_ID_UNSET = "-"

_request_id: ContextVar[str] = ContextVar("dask_request_id", default=REQUEST_ID_UNSET)

# Attributes LogRecord always carries; anything else was passed via `extra` and
# belongs in the structured payload.
_RESERVED = frozenset(vars(logging.LogRecord("", 0, "", 0, "", None, None)))


def new_request_id() -> str:
    return uuid.uuid4().hex


def bind_request_id(request_id: str):
    """Bind `request_id` for the current context; returns the ContextVar token."""
    return _request_id.set(request_id)


def current_request_id() -> str:
    return _request_id.get()


class JsonFormatter(logging.Formatter):
    """One JSON object per line, carrying the NFR-O02 minimum error fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "request_id": current_request_id(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            # Type and message only: NFR-U03 keeps stack traces away from users,
            # and the operator log does not need the frames to attribute a
            # failure to a component (§32).
            exc_type, exc, _ = record.exc_info
            payload["error_type"] = getattr(exc_type, "__name__", str(exc_type))
            payload["error_message"] = str(exc)
        return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def configure_logging(
    *,
    level: str = "INFO",
    fmt: str = "json",
    latency_enabled: bool = False,
    usage_enabled: bool = False,
) -> None:
    """Install a single stderr handler on the root logger.

    Idempotent: repeated calls replace the handler instead of stacking them, so
    application startup can be exercised many times in one test process.

    The `dask.latency` logger is managed apart from the root level: enabled, it is
    held at INFO so its one record per chat request is written even when `level`
    is WARNING (which keeps the log volume of a load test down); disabled, it is
    returned to inheriting the root level, as every other logger does. `dask.usage`
    (M11-2) is managed the same way, by `usage_enabled`.
    """
    handler = logging.StreamHandler()
    handler.setFormatter(
        JsonFormatter()
        if fmt == "json"
        else logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level.upper())
    logging.getLogger(_LATENCY_LOGGER_NAME).setLevel(
        logging.INFO if latency_enabled else logging.NOTSET
    )
    logging.getLogger(_USAGE_LOGGER_NAME).setLevel(
        logging.INFO if usage_enabled else logging.NOTSET
    )
