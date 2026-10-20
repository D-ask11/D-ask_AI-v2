"""Failure vocabulary of the NEIS structured-lookup path.

"The school has no data" and "the provider failed" are different facts and must
never share a type: an empty result is a value (`FetchResult.rows == ()`), every
failure below is an exception. Nothing here carries a URL, a query string or a
key — the request URL contains `KEY=` and must not reach a log or a message.
"""

from __future__ import annotations

__all__ = [
    "NeisApiError",
    "NeisConfigError",
    "NeisError",
    "NeisSchemaError",
    "NeisTransportError",
    "SnapshotCorruptError",
]


class NeisError(Exception):
    """Base of every NEIS integration failure."""

    code: str = "NEIS_ERROR"


class NeisConfigError(NeisError):
    code = "NEIS_CONFIG"


class NeisTransportError(NeisError):
    """No usable HTTP answer: timeout, connection failure, non-200, non-JSON."""

    code = "NEIS_TRANSPORT"


class NeisApiError(NeisError):
    """NEIS answered with a `RESULT.CODE` other than INFO-000 / INFO-200."""

    code = "NEIS_API"

    def __init__(self, result_code: str, message: str) -> None:
        super().__init__(f"{result_code}: {message}")
        self.result_code = result_code
        self.message = message


class NeisSchemaError(NeisError):
    """The answer parsed but does not have the documented shape or content."""

    code = "NEIS_SCHEMA"


class SnapshotCorruptError(NeisError):
    """A cache file exists but cannot be trusted (bad JSON, version, or hash)."""

    code = "SNAPSHOT_CORRUPT"
