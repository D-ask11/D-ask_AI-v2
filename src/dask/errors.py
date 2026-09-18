"""Failure boundary taxonomy — `System-Architecture.md` §31 / §32.

§31 splits every execution outcome into three kinds:

    Domain Result     정상 도메인 결과 (GROUNDED_ANSWER / INSUFFICIENT_EVIDENCE)
    Request Error     요청·입력 오류
    System Failure    LLM timeout, search store 장애, DB 장애, parser failure,
                      외부 provider 장애

Domain Results are values, not exceptions: they live in `dask.ai` as
`EvidenceDecision` / `ResponseResult`. Only the latter two kinds are raised, and
this module owns them.

Architecture Rule (§31): a System Failure must never be converted into
`INSUFFICIENT_EVIDENCE`, and a failed execution must not produce an
`AIExecutionResult`. There is deliberately no helper in this module that maps a
`SystemFailure` onto any domain enum.

Scope note: this module is the §31 error boundary shared by every module, not a
Shared Kernel domain model — Architecture Invariant 26 forbids the latter in
Phase 1. Keep it to the failure taxonomy.
"""

from __future__ import annotations

from enum import StrEnum

__all__ = ["DaskError", "FailedComponent", "RequestError", "SystemFailure"]


class DaskError(Exception):
    """Base class for errors that cross a D-ask module boundary."""


class RequestError(DaskError):
    """Invalid or out-of-range input, rejected before the core pipeline.

    NFR-S01 requires external input to be refused before it enters the core
    processing pipeline. NFR-U03 requires that the message shown to a user
    carries no internal implementation detail or stack trace, so keep `message`
    user-facing and put diagnostics in the log record instead.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class FailedComponent(StrEnum):
    """The components §31 enumerates as System Failure sources."""

    LLM = "LLM"
    SEARCH_STORE = "SEARCH_STORE"
    DATABASE = "DATABASE"
    PARSER = "PARSER"
    EXTERNAL_PROVIDER = "EXTERNAL_PROVIDER"


class SystemFailure(DaskError):
    """Infrastructure or external provider failure (§31).

    `component` carries the §32 failure attribution so an operator can tell a
    retrieval failure from a generation failure without re-reading the trace.
    A caller that catches this must re-raise or surface a system error; turning
    it into a domain result is an architecture violation.
    """

    def __init__(self, component: FailedComponent, message: str) -> None:
        super().__init__(message)
        self.component = component
        self.message = message
