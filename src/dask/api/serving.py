"""Refuse requests once the process may no longer serve — ADR-017 (M8-6).

A pure ASGI middleware over `dask.composition_root.serving_gate.ServingGate`. While
the gate is open it only counts requests in and out. When the Composition Root closes
it (the single-instance lock was lost), every new request — `/health` included, so a
probe sees the same thing a client does — gets the contract's existing
`INTERNAL_ERROR` (500, "retry"), not a new status code: a client that retries the same
`turn_id` is told exactly what it is told for any other server failure, and reaches the
restarted process.

This is the "stop accepting" half of fail-closed. The "stop the process" half — a
non-zero exit that `Restart=on-failure` acts on — is in the Composition Root.
"""

from __future__ import annotations

import logging

from starlette.types import ASGIApp, Receive, Scope, Send

from dask.api.errors import error_response
from dask.api.schemas import ErrorCode
from dask.composition_root.serving_gate import ServingGate

__all__ = ["ServingGateMiddleware"]

_logger = logging.getLogger("dask.api.serving")

_REFUSED_MESSAGE = "요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."


class ServingGateMiddleware:
    def __init__(self, app: ASGIApp, *, gate: ServingGate) -> None:
        self.app = app
        self.gate = gate

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        if not self.gate.try_enter():
            _logger.warning(
                "request refused: the process no longer holds the conversation-store lock",
                extra={"outcome": "SYSTEM_FAILURE"},
            )
            await error_response(ErrorCode.INTERNAL_ERROR, _REFUSED_MESSAGE)(scope, receive, send)
            return
        try:
            await self.app(scope, receive, send)
        finally:
            self.gate.leave()
