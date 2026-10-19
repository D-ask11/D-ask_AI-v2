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

Two layers, because they must sit at different depths:

    ServingGateMiddleware   admission. Inside correlation, so a refusal carries a request
                            id and is logged like any other request.
    InFlightMiddleware      lifetime. Outermost — outside Starlette's own catch-all — so a
                            request counts as running until the application has handed its
                            server the *last* response message, whichever path produced it.

Why the second exists: the catch-all `Exception` handler is run by Starlette's outermost
`ServerErrorMiddleware`, outside every middleware added with `add_middleware`. An exception
that nothing mapped (a `TurnClaimLost`, say) therefore leaves `ServingGateMiddleware` — and
its `finally` — *before* the 500 is built, let alone sent. The drain wait in the Composition
Root ends at that `finally`, so the process could `os._exit` while the response was still
being written, and the client saw a cut connection (M8-7-4, finding F-1).

What the counter does and does not promise. A request leaves the count when the application
coroutine returns: every ASGI `send` for it has completed. That is *not* "the bytes reached
the client": the server (uvicorn) may still hold a tail of a large response in its transport
buffer, and the peer may be gone. It removes the race this module can remove — exiting before
the application finished answering — and nothing beyond it. The drain wait stays bounded by
the grace period (`wiring.INSTANCE_LOCK_LOSS_GRACE_SECONDS`), so a request that never ends
cannot keep the process alive.
"""

from __future__ import annotations

import logging

from fastapi import FastAPI
from starlette.types import ASGIApp, Receive, Scope, Send

from dask.api.errors import error_response
from dask.api.schemas import ErrorCode
from dask.composition_root.serving_gate import ServingGate

__all__ = ["GatedFastAPI", "InFlightMiddleware", "ServingGateMiddleware"]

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


class InFlightMiddleware:
    """Counts a request in for as long as the whole application stack is working on it."""

    def __init__(self, app: ASGIApp, *, gate: ServingGate) -> None:
        self.app = app
        self.gate = gate

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        self.gate.enter()
        try:
            await self.app(scope, receive, send)
        finally:
            self.gate.leave()


class GatedFastAPI(FastAPI):
    """A FastAPI application whose complete middleware stack is wrapped by `InFlightMiddleware`.

    `add_middleware` cannot place a middleware outside Starlette's catch-all
    (`ServerErrorMiddleware` is always the outermost), so the wrapper is applied where the
    stack is built. `serving_gate` is read then — at the first call — so it is set after
    construction; without a gate this is an ordinary `FastAPI`.
    """

    serving_gate: ServingGate | None = None

    def build_middleware_stack(self) -> ASGIApp:
        stack = super().build_middleware_stack()
        return stack if self.serving_gate is None else InFlightMiddleware(stack, gate=self.serving_gate)
