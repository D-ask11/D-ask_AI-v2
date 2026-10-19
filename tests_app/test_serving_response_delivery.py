"""A request counts as running until the application has sent its last response message — M8-7-4 F-1.

The lock-loss path ends the process the moment the in-flight count reaches zero
(`wiring.build_conversation_store`). The count used to be released by a middleware that
Starlette's catch-all `ServerErrorMiddleware` sits *outside* of, so an exception nothing
had mapped released the count before its 500 was built; the process could exit mid-response
(over real HTTP: "peer closed connection without sending complete message body").

These tests pin the order, which is deterministic and needs no database or process:
the count reaches zero only after the final `http.response.*` message of the request, on
every path that produces a response. What they do **not** claim: that the bytes reached the
client. `send` returning is the application's side of the hand-off; the server's transport
buffer and the peer are beyond it (see `dask.api.serving`).
"""

from __future__ import annotations

import asyncio

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.api.serving import GatedFastAPI, InFlightMiddleware
from dask.composition_root.serving_gate import ServingGate
from dask.composition_root.wiring import build_conversation_service
from dask.errors import FailedComponent, SystemFailure
from tests_app.test_m2_e2e import e2e_settings


class RecordingGate(ServingGate):
    """Notes the moment the count reaches zero — what the drain wait wakes up on."""

    def __init__(self, events: list[str]) -> None:
        super().__init__()
        self.events = events

    def leave(self) -> None:
        super().leave()
        if self.in_flight == 0:
            self.events.append("drained")


class Outermost:
    """Sees exactly what the server is handed, from outside the whole application."""

    def __init__(self, app, events: list[str]) -> None:
        self.app = app
        self.events = events

    async def __call__(self, scope, receive, send) -> None:
        async def watched(message) -> None:
            if message["type"].startswith("http.response"):
                self.events.append(message["type"])
            await send(message)

        await self.app(scope, receive, watched)


def application(events: list[str], *, close: bool = False):
    gate = RecordingGate(events)
    app = create_app(e2e_settings(), conversations=build_conversation_service(), serving_gate=gate)

    @app.get("/ok")
    def ok() -> dict:
        return {"ok": True}

    @app.get("/mapped")
    def mapped() -> None:  # an exception the exception handlers map (ExceptionMiddleware)
        raise SystemFailure(FailedComponent.DATABASE, "mapped failure")

    @app.get("/unmapped")
    def unmapped() -> None:  # one nothing maps: the catch-all, run by ServerErrorMiddleware
        raise RuntimeError("TurnClaimLost-like")

    if close:
        gate.close()
    return TestClient(Outermost(app, events), raise_server_exceptions=False), gate


@pytest.mark.parametrize(
    ("path", "status", "closed"),
    [
        ("/ok", 200, False),
        ("/mapped", 500, False),
        ("/unmapped", 500, False),  # the path that used to release the count too early
        ("/ok", 500, True),  # refused by the closed gate: its refusal is delivered before the drain ends
    ],
    ids=["success", "mapped-error", "unmapped-error", "refused"],
)
def test_the_count_reaches_zero_only_after_the_last_response_message(path, status, closed) -> None:
    events: list[str] = []
    client, gate = application(events, close=closed)
    with client:
        response = client.get(path)
    assert response.status_code == status
    messages = [e for e in events if e.startswith("http.response")]
    assert messages[0] == "http.response.start" and messages[-1] == "http.response.body"
    assert events[-1] == "drained", events
    assert events.index("drained") > max(i for i, e in enumerate(events) if e.startswith("http.response")), events
    assert gate.in_flight == 0


def test_an_application_without_a_gate_is_an_ordinary_one() -> None:
    app = create_app(e2e_settings())
    assert isinstance(app, GatedFastAPI) and app.serving_gate is None
    assert not isinstance(app.build_middleware_stack(), InFlightMiddleware)


def test_an_application_with_a_gate_is_wrapped_on_the_outside() -> None:
    gate = ServingGate()
    app = create_app(e2e_settings(), conversations=build_conversation_service(), serving_gate=gate)
    stack = app.build_middleware_stack()
    assert isinstance(stack, InFlightMiddleware) and stack.gate is gate


def test_the_gate_counts_a_request_whether_or_not_it_is_open() -> None:
    gate = ServingGate()
    gate.close()
    gate.enter()
    assert gate.in_flight == 1 and gate.wait_drained(0.05) is False
    gate.leave()
    assert gate.in_flight == 0 and gate.wait_drained(0.05) is True


def test_a_request_that_is_cancelled_or_aborted_is_still_counted_out() -> None:
    gate = ServingGate()

    async def run(failure: BaseException) -> None:
        async def app(scope, receive, send) -> None:
            assert gate.in_flight == 1
            raise failure

        with pytest.raises(type(failure)):
            await InFlightMiddleware(app, gate=gate)({"type": "http"}, None, None)

    for failure in (asyncio.CancelledError(), RuntimeError("client went away")):
        asyncio.run(run(failure))
        assert gate.in_flight == 0, type(failure).__name__


def test_only_http_requests_are_counted() -> None:
    gate = ServingGate()
    seen: list[int] = []

    async def app(scope, receive, send) -> None:
        seen.append(gate.in_flight)

    async def run() -> None:
        wrapped = InFlightMiddleware(app, gate=gate)
        for kind in ("lifespan", "websocket", "http"):
            await wrapped({"type": kind}, None, None)

    asyncio.run(run())
    assert seen == [0, 0, 1] and gate.in_flight == 0
