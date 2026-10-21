#!/usr/bin/env python3
"""Check error reporting end to end without adding anything to the served API.

    uv run python scripts/sentry_smoke.py                  # --dry-run: nothing leaves the machine
    DASK_SENTRY_DSN=… DASK_ENVIRONMENT=development \\
        uv run python scripts/sentry_smoke.py --send        # hands one event per failure kind to the SDK

Why a script and not an endpoint (ADR-018): a route that raises on demand is a
public way to fill the error budget of a production service. This builds a *separate*
in-process FastAPI application with the real exception handlers, the real request
correlation middleware and the real `init_sentry`, adds two failing routes to that
application only, and calls them through the ASGI test client. The served application
(`create_app` / `create_openai_app`) is never touched.

Each failure carries marker strings in the places a leak could come from (query,
body, headers, cookie, exception messages, a local variable). `--dry-run` prints the
events the scrubber produces and exits 1 if any marker survived. `--send` runs the same
code with the real transport, but prints no events.

`--send` does NOT verify delivery. The SDK sends in the background and `flush` reports
neither success nor failure, so exit code 0 means only "two events were handed to the
SDK and the flush wait ended". Whether Sentry received and accepted them (reachable
host, valid DSN, project accepting events) has to be confirmed in Sentry, by searching
the `request_id` tags this script prints. Read the event JSON there too: Sentry's server adds
`user.geo` from the connection address, which no SDK option prevents (ADR-018 §3.11), so a
`user` object in the stored event means the project's data-scrubbing rule is missing.

`--send` refuses `DASK_ENVIRONMENT=production`. The DSN is read from the environment
only, never accepted as an argument and never printed.

Exit codes: 0 dry-run clean, or --send handed events to the SDK (not a delivery
confirmation); 1 a marker leaked; 2 configuration error.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import sys
from typing import Any

import sentry_sdk
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sentry_sdk.transport import Transport

from dask.api.errors import install_exception_handlers
from dask.api.middleware import REQUEST_ID_HEADER, RequestCorrelationMiddleware
from dask.composition_root import load_settings
from dask.errors import FailedComponent, SystemFailure
from dask.observability import init_sentry

_MARKERS = {
    "query": "SMOKE-LEAK-query-급식",
    "body": "SMOKE-LEAK-body-답변",
    "authorization": "SMOKE-LEAK-bearer",
    "cookie": "SMOKE-LEAK-cookie",
    "owner": "SMOKE-LEAK-owner",
    "message": "SMOKE-LEAK-exception-message",
    "cause": "SMOKE-LEAK-cause-message",
    "local": "SMOKE-LEAK-local-variable",
}
_DRY_RUN_DSN = "https://publickey@o0.ingest.sentry.invalid/1"


class _PrintingTransport(Transport):
    """Collects the envelopes instead of sending them."""

    def __init__(self) -> None:
        super().__init__()
        self.events: list[dict[str, Any]] = []

    def capture_envelope(self, envelope: Any) -> None:
        for item in envelope.items:
            if str(item.type) == "event":
                self.events.append(item.payload.json)


def _smoke_app() -> FastAPI:
    app = FastAPI()
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)

    @app.post("/smoke/unhandled")
    async def _unhandled() -> None:
        local_secret = _MARKERS["local"]  # noqa: F841 — frame variable that must not leave
        try:
            raise ValueError(_MARKERS["cause"])
        except ValueError as cause:
            raise RuntimeError(_MARKERS["message"]) from cause

    @app.post("/smoke/system-failure")
    async def _system_failure() -> None:
        raise SystemFailure(FailedComponent.LLM, _MARKERS["message"])

    return app


def _call(client: TestClient, path: str) -> str:
    response = client.post(
        path,
        params={"q": _MARKERS["query"]},
        json={"query": _MARKERS["body"]},
        headers={
            "Authorization": f"Bearer {_MARKERS['authorization']}",
            "Cookie": f"sid={_MARKERS['cookie']}",
            "X-Owner-Id": _MARKERS["owner"],
        },
    )
    print(f"{path}: HTTP {response.status_code}, {REQUEST_ID_HEADER}={response.headers[REQUEST_ID_HEADER]}")
    return response.headers[REQUEST_ID_HEADER]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="default: print the scrubbed events")
    mode.add_argument("--send", action="store_true", help="send to DASK_SENTRY_DSN (non-production)")
    args = parser.parse_args(argv)
    # The operator log of the throwaway app would print the markers; it is not the
    # thing under test here. Restored on the way out, because tests call `main`.
    logging.disable(logging.CRITICAL)
    try:
        return _run(args)
    finally:
        logging.disable(logging.NOTSET)


def _run(args: argparse.Namespace) -> int:
    try:
        settings = load_settings()
    except ValueError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    transport: _PrintingTransport | None = None
    if args.send:
        if settings.environment == "production":
            print("refusing to send from DASK_ENVIRONMENT=production", file=sys.stderr)
            return 2
        if not settings.sentry_dsn:
            print("--send needs DASK_SENTRY_DSN in the environment", file=sys.stderr)
            return 2
        active = settings
    else:
        transport = _PrintingTransport()
        active = dataclasses.replace(settings, sentry_dsn=_DRY_RUN_DSN)

    if not init_sentry(active, transport=transport):
        print("error reporting did not start", file=sys.stderr)
        return 2

    client = TestClient(_smoke_app(), raise_server_exceptions=False)
    request_ids = [_call(client, "/smoke/unhandled"), _call(client, "/smoke/system-failure")]
    sentry_sdk.flush(timeout=5.0)

    if transport is None:
        print(
            f"handed 2 events to the Sentry SDK for environment {active.environment!r} "
            "(flush wait ended). Delivery is NOT verified by this script."
        )
        print(
            "Confirm in Sentry that both arrived, by searching the tag request_id: "
            + ", ".join(request_ids)
        )
        return 0

    rendered = json.dumps(transport.events, ensure_ascii=False, indent=2)
    print(rendered)
    leaked = sorted(name for name, marker in _MARKERS.items() if marker in rendered)
    if leaked:
        print(f"LEAK: markers present in the event: {', '.join(leaked)}", file=sys.stderr)
        return 1
    print(f"ok: {len(transport.events)} events, no marker present")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
