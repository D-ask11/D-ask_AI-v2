"""FastAPI application factory — the process entry point.

Run with:

    uv run uvicorn --factory dask.api.app:create_app

This is the outermost layer (§3, §36). It wires settings, logging, the request
correlation middleware, the §31 exception mapping and the routers. Only
`/health` is exposed in this slice: `POST /chat`, the conversation API and the
document API arrive in later slices.
"""

from __future__ import annotations

import logging

from fastapi import FastAPI

from dask.api.errors import install_exception_handlers
from dask.api.health import router as health_router
from dask.api.middleware import RequestCorrelationMiddleware
from dask.composition_root import Settings, load_settings
from dask.log import configure_logging

__all__ = ["create_app"]

_logger = logging.getLogger("dask.api.app")


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved = settings or load_settings()
    configure_logging(level=resolved.log_level, fmt=resolved.log_format)

    app = FastAPI(title=resolved.app_name, version="0.1.0")
    app.state.settings = resolved
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)
    app.include_router(health_router)

    _logger.info(
        "application created",
        extra={"app_name": resolved.app_name, "environment": resolved.environment},
    )
    return app
