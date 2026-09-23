"""FastAPI application factory — the process entry point.

Run with:

    uv run uvicorn --factory dask.api.app:create_app

This is the outermost layer (§3, §36). It wires settings, logging, the request
correlation middleware, the §31 exception mapping and the routers. It assembles
nothing itself: adapters and use cases come from the Composition Root (§17), so
that "what this deployment runs" stays answerable in one place rather than being
split between a factory and a wiring module.

Two surfaces are exposed and they are deliberately not siblings:

    /health     operational liveness, outside any version prefix
    /api/v1     the external product contract (`api-specification.md`)

The Document HTTP API does not exist. Neither do conversation listing/deletion,
a message list or pagination — `api-specification.md` §4 states the route set,
and absence there is a contract, not a backlog item.
"""

from __future__ import annotations

import logging

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi

from dask.api.errors import install_exception_handlers
from dask.api.health import router as health_router
from dask.api.middleware import REQUEST_ID_HEADER, RequestCorrelationMiddleware
from dask.api.v1.router import router as v1_router
from dask.application.chat import ChatUseCase
from dask.composition_root import Settings, load_settings
from dask.composition_root.wiring import build_chat_use_case, build_conversation_service
from dask.conversation.service import ConversationService
from dask.log import configure_logging

__all__ = ["create_app"]

_logger = logging.getLogger("dask.api.app")

# FastAPI documents a 422 on every route that has a body or a typed parameter.
# This service never returns one: `api-specification.md` §7.4 normalizes
# validation failures onto 400 INVALID_REQUEST. Leaving the entry in would
# publish a status the service cannot produce, which is a generated contract
# contradicting the written one.
_FRAMEWORK_VALIDATION_STATUS = "422"


def _install_openapi(app: FastAPI) -> None:
    def openapi() -> dict:
        if app.openapi_schema is None:
            schema = get_openapi(
                title=app.title, version=app.version, routes=app.routes
            )
            for operations in schema.get("paths", {}).values():
                for operation in operations.values():
                    if not isinstance(operation, dict):
                        continue
                    responses = operation.get("responses", {})
                    responses.pop(_FRAMEWORK_VALIDATION_STATUS, None)
                    for response in responses.values():
                        if isinstance(response, dict):
                            response.setdefault("headers", {})[
                                REQUEST_ID_HEADER
                            ] = {
                                "description": "Server-generated request correlation id.",
                                "schema": {"type": "string"},
                            }
            app.openapi_schema = schema
        return app.openapi_schema

    app.openapi = openapi


def create_app(
    settings: Settings | None = None,
    *,
    conversations: ConversationService | None = None,
    chat: ChatUseCase | None = None,
) -> FastAPI:
    """Build the application.

    `conversations` defaults to the provisional in-process store (§42 leaves the
    Relational Database open, so no product is selected here either).

    `chat` defaults to a use case with no pipeline. UC-001 needs an `LLMPort` to
    generate, and §42 leaves the provider undecided, so the default does not pick
    one. It still validates ownership and saves the User Message before reporting
    the missing generation capability as a System Failure (§33).
    """
    resolved = settings or load_settings()
    configure_logging(level=resolved.log_level, fmt=resolved.log_format)

    app = FastAPI(title=resolved.app_name, version="0.1.0")
    app.state.settings = resolved
    conversation_service = (
        build_conversation_service() if conversations is None else conversations
    )
    app.state.conversations = conversation_service
    app.state.chat = (
        build_chat_use_case(conversation_service, None) if chat is None else chat
    )
    app.add_middleware(RequestCorrelationMiddleware)
    install_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(v1_router)
    _install_openapi(app)

    _logger.info(
        "application created",
        extra={
            "app_name": resolved.app_name,
            "environment": resolved.environment,
            # NFR-O02: an operator should not have to send a request to find out
            # that this process cannot generate answers.
            "generation_configured": app.state.chat.generation_configured,
        },
    )
    return app
