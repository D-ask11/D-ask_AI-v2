"""FastAPI application factory — the process entry point.

Run with:

    uv run uvicorn --factory dask.api.app:create_app          # no provider
    uv run uvicorn --factory dask.api.app:create_openai_app   # OpenAI generation

`create_app` is the default composition and selects no LLM provider (§42), so
its `POST /api/v1/chat` reports a System Failure. A deployment that wants
answers says which provider it runs by starting the provider-named factory —
the choice stays legible at the entry point instead of hiding in a setting
(service baseline §2.5).

This is the outermost layer (§3, §36). It wires settings, logging, the request
correlation middleware, the optional CORS policy, the §31 exception mapping and
the routers. It assembles nothing itself: adapters and use cases come from the
Composition Root (§17), so that "what this deployment runs" stays answerable in
one place rather than being split between a factory and a wiring module.

Two surfaces are exposed and they are deliberately not siblings:

    /health     operational liveness, outside any version prefix
    /api/v1     the external product contract (`api-specification.md`)

A message list, document listing/deletion and pagination do not exist —
`api-specification.md` §4 states the route set, and absence there is a contract,
not a backlog item. The Document API is served by
both factories, but only the runtime one can index: `create_app` loads no
embedding model, so its registrations report a System Failure.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.openapi.docs import (
    get_redoc_html,
    get_swagger_ui_html,
    get_swagger_ui_oauth2_redirect_html,
)
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from starlette.middleware.cors import CORSMiddleware

from dask.api.errors import install_exception_handlers
from dask.api.access import PublicAccessMiddleware
from dask.api.health import router as health_router
from dask.api.middleware import REQUEST_ID_HEADER, RequestCorrelationMiddleware
from dask.api.serving import GatedFastAPI, ServingGateMiddleware
from dask.api.v1.router import OWNER_ID_HEADER
from dask.api.v1.router import router as v1_router
from dask.application.chat import ChatUseCase
from dask.application.documents import DocumentUseCase
from dask.composition_root import Settings, load_settings
from dask.composition_root.serving_gate import ServingGate
from dask.composition_root.wiring import (
    build_chat_runtime,
    build_chat_use_case,
    build_conversation_store,
    build_document_registry,
    build_document_use_case,
    build_openai_llm,
    require_budget_guard_for_serving,
    require_assemblable_retrieval_mode,
)
from dask.conversation.service import ConversationService
from dask.log import configure_logging
from dask.observability import init_sentry, report_startup_failure

__all__ = ["create_app", "create_openai_app"]

_logger = logging.getLogger("dask.api.app")

# FastAPI documents a 422 on every route that has a body or a typed parameter.
# This service never returns one: `api-specification.md` §7.4 normalizes
# validation failures onto 400 INVALID_REQUEST. Leaving the entry in would
# publish a status the service cannot produce, which is a generated contract
# contradicting the written one.
_FRAMEWORK_VALIDATION_STATUS = "422"


# The CORS policy (m2-service-baseline §2.14). The allowed origins are
# deployment configuration; everything else is fixed here and is exactly what the
# route set and its headers need (`api-specification.md` §3, §4):
#   methods   GET / POST / DELETE — every method a route answers; OPTIONS is the
#             preflight itself and needs no listing.
#   headers   the only two request headers the contract defines. Starlette always
#             adds the CORS-safelisted ones; Content-Type is named anyway because
#             `application/json` is what makes a POST preflight in the first place.
#   expose    X-Request-ID and Retry-After, so browser code can correlate every
#             response and honor the public rate-limit backoff.
#   credentials off — there are no cookies or authentication, and X-Owner-Id is
#             an ordinary header, not a credential.
_CORS_ALLOW_METHODS = ("GET", "POST", "DELETE")
_CORS_ALLOW_HEADERS = ("Content-Type", OWNER_ID_HEADER)
_CORS_EXPOSE_HEADERS = (REQUEST_ID_HEADER, "Retry-After")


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
            schema.setdefault("components", {}).setdefault("securitySchemes", {})[
                "AdminBearer"
            ] = {"type": "http", "scheme": "bearer"}
            for path, method in (
                ("/api/v1/documents", "post"),
                ("/api/v1/documents/{document_id}", "get"),
            ):
                operation = schema.get("paths", {}).get(path, {}).get(method)
                if isinstance(operation, dict):
                    operation["security"] = [{"AdminBearer": []}]
            app.openapi_schema = schema
        return app.openapi_schema

    app.openapi = openapi


def _install_protected_docs(app: FastAPI) -> None:
    @app.get("/openapi.json", include_in_schema=False)
    async def openapi_json() -> JSONResponse:
        return JSONResponse(app.openapi())

    @app.get("/docs", include_in_schema=False)
    async def swagger_ui():
        return get_swagger_ui_html(
            openapi_url="/openapi.json",
            title=f"{app.title} - Swagger UI",
            oauth2_redirect_url="/docs/oauth2-redirect",
        )

    @app.get("/docs/oauth2-redirect", include_in_schema=False)
    async def swagger_ui_redirect():
        return get_swagger_ui_oauth2_redirect_html()

    @app.get("/redoc", include_in_schema=False)
    async def redoc():
        return get_redoc_html(openapi_url="/openapi.json", title=f"{app.title} - ReDoc")


def create_app(
    settings: Settings | None = None,
    *,
    conversations: ConversationService | None = None,
    chat: ChatUseCase | None = None,
    documents: DocumentUseCase | None = None,
    on_shutdown: Sequence[Callable[[], None]] = (),
    serving_gate: ServingGate | None = None,
) -> FastAPI:
    """Build the application.

    `conversations` defaults to the store `settings.conversation_store` selects
    (ADR-016): the in-process store unless PostgreSQL was explicitly chosen, in
    which case the database must be reachable and migrated or this raises and the
    process does not start. The engine such a store owns is disposed when the
    application shuts down. A caller that injects `conversations` owns its
    lifetime; `on_shutdown` is how it hands this application further callbacks to
    run at shutdown (`create_openai_app` passes the runtime's), and `serving_gate`
    the gate of the store it built (ADR-017). With a PostgreSQL store the gate is
    what lets the single-instance lock monitor stop the application from taking
    requests; the store this factory builds itself supplies its own.

    `chat` defaults to a use case with no pipeline. UC-001 needs an `LLMPort` to
    generate, and §42 leaves the provider undecided, so the default does not pick
    one. It still validates ownership and saves the User Message before reporting
    the missing generation capability as a System Failure (§33).

    `documents` defaults to a use case with no indexing capability, for the same
    reason: indexing needs an embedding model and the default composition loads
    none. Lookups answer from an empty registry; registrations are a System
    Failure.

    Error reporting (`DASK_SENTRY_DSN`, ADR-018) is started as soon as the
    settings are read, so an exception that stops the assembly below is reported
    before it propagates. A failure in `load_settings` itself happens earlier and
    cannot be reported: the DSN is one of the settings.
    """
    resolved = settings or load_settings()
    configure_logging(
        level=resolved.log_level,
        fmt=resolved.log_format,
        latency_enabled=resolved.latency_log_enabled,
        usage_enabled=resolved.usage_log_enabled,
    )
    init_sentry(resolved)
    with report_startup_failure():
        return _assemble_app(
            resolved,
            conversations=conversations,
            chat=chat,
            documents=documents,
            on_shutdown=on_shutdown,
            serving_gate=serving_gate,
        )


def _assemble_app(
    resolved: Settings,
    *,
    conversations: ConversationService | None,
    chat: ChatUseCase | None,
    documents: DocumentUseCase | None,
    on_shutdown: Sequence[Callable[[], None]],
    serving_gate: ServingGate | None,
) -> FastAPI:
    # The default composition assembles no retrieval, so the mode would
    # otherwise go unchecked here and an impossible one would start "healthy".
    require_assemblable_retrieval_mode(resolved)

    shutdown_callbacks: list[Callable[[], None]] = list(on_shutdown)
    if conversations is None:
        store = build_conversation_store(resolved)
        conversation_service = store.service
        shutdown_callbacks.append(store.close)
        conversation_backend = store.backend
        serving_gate = store.gate
    else:
        conversation_service = conversations
        conversation_backend = "injected"

    try:
        @asynccontextmanager
        async def lifespan(_: FastAPI) -> AsyncIterator[None]:
            try:
                yield
            finally:
                # Last built, first released. One failing callback must not keep the
                # others (the engine's pooled connections) from being released, and
                # nothing it raises is logged beyond its class: it may carry a URL.
                for callback in reversed(shutdown_callbacks):
                    try:
                        callback()
                    except Exception as exc:
                        _logger.error(
                            "shutdown callback failed", extra={"error_type": type(exc).__name__}
                        )

        app = GatedFastAPI(
            title=resolved.app_name,
            version="0.1.0",
            docs_url=None,
            redoc_url=None,
            openapi_url=None,
            lifespan=lifespan,
        )
        app.serving_gate = serving_gate
        app.state.settings = resolved
        app.state.conversations = conversation_service
        app.state.chat = (
            build_chat_use_case(conversation_service, None, settings=resolved)
            if chat is None
            else chat
        )
        app.state.documents = (
            build_document_use_case(build_document_registry(), None)
            if documents is None
            else documents
        )
        # Unset origins mean no middleware at all, not a permissive one: same-origin
        # only, identical to the application before CORS existed (fail-closed).
        app.add_middleware(PublicAccessMiddleware, settings=resolved)
        if resolved.cors_allow_origins:
            # Added before the correlation middleware, so it sits *inside* it (the
            # last one added is outermost). A preflight is answered here and still
            # passes back out through correlation, so it carries an X-Request-ID
            # and is logged like any other request (NFR-O01).
            app.add_middleware(
                CORSMiddleware,
                allow_origins=list(resolved.cors_allow_origins),
                allow_methods=list(_CORS_ALLOW_METHODS),
                allow_headers=list(_CORS_ALLOW_HEADERS),
                expose_headers=list(_CORS_EXPOSE_HEADERS),
                allow_credentials=False,
            )
        if serving_gate is not None:
            # Inside correlation, so a refused request still carries a request id and is
            # logged like any other; outside CORS and access control, so nothing is
            # evaluated for a process that must no longer serve (ADR-017).
            app.add_middleware(ServingGateMiddleware, gate=serving_gate)
        app.add_middleware(
            RequestCorrelationMiddleware,
            latency_enabled=resolved.latency_log_enabled,
        )
        install_exception_handlers(app)
        app.include_router(health_router)
        app.include_router(v1_router)
        _install_openapi(app)
        _install_protected_docs(app)

        _logger.info(
            "application created",
            extra={
                "app_name": resolved.app_name,
                "environment": resolved.environment,
                # NFR-O02: an operator should not have to send a request to find out
                # that this process cannot generate answers.
                "generation_configured": app.state.chat.generation_configured,
                "document_indexing_configured": app.state.documents.registration_configured,
                "cors_allow_origins": list(resolved.cors_allow_origins),
                # "memory", "postgres", or "injected" (the caller supplied the service,
                # so this factory cannot say what backs it).
                "conversation_store": conversation_backend,
                "serving_gate": serving_gate is not None,
            },
        )
        return app
    except BaseException:
        # Nothing is serving yet, so nothing else will release the store this
        # factory built: do it here rather than leave pooled connections open.
        for callback in reversed(shutdown_callbacks):
            try:
                callback()
            except Exception as exc:
                _logger.error(
                    "shutdown callback failed", extra={"error_type": type(exc).__name__}
                )
        raise


def create_openai_app(settings: Settings | None = None) -> FastAPI:
    """The application with generation through the OpenAI adapter.

    Named after its provider for the reason `build_openai_llm` is: running this
    factory is the deployment choosing OpenAI, and nothing else in the code base
    makes that choice. `DASK_GENERATION_MODEL` is still required and has no
    default; `OPENAI_API_KEY` is read by the SDK from the environment.

    Everything expensive happens here, once, before the first request: the
    provider client is built first (a missing model or credential fails in
    milliseconds), then the embedding model is loaded and the corpus named by
    `DASK_CORPUS_MANIFEST_PATH` is indexed through the production path. Any of
    those failing stops start-up — the process never serves `/chat` over a
    half-loaded index.
    """
    resolved = settings or load_settings()
    # Configured before the load so bootstrap failures and counts are logged in
    # the deployment's format; `create_app` configures it again, idempotently.
    configure_logging(
        level=resolved.log_level,
        fmt=resolved.log_format,
        latency_enabled=resolved.latency_log_enabled,
        usage_enabled=resolved.usage_log_enabled,
    )
    # Started here too, because the corpus load and the model load below run
    # before `create_app` and are where start-up most often fails (ADR-018).
    init_sentry(resolved)
    with report_startup_failure():
        return _create_openai_app(resolved)


def _create_openai_app(resolved: Settings) -> FastAPI:
    # Before the provider client, the database or any model: a production process that talks to a provider
    # without the monthly budget guard does not start (ADR-023 P-1).
    require_budget_guard_for_serving(resolved)
    runtime = build_chat_runtime(resolved, llm=build_openai_llm(resolved))
    _logger.info(
        "chat runtime assembled",
        extra={
            "generation_provider": "openai",
            "generation_model": resolved.generation_model,
            # ADR-023: the configured mode (the guard derives its state from the database), never a number.
            "budget_guard_mode": resolved.budget_guard_mode,
            "embedding_candidate_id": runtime.stack.candidate.candidate_id,
            "retrieval_mode": runtime.stack.retrieval.mode.value,
            "search_index_ready": runtime.stack.search_index.is_ready,
            # Which Conversation store this process runs on (ADR-016). Never the URL.
            "conversation_store": runtime.conversation_backend,
            # Corpus package size vs what reached the index. They differ when the
            # active-only policy (ADR-009) left superseded documents out or the
            # serving policy (ADR-011) excluded documents, and those two sets can
            # overlap, so `indexed` is not `corpus - superseded - excluded`. All of
            # it comes from the runtime, which took it from the loaded corpus.
            "corpus_document_count": runtime.corpus_document_count,
            "indexed_document_count": len(runtime.indexed),
            "superseded_document_count": runtime.superseded_document_count,
            "excluded_document_count": runtime.excluded_document_count,
            "corpus_active_only": resolved.corpus_active_only,
            # ADR-014 addendum A: whether the evidence screens ran in this process.
            "evidence_screens_enabled": resolved.evidence_screens_enabled,
            # ADR-011 §3.11: which policy ran. Hashes and a count, nothing else.
            "corpus_exclusions_required": resolved.corpus_exclusions_required,
            "corpus_serving_policy_sha256": runtime.serving_policy.declaration_sha256,
            "corpus_exclusions_sha256": runtime.serving_policy.exclusions_sha256,
            "corpus_exclusions_entries": runtime.serving_policy.entries,
            "corpus_serving_policy_pinned": runtime.serving_policy.pinned,
        },
    )
    try:
        return create_app(
            resolved,
            conversations=runtime.conversations,
            chat=runtime.chat,
            documents=runtime.documents,
            # The runtime built the store, so the application's shutdown releases it.
            on_shutdown=(runtime.close,),
            serving_gate=runtime.serving_gate,
        )
    except BaseException:
        runtime.close()
        raise
