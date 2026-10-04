"""Composition Root — §17.

§17 assembles configuration into adapters here rather than trusting a written
rule: indexing and retrieval must end up on a compatible retrieval
representation space, and this is where that is guaranteed.

`wiring.build_stack` assembles the indexing and retrieval halves around a single
embedding adapter and a single index, so the two cannot be configured onto
different representation spaces, and composes them with the evidence-sufficiency
policy and generation into the AI pipeline. The adapters it builds are
provisional service baselines, not technology adoptions (§42 stays open).

`wiring` is not re-exported here: importing it pulls in `dask.infrastructure`,
and `Settings` must stay importable by a process that has no adapter at all.
"""

from dask.composition_root.config import (
    DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES,
    DEFAULT_EMBEDDING_CANDIDATE_ID,
    DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES,
    DEFAULT_GENERATION_MAX_OUTPUT_TOKENS,
    DEFAULT_GENERATION_TIMEOUT_SECONDS,
    DEFAULT_PARSE_TIMEOUT_SECONDS,
    DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS,
    DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS,
    DEFAULT_RETRIEVAL_TOP_K,
    ENV_PREFIX,
    Settings,
    load_settings,
    validate_admin_bearer_secret,
)

__all__ = [
    "DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES",
    "DEFAULT_EMBEDDING_CANDIDATE_ID",
    "DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES",
    "DEFAULT_GENERATION_MAX_OUTPUT_TOKENS",
    "DEFAULT_GENERATION_TIMEOUT_SECONDS",
    "DEFAULT_PARSE_TIMEOUT_SECONDS",
    "DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS",
    "DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS",
    "DEFAULT_RETRIEVAL_TOP_K",
    "ENV_PREFIX",
    "Settings",
    "load_settings",
    "validate_admin_bearer_secret",
]
