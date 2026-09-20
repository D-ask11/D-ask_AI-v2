"""Composition Root — §17.

§17 assembles configuration into adapters here rather than trusting a written
rule: indexing and retrieval must end up on a compatible retrieval
representation space, and this is where that is guaranteed.

`wiring.build_stack` assembles the M2-3 indexing and retrieval halves around a
single embedding adapter and a single index, so the two cannot be configured
onto different representation spaces. The adapters it builds are provisional
service baselines, not technology adoptions (§42 stays open).

`wiring` is not re-exported here: importing it pulls in `dask.infrastructure`,
and `Settings` must stay importable by a process that has no adapter at all.
"""

from dask.composition_root.config import (
    DEFAULT_EMBEDDING_CANDIDATE_ID,
    DEFAULT_PARSE_TIMEOUT_SECONDS,
    DEFAULT_RETRIEVAL_TOP_K,
    ENV_PREFIX,
    Settings,
    load_settings,
)

__all__ = [
    "DEFAULT_EMBEDDING_CANDIDATE_ID",
    "DEFAULT_PARSE_TIMEOUT_SECONDS",
    "DEFAULT_RETRIEVAL_TOP_K",
    "ENV_PREFIX",
    "Settings",
    "load_settings",
]
