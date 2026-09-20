"""Adapter assembly — §17 Composition Root.

§17 puts the Representation Invariant's enforcement here: indexing and
retrieval must end up on a *compatible retrieval representation space*, and
that is guaranteed by construction rather than by a written rule. `build_stack`
below does exactly that — one embedding adapter and one index instance are
shared by the indexing service and the retrieval service, so there is no way to
configure the two halves onto different spaces.

Everything assembled here is a provisional service baseline
(retrieval-benchmark-plan §5.1); see `dask.infrastructure`.

Import discipline: `torch` and `transformers` are imported only inside
`build_embedding`, so importing this module — or starting the API — costs
nothing and needs no ML runtime. A process that never indexes or retrieves
never loads a model.
"""

from __future__ import annotations

from dataclasses import dataclass

from dask.ai.ports.embedding import EmbeddingPort
from dask.ai.retrieval.service import RetrievalService
from dask.composition_root.config import Settings
from dask.infrastructure.embedding.frozen_candidate import (
    FROZEN_CANDIDATES,
    FrozenEmbeddingCandidate,
)
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.indexing import DocumentIndexingService

__all__ = ["RetrievalStack", "build_parser", "build_stack", "select_candidate"]


@dataclass(frozen=True, slots=True)
class RetrievalStack:
    """The indexing and retrieval halves sharing one representation space."""

    indexing: DocumentIndexingService
    retrieval: RetrievalService
    search_index: InMemoryExactSearchIndex
    candidate: FrozenEmbeddingCandidate


def select_candidate(settings: Settings) -> FrozenEmbeddingCandidate:
    """Resolve the configured embedding candidate, failing at startup."""
    candidate = FROZEN_CANDIDATES.get(settings.embedding_candidate_id)
    if candidate is None:
        raise ValueError(
            f"unknown embedding candidate {settings.embedding_candidate_id!r}; "
            f"known: {sorted(FROZEN_CANDIDATES)}"
        )
    return candidate


def build_parser(settings: Settings) -> P0CompatibleParser:
    return P0CompatibleParser(
        pdftotext=settings.pdftotext_path,
        hwp_python=settings.hwp_python_path,
        timeout_seconds=settings.parse_timeout_seconds,
    )


def build_embedding(settings: Settings) -> EmbeddingPort:
    """Load the configured embedding adapter. Imports the ML runtime lazily."""
    from dask.infrastructure.embedding.transformers_adapter import TransformersEmbeddingAdapter

    return TransformersEmbeddingAdapter.load(
        select_candidate(settings),
        device=settings.embedding_device,
        cache_dir=settings.embedding_cache_dir,
        local_files_only=settings.embedding_local_files_only,
    )


def build_stack(
    settings: Settings,
    *,
    embedding: EmbeddingPort | None = None,
    search_index: InMemoryExactSearchIndex | None = None,
) -> RetrievalStack:
    """Assemble the M2-3 document-indexing and dense-retrieval path.

    `embedding` and `search_index` are injectable so a test — or a future
    worker that already holds a loaded model — can supply them; left out, they
    are built from `settings`.

    The returned index is **not ready**: `build_stack` assembles adapters, it
    does not load a corpus, and only the caller that finishes loading can say
    that searching is meaningful. Call `stack.search_index.mark_ready()` when
    it is.
    """
    candidate = select_candidate(settings)
    encoder = build_embedding(settings) if embedding is None else embedding
    index = InMemoryExactSearchIndex() if search_index is None else search_index
    return RetrievalStack(
        indexing=DocumentIndexingService(
            parser=build_parser(settings),
            embedding=encoder,
            search_index=index,
        ),
        retrieval=RetrievalService(
            embedding=encoder,
            search=index,
            default_top_k=settings.retrieval_top_k,
        ),
        search_index=index,
        candidate=candidate,
    )
