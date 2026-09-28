"""One-generation hybrid read — `HybridReadPort` over a `PublicationCell` (M4-1).

A hybrid request reads two indexes. If each leg read its own index's current
generation, a publication landing between the two reads would give the request
the dense ranking of generation N and the sparse ranking of N+1, and fusion
would silently combine two different corpora.

So the two indexes must live in **one** `PublicationCell` (they are published
together anyway, with the document registry — service baseline §2.11), and a
request reads `PublicationCell.current` **once**. Generations are immutable
mappings, so every leg scored against that one mapping sees the same corpus
however many publications complete meanwhile. Nothing is locked: readers never
lock the cell, as before.

Readiness is one flag on that same cell (M4-3), read once before the
generation. Neither leg can be ready while the other is not.

Scope: consistency only. The reader runs each leg's own ranking and returns
both as candidates. It does not fuse, rerank, pick representatives across legs
or assign `evidence_id` — those are AI Retrieval decisions
(`dask.ai.retrieval.service`).

The dense leg is the S0-compatible index, unchanged. The sparse leg is anything
that satisfies `GenerationTextIndex`; in the service that is the BM25 index
(`dask.infrastructure.search.bm25`, M4-2), built with `InMemoryBm25Index.coupled_to`
on the dense index's cell.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from dask.ai.ports.embedding import Vector
from dask.ai.ports.search import HybridLegResults
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.publication import Generations, PublicationCell
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

__all__ = ["GenerationTextIndex", "PublicationHybridReader"]


class GenerationTextIndex(Protocol):
    """A text (sparse) index that ranks against a given generation of its cell."""

    @property
    def publication(self) -> PublicationCell: ...

    def search_generation(
        self, generations: Generations, query_text: str, *, top_k: int
    ) -> Sequence[RetrievalCandidate]: ...


class PublicationHybridReader:
    """`HybridReadPort`: both legs scored against one read of one cell."""

    def __init__(self, dense: InMemoryExactSearchIndex, sparse: GenerationTextIndex) -> None:
        if sparse.publication is not dense.publication:
            # Two cells publish at two moments; no single read covers both.
            raise ValueError(
                "the dense and sparse indexes must share one publication cell "
                "for a hybrid read to see one generation"
            )
        self._dense = dense
        self._sparse = sparse

    def read(self, query_vector: Vector, query_text: str, *, top_k: int) -> HybridLegResults:
        publication = self._dense.publication
        # Readiness first, then the generation. Both legs share the cell's one
        # flag (M4-3), and a loader publishes before it marks ready, so a read
        # that passes here scores the loaded corpus on both legs.
        if not publication.ready:
            raise SystemFailure(
                FailedComponent.SEARCH_STORE,
                "the hybrid indexes have not been marked ready; "
                "documents must be indexed and mark_ready() called after start-up",
            )
        generations = publication.current  # the request's one read
        dense = self._dense.search_generation(generations, query_vector, top_k=top_k)
        sparse = self._sparse.search_generation(generations, query_text, top_k=top_k)
        return HybridLegResults(
            # The S0 index numbers its results; that id is not this request's
            # evidence id, so it is dropped here and assigned after fusion.
            dense=tuple(RetrievalCandidate.from_evidence(item) for item in dense),
            sparse=tuple(sparse),
        )
