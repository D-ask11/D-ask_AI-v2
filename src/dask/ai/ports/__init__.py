"""Phase 1 ports — §18.

    EmbeddingPort  SearchPort  SearchIndexPort  LLMPort

Phase 2 contracts (M4-1; the sparse write side and its BM25 adapter, M4-2):

    HybridReadPort  SparseSearchIndexPort  RerankerPort (no adapter yet)

Ports are the abstract contracts; concrete adapters live in
`dask.infrastructure` and depend inward on these definitions (§20 Dependency
Inversion, Invariant 15). Apart from the embedding model that ADR-001 accepted,
every infrastructure technology behind them is still an Open Decision (§42), so
the other adapters that exist are provisional baselines rather than adoptions.
"""

from dask.ai.ports.embedding import EmbeddingPort, Vector
from dask.ai.ports.llm import LLMPort
from dask.ai.ports.rerank import RerankerPort
from dask.ai.ports.search import (
    ChunkRef,
    HybridLegResults,
    HybridReadPort,
    SearchIndexPort,
    SearchPort,
    SparseSearchIndexPort,
)

__all__ = [
    "ChunkRef",
    "EmbeddingPort",
    "HybridLegResults",
    "HybridReadPort",
    "LLMPort",
    "RerankerPort",
    "SearchIndexPort",
    "SearchPort",
    "SparseSearchIndexPort",
    "Vector",
]
