"""RerankerPort — Phase 2 contract (M4-1).

A reranker is a model behind a provider, like embedding, so it is a port with an
infrastructure adapter; which model is an Open Decision (PRD §13).

The port only **scores**. It receives the query text and the candidate passages
and returns one relevance score per passage, in input order. It never sees a
`chunk_id` or a source and never returns candidates, so an adapter cannot drop,
duplicate or substitute evidence: ordering, tie-breaking and truncation stay in
`RetrievalService`, where §24 traceability is held. Swapping a cross-encoder for
an LLM judge or a remote API changes the adapter only.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

__all__ = ["RerankerPort"]


@runtime_checkable
class RerankerPort(Protocol):
    def score(self, query: str, passages: Sequence[str]) -> Sequence[float]:
        """One relevance score per passage, aligned with `passages`; higher is better."""
        ...
