"""EmbeddingPort — §16 / §18.

§16 names `embed_documents(...)` and `embed_query(...)` as the port shape. The
Representation Invariant (also Invariant 12) is that document indexing and query
retrieval must share a *compatible retrieval representation space*; §17 makes
the Composition Root responsible for assembling that, not this protocol.

This port fixes no embedding model, provider, dimension or normalization.
ADR-001 selects the Phase 1 model, but that choice lives in the adapter
configuration assembled by the Composition Root, not in this protocol.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, TypeAlias, runtime_checkable

__all__ = ["EmbeddingPort", "Vector"]

Vector: TypeAlias = Sequence[float]


@runtime_checkable
class EmbeddingPort(Protocol):
    def embed_documents(self, texts: Sequence[str]) -> Sequence[Vector]:
        """Encode document-side texts. Ordering matches the input sequence."""
        ...

    def embed_query(self, text: str) -> Vector:
        """Encode one query into the same compatible space (§16)."""
        ...
