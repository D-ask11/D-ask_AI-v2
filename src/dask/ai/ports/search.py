"""SearchPort and SearchIndexPort — §18.

§18 keeps read and write apart because the user and the reason to change differ:

    SearchPort       검색(Read)     — used by AI Retrieval
    SearchIndexPort  Indexing(Write) — used by Knowledge (§13)

No search store is selected: ADR-003 is `Proposed` and its §6 still lists
pgvector / dedicated vector DB / library / in-memory exact as open options. The
M1 `S0` baseline is a benchmark control, explicitly not a production adoption
(retrieval-benchmark-plan §5.1), so nothing about it is encoded here.

Parameterization note: §33 draws the call as `search(query)` without fixing
whether the port receives text or a vector. §15/§16 place the embedding
capability inside AI Retrieval, so the minimal form below takes an already
encoded query vector. If M2-3 finds the store should own encoding, this
signature is the thing that changes — no caller has been written against it yet.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol, runtime_checkable

from dask.ai.ports.embedding import Vector
from dask.ai.retrieval.evidence import RetrievedEvidence

__all__ = ["ChunkRef", "SearchIndexPort", "SearchPort"]


@runtime_checkable
class ChunkRef(Protocol):
    """The identity a chunk must expose to be indexable.

    These three are exactly what FR-C01 source traceability and §23 already
    require of any searchable chunk. Knowledge's full Chunk model is defined
    when the indexing pipeline lands (M2-3); this port needs only the identity.
    """

    @property
    def chunk_id(self) -> str: ...

    @property
    def document_id(self) -> str: ...

    @property
    def content(self) -> str: ...


@runtime_checkable
class SearchPort(Protocol):
    def search(self, query_vector: Vector, *, top_k: int) -> Sequence[RetrievedEvidence]:
        """Return at most `top_k` evidence items, best first (F-006)."""
        ...


@runtime_checkable
class SearchIndexPort(Protocol):
    def index(
        self,
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        """Index chunks with their vectors and metadata (§35 UC-003)."""
        ...
