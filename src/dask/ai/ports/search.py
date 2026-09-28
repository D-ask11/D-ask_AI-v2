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

Phase 2 (M4-1): `SearchPort` stays the **dense** read port, unchanged — the
Phase 1 control. A hybrid request reads through `HybridReadPort` instead: one
call, both legs, **one publication generation**. Two independent leg reads would
each see whatever generation was current when they ran, and a publication
between them would fuse two different corpora — a document present in only one
leg's generation is indistinguishable from a genuine one-leg hit, so no
downstream check could catch it. The port therefore owns only consistency;
fusion, representative selection and reranking stay in `RetrievalService`.

The sparse leg takes the query *text* (BM25), the dense leg the vector —
separate arguments, not a text-or-vector union. Legs return
`RetrievalCandidate`s, never evidence: `evidence_id` is assigned once, after
fusion.

Sparse write side (M4-2): `SparseSearchIndexPort` takes the same `ChunkRef`s and
metadata `SearchIndexPort` takes, minus vectors — so both indexes are built from
one `PreparedDocument` and hold the same P0/C0 chunks. How text becomes terms
(tokenizer, scoring function, library) is the adapter's and never crosses this
port. In a hybrid composition the two indexes and the document registry are
published together in one `PublicationCell` transaction, not through two
`index` calls.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from dask.ai.ports.embedding import Vector
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import RetrievedEvidence

__all__ = [
    "ChunkRef",
    "HybridLegResults",
    "HybridReadPort",
    "SearchIndexPort",
    "SearchPort",
    "SparseSearchIndexPort",
]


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


@dataclass(frozen=True, slots=True)
class HybridLegResults:
    """Both legs of one hybrid request, read from one publication generation.

    Each leg is a **document ranking**, best first, with the Phase 1 dense
    semantics (`dask.ai.retrieval.fusion`, ranking unit):

        document_score(d) = max(chunk_score(c) for c in chunks of d)
        one candidate per document: the chunk that produced the maximum,
            exact tie → smallest chunk_id
        order by document_score descending, then document_id ascending
    """

    dense: tuple[RetrievalCandidate, ...]
    sparse: tuple[RetrievalCandidate, ...]


@runtime_checkable
class HybridReadPort(Protocol):
    def read(
        self, query_vector: Vector, query_text: str, *, top_k: int
    ) -> HybridLegResults:
        """At most `top_k` documents per leg, both legs from one generation.

        Retrieval only: no fusion, no reranking, no `evidence_id`.
        """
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


@runtime_checkable
class SparseSearchIndexPort(Protocol):
    def index(
        self,
        chunks: Sequence[ChunkRef],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        """Index chunks by their text with their traceability metadata (M4-2).

        The chunks and metadata are exactly those given to `SearchIndexPort`:
        a sparse index never re-parses or re-chunks.
        """
        ...
