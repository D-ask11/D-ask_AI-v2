"""In-memory BM25 sparse index — M4-2, Phase 2 sparse leg.

Implements `SparseSearchIndexPort` (write) and the generation read
`PublicationHybridReader` needs (`GenerationTextIndex`). Like the S0-compatible
index it is an in-process null-hypothesis store, not an ADR-003 decision.

Implementation: in-house, standard library only. The M4-2 comparison is
recorded in `docs/m2-service-baseline.md` §2.12. In short: `rank_bm25` floors
negative IDF at a corpus-average epsilon and breaks ties by `argsort` order;
`bm25s` scores in float32 and its default tokenizer drops one-character tokens.
The scoring function fits in a few lines, and owning it keeps every term of the
formula, the float64 arithmetic and the tie rules fixed here.

Scoring (per chunk, the C0 chunk is the BM25 "document"):

    idf(t)      = ln(1 + (N − df(t) + 0.5) / (df(t) + 0.5))       never negative
    score(q, c) = Σ_{t ∈ distinct terms of q}
                    idf(t) · tf(t,c)·(k1+1) / (tf(t,c) + k1·(1 − b + b·|c|/avgdl))
    k1 = 1.2, b = 0.75

    N, df, avgdl  over every chunk of the generation being read
    |c|           token count of the chunk (`tokenizer.tokenize`)

Each query term counts once, terms are summed in sorted order and everything is
float64, so a score depends only on the generation and the query text. k1 and b
are the common Lucene defaults. They are provisional, like the tokenizer: their
values belong to the Phase 2 benchmark (§22.1), and `SCORING_ID` names the
combination a run measured.

Ranking. The Phase 2 contract (`dask.ai.ports.search.HybridLegResults`) uses the
dense semantics, applied to BM25 chunk scores:

    document_score(d) = max(chunk_score(c) for c in chunks of d)
    representative    = the chunk that produced the maximum,
                        exact tie → smallest chunk_id
    order             = document_score descending, then document_id ascending

A chunk scores above zero only if it shares a term with the query. A document
whose best chunk scores zero is not a match and is **not returned**, so the
leg can hold fewer than `top_k` documents, and a query with no terms returns
nothing. The dense leg differs: cosine is defined for every chunk, so it ranks
every document.

Publication. Built standalone, the index owns a private `PublicationCell`.
`coupled_to(dense)` joins the dense index's cell instead. That cell then holds
the registry, the dense index and this index, which are published in one
transaction or not at all. The coupling invariant, which the cell checks on
every candidate generation, requires this index to hold exactly the dense
index's chunks with identical traceability. So a write that updates one index
without the other is refused whoever builds it: the publisher, a bootstrap, or
a hand-built transaction.

Readiness and repeat registration follow the S0-compatible index: not ready
until `mark_ready()`, and re-indexing a known `document_id` is refused
(NFR-D02). Readiness is the cell's flag (M4-3), so a coupled pair becomes ready
in one step and never reports split readiness.

Postings are rebuilt from stored term counts on each publication, O(total
tokens), which is fine at pilot scale. The index lives in the process, like the
dense one.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from dask.ai.ports.search import ChunkRef
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import SourceLocation, SourceRef
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.publication import (
    Generations,
    PartialPublicationError,
    PublicationCell,
)
from dask.infrastructure.search.in_memory_exact import (
    InMemoryExactSearchIndex,
    published_chunks,
)
from dask.infrastructure.search.tokenizer import TOKENIZER_ID, tokenize

__all__ = ["BM25_B", "BM25_K1", "SCORING_ID", "InMemoryBm25Index", "coupled_sparse_index"]

BM25_K1 = 1.2
BM25_B = 0.75
SCORING_ID = f"bm25-lucene-idf-k1={BM25_K1}-b={BM25_B}+{TOKENIZER_ID}"

# This store's key in its `PublicationCell`.
_GENERATION_KEY = "sparse_index"


@dataclass(frozen=True, slots=True)
class _Entry:
    chunk_id: str
    document_id: str
    content: str
    source: SourceRef
    source_location: SourceLocation
    # (term, count) sorted by term; the chunk's length is their sum.
    terms: tuple[tuple[str, int], ...]
    length: int


@dataclass(frozen=True, slots=True)
class _Snapshot:
    """One generation: entries in `chunk_id` order and postings over them."""

    entries: tuple[_Entry, ...]
    # term → ((entry index, term count), …), ascending entry index
    postings: Mapping[str, tuple[tuple[int, int], ...]]
    total_length: int
    document_ids: frozenset[str]


_EMPTY = _Snapshot(entries=(), postings=MappingProxyType({}), total_length=0, document_ids=frozenset())


def _generation(generations: Generations) -> _Snapshot:
    snapshot = generations.get(_GENERATION_KEY, _EMPTY)
    assert isinstance(snapshot, _Snapshot)
    return snapshot


def _store_failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.SEARCH_STORE, message)


def _same_chunks_as_the_dense_index(generations: Generations) -> None:
    """The coupling invariant: both indexes describe the same chunks."""
    dense = published_chunks(generations)
    if dense is None:
        return  # standalone: no dense index to agree with
    sparse = tuple(
        (entry.chunk_id, entry.document_id, entry.content, entry.source, entry.source_location)
        for entry in _generation(generations).entries
    )
    if dense != sparse:
        dense_ids = {row[0] for row in dense}
        sparse_ids = {row[0] for row in sparse}
        differing = sorted(dense_ids ^ sparse_ids) or ["(same chunk_ids, different traceability)"]
        raise PartialPublicationError(
            f"dense and sparse indexes would disagree on chunks: {differing[:5]}"
        )


def coupled_sparse_index(publication: PublicationCell) -> InMemoryBm25Index | None:
    """The BM25 index attached to `publication`, if any."""
    member = publication.member(_GENERATION_KEY)
    assert member is None or isinstance(member, InMemoryBm25Index)
    return member


class InMemoryBm25Index:
    """`SparseSearchIndexPort` + a generation read, over one immutable snapshot."""

    def __init__(self, publication: PublicationCell | None = None) -> None:
        self._publication = PublicationCell() if publication is None else publication
        self._publication.attach(_GENERATION_KEY, self, _same_chunks_as_the_dense_index)

    @classmethod
    def coupled_to(cls, dense: InMemoryExactSearchIndex) -> InMemoryBm25Index:
        """The BM25 index of `dense`'s cell, attaching one if there is none yet.

        This is the only way the Composition Root builds a hybrid pair, so the
        two indexes always share one cell. A composition retried on the same
        dense index gets the index the first attempt attached.
        """
        existing = coupled_sparse_index(dense.publication)
        return cls(dense.publication) if existing is None else existing

    @property
    def publication(self) -> PublicationCell:
        return self._publication

    # ------------------------------------------------------------ lifecycle

    @property
    def is_ready(self) -> bool:
        return self._publication.ready

    def mark_ready(self) -> None:
        self._publication.mark_ready()

    def __len__(self) -> int:
        return len(_generation(self._publication.current).entries)

    @property
    def document_ids(self) -> tuple[str, ...]:
        return tuple(sorted(_generation(self._publication.current).document_ids))

    # ---------------------------------------------------------------- write

    def index(
        self, chunks: Sequence[ChunkRef], metadata: Sequence[Mapping[str, object]]
    ) -> None:
        """Standalone only; a coupled cell refuses a sparse-only write."""
        self._publication.transaction(lambda current: self.stage(current, chunks, metadata))

    def stage(
        self,
        current_generations: Generations,
        chunks: Sequence[ChunkRef],
        metadata: Sequence[Mapping[str, object]],
    ) -> Generations:
        """This index's next generation, built on `current_generations`.

        Every refusal happens here, before publication. The checks are the
        dense index's: alignment, unique `chunk_id`, no repeat `document_id`,
        FR-C01 traceability.
        """
        if len(chunks) != len(metadata):
            raise _store_failure("chunks and metadata must align")
        current = _generation(current_generations)
        if not chunks:
            return {_GENERATION_KEY: current}
        known = {entry.chunk_id for entry in current.entries}
        added: list[_Entry] = []
        incoming_documents: set[str] = set()
        for chunk, entry_metadata in zip(chunks, metadata, strict=True):
            if chunk.chunk_id in known:
                raise _store_failure(f"duplicate chunk_id: {chunk.chunk_id}")
            known.add(chunk.chunk_id)
            if chunk.document_id in current.document_ids:
                raise _store_failure(f"document is already indexed: {chunk.document_id}")
            incoming_documents.add(chunk.document_id)
            source = entry_metadata.get("source")
            location = entry_metadata.get("source_location")
            if not isinstance(source, SourceRef) or not isinstance(location, SourceLocation):
                raise _store_failure(f"{chunk.chunk_id}: missing source traceability metadata")
            counts = Counter(tokenize(chunk.content))
            added.append(
                _Entry(
                    chunk_id=chunk.chunk_id,
                    document_id=chunk.document_id,
                    content=chunk.content,
                    source=source,
                    source_location=location,
                    terms=tuple(sorted(counts.items())),
                    length=sum(counts.values()),
                )
            )
        entries = tuple(sorted((*current.entries, *added), key=lambda entry: entry.chunk_id))
        postings: dict[str, list[tuple[int, int]]] = {}
        for position, entry in enumerate(entries):
            for term, count in entry.terms:
                postings.setdefault(term, []).append((position, count))
        return {
            _GENERATION_KEY: _Snapshot(
                entries=entries,
                postings=MappingProxyType({term: tuple(rows) for term, rows in postings.items()}),
                total_length=sum(entry.length for entry in entries),
                document_ids=current.document_ids | incoming_documents,
            )
        }

    # ----------------------------------------------------------------- read

    def search_generation(
        self, generations: Generations, query_text: str, *, top_k: int
    ) -> Sequence[RetrievalCandidate]:
        """At most `top_k` matching documents of `generations`, best first."""
        if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 1:
            raise _store_failure("top_k must be a positive integer")
        if not isinstance(query_text, str):
            raise _store_failure("query_text must be a str")
        if not self._publication.ready:
            raise _store_failure(
                "the sparse index has not been marked ready; "
                "documents must be indexed and mark_ready() called after start-up"
            )
        snapshot = _generation(generations)
        terms = sorted(set(tokenize(query_text)))
        if not terms or not snapshot.entries:
            return ()
        count = len(snapshot.entries)
        average_length = snapshot.total_length / count
        scores: dict[int, float] = {}
        for term in terms:
            rows = snapshot.postings.get(term)
            if not rows:
                continue
            frequency = len(rows)
            idf = math.log(1.0 + (count - frequency + 0.5) / (frequency + 0.5))
            for position, term_count in rows:
                # A posting exists only for a chunk with this term, so its
                # length and the average length are both positive.
                norm = 1.0 - BM25_B + BM25_B * snapshot.entries[position].length / average_length
                scores[position] = scores.get(position, 0.0) + idf * (
                    term_count * (BM25_K1 + 1.0) / (term_count + BM25_K1 * norm)
                )
        best: dict[str, tuple[float, _Entry]] = {}
        # Ascending position is ascending chunk_id, so the first strict maximum
        # wins a within-document tie.
        for position in sorted(scores):
            value = scores[position]
            if not math.isfinite(value):
                raise _store_failure("non-finite BM25 score")
            entry = snapshot.entries[position]
            current = best.get(entry.document_id)
            if current is None or value > current[0]:
                best[entry.document_id] = (value, entry)
        ranking = sorted(best.items(), key=lambda row: (-row[1][0], row[0]))
        return tuple(
            RetrievalCandidate(
                document_id=document_id,
                chunk_id=entry.chunk_id,
                content=entry.content,
                source=entry.source,
                source_location=entry.source_location,
                score=score,
            )
            for document_id, (score, entry) in ranking[:top_k]
        )
