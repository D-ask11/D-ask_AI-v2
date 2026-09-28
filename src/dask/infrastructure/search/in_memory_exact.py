"""S0-compatible in-memory exact search — §19 Infrastructure.

Implements `SearchIndexPort` (write) and `SearchPort` (read) over one NumPy
matrix, reproducing the observable behaviour of the M1 `S0` baseline as a
**provisional service baseline**. `S0` is explicitly a benchmark control and
not a production store adoption (ADR-003 §2.3, retrieval-benchmark-plan §5.1);
ADR-003 §7 is still undecided and lists pgvector / dedicated vector DB /
library / in-memory exact as open options. This adapter is exactly ADR-003's
option O4 — the null hypothesis — carried into the service so the M2 path can
run, not an answer to §5.

Frozen S0 configuration, as recorded in the Stage 2 run artifacts:

    implementation      NumPy in-memory
    similarity          cosine
    search              exhaustive
    dtype               float64
    normalization       row max-absolute scaling then L2
    reduction           per-query elementwise product and row sum
    aggregation         document max over all indexed chunks
    ordering            score descending; exact ties document_id Unicode
                        lexical ascending
    metadata_filtering  false

The row max-absolute scaling before L2 is not decoration: it keeps finite but
large float32 values from overflowing when squared, and it is part of the
frozen arithmetic, so it is applied here even to vectors an embedding adapter
already normalized. Input validation is S0's too — in particular the dtype
check happens on the *caller's* array, before any conversion, so a non-real
input (an object or string array) is refused here exactly as S0 refuses it
rather than being silently coerced into a number.

`max`'s domain is every indexed chunk, not a top-N chunk prefetch — there is no
separate fetch depth. Chunks are scored in `chunk_id` Unicode lexical order so
that insertion order can never influence a result.

Phase 1 scope held here: exhaustive exact cosine only. No ANN, no vector DB, no
BM25, no hybrid fusion, no reranking, and `metadata_filtering` stays false —
retrieval-benchmark-plan §3.1.1 excludes query-time metadata filters from this
baseline entirely.

Three service-level concerns S0 has no opinion about, because a benchmark run
is a single-threaded batch over a corpus that is fully present before it starts:

Readiness (§31).
    A benchmark index is populated before the first query by construction. A
    service process starts empty and its index does not survive a restart, so
    "nothing has been loaded yet" and "the corpus genuinely has no match" would
    otherwise both surface as an empty retrieval — turning an infrastructure
    state into a domain result, which §31 forbids. The index therefore starts
    **not ready** and refuses to search; `mark_ready()` is the explicit
    statement that loading finished. A ready index with zero entries is a
    normal empty retrieval. The flag is the publication cell's (M4-3): alone
    in its cell the index behaves exactly as before, and in a hybrid cell it
    shares one readiness with the BM25 index (`dask.infrastructure.publication`).

Concurrency (NFR-P03).
    Entries and vectors are held in one immutable snapshot published through a
    `PublicationCell` with a single assignment, so a concurrent reader sees
    either the whole previous generation or the whole next one, never a mix of
    new metadata with old vectors. Writers serialize inside the cell's
    transaction. The cell is private (standalone) unless the Composition Root
    couples the document registry to it; a coupled cell refuses any write that
    does not also carry the registry's generation, so `index()` on a coupled
    index fails before publishing and the only writer is the joint publisher in
    `persistence.in_memory_documents`.

Repeat registration (NFR-D02).
    Re-indexing a `document_id` that is already present is refused. NFR-D02
    requires a defined policy and Phase 1 excludes document version management,
    so this baseline *prevents* duplication rather than replacing or versioning
    it. Replacement is deferred to the ADR-003 decision.

Known limitation: the index lives in the process. Restarting the service empties
it, and documents must be re-indexed before `mark_ready()` is called again.
Persistence belongs to the ADR-003 decision and is deliberately not invented.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import numpy as np

from dask.ai.ports.embedding import Vector
from dask.ai.ports.search import ChunkRef
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.publication import Generations, PublicationCell

__all__ = ["InMemoryExactSearchIndex", "published_chunks", "published_document_ids"]

# This store's key in its `PublicationCell`.
_GENERATION_KEY = "search_index"


@dataclass(frozen=True, slots=True)
class _Entry:
    """One indexed chunk and the traceability a result has to carry back."""

    chunk_id: str
    document_id: str
    content: str
    source: SourceRef
    source_location: SourceLocation


@dataclass(frozen=True, slots=True)
class _Snapshot:
    """One consistent generation of the index.

    Entries and vectors are row-aligned and ordered by `chunk_id`. Immutable so
    that publishing a new generation is a single reference assignment.
    """

    entries: tuple[_Entry, ...]
    vectors: np.ndarray | None
    document_ids: frozenset[str]


_EMPTY = _Snapshot(entries=(), vectors=None, document_ids=frozenset())


def published_document_ids(generations: Generations) -> frozenset[str] | None:
    """The document ids in the index generation of `generations`, if it has one."""
    if _GENERATION_KEY not in generations:
        return None
    return _generation(generations).document_ids


def published_chunks(
    generations: Generations,
) -> tuple[tuple[str, str, str, SourceRef, SourceLocation], ...] | None:
    """Every chunk in the index generation of `generations`, if it has one.

    `(chunk_id, document_id, content, source, source_location)` in `chunk_id`
    order — what another index in the same cell must hold to be describing the
    same chunks (the BM25 index's coupling invariant).
    """
    if _GENERATION_KEY not in generations:
        return None
    return tuple(
        (entry.chunk_id, entry.document_id, entry.content, entry.source, entry.source_location)
        for entry in _generation(generations).entries
    )


def _generation(generations: Generations) -> _Snapshot:
    snapshot = generations.get(_GENERATION_KEY, _EMPTY)
    assert isinstance(snapshot, _Snapshot)
    return snapshot


def _store_failure(message: str) -> SystemFailure:
    """§31/§32: a search store fault is a System Failure, attributed to it."""
    return SystemFailure(FailedComponent.SEARCH_STORE, message)


def _unit_rows(values: object, label: str) -> np.ndarray:
    """S0 `_unit_rows`: max-absolute row scaling, then L2, in float64.

    `values` is inspected as the caller supplied it. Converting first would
    accept inputs S0 rejects — a string or object array would become numbers
    and be scored as if it had been a real vector.
    """
    raw = np.asarray(values)
    if raw.ndim != 2 or raw.shape[1] == 0 or raw.dtype.kind not in "fiu":
        raise _store_failure(f"{label} must be a real numeric matrix with positive dimension")
    with np.errstate(over="ignore", invalid="ignore"):
        matrix = np.array(raw, dtype=np.float64, order="C", copy=True)
    if not np.isfinite(matrix).all():
        raise _store_failure(f"{label} contains NaN/Inf or unrepresentable values")
    scale = np.max(np.abs(matrix), axis=1, keepdims=True)
    if np.any(scale == 0):
        raise _store_failure(f"{label} contains zero-norm vectors")
    scaled = matrix / scale
    return scaled / np.sqrt(np.sum(scaled * scaled, axis=1, keepdims=True))


class InMemoryExactSearchIndex:
    """`SearchIndexPort` + `SearchPort` over one exhaustively scanned matrix."""

    def __init__(self) -> None:
        self._publication = PublicationCell()
        self._publication.attach(_GENERATION_KEY, self)

    @property
    def publication(self) -> PublicationCell:
        """The cell this index publishes through, for a store that must share it."""
        return self._publication

    @property
    def _snapshot(self) -> _Snapshot:
        return _generation(self._publication.current)

    # ------------------------------------------------------------ lifecycle

    @property
    def is_ready(self) -> bool:
        return self._publication.ready

    def mark_ready(self) -> None:
        """Declare that corpus loading finished and searching may begin.

        Separate from `index()` on purpose: indexing one document does not mean
        the corpus is loaded, and an empty corpus is a legitimate ready state.
        """
        self._publication.mark_ready()

    # ------------------------------------------------------------ properties

    def __len__(self) -> int:
        return len(self._snapshot.entries)

    @property
    def document_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._snapshot.document_ids))

    @property
    def dimension(self) -> int | None:
        vectors = self._snapshot.vectors
        return None if vectors is None else int(vectors.shape[1])

    # ---------------------------------------------------------------- write

    def index(
        self,
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        """Add chunks with their vectors and traceability metadata (§35).

        Construction is deterministic: whatever order chunks arrive in, the
        stored matrix is ordered by `chunk_id`, so two processes that index the
        same documents in different orders hold the same index.

        Atomic: either the whole batch becomes visible or none of it does. A
        rejected batch leaves the previous generation exactly as it was.

        Standalone only. On an index coupled to the document registry this
        raises `PartialPublicationError` and publishes nothing: chunks there
        become visible only together with their registry entries.
        """
        self._publication.transaction(
            lambda current: self.stage(current, chunks, vectors, metadata)
        )

    def stage(
        self,
        current_generations: Generations,
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> Generations:
        """This index's next generation, built on `current_generations`.

        For use inside a `PublicationCell.transaction` of this index's cell.
        Every refusal `index()` makes happens here, so a batch that stages
        cleanly cannot fail at publication.
        """
        if not (len(chunks) == len(vectors) == len(metadata)):
            raise _store_failure("chunks, vectors and metadata must align")
        current = _generation(current_generations)
        if not chunks:
            return {_GENERATION_KEY: current}
        rows = _unit_rows(vectors, "chunks")
        if rows.shape[0] != len(chunks):
            raise _store_failure("vector row count does not match the chunk count")
        if current.vectors is not None and rows.shape[1] != current.vectors.shape[1]:
            # §16 Representation Invariant: one index is one representation
            # space. Mixing dimensions means two embedding models reached
            # the same store and every score across them is meaningless.
            raise _store_failure(
                f"vector dimension {rows.shape[1]} does not match the indexed "
                f"dimension {current.vectors.shape[1]}"
            )
        known = {entry.chunk_id for entry in current.entries}
        added: list[_Entry] = []
        incoming_documents: set[str] = set()
        for chunk, entry_metadata in zip(chunks, metadata, strict=True):
            if chunk.chunk_id in known:
                raise _store_failure(f"duplicate chunk_id: {chunk.chunk_id}")
            known.add(chunk.chunk_id)
            if chunk.document_id in current.document_ids:
                # NFR-D02: repeat registration is prevented, not silently
                # appended, which would leave one document with chunks from
                # two different registrations.
                raise _store_failure(f"document is already indexed: {chunk.document_id}")
            incoming_documents.add(chunk.document_id)
            source = entry_metadata.get("source")
            location = entry_metadata.get("source_location")
            if not isinstance(source, SourceRef) or not isinstance(location, SourceLocation):
                # FR-C01: a chunk that cannot be traced back must not become
                # searchable, or a later citation has nothing to point at.
                raise _store_failure(f"{chunk.chunk_id}: missing source traceability metadata")
            added.append(
                _Entry(
                    chunk_id=chunk.chunk_id,
                    document_id=chunk.document_id,
                    content=chunk.content,
                    source=source,
                    source_location=location,
                )
            )
        combined = list(current.entries) + added
        matrix = rows if current.vectors is None else np.vstack([current.vectors, rows])
        order = sorted(range(len(combined)), key=lambda i: combined[i].chunk_id)
        return {
            _GENERATION_KEY: _Snapshot(
                entries=tuple(combined[i] for i in order),
                vectors=np.ascontiguousarray(matrix[order]),
                document_ids=current.document_ids | incoming_documents,
            )
        }

    # ----------------------------------------------------------------- read

    def search(self, query_vector: Vector, *, top_k: int) -> Sequence[RetrievedEvidence]:
        """Exhaustive exact cosine, aggregated and deduplicated per document.

        The ranking rule is S0's, unchanged:

            document_score(d) = max(chunk_score(c) for c in chunks of d)
            order by document_score descending,
                     then document_id Unicode lexical ascending

        `top_k` is applied to that deduplicated *document* ranking, so each
        returned evidence item belongs to a distinct document and the result
        count is at most `top_k` (F-006).

        Representative evidence: S0 ranks documents but never has to say which
        chunk *stands for* one, because benchmark metrics consume document IDs.
        F-006 requires chunk identity and content in every result, so this
        adapter must choose, and it chooses the chunk that produced the
        document's score — on an exact tie, the lexically smallest `chunk_id`,
        mirroring S0's own scan order. That choice is an application-level
        provisional decision recorded in `docs/m2-service-baseline.md`, not
        something retrieval-benchmark-plan owns.

        Note the ownership split: the benchmark K set {1, 3, 5}
        (retrieval-benchmark-plan §3.1) is a protocol value and says nothing
        about what a service should request. `top_k` is the caller's.
        """
        return self.search_generation(self._publication.current, query_vector, top_k=top_k)

    def search_generation(
        self, generations: Generations, query_vector: Vector, *, top_k: int
    ) -> Sequence[RetrievedEvidence]:
        """`search`, over an already-read generation of this index's cell.

        `search` passes the cell's current generation, which is what it always
        read. A hybrid reader passes the one generation it read for **every**
        leg of a request, so no leg can see a publication another did not
        (`dask.infrastructure.search.hybrid_read`). The ranking rule is
        `search`'s, unchanged.
        """
        if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 1:
            raise _store_failure("top_k must be a positive integer")
        if not self._publication.ready:
            # An unloaded store is an infrastructure state, not "no evidence".
            raise _store_failure(
                "the search index has not been marked ready; "
                "documents must be indexed and mark_ready() called after start-up"
            )
        snapshot = _generation(generations)
        # The query is validated whether or not anything is indexed, so an
        # empty corpus cannot hide a malformed query.
        query = _unit_rows([query_vector], "queries")[0]
        if snapshot.vectors is None or not snapshot.entries:
            return ()
        if query.shape[0] != snapshot.vectors.shape[1]:
            raise _store_failure(
                f"query dimension {query.shape[0]} does not match the indexed "
                f"dimension {snapshot.vectors.shape[1]}"
            )
        scores = np.sum(snapshot.vectors * query, axis=1)
        if not np.isfinite(scores).all():
            raise _store_failure("non-finite cosine score")
        # Entries are already in chunk_id lexical order, so the first strict
        # maximum wins a within-document tie.
        best: dict[str, tuple[float, _Entry]] = {}
        for entry, score in zip(snapshot.entries, scores, strict=True):
            value = float(score)
            current = best.get(entry.document_id)
            if current is None or value > current[0]:
                best[entry.document_id] = (value, entry)
        ranking = sorted(best.items(), key=lambda row: (-row[1][0], row[0]))
        return tuple(
            RetrievedEvidence(
                # §23: evidence_id identifies evidence within one execution
                # only, so it is derived from the rank rather than persisted.
                evidence_id=f"ev-{rank:03d}",
                document_id=document_id,
                chunk_id=entry.chunk_id,
                content=entry.content,
                source=entry.source,
                source_location=entry.source_location,
                retrieval_score=score,
            )
            for rank, (document_id, (score, entry)) in enumerate(ranking[:top_k], start=1)
        )
