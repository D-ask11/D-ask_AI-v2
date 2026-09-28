"""In-process Document registry and publication — §19, provisional service baseline.

`InMemoryDocumentRegistry` implements `DocumentRegistryPort`;
`InMemoryDocumentPublisher` implements `DocumentPublicationPort` over the
registry and the S0-compatible index together, and the BM25 index as well when
the cell holds one (M4-2).

**This is not a database decision**, for the reason
`in_memory_conversations.py` gives: §42 leaves the Relational Database open, so
the registry runs on the null-hypothesis implementation and is recorded as
provisional (`docs/m2-service-baseline.md` §2.11). Its lifetime is the search
index's lifetime — both live in the process, and a restart empties both
together, so the registry can never claim a document the index has lost or the
other way round.

Concurrency and visibility (NFR-P03, api-specification.md §4.4).
    The registry uses the concurrency model the index already uses: published
    state is one immutable generation held in a `PublicationCell`, and readers
    (`get`, `len`) read it without a lock and cannot see half a batch.

    Built on the index's cell — which the Composition Root always does — the
    registry **couples** that cell. From then on the cell accepts only writes
    that carry both stores' next generations, and the only code that builds
    both is `InMemoryDocumentPublisher`: it stages the index and the registry
    inside one `PublicationCell.transaction` and they are published in a single
    assignment. The registry itself has no way to publish on its own, and the
    index's own `index()` is refused by the coupled cell. There is no instant at
    which a reader can see a document in one store and not the other.

    A hybrid composition adds the BM25 index to the same cell. The publisher
    then stages all three stores in the one transaction. The cell refuses a
    write that leaves one out, and the BM25 index's invariant refuses one where
    the two indexes hold different chunks.

    Reservations are writer-side state, not published state, and are guarded by
    the registry's own lock. `reserve` checks published hashes and claims under
    it; the publisher consumes claims only after the publication that made the
    hashes published, so at every instant a claimed hash is either reserved or
    published and a concurrent `reserve` of it fails.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from dask.ai.ports.embedding import Vector
from dask.ai.ports.search import ChunkRef
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.publication import (
    Generations,
    PartialPublicationError,
    PublicationCell,
)
from dask.infrastructure.search.bm25 import InMemoryBm25Index, coupled_sparse_index
from dask.infrastructure.search.in_memory_exact import (
    InMemoryExactSearchIndex,
    published_document_ids,
)
from dask.knowledge.registry import (
    DocumentPublicationPort,
    DocumentRegistryPort,
    RegisteredDocument,
)

__all__ = ["InMemoryDocumentPublisher", "InMemoryDocumentRegistry"]

# This store's key in its `PublicationCell`.
_GENERATION_KEY = "document_registry"


def _store_failure(message: str) -> SystemFailure:
    """§31 / §32: a store fault is a System Failure attributed to the database."""
    return SystemFailure(FailedComponent.DATABASE, message)


@dataclass(frozen=True, slots=True)
class _Generation:
    documents: Mapping[str, RegisteredDocument]
    hashes: frozenset[str]


_EMPTY = _Generation(documents=MappingProxyType({}), hashes=frozenset())


def _generation(generations: Generations) -> _Generation:
    generation = generations.get(_GENERATION_KEY, _EMPTY)
    assert isinstance(generation, _Generation)
    return generation


def _same_documents_as_the_index(generations: Generations) -> None:
    """The coupling invariant, checked by the cell before every publication.

    In a cell shared with the search index, a document is in the registry if
    and only if it has chunks in the index. Checked on the candidate state, not
    on who built it, so no write path — the publisher, the index's own
    `index()`, or a hand-built transaction — can publish a split.
    """
    indexed = published_document_ids(generations)
    if indexed is None:
        return  # A standalone registry: no index to agree with.
    registered = frozenset(_generation(generations).documents)
    if indexed != registered:
        raise PartialPublicationError(
            "registry and search index would disagree on documents: "
            f"{sorted(indexed ^ registered)}"
        )


class InMemoryDocumentRegistry(DocumentRegistryPort):
    """`DocumentRegistryPort` over one immutable generation in a `PublicationCell`.

    `publication` is the cell to live in. Omitted, the registry gets a private
    cell; the Composition Root passes the search index's cell instead, which
    couples the two — refused if that cell has already published anything, so a
    registry is never coupled onto chunks it does not know.
    """

    def __init__(self, publication: PublicationCell | None = None) -> None:
        self._publication = PublicationCell() if publication is None else publication
        self._reserved: set[str] = set()
        self._reservation_lock = threading.Lock()
        self._publication.attach(_GENERATION_KEY, self, _same_documents_as_the_index)

    @classmethod
    def coupled_to(cls, search_index: InMemoryExactSearchIndex) -> InMemoryDocumentRegistry:
        """The registry of `search_index`'s cell, coupling one if there is none yet.

        One registry per cell, for the cell's lifetime: a second registry would
        hold a second set of hash claims over the same documents, and the same
        bytes could then be registered twice. A composition that is retried on
        the same index (after a failed start-up load) gets the registry the
        first attempt coupled, which has published nothing.
        """
        existing = search_index.publication.member(_GENERATION_KEY)
        if existing is not None:
            assert isinstance(existing, cls)
            return existing
        return cls(search_index.publication)

    @property
    def publication(self) -> PublicationCell:
        return self._publication

    def _generation(self) -> _Generation:
        return _generation(self._publication.current)

    # ----------------------------------------------------------------- read

    def __len__(self) -> int:
        return len(self._generation().documents)

    def get(self, document_id: str) -> RegisteredDocument | None:
        return self._generation().documents.get(document_id)

    # ---------------------------------------------------------------- claim

    def reserve(self, content_hash: str) -> bool:
        with self._reservation_lock:
            if content_hash in self._generation().hashes or content_hash in self._reserved:
                return False
            self._reserved.add(content_hash)
            return True

    def release(self, content_hash: str) -> None:
        with self._reservation_lock:
            self._reserved.discard(content_hash)

    # --------------------------------------------------- publication (staged)

    def stage(
        self, current_generations: Generations, documents: Sequence[RegisteredDocument]
    ) -> Generations:
        """This registry's next generation, built on `current_generations`.

        For use inside a `PublicationCell.transaction` of this registry's cell.
        Every refusal happens here.
        """
        current = _generation(current_generations)
        incoming = [document.document_id for document in documents]
        if len(set(incoming)) != len(incoming):
            raise _store_failure("duplicate document_id within one publication")
        for document_id in incoming:
            if document_id in current.documents:
                # Ids are server-generated or manifest-validated, so a
                # collision is a fault in the generator or the store.
                raise _store_failure(f"document already exists: {document_id}")
        merged = dict(current.documents)
        merged.update((document.document_id, document) for document in documents)
        return {
            _GENERATION_KEY: _Generation(
                documents=MappingProxyType(merged),
                hashes=current.hashes | {document.content_hash for document in documents},
            )
        }

    def consume(self, documents: Sequence[RegisteredDocument]) -> None:
        """Drop the claims of documents whose publication has completed."""
        with self._reservation_lock:
            for document in documents:
                self._reserved.discard(document.content_hash)


class InMemoryDocumentPublisher(DocumentPublicationPort):
    """Publish registry entries and index chunks in one `PublicationCell` step."""

    def __init__(
        self,
        *,
        registry: InMemoryDocumentRegistry,
        search_index: InMemoryExactSearchIndex,
        sparse_index: InMemoryBm25Index | None = None,
    ) -> None:
        if registry.publication is not search_index.publication:
            # Two cells would be two publication points — exactly the split
            # this class exists to rule out — so it is refused at assembly.
            raise ValueError(
                "the document registry and the search index must share one PublicationCell"
            )
        if coupled_sparse_index(registry.publication) is not sparse_index:
            # Either a sparse index from another cell, or a cell with a sparse
            # index this publisher would leave out of every write.
            raise ValueError(
                "the sparse index must be the one in the registry's PublicationCell"
            )
        # Built on one cell, the stores have coupled it: from here on the
        # cell itself refuses any write this publisher does not make.
        assert registry.publication.coupled
        self._registry = registry
        self._search_index = search_index
        self._sparse_index = sparse_index
        self._publication = registry.publication

    def publish(
        self,
        documents: Sequence[RegisteredDocument],
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        # A registered document with no searchable chunk would be a 201 that is
        # not retrievable; a chunk of an unregistered document would be the
        # reverse. Both are refused before anything is staged.
        registered = {document.document_id for document in documents}
        indexed = {chunk.document_id for chunk in chunks}
        if registered != indexed:
            raise _store_failure(
                "documents and chunks disagree on membership: "
                f"{sorted(registered ^ indexed)}"
            )

        def build(current: Generations) -> Generations:
            # All fallible work, for every store, before the single publication.
            sparse = (
                {}
                if self._sparse_index is None
                else self._sparse_index.stage(current, chunks, metadata)
            )
            return {
                **self._search_index.stage(current, chunks, vectors, metadata),
                **sparse,
                **self._registry.stage(current, documents),
            }

        self._publication.transaction(build)
        # After, not inside: until this line the hashes are both published and
        # reserved, so no concurrent `reserve` can claim them in between.
        self._registry.consume(documents)
