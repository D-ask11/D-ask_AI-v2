"""Registry + dense + BM25 in one publication generation — M4-2.

A hybrid composition keeps three stores in one `PublicationCell`: the document
registry, the S0-compatible dense index and the BM25 index. These tests check
the guarantees that carries:

  - all three become visible in one step, or none does (a failure in any
    store's staging leaves the previous generation, and a retry succeeds)
  - no write that leaves a store out, or gives the two indexes different
    chunks, can be published, whoever builds it
  - a concurrent reader never sees the stores disagree
  - the composition that builds the pair (`build_hybrid_indexes`) and the
    start-up load (`bootstrap_index`) hold to this

All stores are real. Only the parser and the embedding are stand-ins, since
what is under test is publication, not parsing or encoding.
"""

from __future__ import annotations

import hashlib
import threading
from collections.abc import Sequence
from dataclasses import dataclass

import pytest

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.composition_root import Settings
from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.wiring import (
    build_document_registry,
    build_hybrid_indexes,
    build_stack,
    require_assemblable_retrieval_mode,
)
from dask.errors import SystemFailure
from dask.infrastructure.persistence.in_memory_documents import (
    InMemoryDocumentPublisher,
    InMemoryDocumentRegistry,
)
from dask.infrastructure.publication import PartialPublicationError, PublicationCell
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.hybrid_read import PublicationHybridReader
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from dask.knowledge.registry import RegisteredDocument

LOCATION = PageLocation(page=1, span=CharSpan(0, 1))


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    content: str


def source(document_id: str) -> SourceRef:
    return SourceRef(source_type="PDF", title=document_id, source_name=f"{document_id}.pdf")


def batch(*document_ids: str, dimension: int = 2):
    """Registry entries, chunks, vectors and metadata for whole documents."""
    documents = [
        RegisteredDocument(
            document_id=document_id,
            title=document_id,
            source_name=f"{document_id}.pdf",
            source_type="PDF",
            content_hash=hashlib.sha256(document_id.encode()).hexdigest(),
        )
        for document_id in document_ids
    ]
    chunks = [
        Chunk(f"{document_id}-{n}", document_id, f"공통 안내 {document_id} 조각{n}")
        for document_id in document_ids
        for n in (1, 2)
    ]
    vectors = [[1.0] + [0.5] * (dimension - 1) for _ in chunks]
    metadata = [{"source": source(c.document_id), "source_location": LOCATION} for c in chunks]
    return documents, chunks, vectors, metadata


@dataclass
class Hybrid:
    dense: InMemoryExactSearchIndex
    sparse: InMemoryBm25Index
    registry: InMemoryDocumentRegistry
    publisher: InMemoryDocumentPublisher
    reader: PublicationHybridReader

    def publish(self, *document_ids: str, dimension: int = 2) -> None:
        self.publisher.publish(*batch(*document_ids, dimension=dimension))

    def state(self) -> tuple[set[str], set[str], set[str]]:
        """What each store holds, read from one generation."""
        generations = self.dense.publication.current
        registered = set(generations["document_registry"].documents)
        dense = {entry.document_id for entry in generations["search_index"].entries}
        sparse = {entry.document_id for entry in generations["sparse_index"].entries}
        return registered, dense, sparse


def hybrid(dense: InMemoryExactSearchIndex | None = None) -> Hybrid:
    indexes = build_hybrid_indexes(dense)
    registry = build_document_registry(indexes.dense)
    publisher = InMemoryDocumentPublisher(
        registry=registry, search_index=indexes.dense, sparse_index=indexes.sparse
    )
    return Hybrid(indexes.dense, indexes.sparse, registry, publisher, indexes.reader)


def ready(stores: Hybrid) -> Hybrid:
    stores.dense.mark_ready()
    stores.sparse.mark_ready()
    return stores


# ---------------------------------------------------------------- composition


def test_the_hybrid_pair_shares_one_cell_with_the_registry() -> None:
    stores = hybrid()
    assert stores.sparse.publication is stores.dense.publication is stores.registry.publication
    assert stores.dense.publication.stores == {"search_index", "sparse_index", "document_registry"}


def test_a_retried_composition_reuses_the_attached_sparse_index() -> None:
    dense = InMemoryExactSearchIndex()
    assert build_hybrid_indexes(dense).sparse is build_hybrid_indexes(dense).sparse


def test_a_sparse_index_cannot_join_a_cell_that_already_published() -> None:
    dense = InMemoryExactSearchIndex()
    documents, chunks, vectors, metadata = batch("doc-a")
    dense.index(chunks, vectors, metadata)
    with pytest.raises(ValueError, match="not empty"):
        build_hybrid_indexes(dense)


def test_the_publisher_refuses_a_hybrid_cell_without_its_sparse_index() -> None:
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)
    with pytest.raises(ValueError, match="sparse index"):
        InMemoryDocumentPublisher(registry=registry, search_index=indexes.dense)


def test_the_publisher_refuses_a_sparse_index_from_another_cell() -> None:
    dense = InMemoryExactSearchIndex()
    registry = build_document_registry(dense)
    with pytest.raises(ValueError, match="sparse index"):
        InMemoryDocumentPublisher(
            registry=registry, search_index=dense, sparse_index=InMemoryBm25Index()
        )


def test_hybrid_and_hybrid_rerank_are_assemblable_and_nothing_else_is() -> None:
    # M4-3 adds RRF, so HYBRID opens; M4-6 adds the reranker adapter, so
    # HYBRID_RERANK opens (its load failing is a start-up failure of its own).
    require_assemblable_retrieval_mode(Settings(retrieval_mode="HYBRID"))
    require_assemblable_retrieval_mode(Settings(retrieval_mode="HYBRID_RERANK"))
    unknown = Settings()
    object.__setattr__(unknown, "retrieval_mode", "BM25")
    with pytest.raises(ValueError, match="not assemblable"):
        require_assemblable_retrieval_mode(unknown)


def test_the_dense_stack_builds_no_sparse_index() -> None:
    stack = build_stack(Settings(), embedding=CountingEmbedding())
    assert stack.search_index.publication.stores == {"search_index"}


# ------------------------------------------------------------ atomic publish


def test_one_publication_makes_all_three_stores_visible_together() -> None:
    stores = ready(hybrid())
    before = stores.dense.publication.current
    stores.publish("doc-a", "doc-b")
    assert stores.state() == ({"doc-a", "doc-b"},) * 3
    assert stores.dense.publication.current is not before
    legs = stores.reader.read([1.0, 0.5], "공통", top_k=5)
    assert {c.document_id for c in legs.dense} == {c.document_id for c in legs.sparse}


def _failing(kind: str):
    """A store class whose `stage` raises while `fail` is set."""
    base = {"sparse": InMemoryBm25Index, "dense": InMemoryExactSearchIndex}[kind]

    class Failing(base):  # type: ignore[misc, valid-type]
        fail = True

        def stage(self, current, *args):
            if self.fail:
                raise RuntimeError(f"{kind} staging failed")
            return super().stage(current, *args)

    return Failing


@pytest.mark.parametrize("kind", ["sparse", "dense"])
def test_a_staging_failure_in_either_index_publishes_nothing_and_a_retry_succeeds(
    kind: str,
) -> None:
    if kind == "dense":
        dense = _failing("dense")()
        stores = ready(hybrid(dense))
    else:
        dense = InMemoryExactSearchIndex()
        failing = _failing("sparse")(dense.publication)
        stores = ready(hybrid(dense))
        assert stores.sparse is failing
    stores.dense.fail = stores.sparse.fail = False
    stores.publish("doc-a")
    generation = stores.dense.publication.current

    getattr(stores, kind).fail = True
    with pytest.raises(RuntimeError, match=f"{kind} staging failed"):
        stores.publish("doc-b")
    assert stores.dense.publication.current is generation  # untouched, not rebuilt
    assert stores.state() == ({"doc-a"},) * 3
    assert stores.registry.reserve(hashlib.sha256(b"doc-b").hexdigest())  # no claim leaked

    getattr(stores, kind).fail = False
    stores.publish("doc-b")
    assert stores.state() == ({"doc-a", "doc-b"},) * 3


def test_a_registry_failure_publishes_neither_index() -> None:
    stores = ready(hybrid())
    stores.publish("doc-a")
    generation = stores.dense.publication.current
    documents, chunks, vectors, metadata = batch("doc-b")
    # Both indexes stage doc-b cleanly (they stage first); only the registry
    # refuses, on the repeated entry.
    with pytest.raises(SystemFailure, match="duplicate document_id"):
        stores.publisher.publish(documents * 2, chunks, vectors, metadata)
    assert stores.dense.publication.current is generation
    assert stores.state() == ({"doc-a"},) * 3


def test_a_dense_rejection_publishes_no_part_of_the_batch() -> None:
    stores = ready(hybrid())
    stores.publish("doc-a", dimension=2)
    generation = stores.dense.publication.current
    with pytest.raises(SystemFailure, match="dimension"):
        stores.publish("doc-b", dimension=3)
    assert stores.dense.publication.current is generation
    assert stores.state() == ({"doc-a"},) * 3


# ------------------------------------------------- partial writes are refused


def test_a_sparse_only_or_dense_only_write_is_refused_by_the_cell() -> None:
    stores = hybrid()
    _, chunks, vectors, metadata = batch("doc-a")
    with pytest.raises(PartialPublicationError):
        stores.sparse.index(chunks, metadata)
    with pytest.raises(PartialPublicationError):
        stores.dense.index(chunks, vectors, metadata)
    assert not stores.dense.publication.current


def test_a_hand_built_write_with_different_chunks_is_refused_by_the_invariant() -> None:
    stores = hybrid()
    documents, chunks, vectors, metadata = batch("doc-a")
    with pytest.raises(PartialPublicationError, match="dense and sparse"):
        stores.dense.publication.transaction(
            lambda current: {
                **stores.dense.stage(current, chunks, vectors, metadata),
                **stores.sparse.stage(current, chunks[:1], metadata[:1]),
                **stores.registry.stage(current, documents),
            }
        )
    assert not stores.dense.publication.current


def test_a_hand_built_write_with_different_traceability_is_refused() -> None:
    stores = hybrid()
    documents, chunks, vectors, metadata = batch("doc-a")
    altered = [Chunk(c.chunk_id, c.document_id, c.content + " 변경") for c in chunks]
    with pytest.raises(PartialPublicationError, match="traceability"):
        stores.dense.publication.transaction(
            lambda current: {
                **stores.dense.stage(current, chunks, vectors, metadata),
                **stores.sparse.stage(current, altered, metadata),
                **stores.registry.stage(current, documents),
            }
        )


# ------------------------------------------------------- concurrent readers


def test_concurrent_readers_never_see_the_stores_disagree() -> None:
    stores = ready(hybrid())
    stores.publish("doc-000")
    stop = threading.Event()
    problems: list[str] = []
    reads = [0]

    def reader() -> None:
        while not stop.is_set():
            generation = stores.dense.publication.current
            registered = set(generation["document_registry"].documents)
            dense = {e.document_id for e in generation["search_index"].entries}
            sparse = {e.document_id for e in generation["sparse_index"].entries}
            if not registered == dense == sparse:
                problems.append(f"split store state: {registered ^ dense ^ sparse}")
            legs = stores.reader.read([1.0, 0.5], "공통 안내", top_k=1000)
            # Every chunk has the shared term and a positive cosine, so both legs
            # rank every document of the generation they read.
            if {c.document_id for c in legs.dense} != {c.document_id for c in legs.sparse}:
                problems.append("legs from different generations")
            reads[0] += 1

    threads = [threading.Thread(target=reader) for _ in range(3)]
    for thread in threads:
        thread.start()
    try:
        for n in range(1, 60):
            stores.publish(f"doc-{n:03d}")
    finally:
        stop.set()
        for thread in threads:
            thread.join(10)
    assert not problems, problems[:3]
    assert reads[0] > 0
    assert stores.state() == ({f"doc-{n:03d}" for n in range(60)},) * 3


# ---------------------------------------------------------------- bootstrap


class PlainTextParser:
    """Stand-in parser: the bytes are UTF-8 text, one page per form feed."""

    supported_source_types = frozenset({"PDF"})

    def parse(self, document: SourceDocument) -> ParsedDocument:
        if document.content == b"broken":
            raise RuntimeError("parser failed")
        text = document.content.decode("utf-8")
        boundaries, start = [], 0
        for page, part in enumerate(text.split("\f"), start=1):
            boundaries.append(TextBoundary("page", page, start, start + len(part)))
            start += len(part) + 1
        return ParsedDocument(document.document_id, document.source_type, text, tuple(boundaries))


class CountingEmbedding:
    def embed_documents(self, texts: Sequence[str]):
        return [[1.0 + len(text) % 7, 1.0] for text in texts]

    def embed_query(self, text: str):
        return [1.0, 1.0]


def source_document(document_id: str, text: str | bytes) -> SourceDocument:
    return SourceDocument(
        document_id=document_id,
        source_type="PDF",
        title=f"{document_id} 제목",
        source_name=f"{document_id}.pdf",
        content=text if isinstance(text, bytes) else text.encode("utf-8"),
    )


CORPUS = [
    source_document("doc-dorm", "기숙사 귀사 시간 안내\f" + "기숙사 생활 규정 " * 80),
    source_document("doc-calendar", "2026학년도 연간 학사일정"),
]


def test_bootstrap_publishes_one_chunk_set_to_all_three_stores() -> None:
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=CountingEmbedding(),
        search_index=indexes.dense,
        sparse_index=indexes.sparse,
        documents=CORPUS,
        registry=registry,
    )
    assert indexes.dense.is_ready and indexes.sparse.is_ready
    generation = indexes.dense.publication.current
    dense_chunks = [(e.chunk_id, e.content) for e in generation["search_index"].entries]
    sparse_chunks = [(e.chunk_id, e.content) for e in generation["sparse_index"].entries]
    assert dense_chunks == sparse_chunks and len(dense_chunks) > len(CORPUS)  # C0 split doc-dorm
    assert set(generation["document_registry"].documents) == {"doc-dorm", "doc-calendar"}
    legs = indexes.reader.read([1.0, 1.0], "기숙사 귀사", top_k=5)
    assert legs.sparse[0].document_id == "doc-dorm"


def test_a_failed_hybrid_bootstrap_commits_nothing_and_can_be_retried() -> None:
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)

    def load(documents):
        return bootstrap_index(
            parser=PlainTextParser(),
            embedding=CountingEmbedding(),
            search_index=indexes.dense,
            sparse_index=indexes.sparse,
            documents=documents,
            registry=registry,
        )

    with pytest.raises(RuntimeError, match="parser failed"):
        load([*CORPUS, source_document("doc-bad", b"broken")])
    assert not indexes.dense.publication.current
    assert not indexes.dense.is_ready and not indexes.sparse.is_ready
    load(CORPUS)
    assert indexes.sparse.document_ids == ("doc-calendar", "doc-dorm")


def test_a_hybrid_bootstrap_needs_the_sparse_index_and_registry_of_the_cell() -> None:
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)
    common = dict(parser=PlainTextParser(), embedding=CountingEmbedding(), documents=CORPUS)
    with pytest.raises(ValueError, match="sparse index"):
        # A registry-only bootstrap of a hybrid cell would leave the BM25 index out.
        bootstrap_index(search_index=indexes.dense, registry=registry, **common)
    with pytest.raises(ValueError, match="registry"):
        bootstrap_index(search_index=indexes.dense, sparse_index=indexes.sparse, **common)
    with pytest.raises(ValueError, match="publication cell"):
        bootstrap_index(
            search_index=indexes.dense,
            sparse_index=InMemoryBm25Index(PublicationCell()),
            registry=registry,
            **common,
        )
    assert not indexes.dense.publication.current
