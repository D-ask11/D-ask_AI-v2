"""Dense + BM25 through one `HybridReadPort` read — M4-2.

`test_hybrid_read_generation.py` proved the one-generation read with a sparse
stand-in. These tests repeat the decisive races with the real BM25 index, and
check what the real pair adds: each leg picks its own representative chunk,
document identity and traceability are preserved across legs, and the dense
leg in a hybrid cell returns exactly what the Phase 1 dense index returns.

The races are forced the same way: a hook inside a leg read blocks the request
until another thread has completed a real publication.
"""

from __future__ import annotations

import random
import threading
from collections.abc import Callable
from dataclasses import dataclass

from dask.ai.ports import HybridReadPort
from dask.ai.ports.search import HybridLegResults
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.fusion import FusedDocument
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.service import HybridComponents, RetrievalService
from dask.composition_root.wiring import build_document_registry, build_hybrid_indexes
from dask.infrastructure.persistence.in_memory_documents import InMemoryDocumentPublisher
from dask.infrastructure.publication import Generations
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.hybrid_read import PublicationHybridReader
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.registry import RegisteredDocument

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
WAIT_SECONDS = 5.0

Hook = Callable[[Generations], None]


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    content: str


def source(document_id: str) -> SourceRef:
    return SourceRef(source_type="PDF", title=f"{document_id} 제목", source_name=f"{document_id}.pdf")


def location(n: int) -> PageLocation:
    return PageLocation(page=n, span=CharSpan(0, n))


class HookedDense(InMemoryExactSearchIndex):
    before_read: Hook | None = None

    def search_generation(self, generations, query_vector, *, top_k):
        if self.before_read is not None:
            self.before_read(generations)
        return super().search_generation(generations, query_vector, top_k=top_k)


class HookedBm25(InMemoryBm25Index):
    before_read: Hook | None = None

    def search_generation(self, generations, query_text, *, top_k):
        if self.before_read is not None:
            self.before_read(generations)
        return super().search_generation(generations, query_text, top_k=top_k)


@dataclass
class Corpus:
    dense: HookedDense
    sparse: HookedBm25
    publisher: InMemoryDocumentPublisher
    reader: PublicationHybridReader

    def publish(self, rows: list[tuple[str, str, str, list[float]]]) -> None:
        """rows: (chunk_id, document_id, content, vector)."""
        chunks = [Chunk(c, d, text) for c, d, text, _ in rows]
        documents = sorted({d for _, d, _, _ in rows})
        self.publisher.publish(
            [
                RegisteredDocument(
                    document_id=d,
                    title=f"{d} 제목",
                    source_name=f"{d}.pdf",
                    source_type="PDF",
                    content_hash=f"hash-{d}",
                )
                for d in documents
            ],
            chunks,
            [vector for *_, vector in rows],
            [
                {"source": source(chunk.document_id), "source_location": location(n)}
                for n, chunk in enumerate(chunks, start=1)
            ],
        )


def corpus() -> Corpus:
    dense = HookedDense()
    sparse = HookedBm25(dense.publication)
    indexes = build_hybrid_indexes(dense)
    assert indexes.sparse is sparse
    registry = build_document_registry(dense)
    publisher = InMemoryDocumentPublisher(registry=registry, search_index=dense, sparse_index=sparse)
    built = Corpus(dense, sparse, publisher, indexes.reader)
    built.publish([("a-1", "doc-a", "기숙사 귀사 시간", [1.0, 0.0])])
    dense.mark_ready()
    sparse.mark_ready()
    return built


DOC_B = [("b-1", "doc-b", "기숙사 귀사 안내", [0.8, 0.6])]


def publication_during(owner, stores: Corpus, rows) -> Callable[[], None]:
    reached, published = threading.Event(), threading.Event()
    errors: list[BaseException] = []

    def hook(generations: Generations) -> None:
        owner.before_read = None
        reached.set()
        if not published.wait(WAIT_SECONDS):
            raise AssertionError("the publication did not complete")

    def publisher() -> None:
        try:
            if not reached.wait(WAIT_SECONDS):
                raise AssertionError("the request never reached the hook")
            stores.publish(rows)
        except BaseException as exc:
            errors.append(exc)
        finally:
            published.set()

    owner.before_read = hook
    thread = threading.Thread(target=publisher)
    thread.start()

    def finish() -> None:
        thread.join(WAIT_SECONDS)
        assert not thread.is_alive()
        if errors:
            raise errors[0]

    return finish


def documents(candidates) -> list[str]:
    return [item.document_id for item in candidates]


# ------------------------------------------------------- one generation


def test_the_reader_is_a_hybrid_read_port() -> None:
    assert isinstance(corpus().reader, HybridReadPort)


def test_both_legs_are_read_from_one_generation() -> None:
    stores = corpus()
    legs = stores.reader.read([1.0, 0.0], "귀사", top_k=5)
    assert isinstance(legs, HybridLegResults)
    assert documents(legs.dense) == documents(legs.sparse) == ["doc-a"]


def test_a_publication_between_the_legs_does_not_reach_the_bm25_leg() -> None:
    stores = corpus()
    finish = publication_during(stores.sparse, stores, DOC_B)  # after dense, before BM25
    legs = stores.reader.read([1.0, 0.0], "귀사", top_k=5)
    finish()
    assert "doc-b" in stores.sparse.document_ids  # N+1 really was published mid-request
    assert documents(legs.dense) == ["doc-a"]
    assert documents(legs.sparse) == ["doc-a"]  # BM25 scored generation N


def test_a_publication_before_the_first_leg_reaches_neither_leg() -> None:
    stores = corpus()
    finish = publication_during(stores.dense, stores, DOC_B)
    legs = stores.reader.read([1.0, 0.0], "귀사", top_k=5)
    finish()
    assert documents(legs.dense) == documents(legs.sparse) == ["doc-a"]


def test_bm25_statistics_come_from_the_generation_read_not_the_latest() -> None:
    # IDF and average length change when doc-b lands. A BM25 leg that read
    # them from the current generation would score doc-a differently.
    stores = corpus()
    before = stores.reader.read([1.0, 0.0], "귀사 시간", top_k=5).sparse[0].score
    finish = publication_during(stores.sparse, stores, DOC_B)
    during = stores.reader.read([1.0, 0.0], "귀사 시간", top_k=5).sparse[0].score
    finish()
    after = stores.reader.read([1.0, 0.0], "귀사 시간", top_k=5).sparse
    assert during == before
    assert next(c for c in after if c.document_id == "doc-a").score != before


def test_after_the_publication_both_legs_see_it() -> None:
    stores = corpus()
    stores.publish(DOC_B)
    legs = stores.reader.read([1.0, 0.0], "귀사", top_k=5)
    assert set(documents(legs.dense)) == set(documents(legs.sparse)) == {"doc-a", "doc-b"}


def test_the_naive_per_leg_read_would_mix_generations() -> None:
    """Control: reading `current` per leg is the bug the tests above catch."""
    stores = corpus()
    gate = type("Gate", (), {"before_read": None})()

    def naive(query_vector, query_text, top_k):
        first = stores.dense.search_generation(stores.dense.publication.current, query_vector, top_k=top_k)
        if gate.before_read is not None:
            gate.before_read(stores.dense.publication.current)
        second = stores.sparse.search_generation(stores.dense.publication.current, query_text, top_k=top_k)
        return first, second

    finish = publication_during(gate, stores, DOC_B)
    dense, sparse = naive([1.0, 0.0], "귀사", 5)
    finish()
    assert documents(dense) == ["doc-a"]
    assert documents(sparse) == ["doc-a", "doc-b"]


# ------------------------------------------ representatives and identity


def test_each_leg_picks_its_own_representative_chunk_for_one_document() -> None:
    stores = corpus()
    stores.publish(
        [
            # Closest to the query vector, no query term.
            ("c-1", "doc-c", "급식 메뉴", [0.0, 1.0]),
            # Holds the query terms, far from the query vector.
            ("c-2", "doc-c", "현장체험학습 신청 방법", [1.0, -1.0]),
        ]
    )
    legs = stores.reader.read([0.0, 1.0], "현장체험학습 신청", top_k=5)
    dense = next(c for c in legs.dense if c.document_id == "doc-c")
    sparse = next(c for c in legs.sparse if c.document_id == "doc-c")
    assert (dense.chunk_id, sparse.chunk_id) == ("c-1", "c-2")
    assert dense.source == sparse.source == source("doc-c")


def test_a_chunk_both_legs_return_is_described_identically() -> None:
    legs = corpus().reader.read([1.0, 0.0], "귀사", top_k=5)
    [dense], [sparse] = legs.dense, legs.sparse
    assert isinstance(sparse, RetrievalCandidate) and not hasattr(sparse, "evidence_id")
    assert dense.same_chunk(sparse)
    assert (sparse.document_id, sparse.chunk_id, sparse.content) == ("doc-a", "a-1", "기숙사 귀사 시간")
    assert sparse.source_location == location(1)


class UnionFusion:
    """A test double, not RRF: each document once, dense order first."""

    def fuse(self, rankings, *, limit):
        order: list[str] = []
        for ranking in rankings:
            for item in ranking.candidates:
                if item.document_id not in order:
                    order.append(item.document_id)
        return [FusedDocument(d, 1.0 / i) for i, d in enumerate(order[:limit], start=1)]


class QueryEmbedding:
    def embed_documents(self, texts):
        raise AssertionError("retrieval must not use the document path")

    def embed_query(self, text: str):
        return [1.0, 0.0]


def test_the_real_legs_pass_the_service_cross_leg_checks() -> None:
    stores = corpus()
    stores.publish(DOC_B)
    service = RetrievalService(
        QueryEmbedding(),
        InMemoryExactSearchIndex(),
        default_top_k=5,
        hybrid=HybridComponents(legs=stores.reader, fusion=UnionFusion(), candidate_depth=5),
    )
    result = service.retrieve(QueryContext("기숙사 귀사", NO_CONTEXT))
    assert [e.document_id for e in result.evidence] == ["doc-a", "doc-b"]
    assert [e.evidence_id for e in result.evidence] == ["ev-001", "ev-002"]


# ----------------------------------------------------- dense unchanged


def test_the_dense_leg_equals_a_standalone_dense_index() -> None:
    """Joining a hybrid cell changes nothing about dense ranking or scores."""
    rng = random.Random(20260928)
    rows = []
    for i in range(40):
        # Re-used vectors give exact ties, so the lexical tie-break is exercised.
        vector = [rng.gauss(0, 1) for _ in range(8)] if i % 7 else [1.0] + [0.0] * 7
        rows.append((f"chunk-{i:03d}", f"doc-{i % 6:02d}", f"공통 문서 {i}", vector))
    chunks = [Chunk(c, d, text) for c, d, text, _ in rows]
    vectors = [vector for *_, vector in rows]
    metadata = [{"source": source(c.document_id), "source_location": location(1)} for c in chunks]

    standalone = InMemoryExactSearchIndex()
    standalone.index(chunks, vectors, metadata)
    standalone.mark_ready()

    indexes = build_hybrid_indexes()
    indexes.dense.publication.transaction(
        lambda current: {
            **indexes.dense.stage(current, chunks, vectors, metadata),
            **indexes.sparse.stage(current, chunks, metadata),
        }
    )
    indexes.dense.mark_ready()
    indexes.sparse.mark_ready()

    for _ in range(10):
        query = [rng.gauss(0, 1) for _ in range(8)]
        expected = standalone.search(query, top_k=6)
        assert indexes.dense.search(query, top_k=6) == expected
        leg = indexes.reader.read(query, "공통", top_k=6).dense
        assert leg == tuple(RetrievalCandidate.from_evidence(item) for item in expected)
