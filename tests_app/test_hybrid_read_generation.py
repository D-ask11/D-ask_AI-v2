"""Hybrid read generation consistency — M4-1 P1-01 regression.

One hybrid request reads a dense and a sparse index. Both must be scored against
the **same** publication generation, or fusion combines two corpora: a document
published between the two reads would appear in one leg only, which no
downstream check can tell apart from a genuine one-leg hit.

The races are forced, not hoped for. A hook inside a leg read blocks the request
thread on an `Event` while another thread completes a publication through the
real `PublicationCell`; the request then continues. No sleep, no timing
assumption: the publication has provably completed at the chosen point.

The dense leg is the real S0-compatible index. The sparse leg is a test double
of the future BM25 index (M4-2): a member of the same cell that ranks whatever
generation it is handed. The final test runs the *naive* design — each leg
reading `current` itself — under the same hook, and shows it mixing generations,
so the other tests are known to be able to fail.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from dask.ai.ports.search import HybridLegResults
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.fusion import FusedDocument
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.service import HybridComponents, RetrievalService
from dask.infrastructure.publication import Generations, PublicationCell
from dask.infrastructure.search.hybrid_read import PublicationHybridReader
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
SPARSE_KEY = "test_sparse_index"
WAIT_SECONDS = 5.0
VECTORS = {"doc-a": [1.0, 0.0], "doc-b": [0.8, 0.6]}
LOCATION = PageLocation(page=1, span=CharSpan(0, 1))

Hook = Callable[[Generations], None]


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    content: str


def source(document_id: str) -> SourceRef:
    return SourceRef(source_type="PDF", title=document_id, source_name=f"{document_id}.pdf")


class HookedDenseIndex(InMemoryExactSearchIndex):
    """The real S0 index with a hook at the start of a generation read."""

    before_read: Hook | None = None

    def search_generation(self, generations, query_vector, *, top_k):
        if self.before_read is not None:
            self.before_read(generations)
        return super().search_generation(generations, query_vector, top_k=top_k)


class GenerationSparseIndex:
    """Stand-in for a future sparse index: a cell member, ranks a given generation."""

    def __init__(self, publication: PublicationCell) -> None:
        self._publication = publication
        publication.attach(SPARSE_KEY, self)
        self.before_read: Hook | None = None

    @property
    def publication(self) -> PublicationCell:
        return self._publication

    def stage(self, current: Generations, chunks: Sequence[Chunk]) -> Generations:
        existing = current.get(SPARSE_KEY, ())
        added = tuple(
            RetrievalCandidate(
                document_id=chunk.document_id,
                chunk_id=chunk.chunk_id,
                content=chunk.content,
                source=source(chunk.document_id),
                source_location=LOCATION,
            )
            for chunk in chunks
        )
        return {SPARSE_KEY: existing + added}

    def search_generation(self, generations, query_text, *, top_k):
        if self.before_read is not None:
            self.before_read(generations)
        rows = sorted(generations.get(SPARSE_KEY, ()), key=lambda row: row.document_id)
        return rows[:top_k]


def publish(dense: HookedDenseIndex, sparse: GenerationSparseIndex, documents: list[str]) -> None:
    """One atomic publication of `documents` to both indexes."""
    chunks = [Chunk(f"{document}-c1", document, f"text {document}") for document in documents]
    vectors = [VECTORS[document] for document in documents]
    metadata = [
        {"source": source(chunk.document_id), "source_location": LOCATION} for chunk in chunks
    ]
    dense.publication.transaction(
        lambda current: {
            **dense.stage(current, chunks, vectors, metadata),
            **sparse.stage(current, chunks),
        }
    )


class QueryEmbedding:
    def embed_documents(self, texts):
        raise AssertionError("retrieval must not use the document path")

    def embed_query(self, text: str):
        return [1.0, 0.0]


class UnionFusion:
    """Not RRF: every document once, dense order first."""

    def fuse(self, rankings, *, limit):
        order: list[str] = []
        for ranking in rankings:
            for item in ranking.candidates:
                if item.document_id not in order:
                    order.append(item.document_id)
        return [FusedDocument(d, 1.0 / i) for i, d in enumerate(order[:limit], start=1)]


@pytest.fixture
def corpus() -> tuple[HookedDenseIndex, GenerationSparseIndex]:
    """Generation N: doc-a in both indexes."""
    dense = HookedDenseIndex()
    sparse = GenerationSparseIndex(dense.publication)
    publish(dense, sparse, ["doc-a"])
    dense.mark_ready()
    return dense, sparse


def service(reader) -> RetrievalService:
    return RetrievalService(
        QueryEmbedding(),
        InMemoryExactSearchIndex(),  # the DENSE-mode port; a hybrid request never reads it
        default_top_k=5,
        hybrid=HybridComponents(legs=reader, fusion=UnionFusion(), candidate_depth=5),
    )


def publication_during(owner, dense, sparse, documents) -> Callable[[], None]:
    """Arm `owner`'s read hook: the first time it fires, block the reading
    thread until another thread has completed a publication of `documents`.

    Returns a `finish()` that joins the publisher and re-raises its failure.
    """
    reached, published = threading.Event(), threading.Event()
    errors: list[BaseException] = []

    def hook(generations: Generations) -> None:
        owner.before_read = None  # fire once
        reached.set()
        if not published.wait(WAIT_SECONDS):
            raise AssertionError("the publication did not complete")

    def publisher() -> None:
        try:
            if not reached.wait(WAIT_SECONDS):
                raise AssertionError("the request never reached the hook")
            publish(dense, sparse, documents)
        except BaseException as exc:  # surfaced by finish()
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


def documents_of(result) -> list[str]:
    return [item.document_id for item in result.evidence]


def test_a_publication_between_the_two_legs_does_not_reach_the_second_leg(corpus) -> None:
    dense, sparse = corpus
    finish = publication_during(sparse, dense, sparse, ["doc-b"])  # after dense, before sparse
    result = service(PublicationHybridReader(dense, sparse)).retrieve(
        QueryContext("q", NO_CONTEXT)
    )
    finish()
    assert "doc-b" in dense.document_ids  # N+1 really was published mid-request
    assert documents_of(result) == ["doc-a"]  # but the request saw only N


def test_a_publication_between_the_snapshot_and_the_first_leg_is_not_seen(corpus) -> None:
    dense, sparse = corpus
    finish = publication_during(dense, dense, sparse, ["doc-b"])  # before the dense read
    legs = PublicationHybridReader(dense, sparse).read([1.0, 0.0], "q", top_k=5)
    finish()
    assert "doc-b" in dense.document_ids
    assert [c.document_id for c in legs.dense] == ["doc-a"]
    assert [c.document_id for c in legs.sparse] == ["doc-a"]


def test_a_request_after_the_publication_sees_it_in_both_legs(corpus) -> None:
    dense, sparse = corpus
    publish(dense, sparse, ["doc-b"])
    reader = PublicationHybridReader(dense, sparse)
    legs = reader.read([1.0, 0.0], "q", top_k=5)
    assert [c.document_id for c in legs.dense] == ["doc-a", "doc-b"]
    assert [c.document_id for c in legs.sparse] == ["doc-a", "doc-b"]
    result = service(reader).retrieve(QueryContext("q", NO_CONTEXT))
    assert documents_of(result) == ["doc-a", "doc-b"]


def test_leg_results_carry_traceability_and_no_evidence_id(corpus) -> None:
    dense, sparse = corpus
    legs = PublicationHybridReader(dense, sparse).read([1.0, 0.0], "q", top_k=5)
    assert isinstance(legs, HybridLegResults)
    [item] = legs.dense
    assert isinstance(item, RetrievalCandidate) and not hasattr(item, "evidence_id")
    assert (item.document_id, item.chunk_id, item.content) == ("doc-a", "doc-a-c1", "text doc-a")
    assert item.source == source("doc-a") and item.source_location == LOCATION
    assert item.same_chunk(legs.sparse[0])


def test_indexes_in_different_cells_cannot_be_read_together() -> None:
    dense = HookedDenseIndex()
    with pytest.raises(ValueError, match="one publication cell"):
        PublicationHybridReader(dense, GenerationSparseIndex(PublicationCell()))


def test_the_naive_per_leg_read_would_mix_generations(corpus) -> None:
    """Control: each leg reading `current` itself is the bug these tests catch."""
    dense, sparse = corpus

    gate = SimpleNamespace(before_read=None)  # the gap between the two legs

    class PerLegReader:
        def read(self, query_vector, query_text, *, top_k):
            first = dense.search_generation(dense.publication.current, query_vector, top_k=top_k)
            if gate.before_read is not None:
                gate.before_read(dense.publication.current)
            second = sparse.search_generation(dense.publication.current, query_text, top_k=top_k)
            return HybridLegResults(
                dense=tuple(RetrievalCandidate.from_evidence(item) for item in first),
                sparse=tuple(second),
            )

    finish = publication_during(gate, dense, sparse, ["doc-b"])
    legs = PerLegReader().read([1.0, 0.0], "q", top_k=5)
    finish()
    assert [c.document_id for c in legs.dense] == ["doc-a"]
    assert [c.document_id for c in legs.sparse] == ["doc-a", "doc-b"]  # generation N+1
