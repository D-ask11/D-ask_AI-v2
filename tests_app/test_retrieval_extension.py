"""Phase 2 retrieval extension contract — M4-1.

Holds the contract `RetrievalService` offers BM25 / RRF / Reranker before any of
them exists: every Phase 2 component here is a fake. What is under test is the
seam — that DENSE is the untouched Phase 1 path, that the Phase 2 stages can be
injected and receive what they need, and that no stage can break §24
traceability or silently fall back to dense.
"""

from __future__ import annotations

import inspect
from collections.abc import Sequence

import pytest

from dask.ai.ports import HybridLegResults, HybridReadPort, RerankerPort, SearchPort
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.fusion import (
    DocumentCandidate,
    FusedDocument,
    FusionPolicy,
    LegContribution,
    RankedCandidates,
)
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.service import (
    DENSE_RETRIEVER,
    DENSE_STRATEGY,
    SPARSE_RETRIEVER,
    HybridComponents,
    RetrievalMode,
    RetrievalService,
)
from dask.composition_root import Settings, load_settings
from dask.composition_root.wiring import build_stack
from dask.errors import FailedComponent, RequestError, SystemFailure

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
CONTEXT_USED = ContextUsage(True, True, ContextUsageReason.CONTEXT_USED)


def evidence(index: int, *, score: float = 0.5) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"c0-{index}",
        content=f"content {index}",
        source=SourceRef(
            source_type="PDF",
            title=f"문서 {index}",
            source_name=f"doc-{index}.pdf",
            source_uri=f"https://school.example/{index}",
        ),
        source_location=PageLocation(page=index, span=CharSpan(0, 10)),
        retrieval_score=score,
    )


def candidate(index: int, *, score: float | None = None) -> RetrievalCandidate:
    return RetrievalCandidate.from_evidence(evidence(index, score=score or 0.0))


def passage(document: str, chunk: str) -> RetrievalCandidate:
    """A passage of `document`; several chunks of one document are allowed."""
    return RetrievalCandidate(
        document_id=document,
        chunk_id=chunk,
        content=f"{document}/{chunk}",
        source=SourceRef(source_type="PDF", title=document, source_name=f"{document}.pdf"),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
    )


def passage_evidence(document: str, chunk: str) -> RetrievedEvidence:
    return passage(document, chunk).to_evidence("ev-001", score=0.5)


class FakeEmbedding:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def embed_documents(self, texts: Sequence[str]):
        raise AssertionError("retrieval must not use the document path")

    def embed_query(self, text: str):
        self.queries.append(text)
        return [1.0, 0.0]


class FakeDenseSearch:
    def __init__(self, results: list[RetrievedEvidence]) -> None:
        self.results = results
        self.calls: list[int] = []

    def search(self, query_vector, *, top_k: int):
        self.calls.append(top_k)
        return self.results[:top_k]


class FakeSparseSearch:
    def __init__(self, results: list[RetrievalCandidate], error: Exception | None = None) -> None:
        self.results = results
        self.error = error
        self.calls: list[tuple[str, int]] = []

    def search(self, query_text: str, *, top_k: int):
        self.calls.append((query_text, top_k))
        if self.error is not None:
            raise self.error
        return self.results[:top_k]


class FakeLegs:
    """`HybridReadPort` over two fakes; the one-generation guarantee is
    `test_hybrid_read_generation.py`'s subject, not this file's."""

    def __init__(self, dense: FakeDenseSearch, sparse: FakeSparseSearch) -> None:
        self.dense = dense
        self.sparse = sparse

    def read(self, query_vector, query_text: str, *, top_k: int) -> HybridLegResults:
        return HybridLegResults(
            dense=tuple(
                RetrievalCandidate.from_evidence(item)
                for item in self.dense.search(query_vector, top_k=top_k)
            ),
            sparse=tuple(self.sparse.search(query_text, top_k=top_k)),
        )


class ConcatFusion:
    """Not RRF: dense documents, then unseen sparse ones, scored by position."""

    def __init__(self) -> None:
        self.calls: list[tuple[tuple[RankedCandidates, ...], int]] = []

    def fuse(self, rankings, *, limit):
        rankings = tuple(rankings)
        self.calls.append((rankings, limit))
        order: list[str] = []
        for ranking in rankings:
            for item in ranking.candidates:
                if item.document_id not in order:
                    order.append(item.document_id)
        return [
            FusedDocument(document_id=document, score=1.0 / position)
            for position, document in enumerate(order[:limit], start=1)
        ]


class FixedFusion:
    def __init__(self, output: list[FusedDocument]) -> None:
        self.output = output

    def fuse(self, rankings, *, limit):
        return self.output


class FakeReranker:
    def __init__(self, scores: dict[str, float] | list[float]) -> None:
        self.scores = scores
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def score(self, query: str, passages: Sequence[str]):
        self.calls.append((query, tuple(passages)))
        if isinstance(self.scores, list):
            return self.scores
        return [self.scores[passage] for passage in passages]


def hybrid_service(
    *,
    dense: list[RetrievedEvidence] | None = None,
    sparse: FakeSparseSearch | None = None,
    fusion: FusionPolicy | None = None,
    reranker: RerankerPort | None = None,
    depth: int = 4,
    default_top_k: int = 3,
):
    embedding = FakeEmbedding()
    dense_search = FakeDenseSearch(dense if dense is not None else [evidence(1), evidence(2)])
    sparse = sparse or FakeSparseSearch([candidate(3), candidate(1)])
    fusion = fusion or ConcatFusion()
    service = RetrievalService(
        embedding,
        dense_search,
        default_top_k=default_top_k,
        hybrid=HybridComponents(
            legs=FakeLegs(dense_search, sparse),
            fusion=fusion,
            candidate_depth=depth,
            reranker=reranker,
        ),
    )
    return service, embedding, dense_search, sparse, fusion


# --------------------------------------------------------------- Dense baseline


def test_dense_is_the_default_mode_and_passes_search_results_through_unchanged() -> None:
    # Invariant A: the Phase 1 path returns the very objects SearchPort built —
    # no re-wrapping, re-scoring or re-numbering — so S0 equivalence holds.
    results = [evidence(1, score=0.9), evidence(2, score=0.4)]
    service = RetrievalService(FakeEmbedding(), FakeDenseSearch(results), default_top_k=5)
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert service.mode is RetrievalMode.DENSE
    assert result.trace.strategy == DENSE_STRATEGY == "DENSE"
    assert all(got is sent for got, sent in zip(result.evidence, results, strict=True))


def test_the_default_configuration_selects_dense() -> None:
    assert Settings().retrieval_mode == RetrievalMode.DENSE
    assert load_settings({}).retrieval_mode == RetrievalMode.DENSE
    stack = build_stack(Settings(), embedding=FakeEmbedding())
    assert stack.retrieval.mode is RetrievalMode.DENSE


@pytest.mark.parametrize("mode", ["HYBRID_RERANK", "hybrid_rerank"])
def test_the_rerank_mode_runs_with_its_reranker_or_fails_rather_than_run_as_hybrid(
    mode: str, monkeypatch
) -> None:
    # Invariant F, fail-closed (M4-6): the mode assembles with its reranker, and
    # a reranker that cannot be built stops start-up. Degrading to HYBRID or
    # DENSE would make a "reranked" run measure something else.
    from dask.composition_root import wiring

    settings = load_settings({"DASK_RETRIEVAL_MODE": mode})
    stack = build_stack(settings, embedding=FakeEmbedding(), reranker=FakeReranker([]))
    assert stack.retrieval.mode is RetrievalMode.HYBRID_RERANK

    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "reranker unavailable")

    def unavailable(settings):
        raise failure

    monkeypatch.setattr(wiring, "build_reranker", unavailable)
    with pytest.raises(SystemFailure) as caught:
        build_stack(settings, embedding=FakeEmbedding())
    assert caught.value is failure


def test_an_unknown_retrieval_mode_is_refused_at_load_time() -> None:
    with pytest.raises(ValueError, match="retrieval_mode"):
        load_settings({"DASK_RETRIEVAL_MODE": "BM25"})


# --------------------------------------------------------------- Port contracts


def test_the_dense_port_still_takes_a_vector_and_the_hybrid_read_takes_both() -> None:
    dense = inspect.signature(SearchPort.search).parameters
    hybrid = inspect.signature(HybridReadPort.read).parameters
    assert list(dense)[1] == "query_vector"
    assert list(hybrid) == ["self", "query_vector", "query_text", "top_k"]
    assert hybrid["query_text"].annotation == "str"


def test_the_reranker_port_scores_text_and_never_sees_evidence_identity() -> None:
    parameters = inspect.signature(RerankerPort.score).parameters
    assert list(parameters) == ["self", "query", "passages"]


def test_fakes_satisfy_the_phase_2_protocols() -> None:
    assert isinstance(FakeLegs(FakeDenseSearch([]), FakeSparseSearch([])), HybridReadPort)
    assert isinstance(ConcatFusion(), FusionPolicy)
    assert isinstance(FakeReranker([]), RerankerPort)


def test_candidate_depth_has_no_default_and_must_be_positive() -> None:
    with pytest.raises(TypeError):
        HybridComponents(legs=FakeLegs(FakeDenseSearch([]), FakeSparseSearch([])), fusion=ConcatFusion())  # type: ignore[call-arg]
    with pytest.raises(ValueError):
        HybridComponents(
            legs=FakeLegs(FakeDenseSearch([]), FakeSparseSearch([])), fusion=ConcatFusion(), candidate_depth=0
        )


def test_a_candidate_round_trips_to_evidence_without_losing_traceability() -> None:
    original = evidence(4, score=0.25)
    restored = RetrievalCandidate.from_evidence(original).to_evidence("ev-001")
    assert restored.evidence_id == "ev-001"
    for field in ("document_id", "chunk_id", "content", "source", "source_location"):
        assert getattr(restored, field) == getattr(original, field)
    assert restored.retrieval_score == 0.25


# -------------------------------------------------------------- Hybrid seam


def test_sparse_receives_the_effective_query_text_and_fusion_both_rankings() -> None:
    # Invariant G: the sparse leg gets text, and the same §10 text the dense
    # leg embeds — including a §34 contextualized rewrite.
    service, embedding, dense_search, sparse, fusion = hybrid_service(depth=4)
    service.retrieve(
        QueryContext("그때는요?", CONTEXT_USED, contextualized_query="2026 개학일은?")
    )
    assert embedding.queries == ["2026 개학일은?"]
    assert sparse.calls == [("2026 개학일은?", 4)]
    assert dense_search.calls == [4]
    [(rankings, limit)] = fusion.calls
    assert limit == 4
    assert [r.retriever for r in rankings] == [DENSE_RETRIEVER, SPARSE_RETRIEVER]
    assert [c.chunk_id for c in rankings[0].candidates] == ["c0-1", "c0-2"]
    assert [c.chunk_id for c in rankings[1].candidates] == ["c0-3", "c0-1"]
    # Dense scores survive into the candidate; evidence ids do not exist yet.
    assert rankings[0].candidates[0].score == 0.5
    assert not hasattr(rankings[0].candidates[0], "evidence_id")


# ------------------------------------------------- Ranking unit: the document


def test_depth_must_be_able_to_fill_top_k() -> None:
    components = HybridComponents(
        legs=FakeLegs(FakeDenseSearch([]), FakeSparseSearch([])), fusion=ConcatFusion(), candidate_depth=3
    )
    with pytest.raises(ValueError, match="at least top_k"):
        RetrievalService(
            FakeEmbedding(), FakeDenseSearch([]), default_top_k=5, hybrid=components
        )
    service, embedding, dense_search, sparse, _ = hybrid_service(depth=4)
    with pytest.raises(RequestError, match="candidate_depth"):
        service.retrieve(QueryContext("q", NO_CONTEXT), top_k=5)
    # Refused before anything is embedded or searched.
    assert embedding.queries == [] and dense_search.calls == [] and sparse.calls == []


def test_a_leg_listing_one_document_twice_is_a_store_failure() -> None:
    # A chunk-level leg would let one document win fusion by volume.
    sparse = FakeSparseSearch([passage("doc-a", "c1"), passage("doc-a", "c4")])
    service, *_ = hybrid_service(sparse=sparse)
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_fusion_identity_is_the_document_and_each_leg_keeps_its_passage() -> None:
    dense = [passage_evidence("doc-a", "c8"), passage_evidence("doc-b", "c7")]
    sparse = FakeSparseSearch([passage("doc-b", "c2"), passage("doc-a", "c3")])
    service, *_ = hybrid_service(dense=dense, sparse=sparse)
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    # One evidence item per document, even though the legs chose different chunks.
    assert [e.document_id for e in result.evidence] == ["doc-a", "doc-b"]
    # doc-a: dense rank 1 (c8) beats sparse rank 2 (c3).
    # doc-b: sparse rank 1 (c2) beats dense rank 2 (c7).
    assert [e.chunk_id for e in result.evidence] == ["c8", "c2"]
    assert result.evidence[1].content == "doc-b/c2"


def test_an_exact_rank_tie_picks_the_lexically_smallest_chunk() -> None:
    document = DocumentCandidate(
        document_id="doc-a",
        contributions=(
            LegContribution(retriever="DENSE", rank=2, passage=passage("doc-a", "c9")),
            LegContribution(retriever="SPARSE", rank=2, passage=passage("doc-a", "c10")),
        ),
        score=0.1,
    )
    # Ranks decide, never raw scores from different scales; "c10" < "c9".
    assert document.representative.chunk_id == "c10"


def test_a_document_candidate_cannot_mix_documents_or_repeat_a_leg() -> None:
    with pytest.raises(ValueError):
        DocumentCandidate(
            document_id="doc-a",
            contributions=(LegContribution("DENSE", 1, passage("doc-b", "c1")),),
            score=0.1,
        )
    with pytest.raises(ValueError):
        DocumentCandidate(
            document_id="doc-a",
            contributions=(
                LegContribution("DENSE", 1, passage("doc-a", "c1")),
                LegContribution("DENSE", 2, passage("doc-a", "c2")),
            ),
            score=0.1,
        )


def test_hybrid_evidence_is_numbered_from_the_final_order_and_keeps_its_source() -> None:
    service, *_ = hybrid_service()
    result = service.retrieve(QueryContext("q", NO_CONTEXT), top_k=2)
    assert service.mode is RetrievalMode.HYBRID
    assert result.trace.strategy == "HYBRID"
    assert [e.evidence_id for e in result.evidence] == ["ev-001", "ev-002"]
    assert [e.chunk_id for e in result.evidence] == ["c0-1", "c0-2"]
    first = result.evidence[0]
    assert first.source == evidence(1).source
    assert first.source_location == evidence(1).source_location
    assert first.retrieval_score == 1.0  # the fused score, not the dense one


def test_the_reranker_reorders_and_an_exact_tie_keeps_the_fused_order() -> None:
    reranker = FakeReranker({"content 1": 0.2, "content 2": 0.7, "content 3": 0.7})
    service, *_ = hybrid_service(reranker=reranker)
    result = service.retrieve(QueryContext("질문", NO_CONTEXT))
    assert service.mode is RetrievalMode.HYBRID_RERANK
    assert result.trace.strategy == "HYBRID_RERANK"
    assert reranker.calls == [("질문", ("content 1", "content 2", "content 3"))]
    assert [e.chunk_id for e in result.evidence] == ["c0-2", "c0-3", "c0-1"]
    assert [e.retrieval_score for e in result.evidence] == [0.7, 0.7, 0.2]
    assert result.evidence[0].source == evidence(2).source


def test_hybrid_retrieval_is_deterministic() -> None:
    reranker = FakeReranker({"content 1": 0.5, "content 2": 0.5, "content 3": 0.5})
    service, *_ = hybrid_service(reranker=reranker)
    first = service.retrieve(QueryContext("q", NO_CONTEXT))
    second = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert first == second
    assert [e.chunk_id for e in first.evidence] == ["c0-1", "c0-2", "c0-3"]


def test_an_empty_hybrid_retrieval_is_a_normal_result() -> None:
    reranker = FakeReranker([])
    service, *_ = hybrid_service(
        dense=[], sparse=FakeSparseSearch([]), reranker=reranker
    )
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert result.is_empty
    assert reranker.calls == []


# ------------------------------------------------------------ Fail closed


def test_a_sparse_failure_propagates_instead_of_falling_back_to_dense() -> None:
    failure = SystemFailure(FailedComponent.SEARCH_STORE, "sparse index unavailable")
    service, *_ = hybrid_service(sparse=FakeSparseSearch([], error=failure))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value is failure


def test_legs_that_disagree_about_a_chunk_are_a_store_failure() -> None:
    # Both indexes must hold the same P0/C0 chunks; a divergence is refused.
    drifted = RetrievalCandidate(
        document_id="doc-1",
        chunk_id="c0-1",
        content="different text",
        source=evidence(1).source,
        source_location=evidence(1).source_location,
    )
    service, *_ = hybrid_service(sparse=FakeSparseSearch([drifted]))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_a_sparse_leg_that_breaks_its_port_contract_is_a_store_failure() -> None:
    class Overfull(FakeSparseSearch):
        def search(self, query_text, *, top_k):
            return [candidate(i) for i in range(1, top_k + 2)]

    service, *_ = hybrid_service(sparse=Overfull([]))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE


@pytest.mark.parametrize(
    "output",
    [
        [FusedDocument("doc-9", 1.0)],  # a document no leg retrieved
        [FusedDocument("doc-1", 1.0), FusedDocument("doc-1", 0.5)],  # duplicate
        [FusedDocument("doc-1", "0.5")],  # type: ignore[arg-type]
        [FusedDocument("doc-1", None)],  # type: ignore[arg-type]
        [FusedDocument("doc-1", True)],
        [FusedDocument("doc-1", float("nan"))],
        [FusedDocument("doc-1", float("inf"))],
        [FusedDocument("doc-1", float("-inf"))],
        [FusedDocument(f"doc-{i}", 1.0) for i in (1, 2, 3, 1, 2)],  # over limit
    ],
)
def test_fusion_output_that_breaks_its_contract_is_refused(output) -> None:
    service, *_ = hybrid_service(fusion=FixedFusion(output))
    # Exactly ValueError — a TypeError escaping `math.isfinite` would be a
    # different failure class for the same contract violation.
    with pytest.raises(ValueError) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert type(caught.value) is ValueError


@pytest.mark.parametrize("scores", [[0.1], [0.1, 0.2, float("nan")], [True, 0.2, 0.3]])
def test_a_reranker_that_breaks_its_port_contract_is_a_provider_failure(scores) -> None:
    service, *_ = hybrid_service(reranker=FakeReranker(scores))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_leg_results_of_the_wrong_type_are_a_store_failure() -> None:
    class Broken(FakeLegs):
        def read(self, query_vector, query_text, *, top_k):
            return {"dense": (), "sparse": ()}

    service = RetrievalService(
        FakeEmbedding(),
        FakeDenseSearch([]),
        default_top_k=3,
        hybrid=HybridComponents(
            legs=Broken(FakeDenseSearch([]), FakeSparseSearch([])),
            fusion=ConcatFusion(),
            candidate_depth=4,
        ),
    )
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE


def impossible_mode(**overrides) -> Settings:
    """Settings carrying a mode no code assembles.

    Since M4-6 every `RetrievalMode` is assemblable and `Settings` refuses
    unknown names, so the entry-point rule is exercised by bypassing that
    validation — the rule must still hold if the two ever drift apart.
    """
    settings = Settings(**overrides)
    object.__setattr__(settings, "retrieval_mode", "BM25")
    return settings


def test_create_app_refuses_an_impossible_mode_at_startup() -> None:
    from dask.api.app import create_app

    with pytest.raises(ValueError, match="not assemblable"):
        create_app(impossible_mode())


def test_create_app_starts_in_the_default_dense_mode() -> None:
    from dask.api.app import create_app

    app = create_app(Settings())
    assert app.state.settings.retrieval_mode == RetrievalMode.DENSE


def test_the_chat_runtime_refuses_an_impossible_mode_before_loading_anything(
    tmp_path,
) -> None:
    from dask.composition_root.wiring import build_chat_runtime

    # A manifest path that does not exist: reaching the corpus load would raise
    # a different error, so this proves the mode is refused first.
    settings = impossible_mode(corpus_manifest_path=str(tmp_path / "manifest.jsonl"))
    with pytest.raises(ValueError, match="not assemblable"):
        build_chat_runtime(settings, llm=object(), embedding=FakeEmbedding())  # type: ignore[arg-type]
