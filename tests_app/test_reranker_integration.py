"""HYBRID_RERANK integration — M4-6.

Two halves:

  - composition: only HYBRID_RERANK constructs and calls a reranker; DENSE and
    HYBRID build none; a reranker that cannot load fails start-up instead of
    leaving a HYBRID (or DENSE) stack behind.
  - ranking: `RetrievalService` reorders the fused candidates by the reranker's
    scores, keeps the fused order on an exact tie, numbers evidence from the
    final order, and refuses — never truncates or sorts — a score list of the
    wrong length or with a non-finite value.

The reranker here is a fake; the adapter's own contract is
`test_reranker_adapter.py` and a real-model smoke is `test_reranker_smoke.py`.
No real model is loaded: the one load attempted points at an empty cache.
"""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.fusion import FusedDocument
from dask.ai.retrieval.service import RetrievalMode
from dask.api.app import create_app
from dask.composition_root import Settings, load_settings
from dask.composition_root import wiring
from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.wiring import (
    build_chat_runtime,
    build_document_registry,
    build_stack,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.reranking.transformers_bge import TransformersBgeReranker
from tests_app.test_document_api import ScriptedLLM
from tests_app.test_hybrid_bm25_publication import CORPUS, CountingEmbedding, PlainTextParser
from tests_app.test_retrieval_extension import (
    FakeReranker,
    FakeSparseSearch,
    FixedFusion,
    candidate,
    hybrid_service,
)

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)


# ================================================================ composition


class CountingReranker:
    """Stands in for the loaded BGE model; scores rise with input position."""

    constructed = 0

    def __init__(self) -> None:
        type(self).constructed += 1
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def score(self, query: str, passages: Sequence[str]):
        self.calls.append((query, tuple(passages)))
        return [float(position) for position in range(len(passages))]


@pytest.fixture
def counted_loads(monkeypatch):
    """Replace the real loader so a constructed reranker is counted, not loaded."""
    CountingReranker.constructed = 0
    loads: list[dict] = []

    def load(cls, **kwargs):
        loads.append(kwargs)
        return CountingReranker()

    monkeypatch.setattr(TransformersBgeReranker, "load", classmethod(load))
    return loads


def loaded_stack(mode: str, **overrides):
    stack = build_stack(
        Settings(retrieval_mode=mode, log_level="WARNING", **overrides),
        embedding=CountingEmbedding(),
    )
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=stack.embedding,
        search_index=stack.search_index,
        sparse_index=stack.sparse_index,
        documents=CORPUS,
        registry=build_document_registry(stack.search_index),
    )
    return stack


@pytest.mark.parametrize(
    "mode,constructed", [("DENSE", 0), ("HYBRID", 0), ("HYBRID_RERANK", 1)]
)
def test_only_hybrid_rerank_constructs_and_calls_a_reranker(
    counted_loads, mode: str, constructed: int
) -> None:
    stack = loaded_stack(mode)
    reranker = stack.retrieval._hybrid.reranker if stack.retrieval._hybrid else None
    result = stack.retrieval.retrieve(QueryContext("기숙사 귀사", NO_CONTEXT))
    assert stack.retrieval.mode.value == result.trace.strategy == mode
    assert CountingReranker.constructed == len(counted_loads) == constructed
    if constructed:
        assert isinstance(reranker, CountingReranker)
        assert len(reranker.calls) == 1 and reranker.calls[0][0] == "기숙사 귀사"
    else:
        assert reranker is None


def test_hybrid_rerank_runs_the_hybrid_path_then_reorders_by_the_reranker(counted_loads) -> None:
    query = QueryContext("기숙사 귀사", NO_CONTEXT)
    fused = loaded_stack("HYBRID").retrieval.retrieve(query)
    reranked_stack = loaded_stack("HYBRID_RERANK")
    reranked = reranked_stack.retrieval.retrieve(query)
    # The reranker saw the fused candidates' representative passages, in fused order …
    (_, passages), = reranked_stack.retrieval._hybrid.reranker.calls
    assert list(passages) == [e.content for e in fused.evidence]
    # … and, scoring later positions higher, reversed them; nothing was lost or changed.
    assert [e.chunk_id for e in reranked.evidence] == [e.chunk_id for e in fused.evidence][::-1]
    assert [e.retrieval_score for e in reranked.evidence] == [1.0, 0.0]
    assert [e.evidence_id for e in reranked.evidence] == ["ev-001", "ev-002"]


def test_the_reranker_is_loaded_from_the_configured_cache(counted_loads) -> None:
    build_stack(
        Settings(
            retrieval_mode="HYBRID_RERANK",
            reranker_cache_dir="/models/hf",
            reranker_local_files_only=True,
        ),
        embedding=CountingEmbedding(),
    )
    assert counted_loads == [{"cache_dir": "/models/hf", "local_files_only": True}]


def test_the_reranker_cache_settings_are_read_from_the_environment() -> None:
    settings = load_settings(
        {"DASK_RERANKER_CACHE_DIR": "/models/hf", "DASK_RERANKER_LOCAL_FILES_ONLY": "1"}
    )
    assert (settings.reranker_cache_dir, settings.reranker_local_files_only) == ("/models/hf", True)
    assert (Settings().reranker_cache_dir, Settings().reranker_local_files_only) == (None, False)


@pytest.mark.parametrize("mode", ["DENSE", "HYBRID"])
def test_a_reranker_supplied_to_another_mode_is_refused_not_ignored(mode: str) -> None:
    with pytest.raises(ValueError, match="only HYBRID_RERANK"):
        build_stack(
            Settings(retrieval_mode=mode), embedding=CountingEmbedding(), reranker=FakeReranker([])
        )


def test_an_injected_reranker_is_used_without_loading_one(counted_loads) -> None:
    supplied = FakeReranker([])
    stack = build_stack(
        Settings(retrieval_mode="HYBRID_RERANK"), embedding=CountingEmbedding(), reranker=supplied
    )
    assert stack.retrieval._hybrid.reranker is supplied
    assert counted_loads == []


def unloadable(tmp_path, **overrides) -> Settings:
    # A real load against an empty, offline cache: the pinned revision is not there.
    return Settings(
        retrieval_mode="HYBRID_RERANK",
        reranker_cache_dir=str(tmp_path / "empty-hf-cache"),
        reranker_local_files_only=True,
        log_level="WARNING",
        **overrides,
    )


@pytest.mark.parametrize("build", ["stack", "runtime"])
def test_an_unloadable_reranker_fails_start_up_instead_of_running_as_hybrid(
    build: str, tmp_path, monkeypatch
) -> None:
    pytest.importorskip("torch", reason="the embedding extra is not installed")

    def no_embedding(settings):
        raise AssertionError("the reranker must fail before the embedding model loads")

    monkeypatch.setattr(wiring, "build_embedding", no_embedding)
    settings = unloadable(tmp_path)
    with pytest.raises(SystemFailure) as caught:
        if build == "stack":
            build_stack(settings)
        else:
            build_chat_runtime(settings, llm=ScriptedLLM())
    # Missing snapshot, or no CUDA on this host: either way the provider failed
    # at start-up and nothing was assembled under the HYBRID_RERANK name.
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_the_default_app_starts_in_hybrid_rerank_without_loading_a_reranker(
    monkeypatch,
) -> None:
    # `create_app` alone assembles no retrieval (as in HYBRID); the runtime
    # factories are where the reranker is built.
    def no_reranker(settings):
        raise AssertionError("create_app must not load a reranker")

    monkeypatch.setattr(wiring, "build_reranker", no_reranker)
    app = create_app(Settings(retrieval_mode="HYBRID_RERANK", log_level="WARNING"))
    assert app.state.settings.retrieval_mode == RetrievalMode.HYBRID_RERANK


# ==================================================================== ranking
#
# `hybrid_service()` fuses to A = doc-1, B = doc-2, C = doc-3 (fused order).


def test_the_reranker_reorders_the_fused_candidates_and_keeps_their_identity() -> None:
    fused, *_ = hybrid_service()
    before = fused.retrieve(QueryContext("q", NO_CONTEXT)).evidence
    reranker = FakeReranker({"content 1": 0.1, "content 2": 0.9, "content 3": 0.5})
    service, *_ = hybrid_service(reranker=reranker)
    after = service.retrieve(QueryContext("q", NO_CONTEXT)).evidence

    assert [e.document_id for e in before] == ["doc-1", "doc-2", "doc-3"]
    assert reranker.calls == [("q", ("content 1", "content 2", "content 3"))]
    assert [e.document_id for e in after] == ["doc-2", "doc-3", "doc-1"]  # B C A
    # Score i belongs to passage i: the evidence carries its own passage's score.
    assert [e.retrieval_score for e in after] == [0.9, 0.5, 0.1]
    # evidence_id follows the final rank, not the fused one.
    assert [e.evidence_id for e in after] == ["ev-001", "ev-002", "ev-003"]
    # Identity and the representative passage are exactly the fused candidate's.
    by_document = {e.document_id: e for e in before}
    for item in after:
        original = by_document[item.document_id]
        assert (item.chunk_id, item.content, item.source, item.source_location) == (
            original.chunk_id,
            original.content,
            original.source,
            original.source_location,
        )


def test_top_k_is_the_prefix_of_the_reranked_order() -> None:
    reranker = FakeReranker({"content 1": 0.1, "content 2": 0.9, "content 3": 0.5})
    service, *_ = hybrid_service(reranker=reranker)
    result = service.retrieve(QueryContext("q", NO_CONTEXT), top_k=2)
    # Every fused candidate is scored; truncation happens after reranking.
    assert len(reranker.calls[0][1]) == 3
    assert [e.document_id for e in result.evidence] == ["doc-2", "doc-3"]
    assert [e.evidence_id for e in result.evidence] == ["ev-001", "ev-002"]
    assert result.trace.requested_top_k == 2 and result.trace.returned_count == 2


def test_an_exact_tie_keeps_the_fused_order() -> None:
    service, *_ = hybrid_service(
        reranker=FakeReranker({"content 1": 1.0, "content 2": 1.0, "content 3": 0.5})
    )
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert [e.document_id for e in result.evidence] == ["doc-1", "doc-2", "doc-3"]  # A B C


def test_the_tie_break_is_the_fused_order_not_the_document_id() -> None:
    # Fused order C, A, B; every score equal. A lexical tie-break would give
    # A, B, C — the contract is that the reranker adds no tie-break of its own.
    fusion = FixedFusion(
        [FusedDocument("doc-3", 0.9), FusedDocument("doc-1", 0.8), FusedDocument("doc-2", 0.7)]
    )
    service, *_ = hybrid_service(fusion=fusion, reranker=FakeReranker([0.4, 0.4, 0.4]))
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert [e.document_id for e in result.evidence] == ["doc-3", "doc-1", "doc-2"]
    assert [e.retrieval_score for e in result.evidence] == [0.4, 0.4, 0.4]


@pytest.mark.parametrize("scores", [[0.9, 0.5], [0.9, 0.5, 0.1, 0.0], []])
def test_a_wrong_number_of_scores_fails_closed_instead_of_dropping_candidates(scores) -> None:
    # zip() would silently pair two scores with the first two of three
    # candidates and lose the third.
    service, *_ = hybrid_service(reranker=FakeReranker(scores))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert "scores for 3 passages" in str(caught.value)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_score_fails_closed_instead_of_an_undefined_sort(bad: float) -> None:
    service, *_ = hybrid_service(reranker=FakeReranker([0.2, bad, 0.1]))
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_reranker_failure_propagates_rather_than_returning_the_fused_order() -> None:
    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "reranker inference failed")

    class Failing:
        def score(self, query, passages):
            raise failure

    service, *_ = hybrid_service(reranker=Failing())
    with pytest.raises(SystemFailure) as caught:
        service.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value is failure


def test_a_single_candidate_is_still_scored() -> None:
    reranker = FakeReranker([3.5])
    service, *_ = hybrid_service(
        dense=[], sparse=FakeSparseSearch([candidate(3)]), reranker=reranker
    )
    result = service.retrieve(QueryContext("q", NO_CONTEXT))
    assert [e.document_id for e in result.evidence] == ["doc-3"]
    assert result.evidence[0].retrieval_score == 3.5
