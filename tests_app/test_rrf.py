"""Reciprocal Rank Fusion — M4-3.

Unit tests of `ReciprocalRankFusionPolicy` and of how `RetrievalService` turns
its output into evidence. Every expected score is written out by hand as
`1/(k + rank)` terms, never computed with the policy under test.
"""

from __future__ import annotations

import itertools
import math
import random

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.fusion import FusedDocument, FusionPolicy, RankedCandidates
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.rrf import (
    FUSION_ID,
    RRF_K,
    ReciprocalRankFusionPolicy,
    reciprocal_rank,
)
from dask.ai.retrieval.service import (
    DENSE_RETRIEVER,
    SPARSE_RETRIEVER,
    HybridComponents,
    RetrievalService,
)
from dask.ai.ports.search import HybridLegResults

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)


def passage(document: str, chunk: str | None = None, *, score: float | None = None):
    chunk = f"{document}-c1" if chunk is None else chunk
    return RetrievalCandidate(
        document_id=document,
        chunk_id=chunk,
        content=f"{document}/{chunk}",
        source=SourceRef(source_type="PDF", title=document, source_name=f"{document}.pdf"),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
        score=score,
    )


def leg(retriever: str, *documents: str) -> RankedCandidates:
    return RankedCandidates(retriever, tuple(passage(document) for document in documents))


def fuse(*rankings: RankedCandidates, limit: int = 20, k: float = RRF_K):
    return tuple(ReciprocalRankFusionPolicy(k).fuse(rankings, limit=limit))


def as_pairs(rows) -> list[tuple[str, float]]:
    return [(row.document_id, row.score) for row in rows]


# ------------------------------------------------------------- identity


def test_the_provisional_constant_is_identified_for_run_records() -> None:
    assert RRF_K == 60
    assert FUSION_ID == "rrf-k=60"
    assert ReciprocalRankFusionPolicy().fusion_id == FUSION_ID
    assert ReciprocalRankFusionPolicy(20).fusion_id == "rrf-k=20"


def test_the_policy_satisfies_the_fusion_contract() -> None:
    assert isinstance(ReciprocalRankFusionPolicy(), FusionPolicy)


# ------------------------------------------------------------ formula oracle


def test_the_worked_example_matches_the_hand_computed_scores() -> None:
    # Dense A=1 B=2, sparse B=1 C=2, k = 60.
    fused = fuse(leg(DENSE_RETRIEVER, "A", "B"), leg(SPARSE_RETRIEVER, "B", "C"))
    assert as_pairs(fused) == [
        ("B", 1 / 62 + 1 / 61),
        ("A", 1 / 61),
        ("C", 1 / 62),
    ]


def test_another_k_changes_only_the_constant() -> None:
    fused = fuse(leg("DENSE", "A", "B"), leg("SPARSE", "B", "C"), k=20)
    assert as_pairs(fused) == [("B", 1 / 22 + 1 / 21), ("A", 1 / 21), ("C", 1 / 22)]


def test_identical_rankings_double_every_term_and_keep_the_order() -> None:
    fused = fuse(leg("DENSE", "A", "B", "C"), leg("SPARSE", "A", "B", "C"))
    assert as_pairs(fused) == [("A", 2 / 61), ("B", 2 / 62), ("C", 2 / 63)]


def test_disjoint_rankings_interleave_by_rank_then_document_id() -> None:
    fused = fuse(leg("DENSE", "D1", "D2"), leg("SPARSE", "S1", "S2"))
    # Equal ranks give exactly equal scores; the document_id breaks the tie.
    assert as_pairs(fused) == [("D1", 1 / 61), ("S1", 1 / 61), ("D2", 1 / 62), ("S2", 1 / 62)]


def test_partially_overlapping_rankings() -> None:
    fused = fuse(leg("DENSE", "A", "B", "C", "D"), leg("SPARSE", "C", "E", "A"))
    assert as_pairs(fused) == [
        ("A", 1 / 61 + 1 / 63),
        ("C", 1 / 63 + 1 / 61),
        ("B", 1 / 62),
        ("E", 1 / 62),
        ("D", 1 / 64),
    ]
    # A and C carry the same two terms in the opposite legs: an exact tie.
    assert fused[0].score == fused[1].score


def test_a_consensus_document_outranks_every_single_leg_document_at_depth_20() -> None:
    # The property the k/depth choice relies on: 2/(k+20) > 1/(k+1) at k = 60.
    dense = [f"d{i:02d}" for i in range(1, 20)] + ["both"]
    sparse = [f"s{i:02d}" for i in range(1, 20)] + ["both"]
    fused = fuse(leg("DENSE", *dense), leg("SPARSE", *sparse), limit=40)
    assert fused[0] == FusedDocument("both", 2 / 80)


# -------------------------------------------------------------- short legs


def test_one_empty_leg_is_the_other_leg_in_its_own_order() -> None:
    fused = fuse(leg("DENSE", "B", "A", "C"), leg("SPARSE"))
    assert as_pairs(fused) == [("B", 1 / 61), ("A", 1 / 62), ("C", 1 / 63)]


def test_both_legs_empty_is_an_empty_fusion() -> None:
    assert fuse(leg("DENSE"), leg("SPARSE")) == ()


def test_a_document_only_one_leg_returned_is_still_a_candidate() -> None:
    fused = fuse(leg("DENSE", "A", "B", "C"), leg("SPARSE", "B"))
    assert as_pairs(fused) == [("B", 1 / 62 + 1 / 61), ("A", 1 / 61), ("C", 1 / 63)]


def test_a_sparse_leg_shorter_than_the_dense_leg_fuses_normally() -> None:
    fused = fuse(leg("DENSE", "A", "B", "C", "D", "E"), leg("SPARSE", "D"))
    assert [row.document_id for row in fused] == ["D", "A", "B", "C", "E"]
    assert fused[0].score == 1 / 64 + 1 / 61


def test_limit_truncates_after_ordering() -> None:
    fused = fuse(leg("DENSE", "A", "B", "C"), leg("SPARSE", "C", "B"), limit=2)
    # C (ranks 3, 1) = 0.0322664 edges out B (ranks 2, 2) = 0.0322581; A is cut.
    assert as_pairs(fused) == [("C", 1 / 63 + 1 / 61), ("B", 1 / 62 + 1 / 62)]


# ------------------------------------------------------------- determinism


def test_an_exact_score_tie_is_broken_by_document_id_not_by_leg_order() -> None:
    forward = fuse(leg("DENSE", "zeta", "alpha"), leg("SPARSE", "alpha", "zeta"))
    backward = fuse(leg("SPARSE", "alpha", "zeta"), leg("DENSE", "zeta", "alpha"))
    assert forward == backward
    assert [row.document_id for row in forward] == ["alpha", "zeta"]
    assert forward[0].score == forward[1].score


def test_the_result_does_not_depend_on_the_order_the_legs_arrive_in() -> None:
    rng = random.Random(4302)
    documents = [f"doc-{i:02d}" for i in range(30)]
    for _ in range(50):
        legs = [
            leg(name, *rng.sample(documents, rng.randint(0, 20)))
            for name in ("DENSE", "SPARSE", "THIRD")
        ]
        results = {fuse(*order) for order in itertools.permutations(legs)}
        assert len(results) == 1


def test_scores_are_exactly_rounded_sums() -> None:
    fused = fuse(leg("DENSE", "A"), leg("SPARSE", "B", "A"), leg("THIRD", "C", "D", "A"))
    assert fused[0] == FusedDocument("A", math.fsum([1 / 61, 1 / 62, 1 / 63]))


def test_leg_scores_are_never_read() -> None:
    # Ranks only: a leg's own scale (cosine, BM25) cannot move the fusion.
    low = RankedCandidates("DENSE", (passage("A", score=0.01), passage("B", score=0.001)))
    high = RankedCandidates("DENSE", (passage("A", score=900.0), passage("B", score=-5.0)))
    sparse = leg("SPARSE", "B")
    assert fuse(low, sparse) == fuse(high, sparse)


# --------------------------------------------------------------- refusals


def test_a_document_listed_twice_in_one_leg_is_refused() -> None:
    with pytest.raises(ValueError, match="each document once"):
        leg("DENSE", "A", "B", "A")


def test_the_same_leg_fused_twice_is_refused() -> None:
    with pytest.raises(ValueError, match="once"):
        fuse(leg("DENSE", "A"), leg("DENSE", "B"))


@pytest.mark.parametrize("rank", [0, -1, True, 1.0, "1"])
def test_an_invalid_rank_is_refused(rank) -> None:
    with pytest.raises(ValueError, match="1-based"):
        reciprocal_rank(rank)


def test_reciprocal_rank_is_one_over_k_plus_rank() -> None:
    assert reciprocal_rank(1) == 1 / 61
    assert reciprocal_rank(20, 60) == 1 / 80


@pytest.mark.parametrize("k", [0, -60, math.inf, math.nan, True, "60"])
def test_an_invalid_constant_is_refused(k) -> None:
    with pytest.raises(ValueError, match="finite positive"):
        ReciprocalRankFusionPolicy(k)


@pytest.mark.parametrize("limit", [0, -1, True, 2.0])
def test_an_invalid_limit_is_refused(limit) -> None:
    with pytest.raises(ValueError, match="limit"):
        ReciprocalRankFusionPolicy().fuse([leg("DENSE", "A")], limit=limit)


def test_something_other_than_a_ranking_is_refused() -> None:
    with pytest.raises(ValueError, match="RankedCandidates"):
        ReciprocalRankFusionPolicy().fuse([("DENSE", [passage("A")])], limit=5)  # type: ignore[list-item]


# ============================================= RRF inside RetrievalService


class FakeEmbedding:
    def embed_documents(self, texts):
        return [[1.0, 0.0] for _ in texts]

    def embed_query(self, text):
        return [1.0, 0.0]


class UnusedDenseSearch:
    def search(self, query_vector, *, top_k):
        raise AssertionError("HYBRID reads through HybridReadPort, never SearchPort")


class FixedLegs:
    def __init__(self, dense, sparse) -> None:
        self.dense = tuple(dense)
        self.sparse = tuple(sparse)
        self.calls: list[int] = []

    def read(self, query_vector, query_text, *, top_k):
        self.calls.append(top_k)
        return HybridLegResults(dense=self.dense[:top_k], sparse=self.sparse[:top_k])


def hybrid_service(dense, sparse, *, depth: int = 20, top_k: int = 5):
    legs = FixedLegs(dense, sparse)
    service = RetrievalService(
        FakeEmbedding(),
        UnusedDenseSearch(),
        default_top_k=top_k,
        hybrid=HybridComponents(
            legs=legs, fusion=ReciprocalRankFusionPolicy(), candidate_depth=depth
        ),
    )
    return service, legs


def retrieve(service):
    return service.retrieve(QueryContext("질문", NO_CONTEXT))


def test_the_representative_is_the_better_ranked_legs_passage_dense_first() -> None:
    # Dense ranks doc-x first with c8, sparse ranks it second with c2 → c8.
    service, _ = hybrid_service(
        dense=[passage("doc-x", "c8", score=0.2), passage("doc-y", "y1", score=0.1)],
        sparse=[passage("doc-y", "y1", score=9.0), passage("doc-x", "c2", score=8.0)],
    )
    evidence = {item.document_id: item for item in retrieve(service).evidence}
    assert evidence["doc-x"].chunk_id == "c8"


def test_the_representative_is_the_better_ranked_legs_passage_sparse_first() -> None:
    # Dense ranks doc-x second with c8, sparse ranks it first with c2 → c2,
    # even though the dense raw score is the larger number.
    service, _ = hybrid_service(
        dense=[passage("doc-y", "y1", score=0.9), passage("doc-x", "c8", score=0.8)],
        sparse=[passage("doc-x", "c2", score=0.1), passage("doc-y", "y1", score=0.05)],
    )
    evidence = {item.document_id: item for item in retrieve(service).evidence}
    assert evidence["doc-x"].chunk_id == "c2"


def test_a_rank_tie_between_legs_picks_the_lexically_smallest_chunk() -> None:
    service, _ = hybrid_service(
        dense=[passage("doc-x", "c8", score=0.9)],
        sparse=[passage("doc-x", "c2", score=0.1)],
    )
    assert retrieve(service).evidence[0].chunk_id == "c2"
    service, _ = hybrid_service(
        dense=[passage("doc-x", "c2", score=0.9)],
        sparse=[passage("doc-x", "c8", score=0.1)],
    )
    assert retrieve(service).evidence[0].chunk_id == "c2"


def test_hybrid_evidence_carries_the_fused_score_and_the_final_order() -> None:
    service, legs = hybrid_service(
        dense=[passage(d, score=0.9 - i / 10) for i, d in enumerate("ABCDE")],
        sparse=[passage("D", score=12.5)],
    )
    result = retrieve(service)
    assert legs.calls == [20]  # each leg is read at candidate_depth, not top_k
    assert result.trace.strategy == "HYBRID"
    assert [item.document_id for item in result.evidence] == ["D", "A", "B", "C", "E"]
    assert [item.evidence_id for item in result.evidence] == [f"ev-{i:03d}" for i in range(1, 6)]
    # retrieval_score is the stage's own score: RRF, not cosine and not BM25.
    assert result.evidence[0].retrieval_score == 1 / 64 + 1 / 61
    assert result.evidence[1].retrieval_score == 1 / 61


def test_top_k_is_applied_after_fusion_over_candidate_depth() -> None:
    dense = [passage(f"d{i:02d}") for i in range(1, 21)]
    # The sparse leg's only hit sits at dense rank 20, far below top_k.
    service, _ = hybrid_service(dense=dense, sparse=[passage("d20")], top_k=3)
    result = retrieve(service)
    assert [item.document_id for item in result.evidence] == ["d20", "d01", "d02"]
    assert result.trace.requested_top_k == 3
    assert result.trace.returned_count == 3


def test_an_empty_hybrid_retrieval_is_a_normal_empty_result() -> None:
    service, _ = hybrid_service(dense=[], sparse=[])
    result = retrieve(service)
    assert result.is_empty and result.trace.strategy == "HYBRID"
