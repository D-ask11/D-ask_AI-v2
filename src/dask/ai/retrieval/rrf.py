"""Reciprocal Rank Fusion — the Phase 2 `FusionPolicy` (M4-3).

    RRF(d) = Σ_{legs that returned d} 1 / (k + rank_leg(d))      rank 1-based

Only ranks enter the formula. A leg's own scores (dense cosine, BM25) are on
different scales and are never read, so RRF needs no score normalization and
cannot be skewed by one leg's score range. A document one leg did not return
gets no term from that leg; a leg that returned fewer documents than asked
(BM25 returns only lexical matches) is ordinary input, not an error.

## Constant `k` — provisional

`RRF_K = 60` (Cormack, Clarke & Büttcher, SIGIR 2009), the value most hybrid
search engines ship as their default. The M4-3 comparison, at the provisional
`candidate_depth` D = 20 (the deepest rank either leg can hold):

    k     rank 1   rank 5   rank 20   rank1/rank5   rank1/rank20
    20    0.0476   0.0400   0.0250    1.19          1.90
    60    0.0164   0.0154   0.0125    1.07          1.31
    100   0.0099   0.0095   0.0083    1.04          1.19

- For all three, D < k + 2, so 2/(k + D) > 1/(k + 1): a document both legs
  returned always outranks one only a single leg returned. Within that rule, k
  only changes how much position counts.
- k = 20 nearly halves a term between rank 1 and rank 20, so the fused order
  leans toward whichever leg ranked a document first.
- k = 100 leaves 19 % between rank 1 and rank 20. That is close to a vote
  count, where position within the list barely matters.
- k = 60 lies between the two and is the published, widely used default.

This is a reasoned default, not a tuned value. Its measurement belongs to the
Phase 2 benchmark (M4-4), and `FUSION_ID` names the constant a run used. The
boundary is D = k + 2 (62 for k = 60): at D = k + 2 a single-leg rank-1
document can tie a consensus document both legs ranked D (2/(k + D) =
1/(k + 1)), and the `document_id` tie-break may then put the single-leg
document first; for D > k + 2 it can strictly outrank it. So the two values
are revisited together.

## Determinism

Each document's terms are summed with `math.fsum`, which is correctly rounded
and so independent of the order the legs arrive in. Documents are ordered by
fused score descending, exact tie → `document_id` Unicode lexical ascending.
Nothing depends on dict or set iteration order.

Representative passages are not chosen here. The policy returns identities and
scores only, and `DocumentCandidate.representative` picks the best-ranked leg's
passage (`dask.ai.retrieval.fusion`). The fused score never selects a passage.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

from dask.ai.retrieval.fusion import FusedDocument, RankedCandidates

__all__ = ["FUSION_ID", "RRF_K", "ReciprocalRankFusionPolicy", "reciprocal_rank"]

RRF_K = 60
FUSION_ID = f"rrf-k={RRF_K}"


def _check_k(k: object) -> float:
    if isinstance(k, bool) or not isinstance(k, (int, float)) or not math.isfinite(k) or k <= 0:
        raise ValueError("the RRF constant k must be a finite positive number")
    return float(k)


def reciprocal_rank(rank: int, k: float = RRF_K) -> float:
    """One leg's term, `1 / (k + rank)`, for a 1-based `rank`."""
    if isinstance(rank, bool) or not isinstance(rank, int) or rank < 1:
        raise ValueError("rank must be a 1-based integer")
    return 1.0 / (_check_k(k) + rank)


class ReciprocalRankFusionPolicy:
    """`FusionPolicy`: document-level RRF over any number of leg rankings."""

    def __init__(self, k: float = RRF_K) -> None:
        self._k = _check_k(k)

    @property
    def k(self) -> float:
        return self._k

    @property
    def fusion_id(self) -> str:
        """What a run records as its fusion (`FUSION_ID` for the default `k`)."""
        return f"rrf-k={self._k:g}"

    def fuse(
        self, rankings: Sequence[RankedCandidates], *, limit: int
    ) -> Sequence[FusedDocument]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        retrievers = []
        terms: dict[str, list[float]] = {}
        for ranking in rankings:
            if not isinstance(ranking, RankedCandidates):
                raise ValueError("RRF fuses RankedCandidates")
            retrievers.append(ranking.retriever)
            # `RankedCandidates` already refuses a document listed twice in one
            # leg, so each leg contributes at most one term per document.
            for rank, candidate in enumerate(ranking.candidates, start=1):
                terms.setdefault(candidate.document_id, []).append(
                    reciprocal_rank(rank, self._k)
                )
        if len(set(retrievers)) != len(retrievers):
            # Two rankings under one name would count one leg twice.
            raise ValueError("each leg may be fused once")
        fused = sorted(
            ((math.fsum(values), document_id) for document_id, values in terms.items()),
            key=lambda row: (-row[0], row[1]),
        )
        return tuple(
            FusedDocument(document_id=document_id, score=score)
            for score, document_id in fused[:limit]
        )
