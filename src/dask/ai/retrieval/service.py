"""Retrieval service — §14 AI Module, §22, F-006.

    QueryContext → query embedding → SearchPort → RetrievalResult

§10 fixes which text is retrieved with:

    effective_retrieval_query = contextualized_query ?? original_query

and this service reads exactly that property rather than re-deriving it. A
§34 Case B follow-up therefore embeds the contextualized query and every other
question its original text, without this call site knowing which case it is.

F-006 boundaries this service holds:

  - an empty retrieval is a normal `RetrievalResult` with no evidence, not an
    error and not `INSUFFICIENT_EVIDENCE`. Whether empty implies insufficient
    is an explicit F-009 Open Decision and is **not** decided here.
  - a search-store or embedding failure is a System Failure (§31) and
    propagates; it is never degraded into an empty result, which would make a
    broken index indistinguishable from a corpus that has nothing to say.

## Phase 2 extension (M4-1)

The mode is decided by what is injected, never by what happens to be available:

    DENSE          no `HybridComponents`      the Phase 1 control, unchanged
    HYBRID         legs + fusion              dense ∥ sparse → fusion
    HYBRID_RERANK  legs + fusion + reranker   … → reranker

    embed ─┐
           ├→ HybridReadPort ─→ FusionPolicy → RerankerPort? → top_k → evidence
    text  ─┘   (one generation)

DENSE reads `SearchPort`; the hybrid modes read both legs through one
`HybridReadPort` call, so the two legs of a request always come from the same
publication generation.

DENSE runs exactly the Phase 1 code path, so its results — and every M1
comparison made against it — cannot move. A hybrid mode never falls back to
dense: a missing or failing component is a construction error or a System
Failure, because a "hybrid" run that silently measured dense would corrupt the
comparison it exists for.

All three modes rank **documents** (`dask.ai.retrieval.fusion`): each leg
returns one representative passage per document, fusion is keyed on
`document_id`, and a fused document keeps every leg's contribution; the
reranker scores the representative passage. `evidence_id` is assigned once,
from the final order, and `retrieval_score` is the score of the stage that
produced that order: cosine in DENSE, the fused (RRF) score in HYBRID, the
reranker's in HYBRID_RERANK. The three are not calibrated against one another
and must not be compared across modes. Fusion returns identities and scores
only and the reranker returns scores only, so neither can drop traceability or
substitute content (§24).

`candidate_depth >= top_k` always: a depth that cannot fill the requested
`top_k` is refused before anything is searched, not truncated silently.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum

from dask.ai.ports.embedding import EmbeddingPort
from dask.ai.ports.rerank import RerankerPort
from dask.ai.ports.search import HybridLegResults, HybridReadPort, SearchPort
from dask.ai.query import QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.fusion import (
    DocumentCandidate,
    FusedDocument,
    FusionPolicy,
    LegContribution,
    RankedCandidates,
)
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.errors import FailedComponent, RequestError, SystemFailure

__all__ = [
    "DENSE_STRATEGY",
    "DENSE_RETRIEVER",
    "SPARSE_RETRIEVER",
    "HybridComponents",
    "RetrievalMode",
    "RetrievalService",
]


class RetrievalMode(StrEnum):
    """The pipelines a benchmark compares; the value is `RetrievalTrace.strategy`.

    Named after the stages, not the algorithms: the production HYBRID injects
    BM25 behind `HybridReadPort` and RRF as the `FusionPolicy` (M4-3), and
    recording which ones ran (`SCORING_ID`, `FUSION_ID`, `candidate_depth`)
    belongs to the Run Manifest, not to this name.
    """

    DENSE = "DENSE"
    HYBRID = "HYBRID"
    HYBRID_RERANK = "HYBRID_RERANK"


# The M1 run artifacts record this retrieval method as `DENSE`; Phase 1 is
# dense-only (retrieval-benchmark-plan §2.1).
DENSE_STRATEGY = RetrievalMode.DENSE.value

# `RankedCandidates.retriever` of each leg, in the order fusion receives them.
DENSE_RETRIEVER = "DENSE"
SPARSE_RETRIEVER = "SPARSE"


def _validate_top_k(value: object, error: type[Exception]) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise error("top_k must be a positive integer")


@dataclass(frozen=True, slots=True)
class HybridComponents:
    """The Phase 2 stages, injected together or not at all.

    `candidate_depth` is how many documents each leg retrieves, fusion keeps
    and the reranker sees. It has no default: its value is a Phase 2 experiment
    value for the benchmark protocol and the Run Manifest to fix. The contract
    fixes only `candidate_depth >= top_k` (`RetrievalService`).
    """

    legs: HybridReadPort
    fusion: FusionPolicy
    candidate_depth: int
    reranker: RerankerPort | None = None

    def __post_init__(self) -> None:
        _validate_top_k(self.candidate_depth, ValueError)


class RetrievalService:
    """AI Retrieval owns the embedding capability (§15) and calls SearchPort."""

    def __init__(
        self,
        embedding: EmbeddingPort,
        search: SearchPort,
        *,
        default_top_k: int,
        hybrid: HybridComponents | None = None,
    ) -> None:
        _validate_top_k(default_top_k, ValueError)
        if hybrid is not None and default_top_k > hybrid.candidate_depth:
            raise ValueError(
                f"candidate_depth {hybrid.candidate_depth} cannot fill "
                f"default_top_k {default_top_k}; it must be at least top_k"
            )
        self._embedding = embedding
        self._search = search
        self._default_top_k = default_top_k
        self._hybrid = hybrid

    @property
    def default_top_k(self) -> int:
        return self._default_top_k

    @property
    def mode(self) -> RetrievalMode:
        if self._hybrid is None:
            return RetrievalMode.DENSE
        if self._hybrid.reranker is None:
            return RetrievalMode.HYBRID
        return RetrievalMode.HYBRID_RERANK

    def retrieve(self, query_context: QueryContext, *, top_k: int | None = None) -> RetrievalResult:
        """Retrieve at most `top_k` evidence items for one query (§22)."""
        requested = self._default_top_k if top_k is None else top_k
        # NFR-S01: an out-of-range request is refused at the boundary, before
        # anything is embedded or searched. `bool` is excluded deliberately —
        # `True` is an `int` in Python and would silently mean top_k=1.
        _validate_top_k(requested, RequestError)
        if self._hybrid is not None:
            if requested > self._hybrid.candidate_depth:
                raise RequestError(
                    f"top_k {requested} exceeds candidate_depth {self._hybrid.candidate_depth}"
                )
            return self._retrieve_hybrid(
                self._hybrid, query_context.effective_retrieval_query, requested
            )
        query_vector = self._embedding.embed_query(query_context.effective_retrieval_query)
        evidence = tuple(self._search.search(query_vector, top_k=requested))
        return RetrievalResult(
            evidence=evidence,
            trace=RetrievalTrace(
                strategy=DENSE_STRATEGY,
                requested_top_k=requested,
                returned_count=len(evidence),
            ),
        )

    def _retrieve_hybrid(
        self, hybrid: HybridComponents, query: str, requested: int
    ) -> RetrievalResult:
        depth = hybrid.candidate_depth
        legs = hybrid.legs.read(self._embedding.embed_query(query), query, top_k=depth)
        if not isinstance(legs, HybridLegResults):
            raise _search_failure("the hybrid read port returned something other than leg results")
        rankings = (
            _leg(DENSE_RETRIEVER, legs.dense, depth),
            _leg(SPARSE_RETRIEVER, legs.sparse, depth),
        )
        _check_shared_chunks(rankings)
        fused = _document_candidates(
            tuple(hybrid.fusion.fuse(rankings, limit=depth)), rankings, depth
        )
        ranked = fused if hybrid.reranker is None else _rerank(hybrid.reranker, query, fused)
        evidence = tuple(
            candidate.representative.to_evidence(f"ev-{rank:03d}", score=candidate.score)
            for rank, candidate in enumerate(ranked[:requested], start=1)
        )
        return RetrievalResult(
            evidence=evidence,
            trace=RetrievalTrace(
                strategy=self.mode.value,
                requested_top_k=requested,
                returned_count=len(evidence),
            ),
        )


def _search_failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.SEARCH_STORE, message)


def _leg(
    retriever: str, candidates: Iterable[RetrievalCandidate], depth: int
) -> RankedCandidates:
    """One leg's document ranking, refused if it breaks its port contract."""
    ranking = tuple(candidates)
    if not all(isinstance(item, RetrievalCandidate) for item in ranking):
        raise _search_failure(f"{retriever} returned something other than candidates")
    if len(ranking) > depth:
        raise _search_failure(f"{retriever} returned {len(ranking)} candidates for top_k={depth}")
    if len({item.document_id for item in ranking}) != len(ranking):
        # The ranking unit is the document; a leg that lists one twice would
        # let that document win fusion by volume.
        raise _search_failure(f"{retriever} returned a document more than once")
    return RankedCandidates(retriever=retriever, candidates=ranking)


def _check_shared_chunks(rankings: Sequence[RankedCandidates]) -> None:
    """Both indexes hold the same P0/C0 chunks.

    A chunk_id the legs describe differently means the indexes diverged — a
    store fault, whichever leg is wrong.
    """
    seen: dict[str, RetrievalCandidate] = {}
    for ranking in rankings:
        for candidate in ranking.candidates:
            first = seen.setdefault(candidate.chunk_id, candidate)
            if not first.same_chunk(candidate):
                raise _search_failure(
                    f"{candidate.chunk_id}: retrievers disagree on the chunk's traceability"
                )


def _document_candidates(
    fused: tuple[FusedDocument, ...], rankings: Sequence[RankedCandidates], limit: int
) -> tuple[DocumentCandidate, ...]:
    """Attach each leg's contribution to the documents fusion ordered.

    A policy that breaks its contract is a defect in in-process code rather
    than an infrastructure fault, so it is a `ValueError`, not a
    `SystemFailure`.
    """
    if len(fused) > limit:
        raise ValueError(f"fusion returned {len(fused)} documents for limit={limit}")
    if len({row.document_id for row in fused}) != len(fused):
        raise ValueError("fusion returned a document more than once")
    candidates = []
    for row in fused:
        # bool first (it is an int), then the type, then finiteness — so that
        # every malformed score is the same ValueError, never a TypeError
        # escaping from `math.isfinite`.
        if (
            isinstance(row.score, bool)
            or not isinstance(row.score, (int, float))
            or not math.isfinite(row.score)
        ):
            raise ValueError(f"fusion returned an invalid score for {row.document_id}")
        contributions = tuple(
            LegContribution(
                retriever=ranking.retriever,
                rank=rank,
                passage=ranking.candidates[rank - 1],
            )
            for ranking in rankings
            if (rank := ranking.rank_of(row.document_id)) is not None
        )
        if not contributions:
            raise ValueError(f"fusion returned a document no leg retrieved: {row.document_id}")
        candidates.append(
            DocumentCandidate(
                document_id=row.document_id,
                contributions=contributions,
                score=float(row.score),
            )
        )
    return tuple(candidates)


def _rerank(
    reranker: RerankerPort, query: str, candidates: tuple[DocumentCandidate, ...]
) -> tuple[DocumentCandidate, ...]:
    """Reorder by the representative passage's score; a tie keeps the fused order."""
    if not candidates:
        return candidates
    passages = [candidate.representative.content for candidate in candidates]
    scores = tuple(reranker.score(query, passages))
    if len(scores) != len(candidates):
        raise SystemFailure(
            FailedComponent.EXTERNAL_PROVIDER,
            f"the reranker returned {len(scores)} scores for {len(candidates)} passages",
        )
    for score in scores:
        if isinstance(score, bool) or not isinstance(score, (int, float)) or not math.isfinite(score):
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER, "the reranker returned a non-finite score"
            )
    order = sorted(range(len(candidates)), key=lambda i: (-scores[i], i))
    return tuple(replace(candidates[i], score=float(scores[i])) for i in order)
