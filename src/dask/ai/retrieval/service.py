"""Dense retrieval service — §14 AI Module, §22, F-006.

    QueryContext → query embedding → SearchPort → RetrievalResult

§10 fixes which text is retrieved with:

    effective_retrieval_query = contextualized_query ?? original_query

and this service reads exactly that property rather than re-deriving it.
M2-3 implements no conversation history selection and no query rewriting, so
in practice `contextualized_query` is always absent here and the original
query is embedded — but reading the derived property means the Phase 2 rewrite
path needs no change at this call site.

F-006 boundaries this service holds:

  - an empty retrieval is a normal `RetrievalResult` with no evidence, not an
    error and not `INSUFFICIENT_EVIDENCE`. Whether empty implies insufficient
    is an explicit F-009 Open Decision and is **not** decided here.
  - a search-store or embedding failure is a System Failure (§31) and
    propagates; it is never degraded into an empty result, which would make a
    broken index indistinguishable from a corpus that has nothing to say.
"""

from __future__ import annotations

from dask.ai.ports.embedding import EmbeddingPort
from dask.ai.ports.search import SearchPort
from dask.ai.query import QueryContext
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.errors import RequestError

__all__ = ["DENSE_STRATEGY", "RetrievalService"]

# The M1 run artifacts record this retrieval method as `DENSE`; Phase 1 is
# dense-only (retrieval-benchmark-plan §2.1) and no strategy taxonomy exists.
DENSE_STRATEGY = "DENSE"


def _validate_top_k(value: object, error: type[Exception]) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise error("top_k must be a positive integer")


class RetrievalService:
    """AI Retrieval owns the embedding capability (§15) and calls SearchPort."""

    def __init__(
        self,
        embedding: EmbeddingPort,
        search: SearchPort,
        *,
        default_top_k: int,
    ) -> None:
        _validate_top_k(default_top_k, ValueError)
        self._embedding = embedding
        self._search = search
        self._default_top_k = default_top_k

    @property
    def default_top_k(self) -> int:
        return self._default_top_k

    def retrieve(self, query_context: QueryContext, *, top_k: int | None = None) -> RetrievalResult:
        """Retrieve at most `top_k` evidence items for one query (§22)."""
        requested = self._default_top_k if top_k is None else top_k
        # NFR-S01: an out-of-range request is refused at the boundary, before
        # anything is embedded or searched. `bool` is excluded deliberately —
        # `True` is an `int` in Python and would silently mean top_k=1.
        _validate_top_k(requested, RequestError)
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
