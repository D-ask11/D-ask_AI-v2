"""AI Retrieval — §14 / §15.

Owns query contextualization (Invariant 8: an internal AI stage, not a separate
service), retrieval itself, and the embedding capability (§15: embedding changes
for retrieval-quality reasons, so it belongs here and Knowledge is injected
with it).

Only the retrieval *data types* are re-exported here. `RetrievalService` is not:
`dask.ai.ports.search` imports `RetrievedEvidence` from this package, so pulling
the service (which depends on the ports) into this `__init__` would make
importing any port cycle back through it. Import it from
`dask.ai.retrieval.service` instead.
"""

from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace

__all__ = [
    "CharSpan",
    "PageLocation",
    "RetrievalCandidate",
    "RetrievalResult",
    "RetrievalTrace",
    "RetrievedEvidence",
    "SectionLocation",
    "SourceLocation",
    "SourceRef",
]
