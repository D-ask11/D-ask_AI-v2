"""AssistantResult projection — System-Architecture §26 / §33.

    AIExecutionResult → AssistantResult

The one place where what the user is given is decided. §26 splits the work:

    Application (here)    result type and the user-facing source semantics —
                          which location means something to a reader, which text
                          is the cited evidence, in which order
    Conversation          keeps the result, uninterpreted, as history (§6)
    API Response Mapper   turns a result into the external representation —
                          field names, JSON shape, display normalization

It runs **before** the Assistant Message is stored (§33): a result that cannot
be projected is a failure of this turn, and no assistant message is written.
That is why every rejection below raises instead of degrading — a dropped
source or a truncated evidence text would be stored as history and served as if
it were what the answer rested on.

What does not cross: evidence_id (execution-scoped, §23), chunk_id,
document_id, retrieval score, rank, char span, parser section/stream. None of
them has a field on `ResultSource`.
"""

from __future__ import annotations

from dask.ai.execution import AIExecutionResult
from dask.ai.generation.response import ResponseType
from dask.ai.retrieval.evidence import RetrievedEvidence
from dask.ai.retrieval.locations import PageLocation, SectionLocation
from dask.conversation.models import AssistantResult, ResultSource, ResultType

__all__ = [
    "EXCERPT_MAX",
    "AssistantResultProjectionError",
    "project_assistant_result",
]

# `api-specification.md` §6.4 — v1 provisional bound on the evidence text a
# citation carries, in code points. It is tied to the current C0 chunk size
# (800), and `C0_CHUNK_SIZE <= EXCERPT_MAX` is asserted by the test suite, so a
# C0 evidence text is never over it. It is not a truncation length: evidence
# over it is refused, never cut.
EXCERPT_MAX = 800

# §26 keeps vocabularies separate, so the crossing is written out. A new AI
# response type with no stored meaning is a contract change, and the missing
# key is what makes it visible.
_RESULT_TYPES: dict[ResponseType, ResultType] = {
    ResponseType.GROUNDED_ANSWER: ResultType.GROUNDED_ANSWER,
    ResponseType.INSUFFICIENT_EVIDENCE: ResultType.INSUFFICIENT_EVIDENCE,
}


class AssistantResultProjectionError(ValueError):
    """The execution result cannot be given to the user as the contract defines.

    Not a §31 component failure — no store, provider or parser misbehaved — but
    an internal contract gap (an undecided location type, evidence over the v1
    bound). It surfaces as `INTERNAL_ERROR`, as the equivalent mapper error
    always has, and it is raised before the Assistant Message is stored.
    """


def _page(evidence: RetrievedEvidence) -> int | None:
    """The user-facing location of one evidence (`api-specification.md` §6.2).

    PDF requires its observed physical `PageLocation`. HWP, HWPX and TXT require the
    observed `SectionLocation` and have no user-facing location: the stream is a
    parser storage identifier and §24 refuses to invent a page (HWPX: ADR-012
    §3.4, TXT: ADR-013 §3.4). HTML, unknown types and mismatched pairs are refused — accepting a
    familiar location class under the wrong source type would bypass the
    undecided-format guard.
    """
    source_type = evidence.source.source_type
    location = evidence.source_location
    if source_type == "PDF":
        if not isinstance(location, PageLocation):
            raise AssistantResultProjectionError("PDF citation requires a PageLocation")
        return location.page
    if source_type in ("HWP", "HWPX", "TXT"):
        if not isinstance(location, SectionLocation):
            raise AssistantResultProjectionError(
                f"{source_type} citation requires a SectionLocation"
            )
        return None
    raise AssistantResultProjectionError(
        f"no user-facing citation location is defined for source_type {source_type!r}"
    )


def _source(evidence: RetrievedEvidence) -> ResultSource:
    text = evidence.content
    if len(text) > EXCERPT_MAX:
        # Never truncated: a cut evidence text would be shown — and kept in
        # history — as the basis of the answer while missing part of what the
        # model actually read.
        raise AssistantResultProjectionError(
            f"cited evidence is {len(text)} code points, over EXCERPT_MAX {EXCERPT_MAX}"
        )
    return ResultSource(
        title=evidence.source.title,
        source_name=evidence.source.source_name,
        source_type=evidence.source.source_type,
        source_uri=evidence.source.source_uri,
        page=_page(evidence),
        evidence_text=text,
    )


def project_assistant_result(execution: AIExecutionResult) -> AssistantResult:
    """Decide what this execution gives the user, as one immutable value.

    Sources follow the response's citation order, which generation already fixed
    to retrieval order (`dask.ai.generation.parsing`) — so the presentation
    order is deterministic within a response and is kept as-is in history.
    """
    by_id = {item.evidence_id: item for item in execution.retrieval.evidence}
    sources = []
    for citation in execution.response.citations:
        evidence = by_id.get(citation.evidence_id)
        if evidence is None:  # pragma: no cover - Invariant 24 forbids it
            raise AssistantResultProjectionError(
                f"cited evidence is not part of this execution: {citation.evidence_id}"
            )
        sources.append(_source(evidence))
    return AssistantResult(
        result_type=_RESULT_TYPES[execution.response.response_type],
        sources=tuple(sources),
    )
