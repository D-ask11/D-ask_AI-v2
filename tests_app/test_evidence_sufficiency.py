"""Runtime Evidence Sufficiency — §28, §29, F-009.

What is pinned here is the boundary, not a threshold: the stage is observable and
deterministic, `INSUFFICIENT` is a value rather than an exception, and no Golden
ground truth is involved.
"""

from __future__ import annotations

from dask.ai.evidence import EvidenceStatus
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.ai.sufficiency import (
    EvidenceSufficiencyPolicy,
    RetrievalPresencePolicy,
    SufficiencyReason,
)


def evidence(index: int, score: float = 0.5) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"c0-{index}",
        content=f"내용 {index}",
        source=SourceRef(
            source_type="PDF", title=f"문서 {index}", source_name=f"doc-{index}.pdf"
        ),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
        retrieval_score=score,
    )


def result(*items: RetrievedEvidence, top_k: int = 5) -> RetrievalResult:
    return RetrievalResult(
        evidence=items,
        trace=RetrievalTrace(strategy="DENSE", requested_top_k=top_k, returned_count=len(items)),
    )


def test_the_policy_satisfies_the_sufficiency_port() -> None:
    # Closing F-009 later must be a Composition Root change, which requires the
    # policy to be substitutable.
    assert isinstance(RetrievalPresencePolicy(), EvidenceSufficiencyPolicy)


def test_empty_retrieval_is_insufficient() -> None:
    decision = RetrievalPresencePolicy().decide(result())
    assert decision.status is EvidenceStatus.INSUFFICIENT
    assert decision.reason == SufficiencyReason.EMPTY_RETRIEVAL


def test_retrieved_evidence_is_sufficient() -> None:
    decision = RetrievalPresencePolicy().decide(result(evidence(1), evidence(2)))
    assert decision.status is EvidenceStatus.SUFFICIENT
    assert decision.reason == SufficiencyReason.EVIDENCE_PRESENT


def test_one_evidence_item_is_the_sufficiency_boundary() -> None:
    # The only boundary this policy has: the transition happens between zero and
    # one item, and nowhere else.
    assert RetrievalPresencePolicy().decide(result()).status is EvidenceStatus.INSUFFICIENT
    assert (
        RetrievalPresencePolicy().decide(result(evidence(1))).status
        is EvidenceStatus.SUFFICIENT
    )


def test_the_decision_does_not_depend_on_the_score_scale() -> None:
    # Scores are not comparable across embedding candidates
    # (retrieval-benchmark-plan §4, ADR-001 §5.1), so a swap of the provisional
    # candidate must not change a decision. A threshold policy would fail this.
    policy = RetrievalPresencePolicy()
    tiny = policy.decide(result(evidence(1, score=1e-9)))
    large = policy.decide(result(evidence(1, score=0.999)))
    absent = policy.decide(result(evidence(1, score=None)))
    assert tiny == large == absent
    assert tiny.status is EvidenceStatus.SUFFICIENT


def test_the_decision_is_deterministic() -> None:
    policy = RetrievalPresencePolicy()
    retrieval = result(evidence(1), evidence(2))
    assert [policy.decide(retrieval) for _ in range(5)] == [policy.decide(retrieval)] * 5


def test_no_confidence_is_invented() -> None:
    # §28 makes `confidence` optional because the method is undecided; a presence
    # test yields no calibrated number and must not fabricate one.
    policy = RetrievalPresencePolicy()
    assert policy.decide(result(evidence(1))).confidence is None
    assert policy.decide(result()).confidence is None


def test_insufficient_is_a_value_not_an_exception() -> None:
    # §29 / §31: `INSUFFICIENT` is a normal domain result.
    decision = RetrievalPresencePolicy().decide(result())
    assert decision.status is EvidenceStatus.INSUFFICIENT


def test_the_policy_reads_nothing_but_the_retrieval_result() -> None:
    # The Golden predicate consumes annotated ground truth; this stage cannot,
    # because `decide` is given a RetrievalResult and nothing else. A static
    # check that the runtime path never imports the evaluation tree lives in
    # `test_module_boundaries.py`.
    import inspect

    from dask.ai import sufficiency

    parameters = inspect.signature(RetrievalPresencePolicy().decide).parameters
    assert list(parameters) == ["retrieval"]
    source = inspect.getsource(sufficiency.RetrievalPresencePolicy)
    assert "golden" not in source.lower()
