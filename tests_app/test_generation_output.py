"""Provider output validation — §25, §31, NFR-AI03, NFR-AI04.

Two properties are pinned: a citation can only name evidence of this execution,
and unusable provider output is a System Failure rather than a quietly
downgraded domain result.
"""

from __future__ import annotations

import pytest

from dask.ai.generation.parsing import parse_generation_output
from dask.errors import FailedComponent, SystemFailure

AVAILABLE = ("ev-001", "ev-002", "ev-003")


def parse(raw: str, available=AVAILABLE):
    return parse_generation_output(raw, available)


def test_a_valid_envelope_is_accepted() -> None:
    result = parse('{"answer": "3월 2일입니다.", "evidence_ids": ["ev-001"]}')
    assert result.answer == "3월 2일입니다."
    assert result.evidence_ids == ("ev-001",)


def test_a_code_fence_is_unwrapped() -> None:
    result = parse('```json\n{"answer": "답", "evidence_ids": ["ev-002"]}\n```')
    assert result.evidence_ids == ("ev-002",)


def test_evidence_ids_are_returned_in_retrieval_order() -> None:
    # Deterministic citations: the model's listing order must not leak into the
    # response.
    result = parse('{"answer": "답", "evidence_ids": ["ev-003", "ev-001"]}')
    assert result.evidence_ids == ("ev-001", "ev-003")


def test_duplicate_evidence_ids_are_collapsed() -> None:
    # Naming real evidence twice is redundancy, not a fabricated source — and
    # `ResponseResult` forbids duplicate citations.
    result = parse('{"answer": "답", "evidence_ids": ["ev-001", "ev-001"]}')
    assert result.evidence_ids == ("ev-001",)


def test_an_answer_citing_no_evidence_fails_closed() -> None:
    # §30 states `citations[]` without a minimum, while UC-001 step 7 presents the
    # answer together with its source and the §33 sequence draws GROUNDED_ANSWER
    # with a Citation. That is undecided, so this slice refuses the case instead
    # of deciding it (AGENTS.md §8). A zero-citation answer must not reach a user
    # under a type that promises a basis.
    with pytest.raises(SystemFailure, match="cites no evidence") as caught:
        parse('{"answer": "확인할 수 없습니다.", "evidence_ids": []}')
    assert caught.value.component is FailedComponent.LLM


def test_a_missing_evidence_key_is_not_read_as_citing_nothing() -> None:
    # Absent and empty must not be conflated: a missing key is a provider that
    # ignored the output contract, which is not the same observation as a model
    # that deliberately cited nothing — and neither is accepted.
    with pytest.raises(SystemFailure) as caught:
        parse('{"answer": "답"}')
    assert caught.value.component is FailedComponent.LLM


@pytest.mark.parametrize(
    "raw",
    [
        "not json at all",
        "",
        '{"answer": "답", "evidence_ids": ["ev-001"]',  # truncated
        '[{"answer": "답"}]',  # not an object
        '"just a string"',
        '{"answer": "", "evidence_ids": []}',  # empty answer
        '{"answer": "   ", "evidence_ids": []}',
        '{"evidence_ids": ["ev-001"]}',  # no answer
        '{"answer": 42, "evidence_ids": []}',
        '{"answer": "답", "evidence_ids": "ev-001"}',  # a bare string, not a list
        '{"answer": "답", "evidence_ids": [1, 2]}',
    ],
)
def test_malformed_output_is_a_system_failure(raw: str) -> None:
    with pytest.raises(SystemFailure) as caught:
        parse(raw)
    assert caught.value.component is FailedComponent.LLM


def test_an_unknown_evidence_id_is_rejected() -> None:
    # §25 Invariant / NFR-AI04: a citation outside this execution is a
    # hallucinated source and must not pass as a normal answer.
    with pytest.raises(SystemFailure, match="outside this execution") as caught:
        parse('{"answer": "답", "evidence_ids": ["ev-999"]}')
    assert caught.value.component is FailedComponent.LLM


def test_an_unknown_id_is_not_silently_dropped() -> None:
    # Dropping it would leave an answer whose stated basis and citations
    # disagree, which is worse than an explicit failure.
    with pytest.raises(SystemFailure):
        parse('{"answer": "답", "evidence_ids": ["ev-001", "ev-999"]}')


def test_a_bare_string_is_not_split_into_characters() -> None:
    with pytest.raises(SystemFailure, match="must be a list"):
        parse('{"answer": "답", "evidence_ids": "ev-001"}')


def test_no_failure_is_reported_as_insufficient_evidence() -> None:
    # §31: a System Failure never becomes a domain result. `SystemFailure`
    # carries a component, not a `ResponseType`.
    with pytest.raises(SystemFailure) as caught:
        parse("garbage")
    assert "INSUFFICIENT" not in str(caught.value)
