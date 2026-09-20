"""Frozen embedding configuration — checked against the Stage 2 run artifacts.

A model *name* is not a retrieval representation: prefix, pooling,
normalization, tokenizer settings and sequence budget decide what the vectors
mean. These tests hold the service configuration to the values the Stage 2
frozen baseline ranking actually encoded with, so an "upgrade" that keeps the
model id but changes the preprocessing cannot pass silently.

No ML runtime is needed here, so this file always runs. The encoding behaviour
itself is in `test_embedding_adapter.py`.
"""

from __future__ import annotations

import pytest

from dask.composition_root.config import DEFAULT_EMBEDDING_CANDIDATE_ID
from dask.infrastructure.embedding.frozen_candidate import (
    FROZEN_CANDIDATES,
    KANANA_NANO_2_1B,
)
from tests_app import m1_baseline


@pytest.mark.parametrize("candidate_id", sorted(FROZEN_CANDIDATES))
def test_every_frozen_candidate_matches_its_stage2_record(candidate_id: str) -> None:
    candidate = FROZEN_CANDIDATES[candidate_id]
    recorded = m1_baseline.stage2_candidate_config(candidate_id)
    assert candidate.model == recorded["model"]
    assert candidate.revision == recorded["revision"]
    assert candidate.query_prefix == recorded["query_prefix"]
    assert candidate.document_prefix == recorded["document_prefix"]
    assert candidate.pooling == recorded["pooling"]
    assert candidate.dimension == recorded["dimension"]
    assert candidate.strip_input == recorded["strip_input"]
    assert candidate.padding_side == recorded["padding_side"]
    assert candidate.trust_remote_code == recorded["trust_remote_code"]
    assert candidate.max_length == recorded["max_length"]
    assert candidate.dtype == recorded["dtype"]
    assert candidate.normalization == recorded["normalization"]
    assert candidate.truncation == recorded["truncation"]
    assert candidate.add_special_tokens == recorded["add_special_tokens"]
    assert candidate.use_fast == recorded["use_fast"]
    assert candidate.attention_backend == recorded["attention_backend"]


def test_the_default_candidate_is_the_stage2_leading_candidate() -> None:
    # ADR-001 §5.1 records Kanana as the Stage 2 leading candidate. This is a
    # provisional service baseline, not an adoption: the ADR stays `Proposed`.
    assert DEFAULT_EMBEDDING_CANDIDATE_ID == KANANA_NANO_2_1B.candidate_id
    assert KANANA_NANO_2_1B.model == "kakaocorp/kanana-nano-2.1b-embedding"
    assert KANANA_NANO_2_1B.revision == "32c1bcca1456e32614f23095f8489f2b2a6153f3"
    assert KANANA_NANO_2_1B.dimension == 1792


def test_the_query_prefix_keeps_its_exact_frozen_form() -> None:
    # The trailing space is part of the frozen string; losing it changes every
    # query vector while the model id stays the same.
    assert KANANA_NANO_2_1B.query_prefix.endswith("Query: ")
    assert "\n" in KANANA_NANO_2_1B.query_prefix
