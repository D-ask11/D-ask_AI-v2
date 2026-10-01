"""Phase 2 final benchmark tooling vs the application runtime (M4-7).

The evaluation-runtime tests (`tests/test_phase2_final.py`) run on Python 3.10 without the
ML stack. These check, under the application runtime, the two places the final tooling
mirrors application code: the latency statistics (`scripts.retrieval_latency.summarize`) and
the production reranker adapter's constants. No model is loaded and nothing is benchmarked.
"""

from __future__ import annotations

import random

from dask.infrastructure.reranking import transformers_bge as adapter
from scripts import phase2_final_integrity as integrity
from scripts import phase2_runner as m44_runner
from scripts import retrieval_latency as latency


def test_latency_statistics_equal_the_phase1_implementation() -> None:
    rng = random.Random(7)
    for size in (1, 2, 20, 240, 241):
        samples = [rng.randrange(10**5, 10**8) for _ in range(size)]
        ours, theirs = integrity.summarize_ms(samples), latency.summarize(samples)
        assert all(ours[field] == theirs[field] for field in ours)


def test_frozen_reranker_equals_the_production_adapter() -> None:
    frozen = integrity.FROZEN_RERANKER
    assert frozen["model"] == adapter.MODEL_ID
    assert frozen["revision"] == adapter.MODEL_REVISION
    assert frozen["config"]["dtype"] == adapter.DTYPE
    assert frozen["config"]["device"] == adapter.DEVICE
    assert frozen["config"]["max_pair_tokens"] == adapter.MAX_LENGTH
    module, name = frozen["implementation"].split(":")
    assert (module, name) == (adapter.__name__, adapter.TransformersBgeReranker.__name__)


def test_frozen_values_equal_the_m44_runner_constants() -> None:
    assert integrity.FROZEN_HYBRID == m44_runner.FROZEN_HYBRID
    assert (integrity.K_VALUES, integrity.K_MAX) == (m44_runner.K_VALUES, m44_runner.K_MAX)
    assert (integrity.WARMUP_PASSES, integrity.MEASURED_PASSES) == (
        m44_runner.WARMUP_PASSES, m44_runner.MEASURED_PASSES)
    assert integrity.FROZEN_INPUTS["golden"]["sha256"] == m44_runner.GOLDEN_SHA256
    assert integrity.FROZEN_INPUTS["corpus"]["sha256"] == m44_runner.CORPUS_SHA256
    assert integrity.FROZEN_INPUTS["c0_payload"]["sha256"] == m44_runner.C0_PAYLOAD_SHA256
    assert integrity.FROZEN_INPUTS["phase1_reference"]["sha256"] == m44_runner.PHASE1_REFERENCE_SHA256
    assert integrity.FROZEN_INPUTS["phase1_plan"]["sha256"] == m44_runner.PHASE1_PLAN_SHA256


def test_the_production_reranker_mode_is_the_one_the_manifest_names() -> None:
    from dask.ai.retrieval.service import RetrievalMode

    assert RetrievalMode.HYBRID_RERANK.value == integrity.HYBRID_RERANK
    assert tuple(mode.value for mode in RetrievalMode) == integrity.METHODS
