"""Real-model reranker contract smoke — M4-6.

Loads the pinned `BAAI/bge-reranker-v2-m3` through the production factory
(`build_reranker`) and scores one query against three passages. It checks the
contract only: the pinned snapshot loads on CUDA in fp16, the scores are one
finite Python float per passage, and an obviously relevant passage outranks two
unrelated ones. It is **not** a benchmark and asserts no metric; Dense / Hybrid /
Hybrid+Rerank are compared by M4-7.

Skipped unless `DASK_SMOKE_RERANKER=1`. The snapshot must already be in the
Hugging Face cache: the load is local-only and never downloads.

    DASK_SMOKE_RERANKER=1 HF_HUB_OFFLINE=1 .venv/bin/python -m pytest -s \\
        tests_app/test_reranker_smoke.py
"""

from __future__ import annotations

import math
import os

import pytest

from dask.ai.ports.rerank import RerankerPort
from dask.composition_root import Settings
from dask.composition_root.wiring import build_reranker

pytestmark = pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_RERANKER") != "1",
    reason="set DASK_SMOKE_RERANKER=1 to run the real-model reranker smoke test",
)

QUERY = "2학기 개학일은 언제인가요?"
PASSAGES = (
    "도서관 신간 안내: 소설 12권과 과학 도서 8권이 새로 들어왔습니다.",
    "2026학년도 2학기 개학일은 8월 17일(월)이며, 학생들은 오전 8시 30분까지 등교합니다.",
    "방과후 로봇 동아리 신청은 3월 5일까지 담당 선생님께 제출하시기 바랍니다.",
)


def test_the_pinned_reranker_loads_and_scores_through_the_production_factory() -> None:
    torch = pytest.importorskip("torch")
    reranker = build_reranker(
        Settings(retrieval_mode="HYBRID_RERANK", reranker_local_files_only=True)
    )
    assert isinstance(reranker, RerankerPort)
    model = reranker._model
    assert reranker.device == "cuda" and next(model.parameters()).is_cuda
    assert {parameter.dtype for parameter in model.parameters()} == {torch.float16}
    assert model.training is False

    scores = reranker.score(QUERY, PASSAGES)
    print(f"\nreranker smoke scores (raw logits, input order): {scores}")
    assert len(scores) == len(PASSAGES)
    assert all(type(value) is float and math.isfinite(value) for value in scores)
    relevant, unrelated = scores[1], (scores[0], scores[2])
    assert relevant > max(unrelated)
    # Scores stay aligned with input order: the adapter itself does not sort.
    assert reranker.score(QUERY, PASSAGES[::-1]) == pytest.approx(scores[::-1], abs=5e-2)
    assert reranker.score(QUERY, []) == ()
