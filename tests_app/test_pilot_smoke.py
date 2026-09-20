"""Real-model smoke test over the pilot corpus.

This is a **wiring** check, not a benchmark. It confirms that the production
M2-3 path runs end to end with the actual provisional embedding model:

    Document → Parse → Chunk → Embed → Index
    Query    → Embed → Search → RetrievedEvidence

It deliberately computes no Golden metric, reads no Golden ground truth and
compares no candidates. Retrieval *quality* is owned by the M1 benchmark
protocol (retrieval-benchmark-plan), and re-deriving it from the service path
would produce a second, unowned source of scores.

Skipped unless the ML runtime, the extraction tools and the pinned snapshot are
all available, and unless `DASK_SMOKE_EMBEDDING=1` is set — loading a 2.1B
model is not something a default `pytest` run should do.
"""

from __future__ import annotations

import os
import shutil

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.locations import PageLocation, SectionLocation
from dask.composition_root import Settings
from dask.composition_root.wiring import build_stack
from dask.infrastructure.embedding.frozen_candidate import KANANA_NANO_2_1B
from dask.knowledge.document import SourceDocument
from tests_app import m1_baseline

pytestmark = pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_EMBEDDING") != "1",
    reason="set DASK_SMOKE_EMBEDDING=1 to run the real-model smoke test",
)

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"


@pytest.fixture(scope="module")
def stack():
    pytest.importorskip("torch", reason="the embedding extra is not installed")
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    import torch

    settings = Settings(
        app_name="d-ask-smoke",
        environment="test",
        log_level="WARNING",
        retrieval_top_k=5,
        embedding_device="cuda" if torch.cuda.is_available() else "cpu",
        hwp_python_path=str(P0_VENV_PYTHON) if P0_VENV_PYTHON.is_file() else None,
    )
    return build_stack(settings)


@pytest.fixture(scope="module")
def indexed(stack):
    records = m1_baseline.load_manifest()
    results = []
    for record in records.values():
        if record.source_type == "HWP" and not P0_VENV_PYTHON.is_file():
            continue
        results.append(
            stack.indexing.index_document(
                SourceDocument(
                    document_id=record.document_id,
                    source_type=record.source_type,
                    title=record.title,
                    source_name=record.source_attachment_name,
                    source_uri=record.source_url,
                    content=m1_baseline.raw_source_bytes(record),
                )
            )
        )
    stack.search_index.mark_ready()
    return results


def test_the_pilot_corpus_indexes_through_the_production_path(stack, indexed) -> None:
    assert indexed, "no pilot document was indexed"
    assert stack.search_index.is_ready
    assert all(result.chunk_count >= 1 for result in indexed)
    assert len(stack.search_index) == sum(result.chunk_count for result in indexed)
    assert stack.search_index.dimension == KANANA_NANO_2_1B.dimension
    assert stack.candidate is KANANA_NANO_2_1B


def test_a_query_returns_traceable_evidence(stack, indexed) -> None:
    result = stack.retrieval.retrieve(
        QueryContext("2026학년도 개학일은 언제인가요?", NO_CONTEXT)
    )
    assert not result.is_empty
    assert len(result.evidence) <= 5
    assert result.trace.strategy == "DENSE"
    # One document per item: the ranking is deduplicated.
    assert len({e.document_id for e in result.evidence}) == len(result.evidence)
    scores = [e.retrieval_score for e in result.evidence]
    assert scores == sorted(scores, reverse=True)
    for item in result.evidence:
        assert item.chunk_id.startswith("c0-")
        assert item.content.strip()
        assert -1.0001 <= item.retrieval_score <= 1.0001
        assert isinstance(item.source_location, (PageLocation, SectionLocation))


def test_retrieval_is_deterministic(stack, indexed) -> None:
    query = QueryContext("입학전형 지원 자격", NO_CONTEXT)
    first = stack.retrieval.retrieve(query)
    second = stack.retrieval.retrieve(query)
    assert [(e.document_id, e.chunk_id, e.retrieval_score) for e in first.evidence] == [
        (e.document_id, e.chunk_id, e.retrieval_score) for e in second.evidence
    ]
