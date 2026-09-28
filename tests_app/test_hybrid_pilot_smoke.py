"""Real-model Dense + BM25 (+ RRF) smoke over the pilot corpus — M4-2, M4-3.

A **correctness** check, not a benchmark. It loads the pilot package through
the production path into a hybrid cell (registry + dense + BM25) and reads both
legs for a few queries. It checks:

  - both indexes hold the same P0/C0 chunks, in one generation
  - each leg is a document ranking that keeps chunk traceability
  - the dense leg equals the Phase 1 DENSE stack's search over the same corpus
  - (M4-3) the production HYBRID stack's final ranking is RRF over those two
    legs, recomputed here from the leg ranks, and each evidence item is the
    representative the M4-1 rule picks

Run with `-s` to print the Dense, BM25 and RRF rankings of each query.

It reads no Golden ground truth and computes no metric. Which leg is "better"
is the Phase 2 benchmark's question (M4-4), not this test's.

Skipped unless `DASK_SMOKE_EMBEDDING=1` and the ML runtime, `pdftotext` and the
pinned snapshot are available, as `test_pilot_smoke.py` is.
"""

from __future__ import annotations

import os
import shutil
from dataclasses import replace

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.composition_root import Settings
from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
from dask.composition_root.wiring import (
    build_document_registry,
    build_hybrid_indexes,
    build_stack,
)
from dask.infrastructure.search.tokenizer import tokenize
from tests_app import m1_baseline

pytestmark = pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_EMBEDDING") != "1",
    reason="set DASK_SMOKE_EMBEDDING=1 to run the real-model smoke test",
)

P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"
QUERIES = ("2026학년도 학사일정", "신입생 입학전형", "교육과정", "방과후", "기숙사")


@pytest.fixture(scope="module")
def loaded():
    pytest.importorskip("torch", reason="the embedding extra is not installed")
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not P0_VENV_PYTHON.is_file():
        pytest.skip("the P0 HWP environment is not installed")
    import torch

    settings = Settings(
        app_name="d-ask-smoke",
        environment="test",
        log_level="WARNING",
        embedding_device="cuda" if torch.cuda.is_available() else "cpu",
        hwp_python_path=str(P0_VENV_PYTHON),
    )
    documents = load_corpus_package(m1_baseline.MANIFEST_PATH)
    # The Phase 1 DENSE stack, loaded exactly as a DENSE runtime loads it.
    stack = build_stack(settings)
    bootstrap_index(
        parser=stack.parser,
        embedding=stack.embedding,
        search_index=stack.search_index,
        documents=documents,
        registry=build_document_registry(stack.search_index),
    )
    # The hybrid cell, on the same parser and representation space.
    hybrid = build_hybrid_indexes()
    bootstrap_index(
        parser=stack.parser,
        embedding=stack.embedding,
        search_index=hybrid.dense,
        sparse_index=hybrid.sparse,
        documents=documents,
        registry=build_document_registry(hybrid.dense),
    )
    # The production HYBRID stack (M4-3), on the same loaded model.
    production = build_stack(replace(settings, retrieval_mode="HYBRID"), embedding=stack.embedding)
    bootstrap_index(
        parser=production.parser,
        embedding=production.embedding,
        search_index=production.search_index,
        sparse_index=production.sparse_index,
        documents=documents,
        registry=build_document_registry(production.search_index),
    )
    return stack, hybrid, documents, production



def test_both_indexes_hold_the_whole_corpus_as_the_same_chunks(loaded) -> None:
    stack, hybrid, documents, _ = loaded
    generation = hybrid.dense.publication.current
    dense = [(e.chunk_id, e.document_id, e.content) for e in generation["search_index"].entries]
    sparse = [(e.chunk_id, e.document_id, e.content) for e in generation["sparse_index"].entries]
    assert dense == sparse
    assert len(dense) == len(stack.search_index)
    assert set(hybrid.sparse.document_ids) == {d.document_id for d in documents}
    assert all(chunk_id.startswith("c0-") for chunk_id, _, _ in dense)


@pytest.mark.parametrize("query", QUERIES)
def test_both_legs_are_document_rankings_with_traceability(loaded, query: str) -> None:
    stack, hybrid, documents, _ = loaded
    top_k = len(documents)
    legs = hybrid.reader.read(stack.embedding.embed_query(query), query, top_k=top_k)
    known = {d.document_id for d in documents}
    terms = set(tokenize(query))
    for leg in (legs.dense, legs.sparse):
        assert len({c.document_id for c in leg}) == len(leg)
        assert {c.document_id for c in leg} <= known
        order = [(-c.score, c.document_id) for c in leg]
        assert order == sorted(order)
    assert len(legs.dense) == top_k  # cosine ranks every document
    for candidate in legs.sparse:
        assert candidate.score > 0
        assert terms & set(tokenize(candidate.content))  # the representative holds a query term
    shared = {c.chunk_id: c for c in legs.dense}
    for candidate in legs.sparse:
        if candidate.chunk_id in shared:
            assert shared[candidate.chunk_id].same_chunk(candidate)


@pytest.mark.parametrize("query", QUERIES)
def test_the_dense_leg_equals_the_phase_1_dense_stack(loaded, query: str) -> None:
    stack, hybrid, documents, _ = loaded
    vector = stack.embedding.embed_query(query)
    expected = stack.search_index.search(vector, top_k=5)
    leg = hybrid.reader.read(vector, query, top_k=5).dense
    assert leg == tuple(RetrievalCandidate.from_evidence(item) for item in expected)


def test_bm25_reads_are_deterministic(loaded) -> None:
    stack, hybrid, _, _ = loaded
    vector = stack.embedding.embed_query(QUERIES[0])
    first = hybrid.reader.read(vector, QUERIES[0], top_k=5)
    assert all(hybrid.reader.read(vector, QUERIES[0], top_k=5) == first for _ in range(5))


# ------------------------------------------------------------- M4-3 RRF


NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)


def _short(document_id: str) -> str:
    return document_id[:28]


@pytest.mark.parametrize("query", QUERIES)
def test_the_production_hybrid_ranking_is_rrf_over_the_two_legs(loaded, query: str) -> None:
    stack, _, _, production = loaded
    hybrid = production.retrieval._hybrid
    depth, k = hybrid.candidate_depth, hybrid.fusion.k
    legs = hybrid.legs.read(production.embedding.embed_query(query), query, top_k=depth)
    result = production.retrieval.retrieve(QueryContext(query, NO_CONTEXT))

    # Independent oracle: 1/(k + rank) per leg, summed, score desc → id asc.
    scores: dict[str, list[float]] = {}
    ranks: dict[str, dict[str, tuple[int, str]]] = {}
    for name, leg in (("DENSE", legs.dense), ("SPARSE", legs.sparse)):
        for rank, candidate in enumerate(leg, start=1):
            scores.setdefault(candidate.document_id, []).append(1.0 / (k + rank))
            ranks.setdefault(candidate.document_id, {})[name] = (rank, candidate.chunk_id)
    expected = sorted(((sum(v), d) for d, v in scores.items()), key=lambda r: (-r[0], r[1]))
    top_k = production.retrieval.default_top_k

    assert result.trace.strategy == "HYBRID"
    assert [e.document_id for e in result.evidence] == [d for _, d in expected[:top_k]]
    for evidence, (score, document_id) in zip(result.evidence, expected, strict=False):
        assert evidence.retrieval_score == pytest.approx(score, rel=0, abs=1e-15)
        # Representative: the better-ranked leg's chunk, rank tie → smaller chunk_id.
        assert evidence.chunk_id == min(ranks[document_id].values())[1]

    # The Phase 1 DENSE control over the same corpus is untouched.
    dense = stack.retrieval.retrieve(QueryContext(query, NO_CONTEXT))
    assert dense.trace.strategy == "DENSE"
    assert [e.document_id for e in dense.evidence] == [c.document_id for c in legs.dense[:5]]

    print(f"\n[{query}]  depth={depth} k={k:g} top_k={top_k}")
    print("  DENSE : " + ", ".join(f"{_short(c.document_id)}({c.score:.4f})" for c in legs.dense))
    print("  BM25  : " + (", ".join(
        f"{_short(c.document_id)}({c.score:.3f})" for c in legs.sparse) or "(no lexical match)"))
    print("  RRF   : " + ", ".join(
        f"{_short(e.document_id)}({e.retrieval_score:.5f} {e.chunk_id[:14]})"
        for e in result.evidence))
