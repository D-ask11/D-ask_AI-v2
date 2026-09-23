"""Numerical equivalence with the M1 frozen embedding adapter.

Reproducing frozen *preprocessing* is necessary but not sufficient. Stage 2 ran
on Python 3.10 / torch 2.9.1 / NumPy 2.2.6; the service runs on Python 3.12 /
torch 2.14.0 / NumPy 2.5.3. Identical code on different kernels can still
produce different float32 results, and nothing in the Stage 2 evidence says how
much difference would invalidate the comparison — so this is measured rather
than assumed.

What is compared: the production adapter and the M1 frozen
`scripts.stage1_embeddings.EmbeddingAdapter` encode the same real C0 chunks and
the same queries, at the same pinned revision, on the same device. The M1 side
runs in `.venv-stage1` (its own pinned runtime) as a subprocess, because the two
runtimes cannot be imported into one interpreter. `scripts` is therefore never
imported into the service process — this stays a data comparison, exactly like
the other characterization tests.

Tolerance — an owned M2 decision, recorded in `docs/m2-service-baseline.md`:

    bit-identical is NOT required.
    max |difference| per component  <= 1e-6   (float32 eps is ~1.19e-7)
    cosine(m1, production)          >= 1 - 1e-6
    document ranking                identical

Bit-identity across two torch/CUDA builds is not something either runtime
promises, and requiring it would fail for a reason that has nothing to do with
retrieval. The measured values are an order of magnitude inside these bounds
(see the M2 baseline document), so the thresholds are a regression guard, not a
curve fitted to the observation.

The two assertions do different jobs and neither replaces the other:

  - the component tolerance is the *tight numerical* guard. Perturbing the
    vectors by 1e-6 breaks it.
  - ranking identity is the *semantic* guard: it is what makes Stage 2's
    evidence transfer to the service, and it can fail even when every
    component agrees, because two near-tied documents can still swap. On its
    own it is loose — a random perturbation must reach roughly 5e-2 before the
    order of these particular documents changes — so it is checked in addition
    to, not instead of, the tolerance.

The sample deliberately includes the `academic-calendar` shared chunks, so the
document ranking it compares contains an **exact** score tie (smallest observed
document-score gap: 0.0). The comparison therefore runs through the
`document_id` tie-break rather than around it.

Opt-in: needs both virtualenvs, the pinned snapshot and a GPU/CPU run of a 2.1B
model. Set `DASK_EMBEDDING_EQUIVALENCE=1`. Both model loads are guarded against
device exhaustion and skip rather than fail, because a busy GPU is a collision
between opt-in suites and says nothing about equivalence. Numerical flakiness
is *not* skipped: `allow_tf32` is off and `float32_matmul_precision` is
`highest`, so the arithmetic is deterministic and a tolerance breach is a real
regression.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections import Counter
from dataclasses import dataclass

import numpy as np
import pytest

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.errors import SystemFailure
from dask.infrastructure.embedding.frozen_candidate import KANANA_NANO_2_1B
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from tests_app import m1_baseline

pytestmark = pytest.mark.skipif(
    os.environ.get("DASK_EMBEDDING_EQUIVALENCE") != "1",
    reason="set DASK_EMBEDDING_EQUIVALENCE=1 to run the cross-runtime equivalence check",
)

M1_PYTHON = m1_baseline.ROOT / ".venv-stage1/bin/python"

# Enough per document to make `document_score = max(chunk_score)` observable;
# `afterschool-fee-2026-s1` only has two chunks, which caps this.
CHUNKS_PER_DOCUMENT = 2


@dataclass(frozen=True)
class _IndexedChunk:
    chunk_id: str
    document_id: str
    content: str


def _stratified_chunks(per_document: int) -> list[dict]:
    taken: Counter[str] = Counter()
    sampled = []
    for chunk in m1_baseline.load_c0_chunks():
        if taken[chunk["document_id"]] < per_document:
            sampled.append(chunk)
            taken[chunk["document_id"]] += 1
    return sampled

MAX_COMPONENT_DIFFERENCE = 1e-6
MIN_COSINE = 1.0 - 1e-6

QUERIES = [
    "2026학년도 개학일은 언제인가요?",
    "방과후학교 수강료는 어떻게 납부하나요?",
    "2027학년도 신입생 입학전형 지원 자격은?",
]

# Encodes the same texts with the frozen M1 adapter, inside its own runtime.
_M1_SCRIPT = """
import json, sys
import numpy as np
sys.path.insert(0, sys.argv[1])
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import EmbeddingAdapter
payload = json.loads(sys.stdin.read())
adapter = EmbeddingAdapter.from_cache(
    CANDIDATES["kanana-nano-2-1b-embedding"], device=payload["device"]
)
np.save(payload["documents_out"],
        np.stack([adapter.embed_document(t) for t in payload["documents"]]))
np.save(payload["queries_out"],
        np.stack([adapter.embed_query(t) for t in payload["queries"]]))
"""


@pytest.fixture(scope="module")
def vectors(tmp_path_factory):
    pytest.importorskip("torch", reason="the embedding extra is not installed")
    if not M1_PYTHON.is_file():
        pytest.skip("the M1 Stage 1 runtime (.venv-stage1) is not present")
    import torch

    from dask.infrastructure.embedding.transformers_adapter import (
        TransformersEmbeddingAdapter,
    )

    device = "cuda" if torch.cuda.is_available() else "cpu"
    # A stratified sample: the first few chunks of *every* pilot document. A
    # prefix of the C0 payload would be one document (C0 orders by
    # document_id), and a single-document sample cannot exercise document
    # aggregation, dedup or the tie-break at all.
    sampled = _stratified_chunks(CHUNKS_PER_DOCUMENT)
    assert len({c["document_id"] for c in sampled}) == 7, "the sample lost a document"
    documents = [c["raw_text"] for c in sampled]
    out = tmp_path_factory.mktemp("equivalence")
    documents_out = str(out / "m1_documents.npy")
    queries_out = str(out / "m1_queries.npy")

    completed = subprocess.run(
        [str(M1_PYTHON), "-c", _M1_SCRIPT, str(m1_baseline.ROOT)],
        input=json.dumps(
            {
                "device": device,
                "documents": documents,
                "queries": QUERIES,
                "documents_out": documents_out,
                "queries_out": queries_out,
            }
        ).encode("utf-8"),
        capture_output=True,
        cwd=str(m1_baseline.ROOT),
        timeout=1800,
        check=False,
    )
    if completed.returncode != 0:
        message = completed.stderr.decode("utf-8", errors="replace")[-600:]
        if "pinned model snapshot is not cached" in message:
            pytest.skip("the pinned Kanana snapshot is not cached")
        if "out of memory" in message.lower() or "CUDA is unavailable" in message:
            # Unambiguously environmental: two 2.1B models cannot be resident
            # at once on a busy device. Not a correctness signal either way.
            pytest.skip(f"the device could not host the M1 model: {message[-200:]}")
        pytest.fail(f"the M1 adapter failed to encode:\n{message}")

    try:
        adapter = TransformersEmbeddingAdapter.load(
            KANANA_NANO_2_1B, device=device, local_files_only=True
        )
        produced_documents = np.stack(list(adapter.embed_documents(documents)))
        produced_queries = np.stack([adapter.embed_query(q) for q in QUERIES])
    except SystemFailure as exc:  # pragma: no cover - environment dependent
        if "out of memory" in str(exc).lower():
            # Two 2.1B models cannot both be resident on a busy device. This
            # is a collision between opt-in suites, not a numerical result, so
            # it must not read as an equivalence failure.
            pytest.skip(f"the device could not host the production model: {exc}")
        raise
    return {
        "device": device,
        "chunks": sampled,
        "m1_documents": np.load(documents_out),
        "m1_queries": np.load(queries_out),
        "documents": produced_documents,
        "queries": produced_queries,
    }


@pytest.mark.parametrize("side", ["documents", "queries"])
def test_production_vectors_match_the_m1_adapter_within_tolerance(vectors, side) -> None:
    m1 = vectors[f"m1_{side}"]
    produced = vectors[side]
    assert produced.shape == m1.shape
    assert produced.dtype == m1.dtype == np.float32
    assert produced.shape[1] == KANANA_NANO_2_1B.dimension
    assert np.isfinite(produced).all()

    wide_m1 = m1.astype(np.float64)
    wide_produced = produced.astype(np.float64)
    difference = float(np.max(np.abs(wide_m1 - wide_produced)))
    cosine = float(np.min(np.sum(wide_m1 * wide_produced, axis=1)))
    norms = np.linalg.norm(wide_produced, axis=1)

    assert difference <= MAX_COMPONENT_DIFFERENCE, f"max |difference| {difference:.3e}"
    assert cosine >= MIN_COSINE, f"min cosine {cosine:.12f}"
    assert np.allclose(norms, 1.0, rtol=1e-5, atol=1e-6)


def _ranked_documents(chunks, chunk_vectors, query_vector, top_k):
    """Rank documents through the real production search path.

    Deliberately not a bare `argsort` over chunk dot-products: the claim being
    checked is about *document* ranking, which only exists after max
    aggregation, dedup and the `document_id` tie-break. Running both vector
    sets through the same S0-compatible index is what makes the comparison
    mean what the baseline document says it means.
    """
    index = InMemoryExactSearchIndex()
    index.index(
        [
            _IndexedChunk(c["chunk_id"], c["document_id"], c["raw_text"])
            for c in chunks
        ],
        [list(map(float, row)) for row in chunk_vectors],
        [
            {
                "source": SourceRef(
                    source_type=c["source_type"],
                    title=c["document_id"],
                    source_name=c["document_id"],
                ),
                "source_location": PageLocation(page=1, span=CharSpan(0, 1)),
            }
            for c in chunks
        ],
    )
    index.mark_ready()
    results = index.search(list(map(float, query_vector)), top_k=top_k)
    return [(r.document_id, r.chunk_id) for r in results]


def test_the_two_runtimes_produce_the_same_document_ranking(vectors) -> None:
    """The property that actually carries Stage 2's evidence to the service.

    Component-level agreement is not the same claim — two vector sets could
    agree to 1e-7 everywhere and still swap two near-tied documents. The
    baseline document requires the *ranking* to be identical, so that is what
    is asserted here, over the full deduplicated document ranking, including
    an exact tie.
    """
    chunks = vectors["chunks"]
    documents = {c["document_id"] for c in chunks}
    for index in range(vectors["queries"].shape[0]):
        m1_ranking = _ranked_documents(
            chunks, vectors["m1_documents"], vectors["m1_queries"][index], len(documents)
        )
        ranking = _ranked_documents(
            chunks, vectors["documents"], vectors["queries"][index], len(documents)
        )
        # Every document is ranked, so this compares the whole order, not a
        # prefix that a tie could hide a difference behind.
        assert len(ranking) == len(documents)
        assert [d for d, _ in ranking] == [d for d, _ in m1_ranking]
        # The representative chunk must also agree; a different chunk standing
        # for the same document would change the evidence M2-4 receives.
        assert ranking == m1_ranking


def test_the_sample_actually_exercises_document_aggregation(vectors) -> None:
    """Guards the fixture itself.

    If the sample ever collapsed to one document, or to one chunk per
    document, the ranking test above would still pass while checking nothing.
    """
    chunks = vectors["chunks"]
    per_document = Counter(c["document_id"] for c in chunks)
    assert len(per_document) == 7
    assert min(per_document.values()) >= 2, "a document with one chunk cannot show max aggregation"
    assert len(chunks) == vectors["documents"].shape[0]
