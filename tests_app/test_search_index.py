"""S0-compatible in-memory exact search — ranking contract and M1 equivalence.

The last test is a true equivalence check: it drives the frozen M1 `scripts.s0_search`
and the production index with the same vectors and asserts identical document
rankings and scores. That import lives only here, in a test, and is skipped if
unavailable — `src/dask` never imports `scripts` (see `test_module_boundaries.py`).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pytest

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from tests_app import m1_baseline


@dataclass(frozen=True)
class FakeChunk:
    chunk_id: str
    document_id: str
    content: str


def metadata_for(index: int) -> dict:
    return {
        "source": SourceRef(
            source_type="PDF", title=f"문서 {index}", source_name=f"doc-{index}.pdf"
        ),
        "source_location": PageLocation(page=1, span=CharSpan(0, 1)),
    }


def build(rows: list[tuple[str, str, list[float]]]) -> InMemoryExactSearchIndex:
    """Index one batch and declare the index ready.

    One batch, because repeat registration of a `document_id` is refused
    (NFR-D02); `mark_ready()`, because an index that has not been declared
    ready refuses to search.
    """
    index = InMemoryExactSearchIndex()
    chunks = [FakeChunk(chunk_id, document_id, f"text of {chunk_id}")
              for chunk_id, document_id, _ in rows]
    index.index(chunks, [vector for _, _, vector in rows],
                [metadata_for(i) for i in range(len(rows))])
    index.mark_ready()
    return index


def test_the_frozen_s0_configuration_matches_the_recorded_control() -> None:
    config = m1_baseline.stage2_control_config("search_store")["config"]
    assert config["similarity"] == "cosine"
    assert config["search"] == "exhaustive"
    assert config["dtype"] == "float64"
    assert config["normalization"] == "row max-absolute scaling then L2"
    assert config["aggregation"] == "document max over all indexed chunks"
    assert config["ordering"] == (
        "score descending; exact ties document_id Unicode lexical ascending"
    )
    assert config["metadata_filtering"] is False


def test_exact_cosine_ranks_by_angle_not_magnitude() -> None:
    index = build([
        ("c-a", "doc-a", [1.0, 0.0]),
        ("c-b", "doc-b", [0.6, 0.8]),
        ("c-c", "doc-c", [0.0, 5.0]),
    ])
    results = index.search([1.0, 0.0], top_k=3)
    assert [r.document_id for r in results] == ["doc-a", "doc-b", "doc-c"]
    assert results[0].retrieval_score == pytest.approx(1.0)
    assert results[1].retrieval_score == pytest.approx(0.6)
    # Magnitude 5 does not help doc-c: cosine is scale invariant.
    assert results[2].retrieval_score == pytest.approx(0.0, abs=1e-12)


def test_document_score_is_the_max_over_its_chunks() -> None:
    index = build([
        ("c-1", "doc-a", [0.0, 1.0]),
        ("c-2", "doc-a", [1.0, 0.0]),
        ("c-3", "doc-b", [0.7071067811865476, 0.7071067811865476]),
    ])
    results = index.search([1.0, 0.0], top_k=2)
    assert [r.document_id for r in results] == ["doc-a", "doc-b"]
    # Not a mean: doc-a's weak chunk does not drag its score to 0.5.
    assert results[0].retrieval_score == pytest.approx(1.0)
    assert results[0].chunk_id == "c-2"


def test_a_document_appears_at_most_once() -> None:
    index = build([
        ("c-1", "doc-a", [1.0, 0.0]),
        ("c-2", "doc-a", [0.99, 0.01]),
        ("c-3", "doc-b", [0.0, 1.0]),
    ])
    results = index.search([1.0, 0.0], top_k=5)
    assert [r.document_id for r in results] == ["doc-a", "doc-b"]


def test_top_k_applies_to_the_deduplicated_document_ranking() -> None:
    index = build([
        ("c-1", "doc-a", [1.0, 0.0]),
        ("c-2", "doc-a", [0.99, 0.01]),
        ("c-3", "doc-b", [0.9, 0.1]),
        ("c-4", "doc-c", [0.8, 0.2]),
    ])
    # top_k=2 returns two *documents*, not the two best chunks (which would
    # both belong to doc-a).
    results = index.search([1.0, 0.0], top_k=2)
    assert [r.document_id for r in results] == ["doc-a", "doc-b"]
    assert len(results) == 2


def test_an_exact_document_score_tie_breaks_on_document_id_lexically() -> None:
    # The shared-chunk case: byte-identical chunks in two documents produce an
    # exact tie, resolved by document_id Unicode ascending (ADR-001 §5.1).
    index = build([
        ("c-zzz", "academic-calendar-2026-0618", [1.0, 0.0]),
        ("c-aaa", "academic-calendar-2026-0409", [1.0, 0.0]),
    ])
    results = index.search([1.0, 0.0], top_k=2)
    assert results[0].retrieval_score == results[1].retrieval_score
    assert [r.document_id for r in results] == [
        "academic-calendar-2026-0409",
        "academic-calendar-2026-0618",
    ]
    # And at the K boundary the same rule decides which document survives.
    assert [r.document_id for r in index.search([1.0, 0.0], top_k=1)] == [
        "academic-calendar-2026-0409"
    ]


def test_a_within_document_tie_takes_the_lexically_smallest_chunk_id() -> None:
    index = build([
        ("c-zzz", "doc-a", [1.0, 0.0]),
        ("c-aaa", "doc-a", [1.0, 0.0]),
    ])
    (result,) = index.search([1.0, 0.0], top_k=1)
    assert result.chunk_id == "c-aaa"


def test_construction_is_deterministic_regardless_of_insertion_order() -> None:
    rows = [
        ("c-3", "doc-b", [0.0, 1.0]),
        ("c-1", "doc-a", [1.0, 0.0]),
        ("c-2", "doc-a", [0.5, 0.5]),
    ]
    forward, backward = build(rows), build(list(reversed(rows)))
    query = [0.6, 0.8]
    assert [(r.document_id, r.chunk_id, r.retrieval_score)
            for r in forward.search(query, top_k=3)] == [
        (r.document_id, r.chunk_id, r.retrieval_score) for r in backward.search(query, top_k=3)
    ]


def test_incremental_indexing_matches_a_single_batch() -> None:
    rows = [
        ("c-1", "doc-a", [1.0, 0.0]),
        ("c-2", "doc-b", [0.0, 1.0]),
        ("c-3", "doc-c", [0.6, 0.8]),
    ]
    one_shot = build(rows)
    incremental = InMemoryExactSearchIndex()
    for i, (chunk_id, document_id, vector) in enumerate(rows):
        incremental.index([FakeChunk(chunk_id, document_id, f"text of {chunk_id}")],
                          [vector], [metadata_for(i)])
    incremental.mark_ready()
    query = [0.5, 0.5]
    assert [(r.document_id, r.retrieval_score) for r in one_shot.search(query, top_k=3)] == [
        (r.document_id, r.retrieval_score) for r in incremental.search(query, top_k=3)
    ]


def test_evidence_carries_its_chunk_document_and_source_traceability() -> None:
    index = build([("c-1", "doc-a", [1.0, 0.0])])
    (result,) = index.search([1.0, 0.0], top_k=1)
    assert result.chunk_id == "c-1"
    assert result.document_id == "doc-a"
    assert result.content == "text of c-1"
    assert result.source.source_type == "PDF"
    assert isinstance(result.source_location, PageLocation)
    assert result.evidence_id == "ev-001"
    assert result.retrieval_score is not None


def test_a_ready_but_empty_index_is_an_empty_result_not_a_failure() -> None:
    index = InMemoryExactSearchIndex()
    index.mark_ready()
    assert index.search([1.0, 0.0], top_k=5) == ()


def test_an_index_that_was_never_marked_ready_refuses_to_search() -> None:
    # §31: "nothing has been loaded yet" is an infrastructure state. Returning
    # an empty result would let a restarted process look like a corpus with no
    # answer, which is exactly the System-Failure-as-domain-result the
    # architecture forbids.
    index = InMemoryExactSearchIndex()
    assert index.is_ready is False
    with pytest.raises(SystemFailure, match="has not been marked ready") as caught:
        index.search([1.0, 0.0], top_k=5)
    assert caught.value.component is FailedComponent.SEARCH_STORE
    # Indexing alone does not imply the corpus finished loading.
    index.index([FakeChunk("c-1", "doc-a", "t")], [[1.0, 0.0]], [metadata_for(0)])
    assert index.is_ready is False
    with pytest.raises(SystemFailure, match="has not been marked ready"):
        index.search([1.0, 0.0], top_k=5)
    index.mark_ready()
    assert len(index.search([1.0, 0.0], top_k=5)) == 1


def test_a_malformed_query_is_refused_even_when_nothing_is_indexed() -> None:
    # An empty corpus must not hide a broken query behind a normal empty result.
    index = InMemoryExactSearchIndex()
    index.mark_ready()
    for bad in ([float("nan"), 0.0], [0.0, 0.0], ["1.0", "0.0"]):
        with pytest.raises(SystemFailure):
            index.search(bad, top_k=5)


def test_non_real_vectors_are_refused_rather_than_coerced() -> None:
    # Frozen S0 checks dtype before converting, so a numeric *string* matrix is
    # rejected. Converting first would score text as if it were a vector.
    index = InMemoryExactSearchIndex()
    with pytest.raises(SystemFailure, match="real numeric matrix"):
        index.index([FakeChunk("c-1", "doc-a", "t")], [["1.0", "0.0"]], [metadata_for(0)])
    with pytest.raises(SystemFailure, match="real numeric matrix"):
        index.index([FakeChunk("c-2", "doc-b", "t")], [[None, None]], [metadata_for(0)])


def test_repeat_document_registration_is_refused() -> None:
    # NFR-D02: the policy is prevention. Appending new chunk IDs under an
    # already-indexed document would mix two registrations into one document.
    index = build([("c-1", "doc-a", [1.0, 0.0])])
    with pytest.raises(SystemFailure, match="already indexed: doc-a"):
        index.index([FakeChunk("c-2", "doc-a", "text")], [[0.0, 1.0]], [metadata_for(1)])
    assert len(index) == 1


def test_a_rejected_batch_leaves_the_previous_generation_intact() -> None:
    index = build([("c-1", "doc-a", [1.0, 0.0])])
    before = [(r.chunk_id, r.retrieval_score) for r in index.search([1.0, 0.0], top_k=5)]
    with pytest.raises(SystemFailure):
        index.index(
            [FakeChunk("c-2", "doc-b", "ok"), FakeChunk("c-3", "doc-a", "duplicate doc")],
            [[0.0, 1.0], [1.0, 1.0]],
            [metadata_for(1), metadata_for(2)],
        )
    assert len(index) == 1
    assert [(r.chunk_id, r.retrieval_score) for r in index.search([1.0, 0.0], top_k=5)] == before


def test_an_invalid_top_k_is_refused_by_the_store() -> None:
    index = build([("c-1", "doc-a", [1.0, 0.0])])
    for bad in (True, 1.5, 0, -1, "3"):
        with pytest.raises(SystemFailure, match="positive integer"):
            index.search([1.0, 0.0], top_k=bad)


def test_a_chunk_without_traceability_is_refused() -> None:
    index = InMemoryExactSearchIndex()
    with pytest.raises(SystemFailure) as caught:
        index.index([FakeChunk("c-1", "doc-a", "text")], [[1.0, 0.0]], [{}])
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_duplicate_chunk_ids_are_refused() -> None:
    index = InMemoryExactSearchIndex()
    with pytest.raises(SystemFailure, match="duplicate chunk_id"):
        index.index(
            [FakeChunk("c-1", "doc-a", "text"), FakeChunk("c-1", "doc-a", "text")],
            [[1.0, 0.0], [0.0, 1.0]],
            [metadata_for(0), metadata_for(1)],
        )


def test_mixing_representation_spaces_is_refused() -> None:
    # §16: one index is one representation space.
    index = build([("c-1", "doc-a", [1.0, 0.0])])
    with pytest.raises(SystemFailure, match="dimension"):
        index.index([FakeChunk("c-2", "doc-b", "t")], [[1.0, 0.0, 0.0]], [metadata_for(1)])
    with pytest.raises(SystemFailure, match="query dimension"):
        index.search([1.0, 0.0, 0.0], top_k=1)


def test_a_zero_vector_is_refused_rather_than_scored() -> None:
    index = InMemoryExactSearchIndex()
    with pytest.raises(SystemFailure, match="zero-norm"):
        index.index([FakeChunk("c-1", "doc-a", "t")], [[0.0, 0.0]], [metadata_for(0)])


def test_production_search_equals_the_frozen_m1_s0() -> None:
    """Equivalence with `scripts.s0_search` over randomized vectors."""
    s0 = pytest.importorskip("scripts.s0_search", reason="the M1 evaluation tree is unavailable")

    rng = np.random.default_rng(20260919)
    documents = [f"doc-{i:02d}" for i in range(6)]
    rows = []
    for i in range(40):
        # Deliberately re-use a vector across documents so exact ties occur and
        # the lexical tie-break is actually exercised.
        vector = rng.normal(size=8) if i % 7 else np.array([1.0, 0, 0, 0, 0, 0, 0, 0])
        rows.append((f"chunk-{i:03d}", documents[i % len(documents)], list(map(float, vector))))

    index = build(rows)
    chunk_identity = [{"chunk_id": c, "document_id": d} for c, d, _ in rows]
    chunk_vectors = [v for _, _, v in rows]

    queries = [list(map(float, rng.normal(size=8))) for _ in range(10)]
    reference = s0.search(queries, chunk_vectors, chunk_identity, document_ids=documents)

    ties_seen = 0
    for query, expected in zip(queries, reference.queries, strict=True):
        produced = index.search(query, top_k=len(documents))
        assert [r.document_id for r in produced] == [d for d, _ in expected.documents]
        for mine, (_, score) in zip(produced, expected.documents, strict=True):
            assert mine.retrieval_score == score
        scores = [score for _, score in expected.documents]
        ties_seen += sum(1 for a, b in zip(scores, scores[1:]) if a == b)
    assert ties_seen > 0, "the fixture no longer exercises the exact-tie rule"


def test_score_chunk_content_and_location_all_describe_one_chunk() -> None:
    """The representative-chunk invariant (M2 baseline §2.3.1).

    F-006 requires chunk identity and content in every result, so the adapter
    must pick a chunk to stand for each document. Whatever it picks, the score,
    the chunk id, the content and the location must all come from that same
    chunk — a score from one chunk beside content from another would make every
    downstream citation wrong while still looking well-formed.
    """
    index = InMemoryExactSearchIndex()
    rows = [
        ("c-a", "doc-a", [1.0, 0.0]),
        ("c-b", "doc-a", [0.0, 1.0]),
        ("c-c", "doc-b", [0.7071067811865476, 0.7071067811865476]),
    ]
    chunks = [FakeChunk(cid, did, f"text of {cid}") for cid, did, _ in rows]
    locations = {
        "c-a": PageLocation(page=11, span=CharSpan(0, 11)),
        "c-b": PageLocation(page=22, span=CharSpan(22, 44)),
        "c-c": PageLocation(page=33, span=CharSpan(33, 66)),
    }
    index.index(
        chunks,
        [v for _, _, v in rows],
        [
            {
                "source": SourceRef(source_type="PDF", title=cid, source_name=f"{cid}.pdf"),
                "source_location": locations[cid],
            }
            for cid, _, _ in rows
        ],
    )
    index.mark_ready()

    by_chunk = {c.chunk_id: c for c in chunks}
    query = [1.0, 0.0]
    normalized = np.asarray(query, dtype=np.float64)
    normalized = normalized / np.linalg.norm(normalized)
    for item in index.search(query, top_k=2):
        chunk = by_chunk[item.chunk_id]
        assert chunk.document_id == item.document_id
        assert item.content == chunk.content
        assert item.source_location is locations[item.chunk_id]
        assert item.source.source_name == f"{item.chunk_id}.pdf"
        # The reported score is this chunk's own cosine, not another chunk's.
        own = np.asarray(dict((c, v) for c, _, v in rows)[item.chunk_id], dtype=np.float64)
        own = own / np.linalg.norm(own)
        assert item.retrieval_score == pytest.approx(float(own @ normalized))


def test_the_representative_chunk_is_the_one_that_produced_the_score() -> None:
    index = build([
        ("c-low", "doc-a", [0.0, 1.0]),
        ("c-high", "doc-a", [1.0, 0.0]),
    ])
    (item,) = index.search([1.0, 0.0], top_k=1)
    assert item.chunk_id == "c-high"
    assert item.content == "text of c-high"
    assert item.retrieval_score == pytest.approx(1.0)
