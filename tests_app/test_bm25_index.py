"""In-memory BM25 sparse index — scoring, document ranking, traceability (M4-2).

The Phase 2 contract (`HybridLegResults`) gives the sparse leg the dense
ranking semantics: max-chunk document score, the highest-scoring chunk as
representative (exact tie → smallest chunk_id), order by score descending then
document_id ascending, one candidate per document. These tests hold the BM25
index to that, and check its score against an independent computation of the
formula. They say nothing about retrieval quality.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass

import pytest

from dask.ai.ports import SparseSearchIndexPort
from dask.ai.retrieval.candidate import RetrievalCandidate
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.bm25 import BM25_B, BM25_K1, SCORING_ID, InMemoryBm25Index
from dask.infrastructure.search.tokenizer import tokenize


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    content: str


def source(document_id: str) -> SourceRef:
    return SourceRef(
        source_type="PDF",
        title=f"{document_id} 제목",
        source_name=f"{document_id}.pdf",
        source_uri=f"https://school.example/{document_id}",
    )


def location(chunk_id: str) -> PageLocation:
    return PageLocation(page=len(chunk_id), span=CharSpan(0, len(chunk_id)))


def metadata(chunk: Chunk) -> dict:
    return {"source": source(chunk.document_id), "source_location": location(chunk.chunk_id)}


def build(rows: list[tuple[str, str, str]], *, ready: bool = True) -> InMemoryBm25Index:
    index = InMemoryBm25Index()
    chunks = [Chunk(chunk_id, document_id, content) for chunk_id, document_id, content in rows]
    index.index(chunks, [metadata(chunk) for chunk in chunks])
    if ready:
        index.mark_ready()
    return index


def search(index: InMemoryBm25Index, query: str, top_k: int = 10) -> tuple[RetrievalCandidate, ...]:
    return tuple(index.search_generation(index.publication.current, query, top_k=top_k))


def ids(results) -> list[str]:
    return [item.document_id for item in results]


def reference_scores(rows: list[tuple[str, str, str]], query: str) -> dict[str, float]:
    """Chunk scores computed straight from the formula, independently of the index."""
    documents = {chunk_id: tokenize(content) for chunk_id, _, content in rows}
    count = len(documents)
    average = sum(len(tokens) for tokens in documents.values()) / count
    scores = {}
    for chunk_id, tokens in documents.items():
        total = 0.0
        for term in sorted(set(tokenize(query))):
            tf = tokens.count(term)
            if not tf:
                continue
            df = sum(1 for other in documents.values() if term in other)
            idf = math.log(1 + (count - df + 0.5) / (df + 0.5))
            total += idf * tf * (BM25_K1 + 1) / (tf + BM25_K1 * (1 - BM25_B + BM25_B * len(tokens) / average))
        scores[chunk_id] = total
    return scores


CORPUS = [
    ("c-01", "doc-calendar", "2026학년도 연간 학사일정 안내"),
    ("c-02", "doc-calendar", "3월 입학식 및 시업식, 4월 중간고사"),
    ("c-03", "doc-dorm", "기숙사 귀사 시간은 일요일 오후 9시입니다"),
    ("c-04", "doc-dorm", "기숙사 생활 규정과 벌점 기준"),
    ("c-05", "doc-trip", "현장체험학습 신청은 담임교사에게 제출"),
    ("c-06", "doc-afterschool", "방과후학교 수강료 납부 안내"),
]


# ------------------------------------------------------------------ contract


def test_the_index_satisfies_the_sparse_write_port() -> None:
    assert isinstance(InMemoryBm25Index(), SparseSearchIndexPort)


def test_the_scoring_configuration_is_identified() -> None:
    assert (BM25_K1, BM25_B) == (1.2, 0.75)
    assert SCORING_ID == "bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1"


def test_scores_equal_an_independent_computation_of_the_formula() -> None:
    index = build(CORPUS)
    for query in ("기숙사 귀사 시간", "학사일정", "방과후 안내", "2026학년도 학사일정"):
        expected = reference_scores(CORPUS, query)
        for item in search(index, query):
            assert item.score == pytest.approx(expected[item.chunk_id], rel=1e-12)


# ------------------------------------------------------------------- ranking


def test_basic_lexical_ranking() -> None:
    index = build(CORPUS)
    assert ids(search(index, "방과후학교 수강료"))[0] == "doc-afterschool"
    assert ids(search(index, "현장체험학습"))[0] == "doc-trip"


@pytest.mark.parametrize(
    "query,expected_top",
    [
        ("2026학년도 학사일정", "doc-calendar"),
        ("기숙사 귀사 시간", "doc-dorm"),
        ("현장체험학습 신청", "doc-trip"),
    ],
)
def test_korean_queries_find_the_document_that_contains_their_terms(
    query: str, expected_top: str
) -> None:
    assert ids(search(build(CORPUS), query))[0] == expected_top


def test_only_documents_sharing_a_term_are_returned() -> None:
    results = search(build(CORPUS), "귀사")
    assert ids(results) == ["doc-dorm"]
    assert all(item.score > 0 for item in results)


def test_a_document_is_returned_once_however_many_chunks_match() -> None:
    # Both doc-dorm chunks contain "기숙사".
    results = search(build(CORPUS), "기숙사")
    assert ids(results) == ["doc-dorm"]


def test_document_score_is_the_max_over_its_chunks_not_a_sum() -> None:
    rows = [
        ("a-1", "doc-a", "일정"),
        ("a-2", "doc-a", "일정 안내"),
        ("a-3", "doc-a", "학사 일정 공지"),
        ("b-1", "doc-b", "학사 일정"),
    ]
    index = build(rows)
    expected = reference_scores(rows, "학사일정")
    by_document = {item.document_id: item for item in search(index, "학사일정")}
    assert by_document["doc-a"].score == pytest.approx(
        max(expected["a-1"], expected["a-2"], expected["a-3"]), rel=1e-12
    )
    best = max(expected[chunk] for chunk in ("a-1", "a-2", "a-3"))
    assert by_document["doc-a"].chunk_id == min(
        chunk for chunk in ("a-1", "a-2", "a-3") if expected[chunk] == best
    )
    # A sum would put doc-a (three matching chunks) ahead; max puts doc-b ahead.
    assert ids(search(index, "학사일정")) == ["doc-b", "doc-a"]


def test_the_representative_is_the_chunk_that_produced_the_score() -> None:
    rows = [
        ("x-1", "doc-x", "벌점 기준"),
        ("x-2", "doc-x", "기숙사 귀사 시간 안내"),
        ("x-3", "doc-x", "식단표"),
    ]
    [item] = search(build(rows), "귀사 시간")
    assert (item.chunk_id, item.content) == ("x-2", "기숙사 귀사 시간 안내")
    assert item.source_location == location("x-2")


def test_an_exact_within_document_tie_takes_the_smallest_chunk_id() -> None:
    # Identical content → identical score; insertion order must not matter.
    rows = [
        ("m-9", "doc-m", "기숙사 귀사"),
        ("m-2", "doc-m", "기숙사 귀사"),
        ("m-5", "doc-m", "기숙사 귀사"),
        ("z-1", "doc-z", "다른 내용"),
    ]
    [item] = search(build(rows), "귀사")
    assert item.chunk_id == "m-2"


def test_an_exact_document_score_tie_breaks_on_document_id() -> None:
    rows = [
        ("1", "doc-c", "귀사 시간"),
        ("2", "doc-a", "귀사 시간"),
        ("3", "doc-b", "귀사 시간"),
        ("4", "doc-d", "무관"),
    ]
    results = search(build(rows), "귀사")
    assert len({item.score for item in results}) == 1
    assert ids(results) == ["doc-a", "doc-b", "doc-c"]


def test_top_k_applies_to_the_document_ranking() -> None:
    rows = [(f"c-{i}", f"doc-{i % 4}", f"안내 {i}") for i in range(12)]
    index = build(rows)
    assert len(search(index, "안내", top_k=2)) == 2
    assert len(search(index, "안내", top_k=10)) == 4


def test_each_query_term_counts_once() -> None:
    index = build(CORPUS)
    once = search(index, "귀사")
    repeated = search(index, "귀사 귀사 귀사")
    assert [(i.chunk_id, i.score) for i in once] == [(i.chunk_id, i.score) for i in repeated]


# --------------------------------------------------------- empty and failure


@pytest.mark.parametrize("query", ["", "   ", "?!…", "\n"])
def test_a_query_without_terms_is_an_empty_ranking(query: str) -> None:
    assert search(build(CORPUS), query) == ()


def test_a_query_matching_nothing_is_an_empty_ranking() -> None:
    assert search(build(CORPUS), "양자역학") == ()


def test_a_ready_empty_index_is_an_empty_ranking() -> None:
    index = InMemoryBm25Index()
    index.mark_ready()
    assert search(index, "기숙사") == ()


def test_chunks_without_any_token_are_indexed_and_never_match() -> None:
    index = build([("p-1", "doc-p", "…!?"), ("q-1", "doc-q", "기숙사")])
    assert len(index) == 2
    assert ids(search(index, "기숙사")) == ["doc-q"]


def test_an_index_that_was_never_marked_ready_refuses_to_search() -> None:
    index = build(CORPUS, ready=False)
    with pytest.raises(SystemFailure) as caught:
        search(index, "기숙사")
    assert caught.value.component is FailedComponent.SEARCH_STORE


@pytest.mark.parametrize("top_k", [0, -1, True, 1.5, "3"])
def test_an_invalid_top_k_is_refused(top_k) -> None:
    with pytest.raises(SystemFailure):
        build(CORPUS).search_generation({}, "기숙사", top_k=top_k)


def test_a_non_string_query_is_refused() -> None:
    with pytest.raises(SystemFailure):
        build(CORPUS).search_generation({}, None, top_k=3)  # type: ignore[arg-type]


# ------------------------------------------------------------- traceability


def test_candidates_keep_document_chunk_source_and_location() -> None:
    index = InMemoryBm25Index()
    chunk = Chunk("sec-7", "doc-hwp", "기숙사 귀사 시간")
    section = SectionLocation(section=3, stream="BodyText/Section0", span=CharSpan(10, 20))
    index.index([chunk], [{"source": source("doc-hwp"), "source_location": section}])
    index.mark_ready()
    [item] = search(index, "귀사")
    assert isinstance(item, RetrievalCandidate) and not hasattr(item, "evidence_id")
    assert (item.document_id, item.chunk_id, item.content) == (
        "doc-hwp",
        "sec-7",
        "기숙사 귀사 시간",
    )
    assert item.source == source("doc-hwp")
    assert item.source.title == "doc-hwp 제목"
    assert item.source_location == section


def test_a_chunk_without_traceability_is_refused() -> None:
    index = InMemoryBm25Index()
    with pytest.raises(SystemFailure, match="traceability"):
        index.index([Chunk("c", "d", "기숙사")], [{"source": source("d")}])
    assert len(index) == 0


def test_misaligned_chunks_and_metadata_are_refused() -> None:
    with pytest.raises(SystemFailure, match="align"):
        InMemoryBm25Index().index([Chunk("c", "d", "x")], [])


def test_duplicate_chunk_ids_are_refused() -> None:
    index = InMemoryBm25Index()
    chunks = [Chunk("c", "d1", "a"), Chunk("c", "d2", "b")]
    with pytest.raises(SystemFailure, match="duplicate chunk_id"):
        index.index(chunks, [metadata(chunk) for chunk in chunks])


def test_repeat_document_registration_is_refused() -> None:
    index = build(CORPUS)
    chunk = Chunk("new", "doc-dorm", "기숙사")
    with pytest.raises(SystemFailure, match="already indexed"):
        index.index([chunk], [metadata(chunk)])


def test_a_rejected_batch_leaves_the_previous_generation_intact() -> None:
    index = build(CORPUS)
    before = search(index, "기숙사 귀사")
    good, bad = Chunk("n-1", "doc-new", "기숙사 귀사"), Chunk("n-2", "doc-new2", "x")
    with pytest.raises(SystemFailure):
        index.index([good, bad], [metadata(good), {"source": source("doc-new2")}])
    assert len(index) == len(CORPUS)
    assert search(index, "기숙사 귀사") == before


# -------------------------------------------------------------- determinism


def test_repeated_searches_are_identical() -> None:
    index = build(CORPUS)
    first = search(index, "2026학년도 기숙사 방과후 신청")
    assert all(search(index, "2026학년도 기숙사 방과후 신청") == first for _ in range(20))


def test_construction_is_independent_of_insertion_order() -> None:
    shuffled = CORPUS[:]
    random.Random(7).shuffle(shuffled)
    for query in ("기숙사 귀사", "학사일정", "안내"):
        assert search(build(CORPUS), query) == search(build(shuffled), query)


def test_incremental_indexing_matches_a_single_batch() -> None:
    by_document: dict[str, list[tuple[str, str, str]]] = {}
    for row in CORPUS:
        by_document.setdefault(row[1], []).append(row)
    incremental = InMemoryBm25Index()
    for rows in by_document.values():
        chunks = [Chunk(*row) for row in rows]
        incremental.index(chunks, [metadata(chunk) for chunk in chunks])
    incremental.mark_ready()
    for query in ("기숙사 귀사", "학사일정", "안내"):
        assert search(incremental, query) == search(build(CORPUS), query)
