"""Composition Root assembly — §17.

The end-to-end path is exercised with a deterministic stub embedding so that
`Document → Parse → Chunk → Embed → Index` and `Query → Embed → Search →
RetrievalResult` are verified as one wired stack without a model download. The
real-model equivalent is `test_pilot_smoke.py`.
"""

from __future__ import annotations

import hashlib
import shutil
from collections.abc import Sequence

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.locations import PageLocation
from dask.composition_root import Settings
from dask.errors import FailedComponent, SystemFailure
from dask.ai.ports import EmbeddingPort, SearchIndexPort, SearchPort
from dask.composition_root.wiring import build_parser, build_stack, select_candidate
from dask.infrastructure.embedding.frozen_candidate import KANANA_NANO_2_1B
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import DocumentParserPort
from tests_app import m1_baseline

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"


class HashEmbedding:
    """A deterministic stand-in: same text in, same vector out.

    Not a model. It exists so the wiring, not the encoder, is what is measured;
    lexical overlap between a query and a chunk raises the cosine score, which
    is enough to make ranking observable.
    """

    dimension = 64

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for token in text.split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            counts[digest[0] % self.dimension] += 1.0
        if not any(counts):
            counts[0] = 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        return [self._vector(text) for text in texts]

    def embed_query(self, text: str) -> Sequence[float]:
        return self._vector(text)


def settings(**overrides) -> Settings:
    base = {
        "app_name": "d-ask-test",
        "environment": "test",
        "log_level": "WARNING",
        "hwp_python_path": str(P0_VENV_PYTHON) if P0_VENV_PYTHON.is_file() else None,
    }
    return Settings(**{**base, **overrides})


def test_the_adapters_satisfy_the_ports_they_are_injected_as() -> None:
    # §18/§20: adapters implement the port protocols and are substitutable, so
    # replacing one when an ADR closes is a wiring change and nothing else.
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert isinstance(stack.search_index, SearchPort)
    assert isinstance(stack.search_index, SearchIndexPort)
    assert isinstance(build_parser(settings()), DocumentParserPort)
    assert isinstance(HashEmbedding(), EmbeddingPort)


def test_the_configured_candidate_is_resolved_at_startup() -> None:
    assert select_candidate(settings()) == KANANA_NANO_2_1B
    with pytest.raises(ValueError, match="unknown embedding candidate"):
        select_candidate(settings(embedding_candidate_id="not-a-candidate"))


def test_indexing_and_retrieval_share_one_representation_space() -> None:
    # §16 / §17: the two halves are built around the same encoder and index,
    # so they cannot be configured apart.
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert stack.indexing._embedding is stack.retrieval._embedding
    assert stack.indexing._search_index is stack.search_index
    assert stack.retrieval._search is stack.search_index


def test_the_default_top_k_comes_from_settings() -> None:
    stack = build_stack(settings(retrieval_top_k=3), embedding=HashEmbedding())
    assert stack.retrieval.default_top_k == 3


def test_document_to_retrieved_evidence_end_to_end() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records = m1_baseline.load_manifest()
    stack = build_stack(settings(retrieval_top_k=3), embedding=HashEmbedding())

    indexed = []
    for record in records.values():
        if record.source_type != "PDF":
            continue
        indexed.append(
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

    assert len(indexed) == 6
    assert all(result.chunk_count >= 1 for result in indexed)
    assert len(stack.search_index) == sum(result.chunk_count for result in indexed)
    assert set(stack.search_index.document_ids) == {r.document_id for r in indexed}

    result = stack.retrieval.retrieve(QueryContext("2026학년도 연간 학사일정", NO_CONTEXT))
    assert not result.is_empty
    assert len(result.evidence) <= 3
    # One document per evidence item: the ranking is deduplicated.
    assert len({e.document_id for e in result.evidence}) == len(result.evidence)
    for item in result.evidence:
        assert item.document_id in stack.search_index.document_ids
        assert item.chunk_id.startswith("c0-")
        assert item.content
        assert item.retrieval_score is not None
        assert isinstance(item.source_location, PageLocation)
        assert item.source.source_name.endswith(".pdf")


def test_a_ready_but_empty_index_retrieves_nothing_without_failing() -> None:
    stack = build_stack(settings(), embedding=HashEmbedding())
    stack.search_index.mark_ready()
    result = stack.retrieval.retrieve(QueryContext("아무 질문", NO_CONTEXT))
    assert result.is_empty
    assert result.trace.returned_count == 0


def test_a_freshly_built_stack_is_not_ready_to_search() -> None:
    # build_stack assembles adapters; it does not load a corpus. Until the
    # caller says loading finished, retrieval must fail rather than report an
    # empty corpus (§31).
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert stack.search_index.is_ready is False
    with pytest.raises(SystemFailure) as caught:
        stack.retrieval.retrieve(QueryContext("아무 질문", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE
