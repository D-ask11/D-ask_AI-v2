"""Composition Root assembly — §17.

The end-to-end path is exercised with a deterministic stub embedding so that
`Document → Parse → Chunk → Embed → Index` and `Query → Embed → Search →
RetrievalResult` are verified as one wired stack without a model download. The
real-model equivalent is `test_pilot_smoke.py`.
"""

from __future__ import annotations

import hashlib
import os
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


class StubLLM:
    """A deterministic stand-in for any `LLMPort`: the wiring test is about
    assembly, not about a provider."""

    def generate(self, prompt: str) -> str:
        return '{"answer": "답", "evidence_ids": []}'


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


def test_the_pipeline_is_assembled_when_an_llm_is_supplied() -> None:
    # M2-4: the Composition Root composes retrieval, the sufficiency policy and
    # generation, so the pipeline is wired in one place rather than assembled by
    # each caller — but only once a caller has supplied a provider.
    from dask.ai.generation.service import GenerationService
    from dask.ai.pipeline import AIPipeline
    from dask.ai.sufficiency import EvidenceSufficiencyPolicy

    stack = build_stack(settings(), embedding=HashEmbedding(), llm=StubLLM())
    assert isinstance(stack.pipeline, AIPipeline)
    assert isinstance(stack.generation, GenerationService)
    assert isinstance(stack.sufficiency, EvidenceSufficiencyPolicy)


def test_no_provider_is_selected_when_none_is_supplied() -> None:
    # §42 leaves the LLM Provider open with no ADR and no candidate comparison in
    # this repository, so `build_stack` must not pick one by omission. "Generation
    # is not configured" is represented, not papered over.
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert stack.generation is None
    assert stack.pipeline is None
    # Indexing and retrieval remain fully usable in that state.
    assert stack.retrieval is not None
    assert stack.indexing is not None


def test_the_sufficiency_policy_is_injectable() -> None:
    # F-009's algorithm is undecided, so closing it later must be a wiring
    # change and nothing else.
    from dask.ai.evidence import EvidenceDecision, EvidenceStatus

    class AlwaysInsufficient:
        def decide(self, retrieval):
            return EvidenceDecision(EvidenceStatus.INSUFFICIENT, reason="STUB")

    stack = build_stack(settings(), embedding=HashEmbedding(), sufficiency=AlwaysInsufficient())
    assert isinstance(stack.sufficiency, AlwaysInsufficient)


def test_the_provider_adapter_is_reachable_only_by_naming_it() -> None:
    # Choosing a provider happens at a call site that names it, so the choice is
    # legible in the code that makes it. `build_stack` never calls it, and there
    # is no neutral `build_llm` that would read as "the" provider.
    import inspect

    from dask.composition_root import wiring

    assert not hasattr(wiring, "build_llm")
    assert hasattr(wiring, "build_openai_llm")
    assert "openai" not in inspect.getsource(wiring.build_stack).lower()


def test_no_provider_is_selected_without_an_injected_port() -> None:
    # §42 leaves the LLM Provider open with no ADR and no candidate comparison, so
    # having exactly one implemented adapter must not turn into a default. Being
    # the only implementation is a fact about the code; the decision is not made.
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert stack.generation is None
    assert stack.pipeline is None
    assert stack.retrieval is not None and stack.indexing is not None
    assert "generation_provider" not in Settings.__dataclass_fields__


def test_naming_no_model_is_refused_at_startup() -> None:
    # No provider may substitute a model of its own when none is configured.
    from dask.composition_root.wiring import build_openai_llm

    with pytest.raises(ValueError, match="generation_model is not configured"):
        build_openai_llm(settings())


def test_the_openai_adapter_fails_closed_without_a_credential(monkeypatch) -> None:
    # The OpenAI SDK validates credential presence when the client is constructed,
    # so a missing key is observed at build time rather than at first request.
    # Either way it is a generation-component failure (§31/§32), never a domain
    # result.
    pytest.importorskip("openai", reason="the generation-openai extra is not installed")
    from dask.composition_root.wiring import build_openai_llm
    from dask.errors import FailedComponent, SystemFailure

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(SystemFailure) as caught:
        build_openai_llm(settings(generation_model="some-model"))
    assert caught.value.component is FailedComponent.LLM
    # NFR-U03: the message names the component, not the credential.
    assert "OPENAI_API_KEY" not in str(caught.value)


def test_a_missing_provider_sdk_fails_closed_as_a_generation_failure() -> None:
    # §31/§32: if the extra is absent, the failure is attributed to the LLM
    # component rather than surfacing as a broken import at an unrelated call
    # site — and never as a domain result.
    import builtins

    from dask.composition_root.wiring import build_openai_llm
    from dask.errors import FailedComponent, SystemFailure

    real_import = builtins.__import__

    def without_openai(name, *args, **kwargs):
        if name == "openai":
            raise ImportError("no provider SDK")
        return real_import(name, *args, **kwargs)

    builtins.__import__ = without_openai
    try:
        with pytest.raises(SystemFailure) as caught:
            build_openai_llm(settings(generation_model="some-model"))
    finally:
        builtins.__import__ = real_import
    assert caught.value.component is FailedComponent.LLM


@pytest.mark.skipif(
    not os.environ.get("OPENAI_API_KEY"),
    reason="OPENAI_API_KEY is not set in this environment",
)
def test_the_openai_adapter_satisfies_the_port_when_a_credential_is_present() -> None:
    pytest.importorskip("openai", reason="the generation-openai extra is not installed")
    from dask.ai.ports import LLMPort
    from dask.composition_root.wiring import build_openai_llm

    # Constructing the client makes no API call; the credential is read by the
    # SDK from the environment and never passes through application code.
    assert isinstance(build_openai_llm(settings(generation_model="some-model")), LLMPort)


def test_indexing_and_retrieval_need_no_generation_credential(monkeypatch) -> None:
    # A process that only indexes and retrieves must start with no provider, no
    # provider SDK and no credential at all.
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    stack = build_stack(settings(), embedding=HashEmbedding())
    assert stack.retrieval is not None
    assert stack.generation is None
