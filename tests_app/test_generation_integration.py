"""Generation over the real M2-3 retrieval path — deterministic integration.

    pilot document → parse → chunk → embed → index
    query → embed → search → RetrievedEvidence
          → EvidenceDecision → prompt → LLMPort → grounded answer → Citation

Everything except the provider is the production path, wired by the Composition
Root. The provider is a **recording fake** so that the test is deterministic and
needs no credential, no network and no cost: what is being verified is that the
assembled pipeline carries real evidence identities through to real citations —
not that a model writes a good answer, which is F-012's subject and is not
measured here.

The real-provider counterpart is `test_generation_smoke.py`.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Sequence

import pytest

from dask.ai.evidence import EvidenceStatus
from dask.ai.generation.response import ResponseType
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.locations import PageLocation, SectionLocation
from dask.composition_root import Settings
from dask.composition_root.wiring import build_stack
from dask.knowledge.document import SourceDocument
from tests_app import m1_baseline

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"


class HashEmbedding:
    """The same deterministic stand-in `test_wiring.py` uses: lexical overlap
    raises the cosine score, which is enough to make ranking observable without
    downloading a model."""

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


class EchoLLM:
    """A fake provider that answers only from what the prompt gave it.

    It cites the first `evidence_id` the prompt offered, parsed out of the
    rendered prompt itself. That makes the citation a genuine function of the
    retrieval that happened — a hard-coded id would test nothing — while staying
    fully deterministic.
    """

    def __init__(self) -> None:
        self.prompts: list[str] = []

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        ids = [
            line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
            for line in prompt.splitlines()
            if line.startswith("<<<EVIDENCE id=")
        ]
        return json.dumps(
            {"answer": "제공된 근거에 따르면 확인된 내용입니다.", "evidence_ids": ids[:1]},
            ensure_ascii=False,
        )


@pytest.fixture(scope="module")
def stack_and_llm():
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    llm = EchoLLM()
    settings = Settings(
        app_name="d-ask-test",
        environment="test",
        log_level="WARNING",
        retrieval_top_k=3,
        hwp_python_path=str(P0_VENV_PYTHON) if P0_VENV_PYTHON.is_file() else None,
    )
    stack = build_stack(settings, embedding=HashEmbedding(), llm=llm)
    records = m1_baseline.load_manifest()
    indexed = 0
    for record in records.values():
        if record.source_type == "HWP" and not P0_VENV_PYTHON.is_file():
            # Parser support is not corpus membership (AGENTS.md §6): the
            # document stays in the corpus and is simply not indexed here.
            continue
        path = m1_baseline.CORPUS_DIR / record.local_path
        if not path.is_file():
            # `raw/` is git-ignored, so the retained sources are local.
            continue
        stack.indexing.index_document(
            SourceDocument(
                document_id=record.document_id,
                source_type=record.source_type,
                title=record.title,
                source_name=record.source_attachment_name,
                source_uri=record.source_url,
                content=path.read_bytes(),
            )
        )
        indexed += 1
    if indexed == 0:
        pytest.skip("no retained pilot source document is present on disk")
    stack.search_index.mark_ready()
    return stack, llm


def test_a_real_retrieval_reaches_a_grounded_answer_with_traceable_citations(
    stack_and_llm,
) -> None:
    stack, llm = stack_and_llm
    result = stack.pipeline.execute(QueryContext("개학일은 언제인가요?", NO_CONTEXT))

    assert result.evidence_decision.status is EvidenceStatus.SUFFICIENT
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER
    assert result.response.citations

    # F-008 / NFR-AI04: every citation resolves to a real retrieved chunk, and
    # that chunk carries its document, chunk and source location.
    evidence = {item.evidence_id: item for item in result.retrieval.evidence}
    for citation in result.response.citations:
        cited = evidence[citation.evidence_id]
        assert cited.document_id and cited.chunk_id and cited.content
        assert isinstance(cited.source_location, PageLocation | SectionLocation)

    # The prompt the provider saw was built from this execution's evidence.
    assert len(llm.prompts) == 1
    for item in result.retrieval.evidence:
        assert item.evidence_id in llm.prompts[0]


def test_the_indexed_corpus_produces_no_citation_outside_the_execution(
    stack_and_llm,
) -> None:
    stack, _ = stack_and_llm
    result = stack.pipeline.execute(QueryContext("방과후 수강료는 얼마인가요?", NO_CONTEXT))
    available = {item.evidence_id for item in result.retrieval.evidence}
    assert {c.evidence_id for c in result.response.citations} <= available


def test_the_pipeline_is_reproducible_over_the_real_index(stack_and_llm) -> None:
    stack, _ = stack_and_llm
    query = QueryContext("졸업식은 언제인가요?", NO_CONTEXT)
    first = stack.pipeline.execute(query)
    second = stack.pipeline.execute(query)
    assert [item.chunk_id for item in first.retrieval.evidence] == [
        item.chunk_id for item in second.retrieval.evidence
    ]
    assert first.response.citations == second.response.citations
    assert first.evidence_decision == second.evidence_decision


def test_no_golden_ground_truth_is_consulted(stack_and_llm) -> None:
    # The service path must not read Golden data: this integration computes no
    # metric and asserts nothing about answer quality (F-011 / F-012 own that).
    stack, llm = stack_and_llm
    assert "evidence_groups" not in llm.prompts[0]
    assert "golden" not in llm.prompts[0].lower()
