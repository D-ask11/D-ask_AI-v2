"""Real-provider smoke test — a wiring check, not a benchmark.

It confirms that the production generation path reaches an actual provider and
comes back through validation:

    RetrievedEvidence → EvidenceDecision → prompt → provider → Citation

and, in the full-stack variant, that the whole M2 path does:

    pilot corpus → parse → chunk → embed → index
    query → embed → search → RetrievedEvidence → EvidenceDecision
          → prompt → provider → validated answer → Citation

It deliberately makes **no claim about answer quality**. Faithfulness,
groundedness and answer relevance are F-012 / NFR-AI01 subjects owned by the
evaluation plan, and scoring them here would create a second, unowned source of
generation scores. Every assertion is structural.

Explicit about what it ran
--------------------------
Nothing here is implied. The provider is named by the environment even though one
adapter is implemented, because §42 leaves the LLM Provider undecided and a smoke
run must record what it actually exercised rather than inherit it:

    DASK_SMOKE_GENERATION=1                 opt in (spends real money)
    DASK_SMOKE_GENERATION_PROVIDER=openai   the candidate to exercise
    DASK_GENERATION_MODEL=<model id>        no default exists; name what you run
    OPENAI_API_KEY                          read by the provider SDK, never by
                                            this file or any application code

The model named here is **the model this smoke run exercised**. It is not a D-ask
baseline model, not a recommendation and not a generation provider decision; M3
replaces the external API with local serving in any case (PRD §Phase 3).

Skipped entirely when the opt-in flag is unset, when the selected provider's SDK
extra is not installed, or when no model is named — so a default `pytest` run
needs no credential and no network. The deterministic equivalent, which runs
always, is `test_generation_integration.py`.
"""

from __future__ import annotations

import os
import shutil

import pytest

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.generation.response import ResponseType
from dask.ai.generation.service import GenerationService
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.ai.sufficiency import RetrievalPresencePolicy
from dask.composition_root import Settings
from dask.composition_root.wiring import build_openai_llm, build_stack
from dask.knowledge.document import SourceDocument
from tests_app import m1_baseline

pytestmark = pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_GENERATION") != "1",
    reason="set DASK_SMOKE_GENERATION=1 to run the real-provider smoke test",
)

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"

# Each candidate: the factory that names it, the SDK module its extra installs,
# the extra's name, and the environment variable that provider's SDK reads its
# credential from. Only the variable *name* appears here — its value is never
# read by this file, and a secret must not reach code or documentation (NFR-S04).
# No entry is a default, and the mapping ranks nothing.
_CANDIDATES = {
    "openai": (build_openai_llm, "openai", "generation-openai", "OPENAI_API_KEY"),
}

SMOKE_PROVIDER = os.environ.get("DASK_SMOKE_GENERATION_PROVIDER")
SMOKE_MODEL = os.environ.get("DASK_GENERATION_MODEL")


def smoke_settings(**overrides) -> Settings:
    return Settings(
        app_name="d-ask-smoke",
        environment="test",
        log_level="WARNING",
        generation_model=SMOKE_MODEL,
        **overrides,
    )


@pytest.fixture(scope="module")
def llm():
    """The provider under test, selected explicitly by the environment."""
    if SMOKE_PROVIDER is None:
        pytest.skip(
            "set DASK_SMOKE_GENERATION_PROVIDER to the candidate to exercise "
            f"({'|'.join(sorted(_CANDIDATES))})"
        )
    candidate = _CANDIDATES.get(SMOKE_PROVIDER)
    if candidate is None:
        pytest.fail(
            f"unknown generation provider {SMOKE_PROVIDER!r}; "
            f"known candidates: {sorted(_CANDIDATES)}"
        )
    factory, sdk_module, extra, credential_variable = candidate
    pytest.importorskip(sdk_module, reason=f"the {extra} extra is not installed")
    if SMOKE_MODEL is None:
        # No model default exists (§42), so a smoke run must say what it ran.
        pytest.skip("set DASK_GENERATION_MODEL to name the model this smoke run exercises")
    if not os.environ.get(credential_variable):
        # Skip, not fail: nothing was verified, and a missing credential is an
        # environment fact rather than a defect in the code under test. Only the
        # variable's name is mentioned — never a value.
        pytest.skip(f"{credential_variable} is not set in this environment")
    return factory(smoke_settings())


@pytest.fixture(scope="module")
def service(llm) -> GenerationService:
    return GenerationService(llm)


def synthetic_retrieval() -> RetrievalResult:
    # Well-formed evidence standing in for a retrieval, so that this test
    # exercises the provider round-trip on its own. The real retrieval path is
    # covered deterministically elsewhere, and by the full-stack test below.
    items = (
        RetrievedEvidence(
            evidence_id="ev-001",
            document_id="academic-calendar-2026",
            chunk_id="c0-smoke-1",
            content="2026학년도 1학기 개학일은 3월 2일이다.",
            source=SourceRef(
                source_type="PDF",
                title="2026학년도 연간 학사일정 안내",
                source_name="academic-calendar-2026.pdf",
            ),
            source_location=PageLocation(page=1, span=CharSpan(0, 40)),
            retrieval_score=0.9,
        ),
        RetrievedEvidence(
            evidence_id="ev-002",
            document_id="afterschool-fee-2026-s1",
            chunk_id="c0-smoke-2",
            content="방과후학교 수강료 납부 기한은 3월 10일이다.",
            source=SourceRef(
                source_type="PDF",
                title="방과후 수강료 안내",
                source_name="afterschool-fee.pdf",
            ),
            source_location=PageLocation(page=1, span=CharSpan(0, 40)),
            retrieval_score=0.4,
        ),
    )
    return RetrievalResult(
        evidence=items,
        trace=RetrievalTrace(strategy="DENSE", requested_top_k=5, returned_count=len(items)),
    )


def test_the_provider_returns_a_validated_grounded_answer(service: GenerationService) -> None:
    retrieval = synthetic_retrieval()
    decision = RetrievalPresencePolicy().decide(retrieval)
    response = service.generate(
        QueryContext("1학기 개학일이 언제인가요?", NO_CONTEXT), retrieval, decision
    )

    assert decision.status is EvidenceStatus.SUFFICIENT
    assert response.response_type is ResponseType.GROUNDED_ANSWER
    assert response.content.strip()
    # Structural only: at least one citation (the validator fails closed on none)
    # and every citation names evidence of this execution (§25).
    available = {item.evidence_id for item in retrieval.evidence}
    assert response.citations
    assert {c.evidence_id for c in response.citations} <= available


def test_the_insufficient_path_needs_no_provider_at_all(service: GenerationService) -> None:
    empty = RetrievalResult(
        evidence=(), trace=RetrievalTrace(strategy="DENSE", requested_top_k=5, returned_count=0)
    )
    response = service.generate(
        QueryContext("급식 메뉴가 무엇인가요?", NO_CONTEXT),
        empty,
        EvidenceDecision(EvidenceStatus.INSUFFICIENT, reason="EMPTY_RETRIEVAL"),
    )
    assert response.response_type is ResponseType.INSUFFICIENT_EVIDENCE
    assert response.citations == ()


# ------------------------------------------------------------- full M2 stack


@pytest.fixture(scope="module")
def indexed_stack(llm):
    """The whole M2 path with the real embedding model and the pilot corpus.

    Gated separately: it loads the provisional embedding candidate, which is a
    multi-gigabyte model, so it is opt-in even among smoke tests.
    """
    if os.environ.get("DASK_SMOKE_EMBEDDING") != "1":
        pytest.skip("set DASK_SMOKE_EMBEDDING=1 to run the full-stack smoke test")
    pytest.importorskip("torch", reason="the embedding extra is not installed")
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    import torch

    stack = build_stack(
        smoke_settings(
            retrieval_top_k=3,
            embedding_device="cuda" if torch.cuda.is_available() else "cpu",
            hwp_python_path=str(P0_VENV_PYTHON) if P0_VENV_PYTHON.is_file() else None,
        ),
        llm=llm,
    )
    records = m1_baseline.load_manifest()
    indexed = 0
    for record in records.values():
        if record.source_type == "HWP" and not P0_VENV_PYTHON.is_file():
            # Parser support is not corpus membership (AGENTS.md §6).
            continue
        path = m1_baseline.CORPUS_DIR / record.local_path
        if not path.is_file():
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
    return stack


def test_the_whole_path_answers_a_real_query_with_traceable_citations(indexed_stack) -> None:
    result = indexed_stack.pipeline.execute(
        QueryContext("2026학년도 1학기 개학일은 언제인가요?", NO_CONTEXT)
    )

    assert result.evidence_decision.status is EvidenceStatus.SUFFICIENT
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER
    assert result.response.content.strip()
    assert result.response.citations

    # F-008 / NFR-AI04: each citation resolves to a real retrieved chunk carrying
    # its document, chunk and a location the extraction actually produced.
    evidence = {item.evidence_id: item for item in result.retrieval.evidence}
    for citation in result.response.citations:
        cited = evidence[citation.evidence_id]
        assert cited.document_id and cited.chunk_id and cited.content
        assert isinstance(cited.source_location, PageLocation | SectionLocation)
