"""Production HYBRID mode — M4-3.

`DASK_RETRIEVAL_MODE=HYBRID` assembles dense + BM25 + RRF in the production
composition. These tests check:

  - mode selection: DENSE and HYBRID start, unknown modes are refused, nothing
    falls back (HYBRID_RERANK opens in M4-6 and fails start-up without its
    reranker — `test_reranker_integration.py`)
  - DENSE is the Phase 1 path, with no BM25 index and no fusion built
  - readiness: the dense and sparse legs share one flag, so no reader can see
    one ready and the other not (P2-01)
  - the Document API publishes an upload to registry, dense and BM25 in one
    transaction, on the runtime's own BM25 index (P2-02)
  - one HTTP journey: upload → chat → dense ∥ BM25 → RRF → grounded answer
    with citations

Only the embedding model and the LLM are stand-ins. Parser, chunker, stores,
fusion, generation and the HTTP layer are production code.
"""

from __future__ import annotations

import random
import re
import threading
import unicodedata

import pytest
from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.rrf import FUSION_ID, RRF_K, ReciprocalRankFusionPolicy
from dask.ai.retrieval.service import RetrievalMode
from dask.api import app as app_module
from dask.api.app import create_app, create_openai_app
from dask.api.v1.router import OWNER_ID_HEADER
from dask.composition_root import Settings, load_settings
from dask.composition_root import wiring
from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.config import DEFAULT_RETRIEVAL_CANDIDATE_DEPTH
from dask.composition_root.wiring import (
    build_chat_runtime,
    build_document_registry,
    build_hybrid_indexes,
    build_stack,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search import tokenizer as tokenizer_module
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.infrastructure.search.tokenizer import tokenize
from tests_app.test_document_api import (
    CURFEW_PDF,
    EXAM_PDF,
    HashEmbedding,
    ScriptedLLM,
    make_pdf,
)
from tests_app.test_hybrid_bm25_publication import CORPUS, CountingEmbedding, PlainTextParser
from tests_app.test_m2_e2e import p0_parser_requirement_error
from tests_app.test_runtime_composition import record_for, write_package
from tests_app.conftest import TEST_ADMIN_HEADER, TEST_ADMIN_SECRET

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
DOCUMENTS = "/api/v1/documents"
OWNER = "owner_hybrid"


def hybrid_settings(**overrides) -> Settings:
    base = {
        "app_name": "d-ask-hybrid",
        "environment": "test",
        "log_level": "WARNING",
        "retrieval_mode": "HYBRID",
        "admin_bearer_secret": TEST_ADMIN_SECRET,
    }
    return Settings(**{**base, **overrides})


@pytest.fixture
def pdftotext() -> None:
    error = p0_parser_requirement_error()
    if error is not None:
        pytest.fail(f"the HYBRID runtime tests need a P0-compatible pdftotext: {error}")


def upload(client: TestClient, content: bytes, title: str, name: str):
    return client.post(
        DOCUMENTS, data={"title": title}, files={"file": (name, content, "application/pdf")}
    )


def serve(runtime, resolved: Settings) -> TestClient:
    client = TestClient(
        create_app(
            resolved,
            conversations=runtime.conversations,
            chat=runtime.chat,
            documents=runtime.documents,
        ),
        raise_server_exceptions=False,
    )
    client.headers.update(TEST_ADMIN_HEADER)
    return client


# ==================================================================== 1. mode


def test_hybrid_is_read_from_the_environment() -> None:
    settings = load_settings(
        {"DASK_RETRIEVAL_MODE": "hybrid", "DASK_RETRIEVAL_CANDIDATE_DEPTH": "12"}
    )
    assert settings.retrieval_mode == RetrievalMode.HYBRID
    assert settings.retrieval_candidate_depth == 12
    assert Settings().retrieval_candidate_depth == DEFAULT_RETRIEVAL_CANDIDATE_DEPTH == 20


@pytest.mark.parametrize("depth", ["0", "-3", "x"])
def test_an_invalid_candidate_depth_fails_at_load_time(depth: str) -> None:
    with pytest.raises(ValueError, match="CANDIDATE_DEPTH|candidate_depth"):
        load_settings({"DASK_RETRIEVAL_CANDIDATE_DEPTH": depth})


def test_the_hybrid_stack_assembles_both_legs_and_rrf() -> None:
    stack = build_stack(hybrid_settings(), embedding=CountingEmbedding())
    assert stack.retrieval.mode is RetrievalMode.HYBRID
    assert isinstance(stack.sparse_index, InMemoryBm25Index)
    assert stack.sparse_index.publication is stack.search_index.publication
    hybrid = stack.retrieval._hybrid
    assert isinstance(hybrid.fusion, ReciprocalRankFusionPolicy)
    assert hybrid.fusion.k == RRF_K and hybrid.fusion.fusion_id == FUSION_ID
    assert hybrid.candidate_depth == DEFAULT_RETRIEVAL_CANDIDATE_DEPTH
    assert hybrid.reranker is None


def test_a_candidate_depth_below_top_k_is_refused_at_startup() -> None:
    with pytest.raises(ValueError, match="candidate_depth 3 cannot fill default_top_k 5"):
        build_stack(
            hybrid_settings(retrieval_candidate_depth=3), embedding=CountingEmbedding()
        )


def test_dense_ignores_candidate_depth() -> None:
    # DENSE never reads the Phase 2 value, so it cannot fail on it.
    stack = build_stack(
        Settings(retrieval_top_k=30, retrieval_candidate_depth=3), embedding=CountingEmbedding()
    )
    assert stack.retrieval.mode is RetrievalMode.DENSE


@pytest.mark.parametrize("build", ["stack", "runtime", "app"])
def test_hybrid_rerank_without_its_reranker_never_starts_as_hybrid(
    build: str, monkeypatch
) -> None:
    # M4-6 replaced the start-up refusal with the real reranker. What must still
    # hold at every entry point: no HYBRID_RERANK process runs as HYBRID because
    # its reranker is missing. `create_app` alone builds no retrieval at all.
    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "reranker unavailable")

    def unavailable(settings):
        raise failure

    monkeypatch.setattr(wiring, "build_reranker", unavailable)
    settings = hybrid_settings(retrieval_mode="HYBRID_RERANK")
    if build == "app":
        app = create_app(settings)
        assert app.state.settings.retrieval_mode == RetrievalMode.HYBRID_RERANK
        return
    with pytest.raises(SystemFailure) as caught:
        if build == "stack":
            build_stack(settings, embedding=CountingEmbedding())
        else:
            build_chat_runtime(settings, llm=ScriptedLLM(), embedding=CountingEmbedding())
    assert caught.value is failure


def test_an_unknown_mode_is_refused_rather_than_defaulted() -> None:
    with pytest.raises(ValueError, match="retrieval_mode"):
        load_settings({"DASK_RETRIEVAL_MODE": "RRF"})
    with pytest.raises(ValueError, match="retrieval_mode"):
        Settings(retrieval_mode="SPARSE")


def test_the_default_app_starts_in_hybrid_mode() -> None:
    app = create_app(hybrid_settings())
    assert app.state.settings.retrieval_mode == RetrievalMode.HYBRID


# ======================================================== 2. dense preserved


def test_dense_builds_no_sparse_index_and_no_fusion(monkeypatch) -> None:
    def refuse(*args, **kwargs):
        raise AssertionError("DENSE must not build a Phase 2 component")

    monkeypatch.setattr(wiring, "ReciprocalRankFusionPolicy", refuse)
    monkeypatch.setattr(wiring, "build_hybrid_indexes", refuse)
    stack = build_stack(Settings(), embedding=CountingEmbedding())
    assert stack.retrieval.mode is RetrievalMode.DENSE
    assert stack.retrieval._hybrid is None
    assert stack.sparse_index is None
    assert stack.search_index.publication.stores == {"search_index"}
    # The dense retrieval reads the very index the stack exposes.
    assert stack.retrieval._search is stack.search_index


def test_the_dense_runtime_is_unchanged(pdftotext) -> None:
    runtime = build_chat_runtime(Settings(log_level="WARNING"), llm=ScriptedLLM(),
                                 embedding=HashEmbedding())
    assert runtime.stack.sparse_index is None
    assert runtime.stack.search_index.publication.stores == {"search_index", "document_registry"}
    client = serve(runtime, Settings(admin_bearer_secret=TEST_ADMIN_SECRET))  # upload is ADMIN_ONLY
    created = upload(client, CURFEW_PDF, "2026학년도 생활관 안내", "생활관.pdf").json()
    result = runtime.stack.retrieval.retrieve(QueryContext("dormitory curfew", NO_CONTEXT))
    assert result.trace.strategy == "DENSE"
    assert [item.document_id for item in result.evidence] == [created["document_id"]]
    # The Phase 1 score: a cosine in [-1, 1], not an RRF term.
    assert 0.0 < result.evidence[0].retrieval_score <= 1.0


# ============================================================== 3. readiness


def test_the_legs_share_one_readiness_flag() -> None:
    indexes = build_hybrid_indexes()
    assert (indexes.dense.is_ready, indexes.sparse.is_ready) == (False, False)
    indexes.dense.mark_ready()  # either leg's mark_ready is the cell's
    assert (indexes.dense.is_ready, indexes.sparse.is_ready) == (True, True)
    other = build_hybrid_indexes()
    other.sparse.mark_ready()
    assert (other.dense.is_ready, other.sparse.is_ready) == (True, True)
    # Neither index keeps a flag of its own that could lag behind the cell's.
    for index in (indexes.dense, indexes.sparse):
        assert "_ready" not in vars(index)


def test_a_standalone_dense_index_keeps_its_own_readiness() -> None:
    # Phase 1: a private cell per index, exactly as before.
    first, second = InMemoryExactSearchIndex(), InMemoryExactSearchIndex()
    first.mark_ready()
    assert first.is_ready and not second.is_ready
    assert first.search([1.0, 0.0], top_k=3) == ()
    with pytest.raises(SystemFailure, match="not been marked ready"):
        second.search([1.0, 0.0], top_k=3)


def test_no_reader_observes_half_ready_legs_around_the_transition() -> None:
    """A reader on another thread, run just before and just after the flip.

    The bootstrap is paused inside the cell's `mark_ready`, after publication
    completed, with Events rather than sleeps. At both points the reader
    records what each leg reports and what a hybrid read returns.
    """
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)
    cell = indexes.dense.publication
    observations: list[tuple[str, bool, bool, str]] = []

    def observe(moment: str) -> None:
        def read() -> None:
            dense, sparse = indexes.dense.is_ready, indexes.sparse.is_ready
            try:
                legs = indexes.reader.read([1.0, 1.0], "기숙사", top_k=5)
                outcome = f"read {len(legs.dense)} dense / {len(legs.sparse)} sparse"
            except SystemFailure as error:
                assert error.component is FailedComponent.SEARCH_STORE
                outcome = "refused: not ready"
            observations.append((moment, dense, sparse, outcome))

        reader = threading.Thread(target=read)
        reader.start()
        reader.join(timeout=10)
        assert not reader.is_alive()

    flip = cell.mark_ready

    def paused_mark_ready() -> None:
        # Publication has completed: the generation holds the whole corpus.
        assert set(cell.current["document_registry"].documents) == {"doc-dorm", "doc-calendar"}
        observe("just before")
        flip()
        observe("just after")

    cell.mark_ready = paused_mark_ready  # type: ignore[method-assign]
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=CountingEmbedding(),
        search_index=indexes.dense,
        sparse_index=indexes.sparse,
        documents=CORPUS,
        registry=registry,
    )
    assert observations == [
        ("just before", False, False, "refused: not ready"),
        ("just after", True, True, "read 2 dense / 1 sparse"),
    ]


def test_a_reader_that_saw_ready_reads_the_loaded_generation() -> None:
    # Readiness is read before the generation, and a loader publishes before it
    # marks ready. So "ready" can never pair with the pre-load, empty mapping.
    indexes = build_hybrid_indexes()
    registry = build_document_registry(indexes.dense)
    reads: list[int] = []
    original = indexes.sparse.search_generation

    def recording(generations, query_text, *, top_k):
        reads.append(len(generations["sparse_index"].entries))
        return original(generations, query_text, top_k=top_k)

    indexes.sparse.search_generation = recording  # type: ignore[method-assign]
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=CountingEmbedding(),
        search_index=indexes.dense,
        sparse_index=indexes.sparse,
        documents=CORPUS,
        registry=registry,
    )
    indexes.reader.read([1.0, 1.0], "학사일정", top_k=5)
    assert reads == [len(indexes.sparse)] and reads[0] > 0


# ============================================= 4. HYBRID runtime and uploads


@pytest.fixture
def hybrid_runtime(pdftotext):
    embedding = HashEmbedding()
    runtime = build_chat_runtime(hybrid_settings(), llm=ScriptedLLM(), embedding=embedding)
    return runtime, embedding


def published(runtime):
    generation = runtime.stack.search_index.publication.current
    return (
        set(generation["document_registry"].documents),
        {entry.document_id for entry in generation["search_index"].entries},
        {entry.document_id for entry in generation["sparse_index"].entries},
    )


def test_the_hybrid_runtime_starts_ready_with_one_cell(hybrid_runtime) -> None:
    runtime, _ = hybrid_runtime
    assert runtime.stack.retrieval.mode is RetrievalMode.HYBRID
    assert runtime.stack.search_index.is_ready and runtime.stack.sparse_index.is_ready
    assert runtime.stack.search_index.publication.stores == {
        "search_index",
        "sparse_index",
        "document_registry",
    }


def test_an_upload_is_published_to_both_legs_in_one_generation(hybrid_runtime) -> None:
    runtime, _ = hybrid_runtime
    client = serve(runtime, hybrid_settings())
    created = upload(client, CURFEW_PDF, "2026학년도 생활관 안내", "생활관_안내.pdf")
    assert created.status_code == 201, created.text
    document_id = created.json()["document_id"]

    # One generation holds the document in all three stores.
    assert published(runtime) == ({document_id}, {document_id}, {document_id})

    legs = runtime.stack.retrieval._hybrid.legs.read(
        runtime.stack.embedding.embed_query("dormitory curfew"), "dormitory curfew", top_k=5
    )
    assert [item.document_id for item in legs.dense] == [document_id]
    assert [item.document_id for item in legs.sparse] == [document_id]
    assert legs.dense[0].same_chunk(legs.sparse[0])

    result = runtime.stack.retrieval.retrieve(QueryContext("dormitory curfew", NO_CONTEXT))
    assert result.trace.strategy == "HYBRID"
    (evidence,) = result.evidence
    assert evidence.document_id == document_id
    assert evidence.retrieval_score == 2 / (RRF_K + 1)  # rank 1 in both legs
    # Citation traceability survives fusion.
    assert evidence.source.title == "2026학년도 생활관 안내"
    assert evidence.source.source_name == "생활관_안내.pdf"
    assert evidence.source_location.page == 1


def test_bm25_finds_what_the_dense_leg_ranks_last(hybrid_runtime) -> None:
    runtime, _ = hybrid_runtime
    client = serve(runtime, hybrid_settings())
    curfew = upload(client, CURFEW_PDF, "생활관 안내", "a.pdf").json()["document_id"]
    exam = upload(client, EXAM_PDF, "중간고사 안내", "b.pdf").json()["document_id"]
    legs = runtime.stack.retrieval._hybrid.legs.read(
        runtime.stack.embedding.embed_query("midterm"), "midterm", top_k=20
    )
    # Dense ranks every document; BM25 returns only the lexical match.
    assert {item.document_id for item in legs.dense} == {curfew, exam}
    assert [item.document_id for item in legs.sparse] == [exam]
    top = runtime.stack.retrieval.retrieve(QueryContext("midterm", NO_CONTEXT)).evidence[0]
    assert top.document_id == exam


def test_a_sparse_stage_failure_keeps_the_previous_generation(hybrid_runtime) -> None:
    runtime, _ = hybrid_runtime
    client = serve(runtime, hybrid_settings())
    first = upload(client, CURFEW_PDF, "생활관 안내", "a.pdf").json()["document_id"]
    before = runtime.stack.search_index.publication.current

    sparse = runtime.stack.sparse_index
    original = sparse.stage
    calls = []

    def failing_stage(current, chunks, metadata):
        calls.append(len(chunks))
        raise SystemFailure(FailedComponent.SEARCH_STORE, "sparse staging failed")

    sparse.stage = failing_stage  # type: ignore[method-assign]
    response = upload(client, EXAM_PDF, "중간고사 안내", "b.pdf")
    assert response.status_code == 500, response.text
    assert "sparse staging failed" not in response.text  # NFR-U03
    assert calls  # the upload really reached the runtime's BM25 index

    # Registry and dense did not move either: the same generation object.
    assert runtime.stack.search_index.publication.current is before
    assert published(runtime) == ({first}, {first}, {first})

    sparse.stage = original  # type: ignore[method-assign]
    retried = upload(client, EXAM_PDF, "중간고사 안내", "b.pdf")
    assert retried.status_code == 201, retried.text
    exam = retried.json()["document_id"]
    assert published(runtime) == ({first, exam}, {first, exam}, {first, exam})


def test_the_start_up_corpus_reaches_both_legs(pdftotext, tmp_path) -> None:
    files = {"curfew.pdf": CURFEW_PDF, "exam.pdf": EXAM_PDF}
    manifest = write_package(
        tmp_path,
        [record_for("doc-curfew-1", "curfew.pdf", CURFEW_PDF),
         record_for("doc-exam-1", "exam.pdf", EXAM_PDF)],
        files,
    )
    runtime = build_chat_runtime(
        hybrid_settings(corpus_manifest_path=str(manifest)),
        llm=ScriptedLLM(),
        embedding=HashEmbedding(),
    )
    ids = {"doc-curfew-1", "doc-exam-1"}
    assert published(runtime) == (ids, ids, ids)
    assert runtime.stack.sparse_index.is_ready
    # The same publication path as an upload: a new document joins them.
    client = serve(runtime, hybrid_settings())
    new = upload(client, make_pdf("library opens at nine"), "도서관 안내", "c.pdf")
    assert new.status_code == 201, new.text
    assert published(runtime)[2] == ids | {new.json()["document_id"]}


# ======================================================= 5. HTTP end to end


class RecordingRRF(ReciprocalRankFusionPolicy):
    """The production policy, plus a record of the legs it fused."""

    fused: list[dict[str, list[str]]] = []

    def fuse(self, rankings, *, limit):
        RecordingRRF.fused.append(
            {r.retriever: [c.document_id for c in r.candidates] for r in rankings}
        )
        return super().fuse(rankings, limit=limit)


def test_the_hybrid_journey_over_http(pdftotext, monkeypatch) -> None:
    """create_openai_app(HYBRID) → upload → chat → dense ∥ BM25 → RRF → citation."""
    llm = ScriptedLLM()
    RecordingRRF.fused = []
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: HashEmbedding())
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: llm)
    monkeypatch.setattr(wiring, "ReciprocalRankFusionPolicy", RecordingRRF)
    client = TestClient(
        create_openai_app(hybrid_settings()),
        headers=TEST_ADMIN_HEADER,
        raise_server_exceptions=False,
    )

    curfew = upload(client, CURFEW_PDF, "2026학년도 생활관 안내", "생활관_안내.pdf")
    exam = upload(client, EXAM_PDF, "2026학년도 1학기 고사 안내", "고사_안내.pdf")
    assert curfew.status_code == exam.status_code == 201
    curfew_id, exam_id = curfew.json()["document_id"], exam.json()["document_id"]

    headers = {OWNER_ID_HEADER: OWNER}
    conversation = client.post("/api/v1/conversations", headers=headers).json()
    response = client.post(
        "/api/v1/chat",
        headers=headers,
        json={"conversation_id": conversation["conversation_id"], "turn_id": new_turn_id(), "query": "dormitory curfew"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER"

    # Fusion really ran on both legs of this request.
    (fused,) = RecordingRRF.fused
    assert set(fused) == {"DENSE", "SPARSE"}
    assert fused["SPARSE"] == [curfew_id]  # BM25: the only lexical match
    assert set(fused["DENSE"]) == {curfew_id, exam_id}

    # RRF put the document both legs agreed on first, and it is cited first.
    assert body["citations"][0] == {
        "title": "2026학년도 생활관 안내",
        "source_name": "생활관_안내.pdf",
        "source_type": "PDF",
        "source_uri": None,
        "location": {"type": "page", "page": 1},
        "excerpt": "dormitory curfew is 10pm on weekdays",
    }
    for forbidden in ("evidence_id", "chunk_id", "document_id", "retrieval_score", "score"):
        assert f'"{forbidden}"' not in response.text
    assert llm.calls == 1


# ================================================== 6. tokenizer resource fix


_WORD = re.compile(r"[^\W_]+")


def _hangul(character: str) -> bool:
    return "가" <= character <= "힣" or "ᄀ" <= character <= "ᇿ" or "㄰" <= character <= "㆏"


def reference_tokenize(text: str) -> tuple[str, ...]:
    """The M4-2 tokenizer as it was, `+`-concatenation and all: the oracle."""
    tokens: list[str] = []
    for word in _WORD.findall(unicodedata.normalize("NFKC", text).casefold()):
        runs: list[tuple[bool, str]] = []
        for character in word:
            hangul = _hangul(character)
            if runs and runs[-1][0] == hangul:
                runs[-1] = (hangul, runs[-1][1] + character)
            else:
                runs.append((hangul, character))
        for hangul, run in runs:
            if hangul and len(run) > 1:
                tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
            else:
                tokens.append(run)
    return tuple(tokens)


def test_the_linear_tokenizer_matches_the_m4_2_output() -> None:
    rng = random.Random(4303)
    alphabet = "가나다학사일정기숙ᄀᄁ㄰ㄱabcXYZ0129 _-.,!\t\n漢字ＡＢ①"
    samples = [
        "2026학년도 학사일정", "기숙사에서는 귀사 시간", "3학년 AI반", "ＡＢＣ１２３",
        "", "   ", "!!!", "학", "a", "_학_",
    ] + ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, 80))) for _ in range(500)]
    for text in samples:
        assert tokenize(text) == reference_tokenize(text), text


def test_one_very_long_word_is_tokenized_in_linear_time() -> None:
    # 350k characters in one unbroken word. The old run-building copied the
    # run on every character, so its time grew 4x per doubling (measured in
    # M4-3: 0.15 s at 100k, 2.3 s at 400k characters, against 0.01 s and
    # 0.05 s now). No timer here, to stay unflaky: this pins the output at a
    # size where a quadratic regression is visible in the test's duration.
    word = ("학사일정" * 50_000) + ("abc" * 50_000)
    tokens = tokenize(word)
    assert len(tokens) == 200_000 - 1 + 1
    assert tokens[:3] == ("학사", "사일", "일정") and tokens[-1] == "abc" * 50_000
    assert tokenizer_module.TOKENIZER_ID == "nfkc-casefold-word-hangul-bigram-v1"
