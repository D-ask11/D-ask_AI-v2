"""Runtime composition — the chat-serving process as `create_openai_app` builds it.

`test_api_v1.py` exercises the HTTP contract over a hand-assembled stack whose
index is filled with fake chunks. This file covers what that leaves out: the
path a real server takes at start-up,

    manifest → raw bytes → P0 parse → C0 chunk → embed → index → mark_ready
    POST /api/v1/chat → retrieval → sufficiency → generation → citation

with production code everywhere except the two external boundaries — the
embedding model and the LLM provider — which are replaced at the composition
root's own factories (`build_embedding`, `build_openai_llm`), not by building a
different architecture. The real-model, real-provider equivalent is the opt-in
test at the bottom.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Sequence
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.api import app as app_module
from dask.api.app import create_openai_app
from dask.api.schemas import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.composition_root import Settings, load_settings
from dask.composition_root import wiring
from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
from dask.composition_root.wiring import build_chat_runtime, build_stack
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.parsing import DocumentParseError, ParseFailureCode
from tests_app import m1_baseline

OWNER = "owner_runtime"


# ------------------------------------------------------------------ doubles


class HashEmbedding:
    """Deterministic stand-in for the embedding model (see `test_wiring.py`)."""

    dimension = 64

    def __init__(self) -> None:
        self.document_calls = 0
        self.query_calls = 0

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for token in text.split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            counts[digest[0] % self.dimension] += 1.0
        if not any(counts):
            counts[0] = 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        self.document_calls += 1
        return [self._vector(text) for text in texts]

    def embed_query(self, text: str) -> Sequence[float]:
        self.query_calls += 1
        return self._vector(text)


class FailingQueryEmbedding(HashEmbedding):
    """Indexes normally, then fails the way the adapter reports inference faults."""

    def embed_query(self, text: str) -> Sequence[float]:
        raise SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "CUDA out of memory")


class FailingDocumentEmbedding(HashEmbedding):
    def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        raise SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "tokenizer failure")


class ScriptedLLM:
    """Cites every `evidence_id` the prompt offered (see `test_api_v1.py`)."""

    def __init__(self) -> None:
        self.calls = 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        ids = [
            line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
            for line in prompt.splitlines()
            if line.startswith("<<<EVIDENCE id=")
        ]
        return json.dumps({"answer": "근거에 따른 답변입니다.", "evidence_ids": ids})


class ExplodingLLM:
    def __init__(self) -> None:
        self.calls = 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        raise SystemFailure(FailedComponent.LLM, "provider returned 503")


# ------------------------------------------------------------------ corpus


def write_package(root: Path, records: list[dict], files: dict[str, bytes]) -> Path:
    """A corpus package in `tmp_path`: manifest.jsonl plus raw/ bytes."""
    (root / "raw").mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (root / "raw" / name).write_bytes(content)
    manifest = root / "manifest.jsonl"
    manifest.write_text(
        "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records),
        encoding="utf-8",
    )
    return manifest


def record_for(document_id: str, name: str, content: bytes, source_type: str = "PDF") -> dict:
    """A canonical-valid manifest record (corpus-manifest-spec §4.1).

    `topic_slug` is the id minus its last segment, so ids with distinct
    prefixes land in distinct topics and M7 has no family to check.
    """
    return {
        "document_id": document_id,
        "topic_slug": document_id.rsplit("-", 1)[0],
        "title": f"{document_id} 제목",
        "source_type": source_type,
        "source_url": f"https://example.test/{document_id}",
        "source_attachment_name": name,
        "published_at": "2026-01-01",
        "target_academic_year": 2026,
        "local_path": f"raw/{name}",
        "sha256": hashlib.sha256(content).hexdigest(),
        "size_bytes": len(content),
        "supersedes": None,
    }


@pytest.fixture
def pilot_pdf_package(tmp_path: Path) -> Path:
    """The pilot corpus's PDF members, byte-copied into a temporary package.

    Copies rather than points at `evaluation/corpus/pilot-v0.1` so the HWP
    member — which needs the P0 pyhwp interpreter — does not decide whether
    this test runs. The sources themselves are not touched.
    """
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records, files = [], {}
    for line in m1_baseline.MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        if record["source_type"] != "PDF":
            continue
        source = m1_baseline.CORPUS_DIR / record["local_path"]
        if not source.is_file():
            pytest.skip(f"raw corpus source is not present: {record['local_path']}")
        files[Path(record["local_path"]).name] = source.read_bytes()
        records.append(record)
    return write_package(tmp_path / "pilot-pdf", records, files)


def runtime_settings(**overrides) -> Settings:
    from tests_app.conftest import TEST_ADMIN_SECRET

    base = {
        "app_name": "d-ask-runtime",
        "environment": "test",
        "log_level": "WARNING",
        "admin_bearer_secret": TEST_ADMIN_SECRET,
    }
    return Settings(**{**base, **overrides})


@pytest.fixture
def providers(monkeypatch):
    """Replace only the two external boundaries, at the factories that build them.

    Everything `create_openai_app` assembles around them — parser, chunker,
    index, retrieval, sufficiency, generation, citation, use case, API — is the
    production code.
    """
    state = {"embedding": HashEmbedding(), "llm": ScriptedLLM(), "embedding_builds": 0}

    def build_embedding(settings):
        state["embedding_builds"] += 1
        return state["embedding"]

    monkeypatch.setattr(wiring, "build_embedding", build_embedding)
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: state["llm"])
    return state


def ask(client: TestClient, query: str):
    headers = {OWNER_ID_HEADER: OWNER}
    conversation_id = client.post("/api/v1/conversations", headers=headers).json()[
        "conversation_id"
    ]
    response = client.post(
        "/api/v1/chat",
        headers=headers,
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    )
    return conversation_id, response


def serve(settings: Settings) -> TestClient:
    from tests_app.conftest import TEST_ADMIN_HEADER

    client = TestClient(create_openai_app(settings), raise_server_exceptions=False)
    client.headers.update(TEST_ADMIN_HEADER)
    return client


# -------------------------------------------------------- A. composition


def test_the_runtime_shares_one_encoder_and_one_index() -> None:
    embedding = HashEmbedding()
    llm = ScriptedLLM()
    runtime = build_chat_runtime(runtime_settings(), llm=llm, embedding=embedding)
    stack = runtime.stack
    # §17: indexing and retrieval on one representation space, by construction.
    assert stack.embedding is embedding
    assert stack.indexing._embedding is embedding
    assert stack.retrieval._embedding is embedding
    # The bootstrap stages on these same instances (see `bootstrap_index`).
    assert stack.indexing._parser is stack.parser
    assert stack.indexing._search_index is stack.search_index
    assert stack.retrieval._search is stack.search_index
    # The pipeline the use case runs is made of the same stage instances.
    pipeline = stack.pipeline
    assert pipeline is not None
    assert pipeline._retrieval is stack.retrieval
    assert pipeline._sufficiency is stack.sufficiency
    assert pipeline._generation is stack.generation
    assert stack.generation._llm is llm
    assert runtime.chat._pipeline is pipeline
    assert runtime.chat._conversations is runtime.conversations
    assert runtime.chat.generation_configured


def test_the_app_loads_the_embedding_model_once_not_per_request(
    providers, pilot_pdf_package
) -> None:
    client = serve(runtime_settings(corpus_manifest_path=str(pilot_pdf_package)))
    for query in ("2026학년도 학사일정", "입학전형 지원 자격"):
        _, response = ask(client, query)
        assert response.status_code == 200
    assert providers["embedding_builds"] == 1
    # One embed_documents call per document at start-up, none afterwards.
    assert providers["embedding"].document_calls == 6
    assert providers["embedding"].query_calls == 2


def test_the_default_app_still_selects_no_provider(providers) -> None:
    # The provider-named factory is additive: `create_app` keeps §42's
    # "generation is not configured" state and never reaches a provider factory.
    from dask.api.app import create_app

    client = TestClient(create_app(runtime_settings()), raise_server_exceptions=False)
    assert client.app.state.chat.generation_configured is False
    assert providers["embedding_builds"] == 0


def test_the_corpus_path_is_read_from_the_environment() -> None:
    settings = load_settings({"DASK_CORPUS_MANIFEST_PATH": "/data/manifest.jsonl"})
    assert settings.corpus_manifest_path == "/data/manifest.jsonl"
    assert load_settings({}).corpus_manifest_path is None
    assert load_settings({"DASK_CORPUS_MANIFEST_PATH": ""}).corpus_manifest_path is None
    with pytest.raises(ValueError):
        Settings(corpus_manifest_path="  ")


# ------------------------------------------------- B. runtime pipeline


def test_chat_runs_retrieval_generation_and_citation_over_the_bootstrapped_corpus(
    providers, pilot_pdf_package
) -> None:
    settings = runtime_settings(corpus_manifest_path=str(pilot_pdf_package))
    client = serve(settings)

    _, response = ask(client, "2026학년도 연간 학사일정")

    assert response.status_code == 200
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["answer"] == "근거에 따른 답변입니다."
    assert providers["llm"].calls == 1
    # Citations resolve to documents the start-up load actually indexed.
    titles = {
        json.loads(line)["title"]
        for line in pilot_pdf_package.read_text(encoding="utf-8").splitlines()
    }
    assert 1 <= len(body["citations"]) <= settings.retrieval_top_k
    for citation in body["citations"]:
        assert citation["title"] in titles
        assert citation["source_type"] == "PDF"
        assert citation["location"]["page"] >= 1


def test_every_retained_document_is_indexed_before_the_first_request(
    providers, pilot_pdf_package
) -> None:
    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(pilot_pdf_package)),
        llm=ScriptedLLM(),
        embedding=HashEmbedding(),
    )
    manifest_ids = [
        json.loads(line)["document_id"]
        for line in pilot_pdf_package.read_text(encoding="utf-8").splitlines()
    ]
    assert runtime.stack.search_index.is_ready
    assert [result.document_id for result in runtime.indexed] == manifest_ids
    assert sorted(runtime.stack.search_index.document_ids) == sorted(manifest_ids)
    assert len(runtime.stack.search_index) == sum(r.chunk_count for r in runtime.indexed)


def test_a_ready_empty_index_is_insufficient_evidence_without_calling_the_provider(
    providers,
) -> None:
    # A caller-owned index the caller declared loaded and empty (§2.3.2). An
    # empty *manifest* is not this state: the canonical validator refuses it.
    from dask.api.app import create_app
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    index = InMemoryExactSearchIndex()
    index.mark_ready()
    runtime = build_chat_runtime(
        runtime_settings(), llm=providers["llm"], embedding=HashEmbedding(), search_index=index
    )
    client = TestClient(
        create_app(runtime_settings(), conversations=runtime.conversations, chat=runtime.chat),
        raise_server_exceptions=False,
    )

    _, response = ask(client, "개학일은 언제인가요?")

    assert response.status_code == 200
    assert response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert response.json()["citations"] == []
    assert providers["llm"].calls == 0


# ------------------------------------------------------------ C. failures


def test_without_a_corpus_the_runtime_serves_a_ready_empty_knowledge_base(
    providers,
) -> None:
    # Service baseline §2.10: with no corpus configured there is nothing to
    # load, so loading is complete. The Document API fills the Knowledge Base,
    # and its 201 has to mean "retrievable", which a never-ready index could not
    # honour. Ready + 0 entries is the normal empty retrieval of §2.3.2.
    runtime = build_chat_runtime(runtime_settings(), llm=ScriptedLLM(), embedding=HashEmbedding())
    assert runtime.stack.search_index.is_ready
    assert len(runtime.stack.search_index) == 0
    assert runtime.indexed == ()

    client = serve(runtime_settings())
    _, response = ask(client, "개학일은 언제인가요?")

    assert response.status_code == 200
    assert response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert response.json()["citations"] == []
    assert providers["llm"].calls == 0


def test_a_start_up_that_never_finished_loading_is_still_not_ready(
    providers, tmp_path
) -> None:
    # The readiness gate itself is unchanged: an index whose corpus load failed
    # is not ready, and a search on it is a System Failure, not "no evidence".
    content = b"PK\x03\x04 not parsed by the P0 baseline"
    manifest = write_package(
        tmp_path / "hwpx",
        [record_for("notice-hwpx", "notice.hwpx", content, source_type="HWPX")],
        {"notice.hwpx": content},
    )
    index = InMemoryExactSearchIndex()
    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    assert not index.is_ready
    with pytest.raises(SystemFailure) as caught:
        index.search([1.0] * HashEmbedding.dimension, top_k=1)
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_a_parser_failure_during_bootstrap_stops_start_up(providers, tmp_path) -> None:
    # HTML is a valid corpus type that no parser reads (HWPX is read since ADR-012).
    content = b"<html><body>not parsed by any parser</body></html>"
    manifest = write_package(
        tmp_path / "html",
        [record_for("notice-html", "notice.html", content, source_type="HTML")],
        {"notice.html": content},
    )
    with pytest.raises(DocumentParseError) as caught:
        create_openai_app(runtime_settings(corpus_manifest_path=str(manifest)))
    assert caught.value.component is FailedComponent.PARSER
    assert caught.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE


def test_a_corrupt_hwpx_during_bootstrap_stops_start_up_with_its_own_failure(
    providers, tmp_path
) -> None:
    # ADR-012: HWPX is supported, so a broken package is a parser execution failure
    # of the HWPX adapter — not "unsupported" — and still stops start-up.
    content = b"PK\x03\x04 not a real HWPX package"
    manifest = write_package(
        tmp_path / "hwpx",
        [record_for("notice-hwpx", "notice.hwpx", content, source_type="HWPX")],
        {"notice.hwpx": content},
    )
    with pytest.raises(DocumentParseError) as caught:
        create_openai_app(runtime_settings(corpus_manifest_path=str(manifest)))
    assert caught.value.component is FailedComponent.PARSER
    assert caught.value.code is ParseFailureCode.PARSER_EXECUTION_FAILED
    assert "hwpx:" in str(caught.value)


@pytest.fixture
def good_then_bad(pilot_pdf_package: Path, tmp_path: Path) -> tuple[Path, Path]:
    """Two canonical-valid packages: [good PDF, unparseable HWPX] and [good PDF].

    The first reproduces the review finding — the good document is fully
    parsed, chunked and embedded before the bad one fails. The second is the
    same corpus with the cause removed, for the retry.
    """
    good = json.loads(pilot_pdf_package.read_text(encoding="utf-8").splitlines()[0])
    good_bytes = (pilot_pdf_package.parent / good["local_path"]).read_bytes()
    good_name = Path(good["local_path"]).name
    bad_bytes = b"PK\x03\x04 not parsed by the P0 baseline"
    bad = record_for("zz-notice", "notice.hwpx", bad_bytes, source_type="HWPX")
    failing = write_package(
        tmp_path / "failing", [good, bad], {good_name: good_bytes, "notice.hwpx": bad_bytes}
    )
    fixed = write_package(tmp_path / "fixed", [good], {good_name: good_bytes})
    return failing, fixed


def _assert_untouched(index) -> None:
    assert index.is_ready is False
    assert len(index) == 0
    assert index.document_ids == ()
    assert index.dimension is None


def test_a_failed_bootstrap_commits_nothing_and_can_be_retried(good_then_bad) -> None:
    failing, fixed = good_then_bad
    embedding = HashEmbedding()
    stack = build_stack(runtime_settings(), embedding=embedding, llm=ScriptedLLM())

    def bootstrap(manifest: Path):
        return bootstrap_index(
            parser=stack.parser,
            embedding=stack.embedding,
            search_index=stack.search_index,
            documents=load_corpus_package(manifest),
        )

    with pytest.raises(DocumentParseError):
        bootstrap(failing)
    # The good document really was embedded before the failure …
    assert embedding.document_calls == 1
    # … and none of it reached the index.
    _assert_untouched(stack.search_index)

    indexed = bootstrap(fixed)

    assert stack.search_index.is_ready
    assert stack.search_index.document_ids == (indexed[0].document_id,)
    assert len(stack.search_index) == indexed[0].chunk_count


def test_a_caller_owned_index_is_left_clean_by_a_failed_runtime_build(
    good_then_bad,
) -> None:
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    failing, fixed = good_then_bad
    index = InMemoryExactSearchIndex()
    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(failing)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    _assert_untouched(index)

    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(fixed)),
        llm=ScriptedLLM(),
        embedding=HashEmbedding(),
        search_index=index,
    )
    assert runtime.stack.search_index is index
    assert index.is_ready
    assert index.document_ids == tuple(r.document_id for r in runtime.indexed)


def test_a_rejected_commit_also_leaves_the_index_untouched(pilot_pdf_package) -> None:
    # The last stage can fail too: vectors are only validated by the store, at
    # commit. The commit is one atomic `index()` call, so nothing lands.
    class ZeroOnSecondDocument(HashEmbedding):
        def embed_documents(self, texts):
            vectors = super().embed_documents(texts)
            if self.document_calls == 2:
                return [[0.0] * self.dimension for _ in texts]
            return vectors

    stack = build_stack(runtime_settings(), embedding=ZeroOnSecondDocument())
    with pytest.raises(SystemFailure) as caught:
        bootstrap_index(
            parser=stack.parser,
            embedding=stack.embedding,
            search_index=stack.search_index,
            documents=load_corpus_package(pilot_pdf_package),
        )
    assert caught.value.component is FailedComponent.SEARCH_STORE
    _assert_untouched(stack.search_index)


def test_an_embedding_failure_during_bootstrap_stops_start_up(
    providers, pilot_pdf_package
) -> None:
    providers["embedding"] = FailingDocumentEmbedding()
    with pytest.raises(SystemFailure) as caught:
        create_openai_app(runtime_settings(corpus_manifest_path=str(pilot_pdf_package)))
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_query_embedding_failure_is_a_system_error_not_insufficient_evidence(
    providers, pilot_pdf_package
) -> None:
    providers["embedding"] = FailingQueryEmbedding()
    client = serve(runtime_settings(corpus_manifest_path=str(pilot_pdf_package)))

    _, response = ask(client, "2026학년도 연간 학사일정")

    assert response.status_code == 500
    assert "INSUFFICIENT_EVIDENCE" not in response.text
    assert "CUDA" not in response.text
    assert providers["llm"].calls == 0


def test_a_provider_failure_is_a_system_error_not_insufficient_evidence(
    providers, pilot_pdf_package
) -> None:
    providers["llm"] = ExplodingLLM()
    client = serve(runtime_settings(corpus_manifest_path=str(pilot_pdf_package)))

    conversation_id, response = ask(client, "2026학년도 연간 학사일정")

    # The evidence was sufficient and the provider was reached; its failure must
    # surface as a system error (Invariant 19), not as a domain result.
    assert providers["llm"].calls == 1
    assert response.status_code == 500
    assert response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert "INSUFFICIENT_EVIDENCE" not in response.text
    assert "503" not in response.text
    # §33: the user turn stays, no assistant turn is written.
    conversation = client.app.state.conversations.get_owned(conversation_id, OWNER)
    assert [message.role.value for message in conversation.messages] == ["USER"]


def test_an_unset_generation_model_is_refused_before_the_model_loads(monkeypatch) -> None:
    # The real `build_openai_llm` runs here; the embedding factory must not be
    # reached, so a missing decision fails in milliseconds.
    def must_not_load(settings):
        raise AssertionError("the embedding model was loaded before the refusal")

    monkeypatch.setattr(wiring, "build_embedding", must_not_load)
    with pytest.raises(ValueError, match="generation_model is not configured"):
        create_openai_app(runtime_settings(generation_model=None))


# ----------------------------------------------------- corpus package


def test_a_bad_manifest_is_refused_before_the_model_loads(monkeypatch, tmp_path) -> None:
    def must_not_load(settings):
        raise AssertionError("the embedding model was loaded before the refusal")

    monkeypatch.setattr(wiring, "build_embedding", must_not_load)
    missing = tmp_path / "p" / "manifest.jsonl"
    with pytest.raises(ValueError, match="missing manifest"):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(missing)), llm=ScriptedLLM()
        )


def test_only_a_package_manifest_is_accepted(tmp_path) -> None:
    # The canonical validator reads `<package>/manifest.jsonl`; accepting another
    # file name would validate one file and load another.
    content = b"bytes"
    manifest = write_package(tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content})
    renamed = manifest.rename(manifest.with_name("other.jsonl"))
    with pytest.raises(ValueError, match="must be named manifest.jsonl"):
        load_corpus_package(renamed)


def _invalid_package_is_never_ready(manifest: Path, match: str) -> None:
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    index = InMemoryExactSearchIndex()
    with pytest.raises(ValueError, match=match):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    _assert_untouched(index)


def test_an_unregistered_raw_source_prevents_bootstrap(tmp_path) -> None:
    # Review reproduction: one registered document plus a stray file in raw/.
    content = b"registered"
    manifest = write_package(
        tmp_path / "p",
        [record_for("doc-a", "a.pdf", content)],
        {"a.pdf": content, "unregistered.pdf": b"stray"},
    )
    _invalid_package_is_never_ready(manifest, "unregistered raw source: raw/unregistered.pdf")


def test_a_nested_unregistered_raw_source_prevents_bootstrap(tmp_path) -> None:
    # Re-review reproduction: the stray file one directory below raw/.
    content = b"registered"
    manifest = write_package(
        tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content}
    )
    (manifest.parent / "raw/nested").mkdir()
    (manifest.parent / "raw/nested/stray.pdf").write_bytes(b"stray")
    _invalid_package_is_never_ready(manifest, "unregistered raw source: raw/nested/stray.pdf")


def test_a_registered_nested_source_is_loaded_through_the_safe_open(tmp_path) -> None:
    content = b"registered nested bytes"
    record = record_for("doc-a", "source.pdf", content)
    record["local_path"] = "raw/nested/source.pdf"
    manifest = write_package(tmp_path / "p", [record], {})
    nested = manifest.parent / "raw/nested"
    nested.mkdir()
    (nested / "source.pdf").write_bytes(content)

    (document,) = load_corpus_package(manifest)

    assert document.document_id == "doc-a"
    assert document.content == content


def test_a_duplicate_local_path_is_refused(tmp_path) -> None:
    content = b"shared"
    manifest = write_package(
        tmp_path / "p",
        [record_for("alpha-doc", "a.pdf", content), record_for("beta-doc", "a.pdf", content)],
        {"a.pdf": content},
    )
    _invalid_package_is_never_ready(manifest, "local_path also used by alpha-doc")


def test_a_supersedes_cycle_is_refused(tmp_path) -> None:
    a, b = b"first", b"second"
    first = {**record_for("notice-a", "a.pdf", a), "supersedes": "notice-b"}
    second = {**record_for("notice-b", "b.pdf", b), "supersedes": "notice-a"}
    manifest = write_package(tmp_path / "p", [first, second], {"a.pdf": a, "b.pdf": b})
    _invalid_package_is_never_ready(manifest, "supersedes cycle")


# ------------------------------------------ validated == loaded (TOCTOU)


def _swap_after_validation(monkeypatch, action) -> None:
    """Run `action` right after the loader's validation, before its load."""
    from dask.composition_root import bootstrap

    validate = bootstrap.validate_records

    def validate_then_tamper(package, records):
        errors = validate(package, records)
        action()
        return errors

    monkeypatch.setattr(bootstrap, "validate_records", validate_then_tamper)


def test_a_manifest_replaced_after_validation_is_not_what_gets_loaded(
    monkeypatch, tmp_path
) -> None:
    # Re-review reproduction: an invalid id, a path outside the package and a
    # hash that matches the attacker's bytes, swapped in after validation.
    content = b"registered"
    manifest = write_package(
        tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content}
    )
    outside = tmp_path / "outside.pdf"
    outside.write_bytes(b"attacker")
    forged = {
        **record_for("doc-a", "a.pdf", content),
        "document_id": "EVIL ID",
        "local_path": str(outside),
        "sha256": hashlib.sha256(b"attacker").hexdigest(),
        "size_bytes": len(b"attacker"),
    }
    _swap_after_validation(
        monkeypatch,
        lambda: manifest.write_text(json.dumps(forged) + "\n", encoding="utf-8"),
    )

    documents = load_corpus_package(manifest)

    assert [(d.document_id, d.content) for d in documents] == [("doc-a", content)]


def test_a_raw_file_swapped_for_an_outside_link_after_validation_is_refused(
    monkeypatch, tmp_path
) -> None:
    content = b"registered"
    manifest = write_package(
        tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content}
    )
    outside = tmp_path / "outside.pdf"
    outside.write_bytes(content)  # same bytes: only containment can catch it
    raw = manifest.parent / "raw/a.pdf"

    def relink() -> None:
        raw.unlink()
        raw.symlink_to(outside)

    _swap_after_validation(monkeypatch, relink)
    with pytest.raises(ValueError, match="escapes corpus package"):
        load_corpus_package(manifest)


def test_a_raw_file_swapped_after_containment_check_cannot_escape(
    monkeypatch, tmp_path
) -> None:
    """Reproduce the review's exact check/open race deterministically."""
    from dask.composition_root import bootstrap
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    content = b"registered"
    manifest = write_package(
        tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content}
    )
    outside = tmp_path / "outside.pdf"
    outside.write_bytes(content)  # matching hash/size must not make the escape valid
    raw = manifest.parent / "raw/a.pdf"
    checked_source_path = bootstrap.source_path
    swapped = False

    def check_then_relink(package, value):
        nonlocal swapped
        checked = checked_source_path(package, value)
        if not swapped and not isinstance(checked, str):
            swapped = True
            raw.unlink()
            raw.symlink_to(outside)
        return checked

    monkeypatch.setattr(bootstrap, "source_path", check_then_relink)
    index = InMemoryExactSearchIndex()
    with pytest.raises(ValueError, match="cannot be opened safely"):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    assert swapped
    assert raw.resolve() == outside
    _assert_untouched(index)


def test_a_parent_directory_swapped_after_containment_check_cannot_escape(
    monkeypatch, tmp_path
) -> None:
    from dask.composition_root import bootstrap
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    content = b"registered nested bytes"
    record = record_for("doc-a", "source.pdf", content)
    record["local_path"] = "raw/nested/source.pdf"
    manifest = write_package(tmp_path / "p", [record], {})
    nested = manifest.parent / "raw/nested"
    nested.mkdir()
    (nested / "source.pdf").write_bytes(content)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "source.pdf").write_bytes(content)
    checked_source_path = bootstrap.source_path
    swapped = False

    def check_then_relink(package, value):
        nonlocal swapped
        checked = checked_source_path(package, value)
        if not swapped and not isinstance(checked, str):
            swapped = True
            shutil.rmtree(nested)
            nested.symlink_to(outside, target_is_directory=True)
        return checked

    monkeypatch.setattr(bootstrap, "source_path", check_then_relink)
    index = InMemoryExactSearchIndex()
    with pytest.raises(ValueError, match="cannot be opened safely"):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    assert swapped
    assert nested.resolve() == outside
    _assert_untouched(index)


def test_raw_bytes_replaced_after_validation_are_refused(monkeypatch, tmp_path) -> None:
    content = b"registered"
    manifest = write_package(
        tmp_path / "p", [record_for("doc-a", "a.pdf", content)], {"a.pdf": content}
    )
    _swap_after_validation(
        monkeypatch, lambda: (manifest.parent / "raw/a.pdf").write_bytes(b"registereD")
    )
    with pytest.raises(ValueError, match="raw source changed during loading"):
        load_corpus_package(manifest)


def test_every_violation_is_reported_at_once(tmp_path) -> None:
    record = record_for("doc-a", "a.pdf", b"original bytes")
    manifest = write_package(
        tmp_path / "p", [record], {"a.pdf": b"original bytez", "stray.pdf": b"x"}
    )
    with pytest.raises(ValueError) as caught:
        load_corpus_package(manifest)
    message = str(caught.value)
    assert "SHA-256 mismatch" in message
    assert "unregistered raw source" in message


def test_the_loader_carries_only_the_registered_document_fields(tmp_path) -> None:
    content = b"bytes"
    record = record_for("doc-a", "a.pdf", content)
    manifest = write_package(tmp_path / "p", [record], {"a.pdf": content})
    (document,) = load_corpus_package(manifest)
    assert document.document_id == "doc-a"
    assert document.source_name == "a.pdf"
    assert document.source_uri == "https://example.test/doc-a"
    assert document.content == content
    # Corpus metadata owned by corpus-manifest-spec stays out of the service model.
    assert not hasattr(document, "supersedes")
    assert not hasattr(document, "published_at")


# ------------------------------------------------ bootstrap target state


def _stale_index():
    """A not-ready index that already holds a document from somewhere else."""
    from dask.ai.retrieval.evidence import SourceRef
    from dask.ai.retrieval.locations import CharSpan, PageLocation
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    class StaleChunk:
        chunk_id, document_id, content = "c-stale-1", "stale-doc", "지난 학기 공지"

    index = InMemoryExactSearchIndex()
    index.index(
        [StaleChunk()],
        HashEmbedding().embed_documents([StaleChunk.content]),
        [{
            "source": SourceRef(source_type="PDF", title="old", source_name="old.pdf"),
            "source_location": PageLocation(page=1, span=CharSpan(0, 8)),
        }],
    )
    return index


def test_a_non_empty_not_ready_index_is_refused_before_any_work() -> None:
    # Re-review reproduction: stale-doc + fresh corpus must never become ready.
    index = _stale_index()
    embedding = HashEmbedding()
    stack = build_stack(runtime_settings(), embedding=embedding, search_index=index)

    class NeverParse:
        def parse(self, document):
            raise AssertionError("bootstrap started on a dirty index")

    with pytest.raises(ValueError, match="not empty"):
        bootstrap_index(
            parser=NeverParse(),
            embedding=embedding,
            search_index=index,
            documents=[object()],
        )
    assert embedding.document_calls == 0
    assert index.is_ready is False
    assert index.document_ids == ("stale-doc",)
    assert len(index) == 1


def test_a_dirty_caller_owned_index_never_becomes_ready(pilot_pdf_package) -> None:
    index = _stale_index()
    with pytest.raises(ValueError, match="not empty"):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(pilot_pdf_package)),
            llm=ScriptedLLM(),
            embedding=HashEmbedding(),
            search_index=index,
        )
    assert index.is_ready is False
    assert index.document_ids == ("stale-doc",)


def test_an_empty_not_ready_index_bootstraps(pilot_pdf_package) -> None:
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    index = InMemoryExactSearchIndex()
    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(pilot_pdf_package)),
        llm=ScriptedLLM(),
        embedding=HashEmbedding(),
        search_index=index,
    )
    assert index.is_ready
    assert index.document_ids == tuple(sorted(r.document_id for r in runtime.indexed))


def test_bootstrap_refuses_an_index_that_is_already_ready() -> None:
    stack = build_stack(runtime_settings(), embedding=HashEmbedding())
    stack.search_index.mark_ready()
    with pytest.raises(ValueError, match="already ready"):
        bootstrap_index(
            parser=stack.parser,
            embedding=stack.embedding,
            search_index=stack.search_index,
            documents=(),
        )


# ------------------------------------------------- opt-in real runtime smoke


@pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_RUNTIME") != "1",
    reason="set DASK_SMOKE_RUNTIME=1 (plus DASK_GENERATION_MODEL, OPENAI_API_KEY and "
    "DASK_CORPUS_MANIFEST_PATH) to run the real FastAPI runtime smoke",
)
def test_real_runtime_answers_over_http_with_citations() -> None:
    """Real embedding model, real corpus, real provider — through HTTP.

    A wiring check, not an evaluation: it asserts structure and traceability
    and says nothing about answer quality (F-012 owns that).
    """
    pytest.importorskip("torch", reason="the embedding extra is not installed")
    pytest.importorskip("openai", reason="the generation-openai extra is not installed")
    settings = load_settings()
    if settings.generation_model is None or settings.corpus_manifest_path is None:
        pytest.skip("DASK_GENERATION_MODEL and DASK_CORPUS_MANIFEST_PATH are required")

    client = serve(settings)
    _, response = ask(client, "2026학년도 1학기 개학일은 언제인가요?")

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["answer"].strip()
    assert body["citations"]
    for citation in body["citations"]:
        assert citation["title"]
        assert citation["source_name"]
