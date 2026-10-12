"""ADR-011 in the running service: settings → `build_chat_runtime` → index, registry, API, log.

`test_serving_policy_loading.py` judges the loader. These tests judge the stage-3
connection in `wiring.build_chat_runtime` and `api.app.create_openai_app`:

  * the two policy settings reach `load_corpus`;
  * the dense index, the BM25 index and the document registry are fed
    `LoadedCorpus.served` (not `.active`), so they hold one document set and the
    Document API serves that registry;
  * a refused policy stops the assembly before anything is built or published;
  * the start-up log counts mean what ADR-011 §3.11 says.

The parser is a stand-in that reads the raw bytes as text, so these tests need
neither `pdftotext` nor the git-ignored Pilot sources. The Pilot itself is covered
by the ADR-009 runtime tests in `test_active_selection.py`, which must keep passing
unchanged.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.api import app as app_module
from dask.api.app import create_app, create_openai_app
from dask.composition_root import wiring
from dask.composition_root.serving_policy import PolicyOutcome, ServingPolicyError
from dask.composition_root.wiring import ChatRuntime, build_chat_runtime
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.test_runtime_composition import HashEmbedding, ScriptedLLM, runtime_settings
from tests_app.test_serving_policy_loading import (
    A,
    B,
    C,
    DECL,
    EXCL,
    FORK,
    HOLD,
    REFUSALS,
    declaration,
    jl,
    package,
    policy,
    sha,
)

ALL = (A, B, C)
DOCUMENTS = "/api/v1/documents"


class PlainTextParser:
    supported_source_types = frozenset({"PDF"})

    def parse(self, document: SourceDocument) -> ParsedDocument:
        text = document.content.decode("utf-8")
        return ParsedDocument(
            document.document_id, document.source_type, text,
            (TextBoundary("page", 1, 0, len(text)),),
        )


@pytest.fixture(autouse=True)
def plain_text_parser(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiring, "build_parser", lambda settings: PlainTextParser())


def settings_for(manifest: Path, **overrides):
    return runtime_settings(corpus_manifest_path=str(manifest), **overrides)


def assemble(manifest: Path, **overrides) -> ChatRuntime:
    return build_chat_runtime(
        settings_for(manifest, **overrides), llm=ScriptedLLM(), embedding=HashEmbedding()
    )


def enforced(**overrides) -> dict:
    return {"corpus_exclusions_required": True, **overrides}


def index_ids(runtime: ChatRuntime) -> set[str]:
    return set(runtime.stack.search_index.document_ids)


def registry_ids(runtime: ChatRuntime) -> set[str]:
    return {doc for doc in ALL if runtime.registry.get(doc) is not None}


def indexed_ids(runtime: ChatRuntime) -> set[str]:
    return {result.document_id for result in runtime.indexed}


def serve(runtime: ChatRuntime, manifest: Path, **overrides) -> TestClient:
    client = TestClient(
        create_app(
            settings_for(manifest, **overrides),
            conversations=runtime.conversations,
            chat=runtime.chat,
            documents=runtime.documents,
        ),
        raise_server_exceptions=False,
    )
    client.headers.update(TEST_ADMIN_HEADER)
    return client


# ------------------------------------------------------ A. without a policy: unchanged


@pytest.mark.parametrize(("active_only", "held"), [(False, {A, B, C}), (True, {B, C})])
def test_without_a_policy_the_runtime_holds_what_it_always_did(
    tmp_path: Path, active_only: bool, held: set[str]
) -> None:
    manifest = package(tmp_path)
    runtime = assemble(manifest, corpus_active_only=active_only)
    assert runtime.stack.search_index.is_ready
    assert index_ids(runtime) == registry_ids(runtime) == indexed_ids(runtime) == held
    assert len(runtime.registry) == len(held)
    assert runtime.serving_policy.outcome is PolicyOutcome.LEGACY
    assert (runtime.corpus_document_count, len(runtime.indexed)) == (3, len(held))
    assert runtime.superseded_document_count == (1 if active_only else 0)
    assert runtime.excluded_document_count == 0


def test_a_runtime_without_a_corpus_is_still_an_empty_ready_knowledge_base() -> None:
    runtime = build_chat_runtime(
        runtime_settings(), llm=ScriptedLLM(), embedding=HashEmbedding()
    )
    assert runtime.stack.search_index.is_ready and runtime.indexed == ()
    assert (runtime.corpus_document_count, runtime.superseded_document_count,
            runtime.excluded_document_count) == (0, 0, 0)
    assert runtime.serving_policy.outcome is PolicyOutcome.LEGACY


# ------------------------------------------------------ B. the policy applied


@pytest.mark.parametrize(("active_only", "served"), [(False, {A, B}), (True, {B})])
def test_the_index_and_the_registry_hold_only_the_served_documents(
    tmp_path: Path, active_only: bool, served: set[str]
) -> None:
    manifest = package(tmp_path)
    d_bytes = policy(tmp_path, (C, HOLD))
    runtime = assemble(
        manifest,
        corpus_active_only=active_only,
        **enforced(corpus_serving_policy_sha256=sha(d_bytes)),
    )

    assert runtime.serving_policy.outcome is PolicyOutcome.APPLY and runtime.serving_policy.pinned
    assert index_ids(runtime) == registry_ids(runtime) == indexed_ids(runtime) == served
    assert len(runtime.registry) == len(served)
    assert runtime.registry.get(C) is None  # the excluded document is not registered
    vector = runtime.stack.embedding.embed_query("notice text")
    assert {hit.document_id for hit in runtime.stack.search_index.search(vector, top_k=10)} <= served
    assert runtime.corpus_document_count == 3  # membership is untouched


def test_an_excluded_document_cannot_be_read_through_the_document_api(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    overrides = {"corpus_active_only": True, **enforced()}
    runtime = assemble(manifest, **overrides)
    client = serve(runtime, manifest, **overrides)

    assert client.get(f"{DOCUMENTS}/{B}").status_code == 200  # served
    assert client.get(f"{DOCUMENTS}/{C}").status_code == 404  # excluded by the policy
    assert client.get(f"{DOCUMENTS}/{A}").status_code == 404  # superseded (ADR-009)


def test_the_active_selection_is_unchanged_by_the_policy(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    runtime = assemble(manifest, corpus_active_only=True, **enforced())
    # ADR-009 still leaves out exactly `a`; the policy removed `c` on top of that.
    assert runtime.superseded_document_count == 1
    assert runtime.excluded_document_count == 1
    assert A not in index_ids(runtime) and C not in index_ids(runtime)


@pytest.mark.parametrize("active_only", [False, True])
def test_hybrid_dense_bm25_and_registry_hold_one_served_set(
    tmp_path: Path, active_only: bool
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    runtime = assemble(
        manifest, retrieval_mode="HYBRID", corpus_active_only=active_only, **enforced()
    )
    served = {B} if active_only else {A, B}
    dense, sparse = runtime.stack.search_index, runtime.stack.sparse_index
    assert sparse is not None
    assert set(dense.document_ids) == set(sparse.document_ids) == registry_ids(runtime) == served
    assert dense.is_ready and sparse.is_ready and len(dense) == len(sparse) > 0


# ------------------------------------------------------ C. a refused policy stops the runtime


@pytest.mark.parametrize(
    "case", [name for name in REFUSALS if name != "a pin without required"]
)
@pytest.mark.parametrize("active_only", [False, True])
def test_a_refused_policy_stops_the_runtime_and_is_never_replaced_by_legacy(
    tmp_path: Path, case: str, active_only: bool
) -> None:
    manifest = package(tmp_path)
    setup, verdict = REFUSALS[case]
    loader_settings = setup(tmp_path)
    overrides = {
        "corpus_exclusions_required": loader_settings.get("exclusions_required", False),
        "corpus_serving_policy_sha256": loader_settings.get("serving_policy_sha256"),
        "corpus_active_only": active_only,
    }
    with pytest.raises(ServingPolicyError) as raised:
        assemble(manifest, **overrides)
    assert {v.verdict for v in raised.value.violations} == {verdict}


def test_a_pin_without_required_never_reaches_the_runtime(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    with pytest.raises(ValueError, match="S0 PIN_WITHOUT_REQUIRED"):
        assemble(manifest, corpus_serving_policy_sha256="a" * 64)


def test_a_service_not_told_to_enforce_a_declared_policy_refuses_to_start(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    with pytest.raises(ServingPolicyError, match="P1"):
        assemble(manifest)  # REQUIRED unset: the declared policy must not be served as if absent


@pytest.mark.parametrize(
    ("active_only", "specs", "excluded"),
    [
        (False, [(A, "2026-01-01", None), (B, "2026-03-01", A), (C, "2026-02-01", None)],
         [(A, HOLD), (B, HOLD), (C, HOLD)]),
        (True, [(A, "2026-01-01", None), (B, "2026-03-01", A)], [(B, HOLD)]),
    ],
    ids=["every document excluded", "the only active document excluded"],
)
def test_no_served_document_stops_the_runtime(
    tmp_path: Path, active_only: bool, specs, excluded
) -> None:
    manifest = package(tmp_path, specs)
    policy(tmp_path, *excluded)
    with pytest.raises(ServingPolicyError) as raised:
        assemble(manifest, corpus_active_only=active_only, **enforced())
    assert [v.verdict for v in raised.value.violations] == ["X8"]


# ------------------------------------------------------ D. lineage and the three counts

# (excluded, served, superseded, excluded count) for a <- b and c on its own, active-only.
SET_CASES = {
    "an active document": ([(C, HOLD)], {B}, 1, 1),
    "a superseded document": ([(A, "STALE_ACADEMIC_YEAR")], {B, C}, 1, 1),
    "superseded and active": ([(A, "STALE_ACADEMIC_YEAR"), (C, HOLD)], {B}, 1, 2),
    "a successor, so its predecessor must stay out": ([(B, HOLD)], {C}, 1, 1),
}


@pytest.mark.parametrize("case", SET_CASES, ids=list(SET_CASES))
def test_index_registry_and_counts_agree_on_the_served_set(tmp_path: Path, case: str) -> None:
    excluded, served, superseded, excluded_count = SET_CASES[case]
    manifest = package(tmp_path)
    policy(tmp_path, *excluded)
    runtime = assemble(manifest, corpus_active_only=True, **enforced())

    assert index_ids(runtime) == registry_ids(runtime) == indexed_ids(runtime) == served
    assert A not in index_ids(runtime)  # superseded stays out, even when its successor is excluded
    assert runtime.corpus_document_count == 3
    assert runtime.superseded_document_count == superseded
    assert runtime.excluded_document_count == excluded_count
    assert len(runtime.indexed) == len(served)
    # The sets overlap, so `indexed` is documents − |excluded ∪ superseded|, not a difference of sums.
    excluded_ids = {doc for doc, _ in excluded}
    assert 3 - len(excluded_ids | {A}) == len(served)


def test_summing_the_counts_would_be_wrong_when_they_overlap(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, "STALE_ACADEMIC_YEAR"))  # a is superseded AND excluded
    runtime = assemble(manifest, corpus_active_only=True, **enforced())
    naive = runtime.corpus_document_count - runtime.superseded_document_count - runtime.excluded_document_count
    assert len(runtime.indexed) == 2 and naive == 1  # subtracting both would count `a` twice


# ------------------------------------------------------ E. a refusal builds and publishes nothing


@pytest.mark.parametrize("case", ["required, no declaration", "exclusions file changed after it was declared"])
def test_a_refused_policy_runs_nothing_after_the_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    manifest = package(tmp_path)
    setup, _ = REFUSALS[case]
    loader_settings = setup(tmp_path)
    called: list[str] = []
    for name in ("build_stack", "build_embedding", "build_parser", "build_document_registry",
                 "bootstrap_index", "build_conversation_service"):
        monkeypatch.setattr(wiring, name, lambda *a, _n=name, **k: called.append(_n))
    index = InMemoryExactSearchIndex()

    with pytest.raises(ServingPolicyError):
        build_chat_runtime(
            settings_for(
                manifest,
                corpus_exclusions_required=loader_settings.get("exclusions_required", False),
            ),
            llm=ScriptedLLM(), embedding=HashEmbedding(), search_index=index,
        )

    assert called == []  # no model, no stack, no retriever, no registry, no publication
    assert not index.is_ready and len(index) == 0 and index.document_ids == ()
    assert not index.publication.current


def test_an_x8_refusal_also_runs_nothing_after_the_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = package(tmp_path, [(A, "2026-01-01", None), (B, "2026-03-01", A)])
    policy(tmp_path, (B, HOLD))
    called: list[str] = []
    for name in ("build_stack", "build_embedding", "build_document_registry", "bootstrap_index"):
        monkeypatch.setattr(wiring, name, lambda *a, _n=name, **k: called.append(_n))
    with pytest.raises(ServingPolicyError):
        assemble(manifest, corpus_active_only=True, **enforced())
    assert called == []


# ------------------------------------------------------ F. the start-up log


def start_up_log(tmp_path: Path, monkeypatch, capsys, **overrides) -> tuple[list[dict], str]:
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: HashEmbedding())
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: ScriptedLLM())
    create_openai_app(
        settings_for(tmp_path / "manifest.jsonl", log_level="INFO", **overrides)
    )
    err = capsys.readouterr().err
    return [json.loads(line) for line in err.splitlines() if line.startswith("{")], err


def record_of(lines: list[dict], message: str) -> dict:
    return next(line for line in lines if line["message"] == message)


def test_the_start_up_log_carries_the_adr_011_fields(tmp_path, monkeypatch, capsys) -> None:
    package(tmp_path)
    f_bytes = jl(
        {"document_id": A, "reason_code": "STALE_ACADEMIC_YEAR", "note": "SENSITIVE-NOTE-4711"},
        {"document_id": C, "reason_code": HOLD},
    )
    (tmp_path / EXCL).write_bytes(f_bytes)
    d_bytes = declaration(f_bytes)
    (tmp_path / DECL).write_bytes(d_bytes)

    lines, err = start_up_log(
        tmp_path, monkeypatch, capsys, corpus_active_only=True,
        **enforced(corpus_serving_policy_sha256=sha(d_bytes)),
    )

    assembled = record_of(lines, "chat runtime assembled")
    assert assembled["corpus_document_count"] == 3
    assert assembled["indexed_document_count"] == 1  # only b is served
    assert assembled["superseded_document_count"] == 1  # a (ADR-009): not `3 - 1`
    assert assembled["excluded_document_count"] == 2  # a and c: the whole policy set
    assert assembled["corpus_active_only"] is True and assembled["corpus_exclusions_required"] is True
    assert assembled["corpus_serving_policy_sha256"] == sha(d_bytes)
    assert assembled["corpus_exclusions_sha256"] == sha(f_bytes)
    assert assembled["corpus_exclusions_entries"] == 2
    assert assembled["corpus_serving_policy_pinned"] is True

    applied = record_of(lines, "corpus serving policy applied")
    assert applied["excluded_documents"] == [
        {"document_id": A, "reason_code": "STALE_ACADEMIC_YEAR"},
        {"document_id": C, "reason_code": HOLD},
    ]
    assert (applied["excluded_document_count"], applied["served_document_count"]) == (2, 1)
    # ADR-009's record keeps its meaning: `active` is blind to the policy.
    selection = record_of(lines, "corpus active selection applied")
    assert selection["active_document_count"] == 2 and selection["superseded_document_ids"] == [A]

    # NFR-O02: identity, reason codes, counts and hashes. Never a note, never content.
    assert "SENSITIVE-NOTE-4711" not in err and "notice-b text" not in err


def test_without_a_policy_the_log_says_so_and_keeps_its_old_numbers(
    tmp_path, monkeypatch, capsys
) -> None:
    package(tmp_path)
    lines, _ = start_up_log(tmp_path, monkeypatch, capsys, corpus_active_only=True)
    assembled = record_of(lines, "chat runtime assembled")
    assert (assembled["corpus_document_count"], assembled["indexed_document_count"],
            assembled["superseded_document_count"], assembled["excluded_document_count"]) == (3, 2, 1, 0)
    assert assembled["corpus_exclusions_required"] is False
    assert assembled["corpus_serving_policy_sha256"] is None
    assert assembled["corpus_exclusions_sha256"] is None
    assert assembled["corpus_exclusions_entries"] is None
    assert assembled["corpus_serving_policy_pinned"] is False
    assert all(line["message"] != "corpus serving policy applied" for line in lines)


def test_an_unpinned_policy_is_logged_as_not_pinned(tmp_path, monkeypatch, capsys) -> None:
    package(tmp_path)
    policy(tmp_path, (C, HOLD))
    lines, _ = start_up_log(tmp_path, monkeypatch, capsys, **enforced())
    assembled = record_of(lines, "chat runtime assembled")
    assert assembled["corpus_serving_policy_pinned"] is False
    assert assembled["corpus_serving_policy_sha256"] is not None  # an operator can read it off to pin it
    assert (assembled["indexed_document_count"], assembled["excluded_document_count"]) == (2, 1)
    assert assembled["superseded_document_count"] == 0  # active-only is off


def test_the_fork_package_is_still_refused_by_the_active_selection_after_a_valid_policy(
    tmp_path: Path,
) -> None:
    from dask.composition_root.corpus_package import ActiveSelectionError

    manifest = package(tmp_path, FORK)
    policy(tmp_path, (C, HOLD))
    with pytest.raises(ActiveSelectionError):
        assemble(manifest, corpus_active_only=True, **enforced())
