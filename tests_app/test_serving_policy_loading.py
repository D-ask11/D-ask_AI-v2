"""ADR-011 serving policy through `Settings` and `bootstrap.load_corpus`.

`test_serving_policy.py` judges the resolver alone. These tests judge what stage 2
connects: the two settings and rule `S0`, and the loader's order (validate →
resolve the policy → active selection → served set → load the sources).

What is deliberately NOT connected, and so not tested here: the service wiring,
preflight, `corpus_check`, the log fields and the Document API. `wiring.py` still
passes only `active_only` and indexes `LoadedCorpus.active`, so a running service
does not enforce the policy yet. `test_only_the_served_documents_are_indexed`
therefore feeds `bootstrap_index` with `LoadedCorpus.served` itself, which is what
the wiring has to do next.
"""

from __future__ import annotations

import ast
import dataclasses
import hashlib
import inspect
import json
from collections.abc import Sequence
from pathlib import Path

import pytest

from dask.composition_root import Settings, bootstrap
from dask.composition_root.bootstrap import (
    LoadedCorpus,
    bootstrap_index,
    load_corpus,
    load_corpus_package,
)
from dask.composition_root.config import load_settings
from dask.composition_root.corpus_package import ActiveSelectionError
from dask.composition_root.serving_policy import (
    DECLARATION_NAME as DECL,
)
from dask.composition_root.serving_policy import (
    EXCLUSIONS_NAME as EXCL,
)
from dask.composition_root.serving_policy import (
    PolicyOutcome,
    ServingPolicyError,
    served_after_selection,
)
from dask.composition_root.wiring import build_document_registry
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from tests_app import m1_baseline

A, B, C = "notice-a", "notice-b", "notice-c"
MANIFEST = "/srv/corpus/manifest.jsonl"

# --------------------------------------------------------------------- Settings


def test_the_new_settings_default_to_off() -> None:
    for settings in (Settings(), load_settings({})):
        assert settings.corpus_exclusions_required is False
        assert settings.corpus_serving_policy_sha256 is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("true", True), ("TRUE", True), ("1", True), ("false", False), ("0", False), (" true ", True)],
)
def test_required_is_read_from_the_environment(raw: str, expected: bool) -> None:
    env = {"DASK_CORPUS_EXCLUSIONS_REQUIRED": raw, "DASK_CORPUS_MANIFEST_PATH": MANIFEST}
    assert load_settings(env).corpus_exclusions_required is expected


@pytest.mark.parametrize("raw", ["yes", "", "2", "enabled"])
def test_required_must_be_a_flag(raw: str) -> None:
    with pytest.raises(ValueError, match="DASK_CORPUS_EXCLUSIONS_REQUIRED"):
        load_settings({"DASK_CORPUS_EXCLUSIONS_REQUIRED": raw, "DASK_CORPUS_MANIFEST_PATH": MANIFEST})


def test_a_valid_pin_with_required_and_a_manifest_is_accepted() -> None:
    env = {
        "DASK_CORPUS_EXCLUSIONS_REQUIRED": "true",
        "DASK_CORPUS_MANIFEST_PATH": MANIFEST,
        "DASK_CORPUS_SERVING_POLICY_SHA256": "a" * 64,
    }
    settings = load_settings(env)
    assert settings.corpus_exclusions_required and settings.corpus_serving_policy_sha256 == "a" * 64


def test_required_without_a_pin_is_accepted() -> None:
    settings = load_settings(
        {"DASK_CORPUS_EXCLUSIONS_REQUIRED": "true", "DASK_CORPUS_MANIFEST_PATH": MANIFEST}
    )
    assert settings.corpus_exclusions_required and settings.corpus_serving_policy_sha256 is None


def test_a_blank_pin_is_unset_like_every_optional_setting() -> None:
    settings = load_settings({"DASK_CORPUS_SERVING_POLICY_SHA256": ""})
    assert settings.corpus_serving_policy_sha256 is None


def test_s0_a_pin_needs_required() -> None:
    with pytest.raises(ValueError, match=r"S0 PIN_WITHOUT_REQUIRED"):
        load_settings({"DASK_CORPUS_SERVING_POLICY_SHA256": "a" * 64})
    with pytest.raises(ValueError, match=r"S0 PIN_WITHOUT_REQUIRED"):
        Settings(corpus_serving_policy_sha256="a" * 64, corpus_manifest_path=MANIFEST)


@pytest.mark.parametrize("pin", ["A" * 64, "a" * 63, "a" * 65, "g" * 64, "a" * 64 + "\n", " " + "a" * 64])
def test_s0_a_pin_must_be_64_lowercase_hex(pin: str) -> None:
    with pytest.raises(ValueError, match=r"S0 PIN_NOT_SHA256"):
        Settings(
            corpus_exclusions_required=True,
            corpus_serving_policy_sha256=pin,
            corpus_manifest_path=MANIFEST,
        )


@pytest.mark.parametrize("pin", [123, b"a" * 64, ["a" * 64], True])
def test_s0_a_pin_that_is_not_a_string_is_a_settings_error_not_a_crash(pin) -> None:
    with pytest.raises(ValueError, match=r"S0 PIN_NOT_SHA256"):
        Settings(
            corpus_exclusions_required=True,
            corpus_serving_policy_sha256=pin,
            corpus_manifest_path=MANIFEST,
        )


def test_s0_required_needs_a_corpus_manifest() -> None:
    with pytest.raises(ValueError, match=r"S0 REQUIRED_WITHOUT_MANIFEST"):
        Settings(corpus_exclusions_required=True)
    # A blank DASK_CORPUS_MANIFEST_PATH clears it, so it is "no manifest" too.
    with pytest.raises(ValueError, match=r"S0 REQUIRED_WITHOUT_MANIFEST"):
        load_settings(
            {"DASK_CORPUS_EXCLUSIONS_REQUIRED": "true", "DASK_CORPUS_MANIFEST_PATH": ""}
        )


def test_every_s0_fault_is_listed() -> None:
    with pytest.raises(ValueError) as raised:
        Settings(corpus_serving_policy_sha256="A" * 64)  # bad pin, no required, no manifest
    text = str(raised.value)
    assert "PIN_NOT_SHA256" in text and "PIN_WITHOUT_REQUIRED" in text
    assert "REQUIRED_WITHOUT_MANIFEST" not in text  # required is false: nothing to apply
    with pytest.raises(ValueError) as raised:
        Settings(
            corpus_exclusions_required=True, corpus_serving_policy_sha256="A" * 64
        )  # bad pin and no manifest
    assert "PIN_NOT_SHA256" in str(raised.value) and "REQUIRED_WITHOUT_MANIFEST" in str(raised.value)


def test_the_new_settings_change_nothing_for_an_existing_environment() -> None:
    env = {"DASK_CORPUS_MANIFEST_PATH": MANIFEST, "DASK_CORPUS_ACTIVE_ONLY": "true"}
    settings = load_settings(env)
    assert settings.corpus_active_only and settings.corpus_manifest_path == MANIFEST
    assert settings == dataclasses.replace(
        Settings(), corpus_manifest_path=MANIFEST, corpus_active_only=True
    )


# --------------------------------------------------------------------- builders


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def raw_for(document_id: str) -> bytes:
    return f"%PDF-1.4 {document_id} text".encode()


def record(document_id: str, published_at: str, supersedes: str | None = None) -> dict:
    content = raw_for(document_id)
    return {
        "document_id": document_id,
        "topic_slug": "notice",
        "title": f"{document_id} 제목",
        "source_type": "PDF",
        "source_url": f"https://example.test/{document_id}",
        "source_attachment_name": f"{document_id}.pdf",
        "published_at": published_at,
        "target_academic_year": 2026,
        "local_path": f"raw/{document_id}.pdf",
        "sha256": sha(content),
        "size_bytes": len(content),
        "supersedes": supersedes,
    }


# a <- b, and c on its own: b supersedes a.
LINEAGE = [(A, "2026-01-01", None), (B, "2026-03-01", A), (C, "2026-02-01", None)]
# a <- b and a <- c: two heads, which the active selection refuses.
FORK = [(A, "2026-01-01", None), (B, "2026-03-01", A), (C, "2026-02-01", A)]


def package(root: Path, specs=LINEAGE) -> Path:
    """A valid package; returns the path of its manifest."""
    (root / "raw").mkdir(parents=True)
    records = [record(*spec) for spec in specs]
    for item in records:
        (root / item["local_path"]).write_bytes(raw_for(item["document_id"]))
    (root / "manifest.jsonl").write_text(
        "\n".join(json.dumps(item) for item in records) + "\n", encoding="utf-8"
    )
    (root / "corpus-scope.yaml").write_text("corpus_version: tiny\n", encoding="utf-8")
    return root / "manifest.jsonl"


def jl(*entries: dict) -> bytes:
    return ("\n".join(json.dumps(entry) for entry in entries) + "\n").encode()


def declaration(f_bytes: bytes, **inner) -> bytes:
    return json.dumps(
        {
            "schema": 1,
            "index_exclusions": {
                "file": EXCL,
                "sha256": sha(f_bytes),
                "entries": f_bytes.count(b"\n"),
                **inner,
            },
        }
    ).encode()


def policy(root: Path, *excluded: tuple[str, str]) -> bytes:
    """Write F and the declaration that describes it; returns the declaration's bytes."""
    f_bytes = jl(*({"document_id": doc, "reason_code": reason} for doc, reason in excluded))
    (root / EXCL).write_bytes(f_bytes)
    d_bytes = declaration(f_bytes)
    (root / DECL).write_bytes(d_bytes)
    return d_bytes


def load(manifest: Path, *, active_only: bool = False, **policy_settings) -> LoadedCorpus:
    return load_corpus(manifest, active_only=active_only, **policy_settings)


def ids(documents: Sequence[SourceDocument]) -> list[str]:
    return [document.document_id for document in documents]


HOLD = "POLICY_HOLD"

# ------------------------------------------------- the interface and its defaults


def test_the_signature_keeps_its_old_shape_and_adds_two_optional_settings() -> None:
    parameters = inspect.signature(load_corpus).parameters
    assert list(parameters) == [
        "manifest_path", "active_only", "exclusions_required", "serving_policy_sha256",
    ]
    assert parameters["active_only"].default is inspect.Parameter.empty  # still required
    assert parameters["active_only"].kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters["exclusions_required"].default is False
    assert parameters["serving_policy_sha256"].default is None
    assert list(inspect.signature(load_corpus_package).parameters) == ["manifest_path"]


def test_loaded_corpus_keeps_its_old_fields_and_a_legacy_default() -> None:
    assert [f.name for f in dataclasses.fields(LoadedCorpus)] == [
        "documents", "selection", "serving_policy",
    ]
    document = SourceDocument("d", "PDF", "t", "d.pdf", b"x")
    direct = LoadedCorpus(documents=(document,))  # how every older caller builds one
    assert direct.serving_policy.outcome is PolicyOutcome.LEGACY
    assert direct.active == direct.served == (document,)
    assert direct.policy_excluded == () and direct.policy_dropped == ()
    assert direct.inactive == () and dict(direct.superseded_by) == {}


# ------------------------------------------------------------- the default path


def test_without_policy_files_the_loader_is_what_it_was(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    off = load(manifest)
    assert ids(off.documents) == [A, B, C]
    assert off.selection is None and off.active == off.documents == off.served
    assert off.policy_excluded == () and off.policy_dropped == ()
    assert off.serving_policy.outcome is PolicyOutcome.LEGACY

    on = load(manifest, active_only=True)
    assert ids(on.documents) == [A, B, C] and ids(on.active) == [B, C]
    assert ids(on.inactive) == [A] and dict(on.superseded_by) == {A: B}
    assert on.served == on.active
    assert on.serving_policy.outcome is PolicyOutcome.LEGACY


def test_the_real_pilot_corpus_is_legacy_through_the_loader() -> None:
    for pilot_record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(pilot_record)  # skips when raw/ was not fetched
    off = load(m1_baseline.MANIFEST_PATH)
    on = load(m1_baseline.MANIFEST_PATH, active_only=True)
    assert len(off.documents) == 7 and off.served == off.active == off.documents
    assert len(on.active) == 4 and on.served == on.active
    for loaded in (off, on):
        assert loaded.serving_policy.outcome is PolicyOutcome.LEGACY
        assert loaded.policy_excluded == () and loaded.policy_dropped == ()


# ------------------------------------------------------------ the policy applied


def test_without_active_only_the_policy_removes_documents_from_served_only(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    loaded = load(manifest, exclusions_required=True)
    assert loaded.serving_policy.outcome is PolicyOutcome.APPLY
    assert ids(loaded.documents) == [A, B, C]  # membership is untouched, C's bytes were verified
    assert ids(loaded.active) == [A, B, C]  # `active` is ADR-009's and blind to the policy
    assert ids(loaded.served) == [A, B]
    assert ids(loaded.policy_excluded) == [C] and ids(loaded.policy_dropped) == [C]


def test_the_policy_is_applied_after_the_active_selection(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    loaded = load(manifest, active_only=True, exclusions_required=True)
    assert ids(loaded.active) == [B, C] and ids(loaded.inactive) == [A]
    assert ids(loaded.served) == [B]
    assert ids(loaded.policy_excluded) == [C] and ids(loaded.policy_dropped) == [C]
    assert dict(loaded.superseded_by) == {A: B}  # ADR-009's answer is unchanged


def test_an_excluded_successor_does_not_bring_back_its_predecessor(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (B, "STALE_ACADEMIC_YEAR"))  # b supersedes a
    loaded = load(manifest, active_only=True, exclusions_required=True)
    assert ids(loaded.active) == [B, C]
    assert ids(loaded.served) == [C]
    assert A not in ids(loaded.served) and ids(loaded.inactive) == [A]  # a stays superseded
    assert ids(loaded.policy_dropped) == [B]


def test_a_document_both_superseded_and_excluded_is_counted_once(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, "STALE_ACADEMIC_YEAR"), (C, HOLD))  # a is superseded; c is active
    loaded = load(manifest, active_only=True, exclusions_required=True)
    assert ids(loaded.policy_excluded) == [A, C]  # the whole policy set, manifest order
    assert ids(loaded.policy_dropped) == [C]  # only what the policy removed from `active`
    assert ids(loaded.served) == [B]
    superseded = set(loaded.superseded_by)
    excluded = {d.document_id for d in loaded.policy_excluded}
    assert len(loaded.documents) - len(excluded | superseded) == len(loaded.served)
    assert len(loaded.documents) - len(excluded) - len(superseded) != len(loaded.served)


@pytest.mark.parametrize(
    ("active_only", "excluded"),
    [(False, [(C, HOLD)]), (True, [(C, HOLD)]), (True, [(B, HOLD)]), (True, [(A, HOLD), (C, HOLD)])],
)
def test_loaded_corpus_agrees_with_the_resolvers_own_served_set(
    tmp_path: Path, active_only: bool, excluded: list[tuple[str, str]]
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, *excluded)
    loaded = load(manifest, active_only=active_only, exclusions_required=True)
    verdict = served_after_selection(loaded.serving_policy, ids(loaded.active))
    assert ids(loaded.served) == list(verdict.served)
    assert ids(loaded.policy_dropped) == list(verdict.policy_dropped)


def test_a_matching_pin_is_recorded(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    d_bytes = policy(tmp_path, (C, HOLD))
    loaded = load(manifest, exclusions_required=True, serving_policy_sha256=sha(d_bytes))
    assert loaded.serving_policy.pinned is True
    assert loaded.serving_policy.declaration_sha256 == sha(d_bytes)
    assert loaded.serving_policy.exclusions_sha256 == sha((tmp_path / EXCL).read_bytes())
    assert load(manifest, exclusions_required=True).serving_policy.pinned is False


# ------------------------------------------------------------------- refusals


def _no_declaration(root: Path) -> dict:
    policy(root, (C, HOLD))
    (root / DECL).unlink()
    return {"exclusions_required": True}


def _no_exclusions_file(root: Path) -> dict:
    policy(root, (C, HOLD))
    (root / EXCL).unlink()
    return {"exclusions_required": True}


def _declared_but_not_required(root: Path) -> dict:
    policy(root, (C, HOLD))
    return {}


def _undeclared_exclusions_file(root: Path) -> dict:
    policy(root, (C, HOLD))
    (root / DECL).unlink()
    return {}


def _changed_exclusions_file(root: Path) -> dict:
    policy(root, (C, HOLD))
    (root / EXCL).write_bytes(jl({"document_id": C, "reason_code": "STALE_ACADEMIC_YEAR"}))
    return {"exclusions_required": True}


def _wrong_entry_count(root: Path) -> dict:
    f_bytes = jl({"document_id": C, "reason_code": HOLD})
    (root / EXCL).write_bytes(f_bytes)
    (root / DECL).write_bytes(declaration(f_bytes, entries=4))
    return {"exclusions_required": True}


def _pin_mismatch(root: Path) -> dict:
    policy(root, (C, HOLD))
    return {"exclusions_required": True, "serving_policy_sha256": "b" * 64}


def _invalid_reason(root: Path) -> dict:
    f_bytes = jl({"document_id": C, "reason_code": "NOT_A_CODE"})
    (root / EXCL).write_bytes(f_bytes)
    (root / DECL).write_bytes(declaration(f_bytes))
    return {"exclusions_required": True}


def _unknown_document(root: Path) -> dict:
    policy(root, ("not-in-manifest", HOLD))
    return {"exclusions_required": True}


def _duplicate_document(root: Path) -> dict:
    policy(root, (C, HOLD), (C, HOLD))
    return {"exclusions_required": True}


def _pin_without_required(root: Path) -> dict:
    policy(root, (C, HOLD))
    return {"serving_policy_sha256": "a" * 64}


def _malformed_declaration(root: Path) -> dict:
    policy(root, (C, HOLD))
    (root / DECL).write_bytes(b"{ not json")
    return {"exclusions_required": True}


REFUSALS = {
    "required, no declaration": (_no_declaration, "P3"),
    "required, declared file missing": (_no_exclusions_file, "P5"),
    "declared, not required": (_declared_but_not_required, "P1"),
    "exclusions file without a declaration, not required": (_undeclared_exclusions_file, "P2"),
    "exclusions file changed after it was declared": (_changed_exclusions_file, "P7"),
    "declared entry count differs": (_wrong_entry_count, "P8"),
    "pin differs from the declaration": (_pin_mismatch, "P9"),
    "invalid reason_code": (_invalid_reason, "P6"),
    "unknown document_id": (_unknown_document, "P6"),
    "duplicate document_id": (_duplicate_document, "P6"),
    "malformed declaration": (_malformed_declaration, "P4"),
    "a pin without required": (_pin_without_required, "S0"),
}


@pytest.mark.parametrize("case", REFUSALS, ids=list(REFUSALS))
@pytest.mark.parametrize("active_only", [False, True])
def test_a_refused_policy_stops_the_load(tmp_path: Path, case: str, active_only: bool) -> None:
    manifest = package(tmp_path)
    setup, verdict = REFUSALS[case]
    settings = setup(tmp_path)
    with pytest.raises(ServingPolicyError) as raised:
        load(manifest, active_only=active_only, **settings)
    assert isinstance(raised.value, ValueError)  # what every caller of the loader already catches
    assert {v.verdict for v in raised.value.violations} == {verdict}
    assert verdict in str(raised.value)


def test_a_declared_policy_the_caller_was_not_told_to_enforce_is_refused(tmp_path: Path) -> None:
    """A loader called without the settings (as the service wiring still is) must
    not serve a package that declares a policy as if it had none (ADR-011 row 2)."""
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    with pytest.raises(ServingPolicyError, match="P1"):
        load_corpus(manifest, active_only=False)
    with pytest.raises(ServingPolicyError, match="P1"):
        load_corpus(manifest, active_only=True)


# -------------------------------------------------------------- order of steps


def test_the_policy_is_refused_before_the_active_selection_runs(tmp_path: Path) -> None:
    manifest = package(tmp_path, FORK)
    policy(tmp_path, (C, HOLD))
    (tmp_path / EXCL).write_bytes(jl({"document_id": C, "reason_code": "STALE_ACADEMIC_YEAR"}))
    # The fork is refusable by ADR-009, but the policy refusal comes first and alone.
    with pytest.raises(ServingPolicyError) as raised:
        load(manifest, active_only=True, exclusions_required=True)
    assert not isinstance(raised.value, ActiveSelectionError)


def test_a_valid_policy_does_not_hide_an_active_selection_refusal(tmp_path: Path) -> None:
    manifest = package(tmp_path, FORK)
    policy(tmp_path, (C, HOLD))
    with pytest.raises(ActiveSelectionError):
        load(manifest, active_only=True, exclusions_required=True)
    # Without active-only no selection rule can refuse the fork.
    assert ids(load(manifest, exclusions_required=True).served) == [A, B]


def test_the_m_series_is_judged_before_the_policy(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    (tmp_path / "raw" / f"{C}.pdf").write_bytes(b"tampered")
    policy(tmp_path, (C, HOLD))
    (tmp_path / DECL).write_bytes(b"{ garbage")
    with pytest.raises(ValueError, match="corpus package is invalid") as raised:
        load(manifest, exclusions_required=True)
    assert not isinstance(raised.value, ServingPolicyError)


def test_a_refused_policy_loads_no_source_and_an_excluded_document_is_still_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    reads: list[str] = []
    real = bootstrap._read_source_bytes
    monkeypatch.setattr(
        bootstrap, "_read_source_bytes", lambda pkg, local: (reads.append(local), real(pkg, local))[1]
    )
    load(manifest, exclusions_required=True)
    assert len(reads) == 3  # membership: the excluded document's bytes are read and re-verified too
    reads.clear()
    with pytest.raises(ServingPolicyError):
        load(manifest, exclusions_required=True, serving_policy_sha256="c" * 64)
    assert reads == []


@pytest.mark.parametrize(
    ("active_only", "specs", "excluded"),
    [
        (False, LINEAGE, [(A, HOLD), (B, HOLD), (C, HOLD)]),
        (True, LINEAGE, [(B, HOLD), (C, HOLD)]),
        (True, [(A, "2026-01-01", None), (B, "2026-03-01", A)], [(B, HOLD)]),
    ],
    ids=["all excluded", "every active document excluded", "the only head excluded"],
)
def test_no_served_document_is_refused(
    tmp_path: Path, active_only: bool, specs, excluded: list[tuple[str, str]]
) -> None:
    manifest = package(tmp_path, specs)
    policy(tmp_path, *excluded)
    with pytest.raises(ServingPolicyError) as raised:
        load(manifest, active_only=active_only, exclusions_required=True)
    assert [(v.verdict, v.rule) for v in raised.value.violations] == [("X8", "X8")]


def test_excluding_only_superseded_documents_leaves_the_served_set_alone(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, "STALE_ACADEMIC_YEAR"))
    loaded = load(manifest, active_only=True, exclusions_required=True)
    assert ids(loaded.served) == [B, C] and loaded.policy_dropped == ()
    assert ids(loaded.policy_excluded) == [A]


# ----------------------------------------------------------------- real indexing


class PlainTextParser:
    supported_source_types = frozenset({"PDF"})

    def parse(self, document: SourceDocument) -> ParsedDocument:
        text = document.content.decode("utf-8")
        return ParsedDocument(
            document.document_id, document.source_type, text,
            (TextBoundary("page", 1, 0, len(text)),),
        )


class CountingEmbedding:
    def embed_documents(self, texts: Sequence[str]):
        return [[1.0 + len(text) % 7, 1.0] for text in texts]

    def embed_query(self, text: str):
        return [1.0, 1.0]


def index_holds(documents: Sequence[SourceDocument]) -> tuple[set[str], set[str]]:
    index = InMemoryExactSearchIndex()
    registry = build_document_registry(index)
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=CountingEmbedding(),
        search_index=index,
        documents=documents,
        registry=registry,
    )
    published = index.publication.current
    return (
        {entry.document_id for entry in published["search_index"].entries},
        set(published["document_registry"].documents),
    )


def test_only_the_served_documents_are_indexed(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, "STALE_ACADEMIC_YEAR"), (C, HOLD))
    loaded = load(manifest, active_only=True, exclusions_required=True)

    chunks, registered = index_holds(loaded.served)
    assert chunks == registered == {B}  # the dense index and the registry hold one document set

    # `active` is not what a policy-aware index holds: it still has the excluded c.
    assert index_holds(loaded.active)[0] == {B, C}
    assert index_holds(loaded.documents)[0] == {A, B, C}


# ------------------------------------------------------------- the evaluation path

POLICY_FILE_CASES = {
    "valid policy": lambda root: policy(root, (C, HOLD)),
    "tampered policy": lambda root: (policy(root, (C, HOLD)), (root / EXCL).write_bytes(b"x\n")),
    "garbage declaration": lambda root: (policy(root, (C, HOLD)), (root / DECL).write_bytes(b"\xff")),
    "exclusions file only": lambda root: (policy(root, (C, HOLD)), (root / DECL).unlink()),
}


@pytest.mark.parametrize("case", POLICY_FILE_CASES, ids=list(POLICY_FILE_CASES))
def test_the_evaluation_loader_never_sees_the_policy_files(tmp_path: Path, case: str) -> None:
    bare = package(tmp_path / "bare")
    with_files = package(tmp_path / "with-files")
    POLICY_FILE_CASES[case](with_files.parent)
    assert load_corpus_package(with_files) == load_corpus_package(bare)
    assert len(load_corpus_package(with_files)) == 3  # nothing dropped, nothing refused
    # ... and for a package without them it is still exactly the default `load_corpus`.
    assert load_corpus_package(bare) == load(bare).documents


FROZEN_RUNNERS = (
    "scripts/phase2_runner.py",
    "scripts/phase2_final_runner.py",
    "scripts/generation_baseline_runner.py",
    "scripts/retrieval_latency.py",
)
ADR_011_NAMES = {
    "serving_policy", "resolve_serving_policy", "served_after_selection", "settings_violations",
    "ServingPolicyError", "corpus_exclusions_required", "corpus_serving_policy_sha256",
    "DASK_CORPUS_EXCLUSIONS_REQUIRED", "DASK_CORPUS_SERVING_POLICY_SHA256",
    "serving-policy.json", "index-exclusions.jsonl", "policy_dropped", "policy_excluded",
}


@pytest.mark.parametrize("script", FROZEN_RUNNERS)
def test_the_frozen_runners_never_reach_the_serving_policy(script: str) -> None:
    tree = ast.parse((m1_baseline.ROOT / script).read_text(encoding="utf-8"))
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    names |= {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    names |= {a.name for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) for a in n.names}
    names |= {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
    names |= {n.value for n in ast.walk(tree)
              if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    assert "load_corpus_package" in names
    assert not names & ADR_011_NAMES
    assert not any(str(name).endswith("serving_policy") for name in names)
