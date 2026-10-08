"""Supersedes-based active corpus selection — ADR-009.

The policy keeps, in a serving index and registry, only the documents no other
document supersedes (corpus-manifest-spec §6.1). These tests pin four things:

  - the algorithm: chains, independent documents, several lineages, manifest-order
    independence, and fail-closed refusal of what the M-series accepts but a
    serving index must not guess (fork, cross-topic edge, date inversion);
  - the M-series contract is untouched: the same relations are accepted/rejected by
    both the runtime and the canonical validator as before;
  - the runtime: registry, dense index and counts agree, and a failed load stays
    atomic;
  - the evaluation path is untouched: `load_corpus_package` / `bootstrap_index`
    behave as before and the frozen runners never reach the policy.

Real-parser tests skip when pdftotext or the git-ignored raw sources are absent.
"""

from __future__ import annotations

import ast
import collections
import hashlib
import inspect
import itertools
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from dask.api import app as app_module
from dask.api.app import create_openai_app
from dask.composition_root import Settings, load_settings, wiring
from dask.composition_root import bootstrap as bootstrap_module
from dask.composition_root.bootstrap import (
    LoadedCorpus,
    bootstrap_index,
    load_corpus,
    load_corpus_package,
)
from dask.composition_root.corpus_package import (
    ActiveSelectionError,
    read_manifest,
    select_active,
    validate_corpus_package,
)
from dask.composition_root.wiring import build_chat_runtime, build_hybrid_indexes
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.infrastructure.persistence.in_memory_documents import InMemoryDocumentRegistry
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.indexing import parse_and_chunk
from dask.knowledge.parsing import DocumentParseError
from tests_app import m1_baseline
from tests_app.test_runtime_composition import HashEmbedding, ScriptedLLM, runtime_settings

PILOT_ACTIVE = {
    "academic-calendar-2026-0618",
    "curriculum-plan-2026",
    "admission-guide-2027",
    "afterschool-fee-2026-s1",
}
PILOT_SUPERSEDED_BY = {
    "academic-calendar-2026-0223": "academic-calendar-2026-0312",
    "academic-calendar-2026-0312": "academic-calendar-2026-0409",
    "academic-calendar-2026-0409": "academic-calendar-2026-0618",
}
CANONICAL = m1_baseline.ROOT / "scripts/corpus_tools.py"

needs_pdftotext = pytest.mark.skipif(
    shutil.which("pdftotext") is None, reason="pdftotext is not installed"
)


# ------------------------------------------------------------------ builders


def rec(document_id: str, published_at: str | None, supersedes: str | None = None, *,
        topic: str | None = None) -> dict:
    """A manifest record. The topic defaults to the id minus its last segment."""
    return {
        "document_id": document_id,
        "topic_slug": topic if topic is not None else document_id.rsplit("-", 1)[0],
        "title": f"{document_id} 제목",
        "source_type": "PDF",
        "source_url": f"https://example.test/{document_id}",
        "source_attachment_name": f"{document_id}.pdf",
        "published_at": published_at,
        "target_academic_year": 2026,
        "local_path": f"raw/{document_id}.pdf",
        "sha256": "0" * 64,
        "size_bytes": 1,
        "supersedes": supersedes,
    }


def numbered(records: list[dict]) -> list[tuple[int, dict]]:
    return list(enumerate(records, 1))


def write_package(root: Path, records: list[dict], contents: dict[str, bytes] | None = None) -> Path:
    """A real package: raw bytes are `contents[id]` or the id itself; sha/size match."""
    (root / "raw").mkdir(parents=True)
    lines = []
    for record in records:
        content = (contents or {}).get(record["document_id"], record["document_id"].encode())
        (root / record["local_path"]).write_bytes(content)
        lines.append(
            json.dumps(
                {**record, "sha256": hashlib.sha256(content).hexdigest(), "size_bytes": len(content)},
                ensure_ascii=False,
            )
        )
    manifest = root / "manifest.jsonl"
    manifest.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return manifest


def canonical_validator(package: Path) -> bool:
    completed = subprocess.run(
        [sys.executable, str(CANONICAL), "validate", "--corpus", str(package)],
        capture_output=True, text=True, timeout=60, check=False,
    )
    return completed.returncode == 0


def refused(records: list[dict]) -> ActiveSelectionError:
    with pytest.raises(ActiveSelectionError) as caught:
        select_active(numbered(records))
    return caught.value


# ------------------------------------------------------------ the algorithm


def test_in_a_chain_only_the_latest_document_is_active() -> None:  # case 1: A -> B -> C
    selection = select_active(numbered([
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-b"),
    ]))

    assert selection.active_ids == ("memo-c",)
    assert dict(selection.superseded_by) == {"memo-a": "memo-b", "memo-b": "memo-c"}


def test_documents_without_a_relation_all_stay_active() -> None:  # case 2
    selection = select_active(numbered([rec("alpha-a", "2026-01-01"), rec("beta-b", None)]))

    assert selection.active_ids == ("alpha-a", "beta-b")
    assert dict(selection.superseded_by) == {}


def test_every_lineage_keeps_its_own_latest_document() -> None:  # case 3
    selection = select_active(numbered([
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-x", "2026-03-01"),
        rec("memo-y", "2026-04-01", "memo-x"),
        rec("rule-1", "2026-01-01"),
        rec("rule-2", "2026-05-01", "rule-1"),
        rec("rule-3", "2026-06-01", "rule-2"),
        rec("solo-a", None),
    ]))

    assert set(selection.active_ids) == {"memo-b", "memo-y", "rule-3", "solo-a"}
    assert dict(selection.superseded_by) == {
        "memo-a": "memo-b", "memo-x": "memo-y", "rule-1": "rule-2", "rule-2": "rule-3",
    }


def test_the_active_set_does_not_depend_on_manifest_order() -> None:  # case 4
    records = [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-b"),
        rec("rule-1", "2026-01-01"),
        rec("solo-a", None),
    ]
    outcomes = set()
    for order in itertools.permutations(records):
        selection = select_active(numbered(list(order)))
        # active_ids follows manifest order by design; the *set* must not.
        assert list(selection.active_ids) == [
            r["document_id"] for r in order if r["document_id"] in selection.active_ids
        ]
        outcomes.add((frozenset(selection.active_ids), tuple(sorted(selection.superseded_by.items()))))
    assert outcomes == {
        (frozenset({"memo-c", "rule-1", "solo-a"}), (("memo-a", "memo-b"), ("memo-b", "memo-c")))
    }


def test_refusals_do_not_depend_on_manifest_order_either() -> None:
    records = [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),
        rec("other-1", "2026-05-01"),
        rec("other-2", "2026-01-01", "other-1"),
    ]
    messages = {
        refused(list(order)).errors for order in itertools.permutations(records)
    }
    assert len(messages) == 1


# ------------------------------------------- fail-closed: no guessing a latest


def test_two_documents_superseding_one_are_refused_with_every_id() -> None:  # fork
    error = refused([
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),
    ])

    assert error.errors == (
        "memo-a is superseded by more than one document (memo-b, memo-c); the latest is ambiguous",
    )
    assert "memo-b" in str(error) and "memo-c" in str(error)


def test_a_cross_topic_edge_is_refused_and_names_both_documents_and_topics() -> None:
    error = refused([rec("memo-a", "2026-01-01"), rec("rule-b", "2026-02-01", "memo-a")])

    assert error.errors == ("rule-b supersedes memo-a across topics ('rule' -> 'memo')",)


def test_a_successor_published_before_its_predecessor_is_refused() -> None:
    error = refused([rec("memo-a", "2026-05-01"), rec("memo-b", "2026-01-01", "memo-a")])

    assert error.errors == (
        "memo-b supersedes memo-a, but published_at 2026-01-01 is earlier than memo-a's 2026-05-01",
    )


def test_every_refusal_is_listed_not_just_the_first() -> None:
    error = refused([
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),
        rec("rule-1", "2026-06-01"),
        rec("rule-2", "2026-01-01", "rule-1"),
        rec("stray-x", "2026-07-01", "rule-1", topic="stray"),
    ])

    assert len(error.errors) == 4
    assert str(error).startswith("corpus active selection is refused (4 error(s)): ")


def test_same_day_revisions_and_unknown_dates_are_not_conflicts() -> None:
    # An equal date is not an inversion; a null date leaves the chain to order the pair.
    selection = select_active(numbered([
        rec("memo-a", "2026-03-01"),
        rec("memo-b", "2026-03-01", "memo-a"),
        rec("rule-1", None),
        rec("rule-2", "2026-02-01", "rule-1"),
        rec("tick-1", "2026-02-01"),
        rec("tick-2", None, "tick-1"),
    ]))

    assert set(selection.active_ids) == {"memo-b", "rule-2", "tick-2"}


def test_a_date_inversion_through_a_null_middle_document_is_refused() -> None:
    # No single edge holds two known dates, but the lineage runs backwards.
    error = refused([
        rec("memo-a", "2026-05-01"),
        rec("memo-b", None, "memo-a"),
        rec("memo-c", "2026-01-01", "memo-b"),
    ])

    assert error.errors == (
        "memo-c supersedes memo-a (through memo-b), but published_at 2026-01-01 "
        "is earlier than memo-a's 2026-05-01",
    )


def test_the_inversion_error_names_every_document_between_the_two_dates() -> None:
    error = refused([
        rec("memo-a", "2026-05-01"),
        rec("memo-b", None, "memo-a"),
        rec("memo-c", None, "memo-b"),
        rec("memo-d", "2026-01-01", "memo-c"),
    ])

    assert error.errors == (
        "memo-d supersedes memo-a (through memo-c -> memo-b), but published_at 2026-01-01 "
        "is earlier than memo-a's 2026-05-01",
    )


def test_a_later_dated_document_in_the_middle_of_the_lineage_is_the_one_compared() -> None:
    error = refused([
        rec("memo-a", "2026-05-01"),
        rec("memo-b", "2026-06-01", "memo-a"),
        rec("memo-c", None, "memo-b"),
        rec("memo-d", "2026-05-15", "memo-c"),
    ])

    assert error.errors == (
        "memo-d supersedes memo-b (through memo-c), but published_at 2026-05-15 "
        "is earlier than memo-b's 2026-06-01",
    )


def test_every_backwards_step_of_a_dated_lineage_is_reported() -> None:
    error = refused([
        rec("memo-a", "2026-05-01"), rec("memo-b", "2026-03-01", "memo-a"),
        rec("memo-c", "2026-01-01", "memo-b"),
    ])

    assert len(error.errors) == 2


@pytest.mark.parametrize(
    "dates",
    [
        ("2026-01-01", None, "2026-05-01"),   # increasing across a null
        ("2026-05-01", None, "2026-05-01"),   # equal across a null
        ("2026-05-01", "2026-05-01", "2026-05-01"),  # equal everywhere
        (None, "2026-05-01", None),           # one known date: nothing to compare
        (None, None, "2026-01-01"),           # no dated ancestor
        ("2026-05-01", None, None),
    ],
)
def test_a_null_date_is_skipped_for_the_comparison_and_equal_dates_are_allowed(dates) -> None:
    selection = select_active(numbered([
        rec("memo-a", dates[0]),
        rec("memo-b", dates[1], "memo-a"),
        rec("memo-c", dates[2], "memo-b"),
    ]))

    assert selection.active_ids == ("memo-c",)


def test_a_lineage_inversion_is_refused_in_every_manifest_order() -> None:
    records = [
        rec("memo-a", "2026-05-01"),
        rec("memo-b", None, "memo-a"),
        rec("memo-c", "2026-01-01", "memo-b"),
        rec("solo-a", None),
    ]

    outcomes = {refused(list(order)).errors for order in itertools.permutations(records)}

    assert len(outcomes) == 1


MALFORMED_DATES = [
    "yesterday", "", "20260101", "2026-1-1", "2026-13-01", "2026-02-30", "2026-00-10",
    "2026-01-01T00:00:00", "2026-W01-1", "２０２６-０１-０１", " 2026-01-01", 20260101,
]


@pytest.mark.parametrize("value", MALFORMED_DATES, ids=repr)
@pytest.mark.parametrize("shape", ["independent", "null-middle", "head", "tail"])
def test_a_malformed_published_at_is_refused_wherever_it_is(shape: str, value) -> None:
    placements = {
        "independent": [rec("solo-a", value)],
        "null-middle": [rec("memo-a", "2026-01-01"), rec("memo-b", value, "memo-a"),
                        rec("memo-c", None, "memo-b")],
        "head": [rec("memo-a", value), rec("memo-b", "2026-02-01", "memo-a")],
        "tail": [rec("memo-a", "2026-01-01"), rec("memo-b", value, "memo-a")],
    }

    error = refused(placements[shape])

    assert any("is not a valid YYYY-MM-DD date" in message for message in error.errors)
    assert any(repr(value) in message for message in error.errors)


def test_a_malformed_date_is_reported_with_its_document_and_does_not_hide_other_errors() -> None:
    error = refused([
        rec("solo-a", "yesterday"),
        rec("memo-a", "2026-05-01"), rec("memo-b", "2026-01-01", "memo-a"),
    ])

    assert len(error.errors) == 2
    assert "solo-a: published_at 'yesterday' is not a valid YYYY-MM-DD date" in error.errors


def test_valid_dates_including_leap_days_and_null_are_accepted() -> None:
    selection = select_active(numbered([
        rec("alpha-a", "2024-02-29"), rec("beta-a", "2026-12-31"), rec("gamma-a", None),
    ]))

    assert len(selection.active_ids) == 3


def test_records_that_never_passed_m5_are_refused_rather_than_selected_on() -> None:
    assert "memo-a: supersedes memo-ghost" in refused([rec("memo-a", None, "memo-ghost")]).errors[0]
    assert "memo-a: supersedes memo-a" in refused([rec("memo-a", None, "memo-a")]).errors[0]


# ------------------------------- the M-series contract is not changed by this


def test_the_m_series_still_rejects_cycles_self_and_unresolved_references(tmp_path: Path) -> None:
    cases = {
        "cycle": [rec("memo-a", "2026-01-01", "memo-b"), rec("memo-b", "2026-02-01", "memo-a")],
        "self": [rec("memo-a", "2026-01-01", "memo-a")],
        "unresolved": [rec("memo-a", "2026-01-01", "memo-ghost")],
    }
    for name, records in cases.items():
        manifest = write_package(tmp_path / name, records)
        assert validate_corpus_package(manifest.parent), name
        assert not canonical_validator(manifest.parent), name
        # ... and such a package never reaches selection.
        with pytest.raises(ValueError, match="corpus package is invalid") as caught:
            load_corpus(manifest, active_only=True)
        assert not isinstance(caught.value, ActiveSelectionError), name


@pytest.mark.parametrize(
    "records",
    [
        [rec("memo-a", "2026-01-01"), rec("memo-b", "2026-02-01", "memo-a"),
         rec("memo-c", "2026-03-01", "memo-a")],
        [rec("memo-a", "2026-01-01"), rec("rule-b", "2026-02-01", "memo-a")],
        [rec("memo-a", "2026-05-01"), rec("memo-b", "2026-01-01", "memo-a")],
        [rec("memo-a", "2026-05-01"), rec("memo-b", None, "memo-a"),
         rec("memo-c", "2026-01-01", "memo-b")],
        [rec("solo-a", "yesterday")],
        [rec("solo-a", "2026-02-30")],
    ],
    ids=["fork", "cross-topic", "date-inversion", "inversion-through-null",
         "malformed-date", "impossible-date"],
)
def test_what_the_policy_refuses_is_still_valid_to_both_m_series_validators(
    tmp_path: Path, records: list[dict]
) -> None:
    # The policy adds no M-rule: both validators keep accepting these packages, so the
    # corpus stays usable for evaluation, and only the active selection refuses.
    manifest = write_package(tmp_path / "pkg", records)

    assert validate_corpus_package(manifest.parent) == []
    assert canonical_validator(manifest.parent)
    assert len(load_corpus(manifest, active_only=False).documents) == len(records)
    with pytest.raises(ActiveSelectionError):
        load_corpus(manifest, active_only=True)


# ------------------------------------------------------------- the loader


def test_load_corpus_reports_all_active_and_inactive_documents(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("solo-a", None),
    ])

    loaded = load_corpus(manifest, active_only=True)

    assert [d.document_id for d in loaded.documents] == ["memo-a", "memo-b", "solo-a"]
    assert [d.document_id for d in loaded.active] == ["memo-b", "solo-a"]
    assert [d.document_id for d in loaded.inactive] == ["memo-a"]
    assert dict(loaded.superseded_by) == {"memo-a": "memo-b"}
    assert isinstance(loaded, LoadedCorpus)


def test_without_the_policy_nothing_is_selected_and_nothing_can_refuse(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),  # a fork: refused only under the policy
    ])

    off = load_corpus(manifest, active_only=False)

    assert off.selection is None and off.active == off.documents and off.inactive == ()
    assert load_corpus_package(manifest) == off.documents


def test_a_refused_selection_stops_before_the_sources_are_loaded_for_indexing(
    tmp_path: Path, monkeypatch
) -> None:
    # Actual order: read manifest -> M-series + raw SHA-256 validation (this already
    # reads every raw file) -> selection -> load sources -> index active documents.
    # So a refused selection precedes the load step (`_read_source_bytes`), not the
    # first raw byte read; this pins exactly that, and nothing about timing.
    manifest = write_package(tmp_path / "pkg", [
        rec("memo-a", "2026-01-01"), rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),
    ])

    def must_not_load(*_args, **_kwargs):
        raise AssertionError("sources were loaded after the selection was refused")

    monkeypatch.setattr(bootstrap_module, "_read_source_bytes", must_not_load)

    with pytest.raises(ActiveSelectionError):
        load_corpus(manifest, active_only=True)


def test_the_selection_runs_after_validation_and_before_the_sources_are_loaded(
    tmp_path: Path, monkeypatch
) -> None:
    manifest = write_package(tmp_path / "pkg", [rec("memo-a", "2026-01-01")])
    order: list[str] = []
    real_validate, real_select = bootstrap_module.validate_records, bootstrap_module.select_active
    real_read = bootstrap_module._read_source_bytes
    monkeypatch.setattr(bootstrap_module, "validate_records",
                        lambda *a, **k: (order.append("validate"), real_validate(*a, **k))[1])
    monkeypatch.setattr(bootstrap_module, "select_active",
                        lambda *a, **k: (order.append("select"), real_select(*a, **k))[1])
    monkeypatch.setattr(bootstrap_module, "_read_source_bytes",
                        lambda *a, **k: (order.append("load"), real_read(*a, **k))[1])

    load_corpus(manifest, active_only=True)

    assert order == ["validate", "select", "load"]


def test_the_policy_is_off_by_default_and_read_from_the_environment() -> None:
    assert Settings().corpus_active_only is False
    assert load_settings({}).corpus_active_only is False
    assert load_settings({"DASK_CORPUS_ACTIVE_ONLY": "true"}).corpus_active_only is True
    assert load_settings({"DASK_CORPUS_ACTIVE_ONLY": "1"}).corpus_active_only is True
    assert load_settings({"DASK_CORPUS_ACTIVE_ONLY": "false"}).corpus_active_only is False
    with pytest.raises(ValueError, match="DASK_CORPUS_ACTIVE_ONLY"):
        load_settings({"DASK_CORPUS_ACTIVE_ONLY": "maybe"})


# --------------------------------------------------------------- pilot corpus


def pilot_records() -> list[tuple[int, dict]]:
    records, errors = read_manifest(m1_baseline.CORPUS_DIR)
    assert errors == []
    return records


def test_pilot_active_documents_are_the_latest_calendar_and_the_three_independent_ones() -> None:
    records = pilot_records()

    selection = select_active(records)

    assert len(records) == 7
    assert set(selection.active_ids) == PILOT_ACTIVE
    assert dict(selection.superseded_by) == PILOT_SUPERSEDED_BY
    assert len(selection.active_ids) == 4


def test_pilot_active_documents_hold_102_of_the_159_frozen_c0_chunks() -> None:
    frozen = collections.Counter(c["document_id"] for c in m1_baseline.load_c0_chunks())
    selection = select_active(pilot_records())

    assert sum(frozen.values()) == 159
    assert sum(frozen[d] for d in selection.active_ids) == 102
    assert sum(frozen[d] for d in selection.superseded_by) == 57


def test_pilot_through_the_loader_with_the_real_parser() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    for record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(record)  # skips when raw/ was not fetched
    parser = P0CompatibleParser()

    loaded = load_corpus(m1_baseline.MANIFEST_PATH, active_only=True)
    chunks = {d.document_id: len(parse_and_chunk(parser, d)[1]) for d in loaded.documents}

    assert len(loaded.documents) == 7
    assert {d.document_id for d in loaded.active} == PILOT_ACTIVE
    assert sum(chunks[d.document_id] for d in loaded.active) == 102
    assert sum(chunks.values()) == 159


# ---------------------------------------------------------------- the runtime


def pilot_calendar_package(tmp_path: Path, *, garbage: set[str] = frozenset(),
                           only: tuple[str, ...] = (
                               "academic-calendar-2026-0223", "academic-calendar-2026-0312",
                               "academic-calendar-2026-0409", "academic-calendar-2026-0618",
                               "curriculum-plan-2026")) -> Path:
    """The pilot's real PDFs (a chain of four plus an independent one) as a temp package.

    `garbage` ids keep their record but carry unreadable bytes, so the manifest is
    valid (size and SHA-256 match) while the parser cannot read the document.
    """
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records, contents = [], {}
    for line in m1_baseline.MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        if record["document_id"] not in only:
            continue
        source = m1_baseline.CORPUS_DIR / record["local_path"]
        if not source.is_file():
            pytest.skip(f"raw corpus source is not present: {record['local_path']}")
        name = f"{record['document_id']}.pdf"
        record["local_path"] = f"raw/{name}"
        contents[record["document_id"]] = (
            b"%PDF-1.4 not a readable pdf\n" if record["document_id"] in garbage
            else source.read_bytes()
        )
        records.append(record)
    return write_package(tmp_path / "pkg", records, contents)


def registry_ids(runtime, candidates: list[str]) -> set[str]:
    return {document_id for document_id in candidates if runtime.registry.get(document_id)}


ALL_FIVE = [
    "academic-calendar-2026-0223", "academic-calendar-2026-0312",
    "academic-calendar-2026-0409", "academic-calendar-2026-0618", "curriculum-plan-2026",
]


def test_active_only_runtime_indexes_and_registers_the_same_active_documents(tmp_path) -> None:
    manifest = pilot_calendar_package(tmp_path)

    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(manifest), corpus_active_only=True),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    active = {"academic-calendar-2026-0618", "curriculum-plan-2026"}
    assert runtime.stack.search_index.is_ready
    assert set(runtime.stack.search_index.document_ids) == active
    assert registry_ids(runtime, ALL_FIVE) == active  # registry == index, nothing else
    assert len(runtime.registry) == 2
    assert {result.document_id for result in runtime.indexed} == active
    # total vs indexed are distinguishable
    assert runtime.corpus_document_count == 5 and len(runtime.indexed) == 2


def test_the_default_runtime_still_indexes_every_document(tmp_path) -> None:
    manifest = pilot_calendar_package(tmp_path)

    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(manifest)),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    assert set(runtime.stack.search_index.document_ids) == set(ALL_FIVE)
    assert registry_ids(runtime, ALL_FIVE) == set(ALL_FIVE)
    assert runtime.corpus_document_count == 5 and len(runtime.indexed) == 5


def test_a_superseded_document_cannot_be_retrieved_or_cited(tmp_path) -> None:
    manifest = pilot_calendar_package(tmp_path)
    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(manifest), corpus_active_only=True),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    vector = runtime.stack.embedding.embed_query("2026학년도 연간 학사일정 변경")
    hits = runtime.stack.search_index.search(vector, top_k=10)

    assert {hit.document_id for hit in hits} == {"academic-calendar-2026-0618", "curriculum-plan-2026"}


def test_a_superseded_document_the_parser_cannot_read_does_not_stop_start_up(tmp_path) -> None:
    # The service never parses an INACTIVE document, so it cannot fail the load.
    manifest = pilot_calendar_package(tmp_path, garbage={"academic-calendar-2026-0223"})

    runtime = build_chat_runtime(
        runtime_settings(corpus_manifest_path=str(manifest), corpus_active_only=True),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    assert runtime.stack.search_index.is_ready and len(runtime.indexed) == 2
    # ... whereas without the policy the same package is refused (nothing changed there).
    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(), embedding=HashEmbedding(),
        )


def test_an_unreadable_active_document_keeps_the_load_all_or_nothing(tmp_path) -> None:
    manifest = pilot_calendar_package(tmp_path, garbage={"academic-calendar-2026-0618"})
    index = InMemoryExactSearchIndex()

    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest), corpus_active_only=True),
            llm=ScriptedLLM(), embedding=HashEmbedding(), search_index=index,
        )

    assert not index.is_ready and len(index) == 0 and index.document_ids == ()


def test_a_refused_selection_stops_start_up_before_the_embedding_model_is_built(
    tmp_path, monkeypatch
) -> None:
    manifest = write_package(tmp_path / "pkg", [
        rec("memo-a", "2026-01-01"), rec("memo-b", "2026-02-01", "memo-a"),
        rec("memo-c", "2026-03-01", "memo-a"),
    ])
    built = []
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: built.append(1))

    with pytest.raises(ActiveSelectionError, match="memo-a is superseded by more than one"):
        build_chat_runtime(
            runtime_settings(corpus_manifest_path=str(manifest), corpus_active_only=True),
            llm=ScriptedLLM(),
        )

    assert built == []


def test_start_up_logs_the_corpus_size_apart_from_the_indexed_count(
    tmp_path, monkeypatch, capsys
) -> None:
    manifest = pilot_calendar_package(tmp_path)
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: HashEmbedding())
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: ScriptedLLM())

    # `configure_logging` replaces the root handler, so the JSON the process emits
    # (stderr) is what an operator would read, and what is asserted here.
    create_openai_app(
        runtime_settings(
            corpus_manifest_path=str(manifest), corpus_active_only=True, log_level="INFO"
        )
    )

    lines = [json.loads(line) for line in capsys.readouterr().err.splitlines() if line.startswith("{")]
    assembled = next(r for r in lines if r["message"] == "chat runtime assembled")
    assert (assembled["corpus_document_count"], assembled["indexed_document_count"],
            assembled["superseded_document_count"]) == (5, 2, 3)
    assert assembled["corpus_active_only"] is True
    applied = next(r for r in lines if r["message"] == "corpus active selection applied")
    assert applied["superseded_document_ids"] == [
        "academic-calendar-2026-0223", "academic-calendar-2026-0312", "academic-calendar-2026-0409",
    ]
    assert applied["active_document_count"] == 2


# ------------------------------------------------- HYBRID: three stores, one set


def hybrid(**overrides) -> Settings:
    return runtime_settings(retrieval_mode="HYBRID", **overrides)


def three_stores(dense, sparse, registry) -> tuple[set[str], set[str], set[str]]:
    """The document set each store holds: dense index, BM25 index, registry."""
    registered = {d for d in ALL_FIVE if registry.get(d) is not None}
    return set(dense.document_ids), set(sparse.document_ids), registered


def test_active_only_hybrid_holds_the_same_active_documents_in_dense_bm25_and_registry(
    tmp_path,
) -> None:
    manifest = pilot_calendar_package(tmp_path)

    runtime = build_chat_runtime(
        hybrid(corpus_manifest_path=str(manifest), corpus_active_only=True),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    dense, sparse = runtime.stack.search_index, runtime.stack.sparse_index
    active = {"academic-calendar-2026-0618", "curriculum-plan-2026"}
    assert sparse is not None
    assert three_stores(dense, sparse, runtime.registry) == (active, active, active)
    assert len(runtime.registry) == 2
    assert len(dense) == len(sparse) > 0  # the same chunks reached both legs
    assert dense.is_ready and sparse.is_ready  # one readiness flag, set once
    assert runtime.corpus_document_count == 5 and len(runtime.indexed) == 2


def test_an_inactive_document_is_never_indexed_even_when_the_parser_cannot_read_it_hybrid(
    tmp_path,
) -> None:
    manifest = pilot_calendar_package(tmp_path, garbage={"academic-calendar-2026-0312"})

    runtime = build_chat_runtime(
        hybrid(corpus_manifest_path=str(manifest), corpus_active_only=True),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    active = {"academic-calendar-2026-0618", "curriculum-plan-2026"}
    assert three_stores(
        runtime.stack.search_index, runtime.stack.sparse_index, runtime.registry
    ) == (active, active, active)
    assert "academic-calendar-2026-0312" not in {r.document_id for r in runtime.indexed}


def test_an_unreadable_active_document_leaves_all_three_stores_empty_and_not_ready_hybrid(
    tmp_path,
) -> None:
    manifest = pilot_calendar_package(tmp_path, garbage={"academic-calendar-2026-0618"})
    dense = InMemoryExactSearchIndex()
    sparse = build_hybrid_indexes(dense).sparse        # the cell the runtime will join
    registry = InMemoryDocumentRegistry.coupled_to(dense)

    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            hybrid(corpus_manifest_path=str(manifest), corpus_active_only=True),
            llm=ScriptedLLM(), embedding=HashEmbedding(), search_index=dense,
        )

    assert not dense.is_ready and not sparse.is_ready
    assert len(dense) == 0 and len(sparse) == 0 and len(registry) == 0
    assert three_stores(dense, sparse, registry) == (set(), set(), set())
    assert InMemoryBm25Index.coupled_to(dense) is sparse  # a retry joins the same cell


def test_with_the_policy_off_hybrid_still_loads_every_document_into_all_three_stores(
    tmp_path,
) -> None:
    manifest = pilot_calendar_package(tmp_path)

    runtime = build_chat_runtime(
        hybrid(corpus_manifest_path=str(manifest)),
        llm=ScriptedLLM(), embedding=HashEmbedding(),
    )

    everything = set(ALL_FIVE)
    assert three_stores(
        runtime.stack.search_index, runtime.stack.sparse_index, runtime.registry
    ) == (everything, everything, everything)
    assert runtime.corpus_document_count == 5 and len(runtime.indexed) == 5
    assert len(runtime.stack.search_index) == len(runtime.stack.sparse_index)


def test_with_the_policy_off_hybrid_still_refuses_an_unreadable_superseded_document(
    tmp_path,
) -> None:
    # Unchanged behaviour: only the policy makes an unreadable INACTIVE document harmless.
    manifest = pilot_calendar_package(tmp_path, garbage={"academic-calendar-2026-0312"})
    dense = InMemoryExactSearchIndex()
    sparse = build_hybrid_indexes(dense).sparse
    registry = InMemoryDocumentRegistry.coupled_to(dense)

    with pytest.raises(DocumentParseError):
        build_chat_runtime(
            hybrid(corpus_manifest_path=str(manifest)),
            llm=ScriptedLLM(), embedding=HashEmbedding(), search_index=dense,
        )

    assert three_stores(dense, sparse, registry) == (set(), set(), set())
    assert not dense.is_ready and not sparse.is_ready


# ------------------------------------------------- the evaluation path is intact


def test_bootstrap_index_and_load_corpus_package_keep_their_signatures() -> None:
    assert list(inspect.signature(load_corpus_package).parameters) == ["manifest_path"]
    assert str(inspect.signature(bootstrap_index)) == (
        "(*, parser: 'DocumentParserPort', embedding: 'EmbeddingPort', "
        "search_index: 'InMemoryExactSearchIndex', documents: 'Iterable[SourceDocument]', "
        "registry: 'InMemoryDocumentRegistry | None' = None, "
        "sparse_index: 'InMemoryBm25Index | None' = None) -> 'tuple[DocumentIndexed, ...]'"
    )


def test_the_evaluation_path_still_loads_the_full_pilot_corpus_with_159_chunks() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    for record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(record)

    documents = load_corpus_package(m1_baseline.MANIFEST_PATH)
    parser = P0CompatibleParser()

    assert len(documents) == 7
    assert sum(len(parse_and_chunk(parser, d)[1]) for d in documents) == 159


FROZEN_RUNNERS = (
    "scripts/phase2_runner.py",
    "scripts/phase2_final_runner.py",
    "scripts/generation_baseline_runner.py",
    "scripts/retrieval_latency.py",
)
POLICY_NAMES = {"load_corpus", "select_active", "LoadedCorpus", "ActiveSelection",
                "corpus_active_only", "DASK_CORPUS_ACTIVE_ONLY", "build_chat_runtime"}


@pytest.mark.parametrize("script", FROZEN_RUNNERS)
def test_the_frozen_runners_load_the_full_corpus_and_never_reach_the_policy(script: str) -> None:
    source = (m1_baseline.ROOT / script).read_text(encoding="utf-8")
    tree = ast.parse(source)
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    names |= {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    names |= {a.name for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) for a in n.names}
    names |= {n.value for n in ast.walk(tree)
              if isinstance(n, ast.Constant) and isinstance(n.value, str)}

    assert "load_corpus_package" in names
    assert not names & POLICY_NAMES
