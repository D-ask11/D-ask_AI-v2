"""ADR-010 §7 / ADR-011 applied to the real `school-v1` package (Stage 6-2).

The generic ADR-011 rules are held by `test_serving_policy*.py` over synthetic
packages. This file holds what only the real package can show: that `school-v1`
is still a byte-for-byte superset of `pilot-v0.1`, that exactly the seven documents
named below are excluded (the five 2025 documents as stale, the latest 2026 calendar and the
student conduct rules as held, each for its own reason), that the committed declaration
matches the committed policy file, and that the runtime, preflight and `corpus_check` agree
on what is served in both active-only modes.

Three tiers, by what they need:

  1. committed files only (manifest, scope, policy file, declaration). Always run.
  2. the retained raw sources, which Git does not carry (`raw/` is ignored).
  3. the production parsers (pdftotext 22.02.0, pyhwp) on top of the raw sources.

A tier that cannot run must not look like a pass. Missing raw sources **skip with
the restore instruction**, unless `DASK_REQUIRE_SCHOOL_V1_RAW=1` is set (CI, a
pre-deployment run), where the same condition **fails**. A raw directory that is
only partly there is a corrupt package, never a skip. The same switch makes a
missing parser fail. `test_a_missing_*` below observe that decision, so the policy
itself is tested and not assumed.

The second-semester credit notice (`curriculum-plan-2026-credit-s2`, an HWPX registered in
M7-12 from the preserved `held/raw/9819587`) is the one served document added since the
seven-document Pilot plus the two after-school notices; its registration leaves the exclusion
file F and the declaration D untouched, so the operator pin does not change.

Nothing here writes to the real package: every tamper case works on a copy.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from dask.composition_root.bootstrap import load_corpus
from dask.composition_root.config import Settings
from dask.composition_root.corpus_check import check_corpus, serving_policy_summary
from dask.composition_root.corpus_package import (
    read_manifest,
    select_active,
    validate_corpus_package,
)
from dask.composition_root.serving_policy import (
    PolicyOutcome,
    ServingPolicyError,
    resolve_serving_policy,
    served_after_selection,
)
from dask.composition_root.wiring import build_parser
from dask.knowledge.chunking import chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from scripts import corpus_tools
from scripts import phase2_runner as m44
from tests_app import m1_baseline
from tests_app.test_corpus_check import corpus_check_cli
from tests_app.test_deploy_preflight import preflight
from tests_app.test_serving_policy_declare import tool

ROOT = Path(__file__).resolve().parents[1]
PILOT = ROOT / "evaluation/corpus/pilot-v0.1"
SCHOOL = ROOT / "evaluation/corpus/school-v1"
SCHOOL_MANIFEST = SCHOOL / "manifest.jsonl"

STRICT_ENV = "DASK_REQUIRE_SCHOOL_V1_RAW"
C0_SCOPE_EXCLUSION = '":(exclude)evaluation/corpus/school-v1"'
RESTORE = (
    "restore them with `python scripts/corpus_tools.py fetch --corpus "
    "evaluation/corpus/school-v1` (the Pilot files may also be copied from "
    "pilot-v0.1/raw; dormitory-life-2026 is a print of a login-gated page that fetch "
    "cannot restore, so copy it from the preserved original)"
)

# What the reviewed package is. Regenerating the declaration (or changing the policy
# file) changes the last two values: update them in the same commit, on purpose.
PILOT_MANIFEST_BYTES = 4473
PILOT_MANIFEST_SHA256 = "43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4"
EXCLUSIONS_SHA256 = "2ac0941ec42749af9e376af1cfb52485545a85aa8a57350880604e249e985739"
DECLARATION_SHA256 = "a75873ba50a5200a21ceb72f8f4bc6502c571ec16088fda8b57665ff411445e7"  # was 85f3c74a… before the textbook list was held (M7-13); the operator pin must be re-approved at deployment

PILOT_IDS = [
    "academic-calendar-2026-0223",
    "academic-calendar-2026-0312",
    "academic-calendar-2026-0409",
    "academic-calendar-2026-0618",
    "curriculum-plan-2026",
    "admission-guide-2027",
    "afterschool-fee-2026-s1",
]
DORMITORY_ID = "dormitory-life-2026"  # a TXT snapshot of an official post (ADR-013); its PDF print is preserved, not registered
CREDIT_S2_ID = "curriculum-plan-2026-credit-s2"  # M7-12: HWPX, 2026학년도 2학기, copied from held/raw/9819587 (the held original is kept)
NEW_SERVED_IDS = ["afterschool-course-2026-s1", "afterschool-course-2026-s2", CREDIT_S2_ID]  # manifest order; the credit notice is the last line
EXCLUDED_IDS = [
    "offcampus-study-2025",
    "curriculum-plan-2025-credit-0320",
    "curriculum-plan-2025-credit-0522",
    "academic-calendar-2025-0604-summer-construction",
    "academic-calendar-2025-0718-summer-vacation",
]
SUPERSEDED_IDS = [
    "academic-calendar-2026-0223",
    "academic-calendar-2026-0312",
    "academic-calendar-2026-0409",
]
# Three documents are held (POLICY_HOLD), each for its own reason. The latest 2026 calendar (M7-6/M7-7)
# is a grid PDF whose chunks lose the month and semester headers; it is a member of the corpus and
# still supersedes the three older revisions, which therefore stay INACTIVE (ADR-011: exclusion is
# applied first and never revives a predecessor). The conduct rules are a 2025-06-26 public disclosure
# whose currency is unverified; they have no academic year (null = not applicable), so they may not
# borrow the stale code. The dormitory guide is a TXT snapshot of a login-gated post: its right to be
# served publicly is unconfirmed and its penalty table is flattened (ADR-013 §3.6); it stays registered
# (manifest, raw TXT) but is not served.
CALENDAR_HELD_ID = "academic-calendar-2026-0618"
CONDUCT_ID = "student-conduct-rules-20250626"
# The 2026 textbook list (M7-13) is the fourth: registered, held at first until its one-page table is
# shown to read correctly (grade, subject, textbook, publisher) and retrieval/citation are evaluated.
TEXTBOOK_ID = "textbook-list-2026"
HELD_IDS = [CALENDAR_HELD_ID, CONDUCT_ID, DORMITORY_ID, TEXTBOOK_ID]
POLICY_IDS = [*EXCLUDED_IDS, *HELD_IDS]  # index-exclusions.jsonl order
POLICY_REASONS = {**{document_id: "STALE_ACADEMIC_YEAR" for document_id in EXCLUDED_IDS}, **{i: "POLICY_HOLD" for i in HELD_IDS}}
SERVED_ALL = [i for i in [*PILOT_IDS, *NEW_SERVED_IDS] if i not in HELD_IDS]  # active-only off: manifest order, minus the policy set
SERVED_ACTIVE = [i for i in SERVED_ALL if i not in SUPERSEDED_IDS]
CHUNKS = {  # measured with the production parsers and C0; Pilot's seven sum to its 159
    "academic-calendar-2026-0223": 19,
    "academic-calendar-2026-0312": 19,
    "academic-calendar-2026-0409": 19,
    "academic-calendar-2026-0618": 19,
    "curriculum-plan-2026": 31,
    "admission-guide-2027": 50,
    "afterschool-fee-2026-s1": 2,
    "afterschool-course-2026-s1": 5,
    "afterschool-course-2026-s2": 5,
    CREDIT_S2_ID: 3,  # HWPX: one section, 1,956 characters
    DORMITORY_ID: 10,
    TEXTBOOK_ID: 12,
}


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def records_of(package: Path):
    numbered, errors = read_manifest(package)
    assert not errors, errors
    return numbered


RECORDS = records_of(SCHOOL)
BY_ID = {record["document_id"]: record for _, record in RECORDS}
MANIFEST_IDS = [record["document_id"] for _, record in RECORDS]
POLICY_IN_MANIFEST_ORDER = [i for i in MANIFEST_IDS if i in POLICY_IDS]  # what the loader reports (the policy file lists them in its own order)


def resolve(*, required=True, pin=DECLARATION_SHA256, package: Path = SCHOOL, records=RECORDS):
    return resolve_serving_policy(package, records, required=required, pin=pin)


def served(active_only: bool):
    resolution = resolve()
    candidates = list(select_active(RECORDS).active_ids) if active_only else MANIFEST_IDS
    return resolution, served_after_selection(resolution, candidates)


def verdicts(resolution) -> set[str]:
    return {violation.verdict for violation in resolution.violations}


# ======================================================== raw availability decision


def raw_state(package: Path, records) -> str:
    present = [(package / record["local_path"]).is_file() for _, record in records]
    return "complete" if all(present) else ("absent" if not any(present) else "partial")


def decide(state: str, strict: bool) -> tuple[str, str] | None:
    """None: run. Otherwise ("skip" | "fail", reason). One place, so it can be tested."""
    if state == "complete":
        return None
    if state == "partial":
        return ("fail", f"the school-v1 raw directory is incomplete, which is a corrupt package: {RESTORE}")
    reason = (
        f"school-v1 raw sources are not present (Git does not carry raw/); {RESTORE}. "
        f"Set {STRICT_ENV}=1 to make this a failure"
    )
    return ("fail" if strict else "skip", reason)


def enforce(decision: tuple[str, str] | None) -> None:
    if decision is None:
        return
    action, reason = decision
    (pytest.fail if action == "fail" else pytest.skip)(reason)


def strict_mode() -> bool:
    return os.environ.get(STRICT_ENV) == "1"


@pytest.fixture(scope="module")
def raw_package() -> Path:
    enforce(decide(raw_state(SCHOOL, RECORDS), strict_mode()))
    return SCHOOL


def missing_parser_reason() -> str | None:
    pdftotext = shutil.which("pdftotext")
    if pdftotext is None:
        return "pdftotext is not installed"
    banner = subprocess.run([pdftotext, "-v"], capture_output=True, text=True, check=False)
    if "22.02.0" not in banner.stdout + banner.stderr:
        return "pdftotext 22.02.0 (the frozen P0 version) is not installed"
    if not m1_baseline.PYHWP_INSTALLED:
        return m1_baseline.PYHWP_SKIP_REASON
    return None


@pytest.fixture(scope="module")
def real_parsers(raw_package: Path) -> Path:
    reason = missing_parser_reason()
    if reason is not None:
        (pytest.fail if strict_mode() else pytest.skip)(f"{reason}; {STRICT_ENV}=1 makes this a failure")
    return raw_package


def clone(tmp_path: Path, *, raw: bool, mutate=None) -> Path:
    """A copy of the package (the real one is never written) and its manifest path."""
    target = tmp_path / "school-v1"
    target.mkdir(parents=True)
    for name in ("manifest.jsonl", "corpus-scope.yaml", "index-exclusions.jsonl", "serving-policy.json"):
        shutil.copyfile(SCHOOL / name, target / name)
    if raw:
        shutil.copytree(SCHOOL / "raw", target / "raw")
    if mutate is not None:
        mutate(target)
    return target


# ===================================================== 1. committed files only: always


def test_the_manifest_starts_with_the_pilot_manifest_bytes() -> None:
    pilot = (PILOT / "manifest.jsonl").read_bytes()
    school = SCHOOL_MANIFEST.read_bytes()
    # ADR-010 §3.1: a prefix comparison, not a per-line one. No newline, spacing,
    # key-order or serialization drift is allowed.
    assert len(pilot) == PILOT_MANIFEST_BYTES and sha(pilot) == PILOT_MANIFEST_SHA256
    assert pilot.endswith(b"\n") and pilot.count(b"\n") == 7
    assert school[: len(pilot)] == pilot
    assert school.endswith(b"\n") and school.count(b"\n") == 18
    assert school[len(pilot):].count(b"\n") == 11


def test_pilot_records_are_unchanged_and_every_document_id_is_unique() -> None:
    pilot = [json.loads(line) for line in (PILOT / "manifest.jsonl").read_text("utf-8").splitlines()]
    assert len(RECORDS) == 18 and len(set(MANIFEST_IDS)) == 18
    assert [record for _, record in RECORDS][:7] == pilot
    assert MANIFEST_IDS[:7] == PILOT_IDS == [record["document_id"] for record in pilot]
    assert set(MANIFEST_IDS[7:]).isdisjoint(PILOT_IDS) and len(MANIFEST_IDS[7:]) == 11
    assert sorted(MANIFEST_IDS[7:]) == sorted([*NEW_SERVED_IDS, *EXCLUDED_IDS, CONDUCT_ID, DORMITORY_ID, TEXTBOOK_ID])


def test_the_pilot_lineage_is_preserved_and_nothing_new_is_linked() -> None:
    pilot = [json.loads(line) for line in (PILOT / "manifest.jsonl").read_text("utf-8").splitlines()]
    assert [r["supersedes"] for _, r in RECORDS[:7]] == [r["supersedes"] for r in pilot]
    new = [record for _, record in RECORDS[7:]]
    assert all(record["supersedes"] is None for record in new)  # ADR-010 §3.4 (b)
    assert not any(record["supersedes"] in PILOT_IDS for record in new)  # (c)
    selection = select_active(RECORDS)
    assert sorted(selection.superseded_by) == SUPERSEDED_IDS  # (d): the Pilot's three older revisions
    assert dict(selection.superseded_by) == {
        "academic-calendar-2026-0223": "academic-calendar-2026-0312",
        "academic-calendar-2026-0312": "academic-calendar-2026-0409",
        "academic-calendar-2026-0409": "academic-calendar-2026-0618",
    }
    alone = select_active(read_manifest(PILOT)[0])
    assert [i for i in selection.active_ids if i in PILOT_IDS] == list(alone.active_ids)


def scope_list(text: str, key: str) -> list[str]:
    block = re.search(rf"^{key}:\n((?:[ ]+-[^\n]*\n|[ ]*#[^\n]*\n)+)", text, re.MULTILINE)
    assert block, key
    return [m.group(1) for m in re.finditer(r"^[ ]+- ([a-z0-9-]+)", block.group(1), re.MULTILINE)]


def test_scope_names_admission_guide_and_keeps_the_rest() -> None:
    text = (SCHOOL / "corpus-scope.yaml").read_text(encoding="utf-8")
    assert re.search(r"^corpus_version: school-v1$", text, re.MULTILINE)
    assert scope_list(text, "in_scope_topics") == [
        "academic-calendar", "curriculum-plan", "admission-guide", "afterschool-fee",
        "afterschool-course", "offcampus-study", "attendance-guide", "dormitory-life",
        "student-conduct-rules", "textbook-list",
    ]
    assert scope_list(text, "known_absent_topics") == ["meals", "timetable", "neis-school-schedule-json"]
    manifest_topics = {record["topic_slug"] for record in BY_ID.values()}
    assert manifest_topics <= set(scope_list(text, "in_scope_topics"))
    assert manifest_topics == {
        "academic-calendar", "curriculum-plan", "admission-guide", "afterschool-fee",
        "afterschool-course", "offcampus-study", "dormitory-life", "student-conduct-rules", "textbook-list",
    }


def test_each_excluded_document_carries_its_own_reason() -> None:
    lines = (SCHOOL / "index-exclusions.jsonl").read_text(encoding="utf-8").splitlines()
    entries = [json.loads(line) for line in lines]
    assert len(lines) == len(entries) == 9
    assert [entry["document_id"] for entry in entries] == POLICY_IDS
    assert {entry["document_id"]: entry["reason_code"] for entry in entries} == POLICY_REASONS
    assert [entry["reason_code"] for entry in entries] == ["STALE_ACADEMIC_YEAR"] * 5 + ["POLICY_HOLD"] * 4
    assert all(set(entry) <= {"document_id", "reason_code", "note"} for entry in entries)
    # The rule the policy states, observed in the manifest: the 2025 documents are
    # the excluded ones, no more and no fewer.
    assert [i for i, r in BY_ID.items() if r["target_academic_year"] == 2025] == EXCLUDED_IDS
    for document_id in EXCLUDED_IDS:
        record = BY_ID[document_id]  # still a member: exclusion is not deletion
        assert record["supersedes"] is None and record["local_path"].startswith("raw/")
        assert not any(other["supersedes"] == document_id for other in BY_ID.values())
    record = BY_ID[CALENDAR_HELD_ID]  # a held document is a member too, and keeps its lineage
    assert record["supersedes"] == "academic-calendar-2026-0409" and record["local_path"].startswith("raw/")
    assert record["target_academic_year"] == 2026
    assert not any(other["supersedes"] == CALENDAR_HELD_ID for other in BY_ID.values())
    # The conduct rules are held for another reason: they have no academic year at all (null = not
    # applicable), so they may not borrow the stale code; the reason is written in the note.
    assert BY_ID[CONDUCT_ID]["target_academic_year"] is None and POLICY_REASONS[CONDUCT_ID] == "POLICY_HOLD"
    assert BY_ID[CONDUCT_ID]["supersedes"] is None and BY_ID[CONDUCT_ID]["local_path"].startswith("raw/")
    assert any(entry["document_id"] == CONDUCT_ID and entry.get("note") for entry in entries)
    # The dormitory guide (2026) is held: its right to be served publicly is unconfirmed and its penalty
    # table is flattened. It stays a member (manifest record and the raw TXT), like any held document.
    assert BY_ID[DORMITORY_ID]["target_academic_year"] == 2026 and POLICY_REASONS[DORMITORY_ID] == "POLICY_HOLD"
    assert BY_ID[DORMITORY_ID]["source_type"] == "TXT" and BY_ID[DORMITORY_ID]["local_path"].startswith("raw/")
    (note,) = [entry["note"] for entry in entries if entry["document_id"] == DORMITORY_ID]
    assert "서빙 권한" in note and "벌점" in note  # both reasons are written down
    for document_id in [*PILOT_IDS, *NEW_SERVED_IDS]:
        assert (document_id in POLICY_IDS) == (document_id in HELD_IDS)


def test_the_declaration_is_the_one_the_tool_writes_for_this_policy_file() -> None:
    exclusions = (SCHOOL / "index-exclusions.jsonl").read_bytes()
    declaration = (SCHOOL / "serving-policy.json").read_bytes()
    assert sha(exclusions) == EXCLUSIONS_SHA256 and sha(declaration) == DECLARATION_SHA256
    parsed = json.loads(declaration)
    assert list(parsed) == ["schema", "index_exclusions"]
    assert parsed["schema"] == 1 and type(parsed["schema"]) is int
    assert parsed["index_exclusions"] == {
        "file": "index-exclusions.jsonl", "sha256": EXCLUSIONS_SHA256, "entries": 9,
    }
    assert exclusions.count(b"\n") == 9  # the physical line count D's `entries` counts
    # Not edited by hand: these are exactly the bytes the generator produces.
    assert declaration == tool.declaration_bytes(EXCLUSIONS_SHA256, 9)


def test_the_resolver_applies_the_policy_with_the_committed_pin() -> None:
    resolution = resolve()
    assert resolution.outcome is PolicyOutcome.APPLY and resolution.pinned
    assert resolution.declaration_sha256 == DECLARATION_SHA256
    assert resolution.exclusions_sha256 == EXCLUSIONS_SHA256 and resolution.entries == 9
    assert [e.document_id for e in resolution.excluded] == POLICY_IDS
    assert {e.document_id: e.reason_code for e in resolution.excluded} == POLICY_REASONS
    unpinned = resolve(pin=None)
    assert unpinned.outcome is PolicyOutcome.APPLY and not unpinned.pinned


def test_served_sets_with_active_only_off_and_on() -> None:
    for active_only, expected in ((False, SERVED_ALL), (True, SERVED_ACTIVE)):
        resolution, selection = served(active_only)
        assert not selection.refused
        assert list(selection.served) == expected
        assert len(selection.served) == (9 if not active_only else 6)
        assert list(selection.policy_dropped) == POLICY_IN_MANIFEST_ORDER  # the policy removed all eight, in both modes
        assert resolution.excluded_ids == set(POLICY_IDS)
        # Excluded documents are never served, whichever mode, and not by the selection either.
        assert not set(selection.served) & set(POLICY_IDS)
    # The three superseded revisions and the seven excluded documents are different sets here.
    assert not set(SUPERSEDED_IDS) & set(POLICY_IDS)
    active_ids = list(select_active(RECORDS).active_ids)
    assert len(active_ids) == 15 and not set(active_ids) & set(SUPERSEDED_IDS)
    # ADR-011 §3.11: indexed = documents - |excluded ∪ superseded|.
    assert 18 - len(set(POLICY_IDS) | set(SUPERSEDED_IDS)) == len(SERVED_ACTIVE) == 6
    # Active-only off applies no selection at all: the older Pilot revisions are served.
    assert set(SUPERSEDED_IDS) <= set(SERVED_ALL) and not set(SUPERSEDED_IDS) & set(SERVED_ACTIVE)
    assert set(PILOT_IDS) - set(HELD_IDS) <= set(SERVED_ALL) and set(NEW_SERVED_IDS) <= set(SERVED_ACTIVE)


def test_the_held_calendar_is_never_served_and_its_predecessors_are_not_revived() -> None:
    latest = CALENDAR_HELD_ID
    for active_only in (False, True):
        _, selection = served(active_only)
        assert latest not in selection.served
    _, active = served(True)
    # Active-only on: nothing of the calendar chain is served (no revival of the three older revisions).
    assert not [i for i in active.served if i.startswith("academic-calendar-2026")]
    # DEPLOYMENT RISK (deploy checklist): with active-only OFF the three older, superseded revisions
    # are served although the latest is held. `corpus_check` reports READY in both modes, so the
    # operator must verify `DASK_CORPUS_ACTIVE_ONLY=true` and `served=6; superseded=3` by eye.
    _, everything = served(False)
    assert [i for i in everything.served if i.startswith("academic-calendar-2026")] == SUPERSEDED_IDS


def test_the_package_cannot_be_served_without_the_policy() -> None:
    assert verdicts(resolve(required=False, pin=None)) == {"P1"}  # ADR-011 truth table row 2


def tamper_copy(tmp_path: Path, *, files: dict[str, bytes | None]) -> Path:
    package = tmp_path / "school-v1"
    package.mkdir(parents=True)
    for name in ("manifest.jsonl", "index-exclusions.jsonl", "serving-policy.json"):
        shutil.copyfile(SCHOOL / name, package / name)
    for name, content in files.items():
        if content is None:
            (package / name).unlink()
        else:
            (package / name).write_bytes(content)
    return package


def refusal(package: Path, **settings) -> set[str]:
    return verdicts(resolve(package=package, records=records_of(package), **settings))


def test_a_changed_truncated_or_extended_policy_file_is_refused(tmp_path: Path) -> None:
    original = (SCHOOL / "index-exclusions.jsonl").read_bytes()
    assert refusal(tamper_copy(tmp_path / "control", files={})) == set()
    changed = original.replace("2025학년도 문서.".encode(), "2026학년도 문서.".encode(), 1)
    assert changed != original
    assert refusal(tamper_copy(tmp_path / "changed", files={"index-exclusions.jsonl": changed})) == {"P7"}
    lines = original.splitlines(keepends=True)
    assert refusal(tamper_copy(tmp_path / "short", files={"index-exclusions.jsonl": b"".join(lines[:-1])})) == {"P7", "P8"}
    extra = original + b'{"document_id": "curriculum-plan-2026", "reason_code": "POLICY_HOLD"}\n'
    assert refusal(tamper_copy(tmp_path / "extra", files={"index-exclusions.jsonl": extra})) == {"P7", "P8"}
    unknown = original + b'{"document_id": "no-such-document", "reason_code": "POLICY_HOLD"}\n'
    assert {"P7", "P8", "P6"} <= refusal(tamper_copy(tmp_path / "unknown", files={"index-exclusions.jsonl": unknown}))


def test_a_missing_declaration_or_policy_file_or_a_foreign_pin_is_refused(tmp_path: Path) -> None:
    assert refusal(tamper_copy(tmp_path / "no-d", files={"serving-policy.json": None})) == {"P3"}
    assert refusal(tamper_copy(tmp_path / "no-f", files={"index-exclusions.jsonl": None})) == {"P5"}
    assert refusal(tamper_copy(tmp_path / "pin", files={}), pin="0" * 64) == {"P9"}


def test_replacing_the_policy_and_declaration_together_is_caught_only_by_the_pin(tmp_path: Path) -> None:
    # An attacker or a stale transfer swaps both files for a consistent pair that
    # re-admits a 2025 document. D matches F, so only the operator's pin can object.
    original = (SCHOOL / "index-exclusions.jsonl").read_bytes()
    reduced = b"".join(original.splitlines(keepends=True)[1:])  # offcampus-study-2025 is no longer excluded
    declaration = tool.declaration_bytes(sha(reduced), len(reduced.splitlines()))
    package = tamper_copy(
        tmp_path, files={"index-exclusions.jsonl": reduced, "serving-policy.json": declaration}
    )
    assert refusal(package, pin=None) == set()  # unpinned, the consistent pair is accepted
    assert refusal(package) == {"P9"}  # pinned to the reviewed declaration, it is not


def test_pilot_evaluation_inputs_are_unchanged_and_carry_no_policy() -> None:
    assert sha((PILOT / "manifest.jsonl").read_bytes()) == m44.CORPUS_SHA256 == PILOT_MANIFEST_SHA256
    assert sha((ROOT / m44.GOLDEN).read_bytes()) == m44.GOLDEN_SHA256
    assert (PILOT / "corpus-scope.yaml").is_file()
    for name in ("serving-policy.json", "index-exclusions.jsonl"):  # ADR-011 §3.9: Pilot is never given D or F
        assert not (PILOT / name).exists()


def test_evaluation_scripts_do_not_know_school_v1_or_the_policy() -> None:
    runners = ("phase2_runner", "phase2_final_runner", "generation_baseline_runner", "retrieval_latency")
    for name in runners:
        text = (ROOT / "scripts" / f"{name}.py").read_text(encoding="utf-8")
        assert "load_corpus_package" in text
        assert not re.search(r"\bload_corpus\(|serving_policy|exclusions_required", text), name
    for path in sorted((ROOT / "scripts").rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if path.name == "c0_tokenizer_preflight.py":
            # The one sanctioned mention: the frozen-input guard declares school-v1 outside
            # the C0 scope (Stage 6-3A). That is not a use of the corpus, and it must be
            # exactly this pathspec, once.
            assert text.count(C0_SCOPE_EXCLUSION) == 1, path.name
            text = text.replace(C0_SCOPE_EXCLUSION, "")
        assert "school-v1" not in text, path.name  # ADR-010 §3.7


# ---------------------------------------------- the raw decision is itself tested


def test_a_missing_raw_directory_skips_with_the_restore_instruction_or_fails_when_strict(tmp_path: Path) -> None:
    empty = tmp_path / "package"
    (empty / "raw").mkdir(parents=True)
    state = raw_state(empty, RECORDS)
    assert state == "absent"
    action, reason = decide(state, strict=False)
    assert action == "skip" and "corpus_tools.py fetch" in reason and STRICT_ENV in reason
    assert decide(state, strict=True)[0] == "fail"
    with pytest.raises(pytest.skip.Exception):
        enforce(decide(state, strict=False))
    with pytest.raises(pytest.fail.Exception):
        enforce(decide(state, strict=True))


def test_a_partial_raw_directory_always_fails(tmp_path: Path) -> None:
    package = tmp_path / "package"
    first = package / RECORDS[0][1]["local_path"]
    first.parent.mkdir(parents=True)
    first.write_bytes(b"x")
    assert raw_state(package, RECORDS) == "partial"
    for strict in (False, True):
        assert decide("partial", strict)[0] == "fail"
    assert decide("complete", False) is None and decide("complete", True) is None


# ========================================================= 2. raw sources present


def test_the_package_passes_both_validators_and_the_pilot_raw_bytes_match(raw_package: Path) -> None:
    assert validate_corpus_package(raw_package) == []
    assert corpus_tools.validate(raw_package) == []
    for _, record in RECORDS[:7]:
        data = (raw_package / record["local_path"]).read_bytes()
        assert sha(data) == record["sha256"] and len(data) == record["size_bytes"]
        pilot_copy = PILOT / record["local_path"]
        if pilot_copy.is_file():  # pilot-v0.1/raw is a second, independent copy when it is there
            assert pilot_copy.read_bytes() == data


def test_a_post_body_snapshot_is_cited_by_its_post_title_and_an_attachment_by_its_name(raw_package: Path) -> None:
    loaded = load_corpus(
        SCHOOL_MANIFEST, active_only=False, exclusions_required=True,
        serving_policy_sha256=DECLARATION_SHA256,
    )
    for document in loaded.documents:
        record = BY_ID[document.document_id]
        if record["source_attachment_name"] is None:
            # No attachment exists, so no file name is invented: the official post title is the name.
            assert document.document_id == DORMITORY_ID and document.source_name == record["title"]
            assert not document.source_name.endswith(".txt")
        else:
            assert document.source_name == record["source_attachment_name"]


@pytest.mark.parametrize("active_only", [False, True])
def test_the_runtime_loader_serves_the_expected_set(raw_package: Path, active_only: bool) -> None:
    loaded = load_corpus(
        SCHOOL_MANIFEST, active_only=active_only, exclusions_required=True,
        serving_policy_sha256=DECLARATION_SHA256,
    )
    policy = loaded.serving_policy
    assert policy.outcome is PolicyOutcome.APPLY and policy.pinned and policy.entries == 9
    assert [d.document_id for d in loaded.documents] == MANIFEST_IDS and len(loaded.documents) == 18
    assert [d.document_id for d in loaded.served] == (SERVED_ACTIVE if active_only else SERVED_ALL)
    assert [d.document_id for d in loaded.policy_excluded] == POLICY_IN_MANIFEST_ORDER
    assert [d.document_id for d in loaded.policy_dropped] == POLICY_IN_MANIFEST_ORDER
    # Every excluded document's bytes were still read and verified (M10).
    assert all(document.content for document in loaded.policy_excluded)
    superseded = sorted(d.document_id for d in loaded.inactive)
    assert superseded == (SUPERSEDED_IDS if active_only else [])  # off: no selection is applied
    assert len(loaded.documents) - len(set(POLICY_IDS) | set(superseded)) == len(loaded.served)
    assert not {d.document_id for d in loaded.served} & set(POLICY_IDS)


class AcceptingParser:
    """Not a parser: accepts any document, and records which ones it was asked about."""

    supported_source_types = frozenset({"PDF", "HWP", "HWPX", "TXT"})

    def __init__(self) -> None:
        self.parsed: list[str] = []

    def parse(self, document) -> ParsedDocument:
        self.parsed.append(document.document_id)
        text = "가" * 900
        if document.source_type == "TXT":
            boundary = TextBoundary("section", 0, 0, 900, stream="text", paragraph_count=1)
        elif document.source_type == "HWP":
            boundary = TextBoundary("section", 0, 0, 900, stream="BodyText/Section0", paragraph_count=1)
        elif document.source_type == "HWPX":
            boundary = TextBoundary("section", 0, 0, 900, stream="Contents/section0.xml", paragraph_count=1)
        else:
            boundary = TextBoundary("page", 1, 0, 900)
        return ParsedDocument(document.document_id, document.source_type, text, (boundary,))


def tool_env(manifest: Path, active_only: bool, **overrides: str) -> dict[str, str]:
    return {
        "DASK_CORPUS_MANIFEST_PATH": str(manifest),
        "DASK_CORPUS_EXCLUSIONS_REQUIRED": "true",
        "DASK_CORPUS_SERVING_POLICY_SHA256": DECLARATION_SHA256,
        "DASK_CORPUS_ACTIVE_ONLY": "true" if active_only else "false",
        **overrides,
    }


LABEL = re.compile(r"^\[\w+\] (\S+) \(\w+\) (ACTIVE|INACTIVE|EXCLUDED)")


@pytest.mark.parametrize("active_only", [False, True])
def test_runtime_preflight_and_corpus_check_agree_on_the_real_package(
    raw_package: Path, monkeypatch, capsys, active_only: bool
) -> None:
    env = tool_env(SCHOOL_MANIFEST, active_only)
    loaded = load_corpus(
        SCHOOL_MANIFEST, active_only=active_only, exclusions_required=True,
        serving_policy_sha256=DECLARATION_SHA256,
    )
    expected_line = serving_policy_summary(loaded)
    assert expected_line is not None and "pin=matched" in expected_line

    # preflight: the same call with the same settings. Its other checks need the
    # production host and fail here; only the `corpus` check is read.
    corpus = next(c for c in preflight.run_preflight(env) if c.component == "corpus")
    assert corpus.passed and corpus.detail == expected_line

    scripted = AcceptingParser()
    monkeypatch.setattr(corpus_check_cli, "build_parser", lambda _settings: scripted)
    code = corpus_check_cli.main(["--manifest", str(SCHOOL_MANIFEST)], env)
    out = capsys.readouterr().out
    assert code == 0 and "CORPUS READY" in out
    assert [line for line in out.splitlines() if line.startswith("serving_policy=")] == [expected_line]
    labels = {m.group(1): m.group(2) for m in map(LABEL.match, out.splitlines()) if m}
    assert sorted(i for i, label in labels.items() if label == "EXCLUDED") == sorted(POLICY_IDS)
    assert sorted(i for i, label in labels.items() if label == "INACTIVE") == (
        SUPERSEDED_IDS if active_only else []
    )
    assert [i for i, label in labels.items() if label == "ACTIVE"] == (
        SERVED_ACTIVE if active_only else SERVED_ALL
    )
    # Excluded documents are not parsed; the superseded ones still are, as ADR-009 reports them.
    assert not set(scripted.parsed) & set(POLICY_IDS)
    assert sorted(scripted.parsed) == sorted(SERVED_ALL)
    counts = {"documents": 18, "excluded": 9, "active": 15 if active_only else 18,
              "superseded": 3 if active_only else 0, "served": 6 if active_only else 9}
    assert all(f"{key}={value}" in expected_line for key, value in counts.items())


def test_integrity_is_checked_for_excluded_documents_and_the_policy_cannot_be_swapped(
    raw_package: Path, tmp_path: Path, monkeypatch
) -> None:
    excluded_raw = "offcampus-study-2025"

    def flip_excluded_byte(package: Path) -> None:
        path = package / BY_ID[excluded_raw]["local_path"]
        data = bytearray(path.read_bytes())
        data[0] ^= 0xFF
        path.write_bytes(bytes(data))

    broken = clone(tmp_path / "raw", raw=True, mutate=flip_excluded_byte)
    scripted = AcceptingParser()
    report = check_corpus(
        broken / "manifest.jsonl", scripted, exclusions_required=True,
        serving_policy_sha256=DECLARATION_SHA256,
    )
    assert report.integrity_error and "SHA-256 mismatch" in report.integrity_error
    assert scripted.parsed == []
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_corpus(broken / "manifest.jsonl", active_only=False, exclusions_required=True,
                    serving_policy_sha256=DECLARATION_SHA256)

    def edit_policy(package: Path) -> None:
        path = package / "index-exclusions.jsonl"
        path.write_bytes(path.read_bytes().replace(b"STALE_ACADEMIC_YEAR", b"POLICY_HOLD", 1))

    edited = clone(tmp_path / "policy", raw=True, mutate=edit_policy)
    scripted = AcceptingParser()
    report = check_corpus(
        edited / "manifest.jsonl", scripted, exclusions_required=True,
        serving_policy_sha256=DECLARATION_SHA256,
    )
    assert report.policy_error and {v.verdict for v in report.policy_violations} == {"P7"}
    assert scripted.parsed == []  # nothing is parsed for a refused policy
    with pytest.raises(ServingPolicyError) as raised:
        load_corpus(edited / "manifest.jsonl", active_only=True, exclusions_required=True,
                    serving_policy_sha256=DECLARATION_SHA256)
    assert {v.verdict for v in raised.value.violations} == {"P7"}

    env = tool_env(edited / "manifest.jsonl", False)
    failed = next(c for c in preflight.run_preflight(env) if c.component == "corpus")
    assert not failed.passed and "P7" in failed.detail

    # The real package was not touched by any of the above.
    assert sha((SCHOOL / "index-exclusions.jsonl").read_bytes()) == EXCLUSIONS_SHA256
    assert sha((SCHOOL / "serving-policy.json").read_bytes()) == DECLARATION_SHA256


# ================================================================== 3. real parsers


def test_the_production_parsers_give_the_measured_chunk_counts(real_parsers: Path) -> None:
    parser = build_parser(Settings())  # production defaults: pdftotext on PATH, the application interpreter for HWP
    for active_only, served_chunks, inactive_chunks in ((False, 153, 0), (True, 96, 57)):  # 169/112 before the 19-chunk calendar was held (the 10-chunk dormitory guide is held too); +3 for the HWPX credit notice (M7-12)
        report = check_corpus(
            SCHOOL_MANIFEST, parser, active_only=active_only, exclusions_required=True,
            serving_policy_sha256=DECLARATION_SHA256,
        )
        assert report.passed and report.integrity_error is None and report.policy_error is None
        by_id = {check.document_id: check for check in report.documents}
        assert {i for i, c in by_id.items() if c.status == "EXCLUDED"} == set(POLICY_IDS)
        for document_id in POLICY_IDS:  # excluded documents are not parsed: 0 chunks, whatever they measure
            assert by_id[document_id].chunk_count == 0 and by_id[document_id].reason_code == POLICY_REASONS[document_id]
        parsed_chunks = {i: n for i, n in CHUNKS.items() if i not in HELD_IDS}
        assert {i: by_id[i].chunk_count for i in parsed_chunks} == parsed_chunks
        active = [c for c in report.documents if c.status == "ACTIVE"]
        inactive = [c for c in report.documents if c.status == "INACTIVE"]
        assert sum(c.chunk_count for c in active) == served_chunks
        assert sum(c.chunk_count for c in inactive) == inactive_chunks
        assert sum(CHUNKS[i] for i in PILOT_IDS) == 159  # the Pilot's frozen C0 count is unchanged


def parse_real(document_id: str):
    record = BY_ID[document_id]
    return build_parser(Settings()).parse(SourceDocument(
        document_id=document_id, source_type=record["source_type"], title=record["title"],
        source_name=Path(record["local_path"]).name, content=(SCHOOL / record["local_path"]).read_bytes(),
    ))


def test_the_policy_hold_is_not_a_parse_problem(real_parsers: Path) -> None:
    # ADR-011 §4.2: the policy does not verify a reason_code, and an excluded document is
    # never parsed by corpus_check. POLICY_HOLD says "currency unverified", not "unreadable":
    # the conduct rules parse and chunk page by page, so lifting the hold needs no parser work.
    parsed = parse_real(CONDUCT_ID)
    chunks = chunk_document(parsed)
    assert [b.identity for b in parsed.boundaries] == list(range(1, 38))
    assert len(chunks) == 71 and {c.boundary_identity for c in chunks} == set(range(1, 38))
    assert all(c.boundary_type == "page" for c in chunks)


# The nine chapters of the official post, in order, and the facts a student asks about.
DORMITORY_CHAPTERS = [
    "Ⅰ. 기숙사 시설 사용 안내", "Ⅱ. 외박 및 외출", "Ⅲ. 점호", "Ⅳ. 호실 정리정돈 및 청소 점검",
    "Ⅴ. 전자기기 사용 규정", "Ⅵ. 음식물 반입 규정 / 반입 금지 물품", "Ⅶ. 상점 및 봉사활동",
    "Ⅷ. 벌점 및 다벌점 교육", "Ⅸ. 기타",
]
DORMITORY_FACTS = [  # each was checked against the PDF print of the same official post
    "기숙사 입실 후 휴대폰 노트북 반납 시간(23:10) 전까지 사용할 수 있습니다(나온, 다온실 22:50까지)",
    "평일은 20:30~23:00, 06:40~07:40에 이용 가능하며",
    "주말 귀가 또는 기숙사 잔류 여부를 목요일 22시 전까지 신청합니다.",
    "토요일은 20:30, 일요일은 21:30까지 귀사해야 합니다.",
    "주말 외출시간은 토요일 12:30~20:00, 일요일 12:30~17:00입니다",
    "월요일~토요일 21:00", "일요일 22:00", "월요일~토요일 21:05", "일요일 22:05",
    "월요일~금요일 06:50", "월요일~금요일 06:55",
    "1학년 1~2반", "07:40", "2학년 1~2반", "07:50", "3학년 1~2반", "08:00",
    "휴대폰과 노트북은 23시 10분까지 헬스장 개인 보관함에 반납하며 아침점호 이후에 가져갈 수 있습니다.",
    "기숙사 내에서 노트북으로 게임을 한 경우", "경고 2단계", "20점 이상",
    "반성문(2000자) 작성, 기숙사 봉사활동 2회 이상",
    "급식이 없는 토요일 저녁만 음식 배달 가능하며, 가온실 또는 스터디 라운지에서 취식합니다.",
    "배달 허용 품목 : 햄버거, 샌드위치, 피자, 밥버거 - 음식쓰레기가 나오지 않게 취식",
    "외부에서 조리된 음식을 배달받거나 포장하여 반입한 경우",
]


def test_the_dormitory_txt_is_the_whole_official_post_and_is_preserved_beside_its_pdf(raw_package: Path) -> None:
    record = BY_ID[DORMITORY_ID]
    assert (record["source_type"], record["target_academic_year"], record["published_at"], record["supersedes"]) == (
        "TXT", 2026, "2026-03-09", None,
    )
    assert "boardID=54813&boardSeq=9660688" in record["source_url"]  # the official post, not guessed
    # A post-body snapshot is not an attachment record: the generated file name is not an attachment name.
    assert record["source_attachment_name"] is None
    text = (raw_package / record["local_path"]).read_bytes().decode("utf-8")
    positions = [text.index(chapter) for chapter in DORMITORY_CHAPTERS]
    assert positions == sorted(positions)  # all nine, in order
    for fact in DORMITORY_FACTS:
        assert fact in text, fact
    # The PDF print the TXT was checked against is preserved, and it is not a registered
    # raw source: the active file and the preserved one are never confused (M10).
    pdf = SCHOOL / "held/raw/9660688/2026학년도 우정관 생활 안내.pdf"
    if pdf.is_file():  # held/ is local-only, like raw/
        assert sha(pdf.read_bytes()) == "8e0195b94bbe4856c0e54b9db16d3d1f36993251cbadca31d0306b57005f5f72"
    assert not any(r["local_path"].endswith(".pdf") and "우정관" in r["local_path"] for r in BY_ID.values())


def test_the_dormitory_txt_parses_to_one_uncited_page_free_section(real_parsers: Path) -> None:
    parsed = parse_real(DORMITORY_ID)
    assert [(b.boundary_type, b.identity, b.stream) for b in parsed.boundaries] == [("section", 0, "text")]
    chunks = chunk_document(parsed)
    assert len(chunks) == CHUNKS[DORMITORY_ID] == 10
    assert {(c.source_type, c.boundary_type, c.stream) for c in chunks} == {("TXT", "section", "text")}
    assert "".join(c.content for c in chunks) == parsed.text  # C0: no overlap, nothing lost
    for fact in DORMITORY_FACTS:  # blank lines are dropped, so each fact is a run of whole lines
        assert fact in parsed.text, fact


# ===================================== the second-semester credit notice (M7-12, HWPX)

CREDIT_S2_TITLE = "2026학년도 2학기 학점이수 인정기준 및 최소 성취수준 보장 예방지도 안내"
CREDIT_S2_SHA256 = "38bde6ce02ff281fa15eee1e7a172a0164e0ac861631df02173e0e6caf4fcbb3"
CREDIT_S2_FACTS = [  # each was checked against the independent XML extraction and the rendered page
    "2026학년도 2학기 학점이수 인정기준 및 최소 성취수준 보장 예방지도 안내",
    "최소 192학점을 취득・누적해야 졸업 요건을 충족할 수 있습니다.",
    "공통과목 이수기준: 학업성취율 40% 이상 + 과목 출석률 2/3 이상(1학점당 16시수)",
    "1. 운영 기간: 2026년 10월~12월",
    "2. 운영 과목: 1·2학년 공통교과",
    "6. 동의서 제출 기한: 9월 21일까지 담임 선생님께 제출",
]


def test_the_credit_notice_is_registered_as_one_hwpx_member_and_served() -> None:
    record = BY_ID[CREDIT_S2_ID]
    assert list(record) == [  # the school-v1 field order, nothing added
        "document_id", "topic_slug", "title", "source_type", "source_url", "source_attachment_name",
        "published_at", "target_academic_year", "local_path", "sha256", "size_bytes", "supersedes",
    ]
    assert (record["topic_slug"], record["source_type"], record["title"]) == ("curriculum-plan", "HWPX", CREDIT_S2_TITLE)
    assert (record["published_at"], record["target_academic_year"], record["supersedes"]) == ("2026-09-15", 2026, None)
    assert (record["sha256"], record["size_bytes"]) == (CREDIT_S2_SHA256, 142834)
    assert "boardID=54794&boardSeq=9819587" in record["source_url"]  # the official post
    assert record["local_path"] == f"raw/9819587/{record['source_attachment_name']}"
    assert MANIFEST_IDS[-2:] == [CREDIT_S2_ID, TEXTBOOK_ID]  # appended after the earlier records, nothing reordered; the textbook list (M7-13) follows
    assert CREDIT_S2_ID not in POLICY_IDS  # it is served: no exclusion entry, so F and D (the pin) did not change
    # No 2025 document is chained to it: a 1st-semester notice would be a different document, never `supersedes`.
    assert not any(other["supersedes"] == CREDIT_S2_ID for other in BY_ID.values())
    # It shares topic `curriculum-plan` with older documents, all told apart by published_at (M7).
    family = {i: r["published_at"] for i, r in BY_ID.items() if r["topic_slug"] == "curriculum-plan"}
    assert len(set(family.values())) == len(family) == 4


def test_the_credit_notice_registration_keeps_the_held_original(raw_package: Path) -> None:
    record = BY_ID[CREDIT_S2_ID]
    registered = (raw_package / record["local_path"]).read_bytes()
    assert sha(registered) == CREDIT_S2_SHA256 and len(registered) == record["size_bytes"]
    held = SCHOOL / "held/raw/9819587" / record["source_attachment_name"]
    if held.is_file():  # held/ is local-only, like raw/; the registration COPIES, it never moves (archive A0)
        assert held.read_bytes() == registered
    # the official title is the heading of the notice itself
    parsed = parse_real(CREDIT_S2_ID)
    assert record["title"] in parsed.text


def test_the_credit_notice_parses_and_chunks_without_pyhwp(raw_package: Path) -> None:
    # HWPX is read by its own adapter (ADR-012); unlike the HWP documents it needs no pyhwp.
    parsed = parse_real(CREDIT_S2_ID)
    assert [(b.boundary_type, b.identity, b.stream) for b in parsed.boundaries] == [("section", 0, "Contents/section0.xml")]
    chunks = chunk_document(parsed)
    assert len(chunks) == CHUNKS[CREDIT_S2_ID] == 3
    assert {(c.source_type, c.boundary_type) for c in chunks} == {("HWPX", "section")}
    assert "".join(c.content for c in chunks) == parsed.text  # C0: no overlap, nothing lost
    for fact in CREDIT_S2_FACTS:
        assert fact in parsed.text, fact
    for fact in CREDIT_S2_FACTS[2:]:  # the figures a parent asks about are whole inside one chunk
        assert any(fact in chunk.content for chunk in chunks), fact


TEXTBOOK_SHA256 = "f04108594712de12a70358ba9f1d4c3826afb814c5446c28c31476ddea4666e8"


def test_the_textbook_list_is_registered_as_one_pdf_member_and_held_at_first() -> None:
    record = BY_ID[TEXTBOOK_ID]
    assert list(record) == [  # the school-v1 field order, nothing added
        "document_id", "topic_slug", "title", "source_type", "source_url", "source_attachment_name",
        "published_at", "target_academic_year", "local_path", "sha256", "size_bytes", "supersedes",
    ]
    assert (record["topic_slug"], record["source_type"]) == ("textbook-list", "PDF")
    assert (record["published_at"], record["target_academic_year"], record["supersedes"]) == ("2026-03-05", 2026, None)
    assert (record["sha256"], record["size_bytes"]) == (TEXTBOOK_SHA256, 71470)
    assert "boardID=54793&boardSeq=9655550" in record["source_url"]  # the official post
    assert record["local_path"] == f"raw/9655550/{record['source_attachment_name']}"
    # Held, not served: its own exclusion entry (an existing reason code, no new enum), so F, D and the
    # operator pin changed with this registration, unlike the M7-12 credit notice.
    assert POLICY_REASONS[TEXTBOOK_ID] == "POLICY_HOLD" and TEXTBOOK_ID not in SERVED_ALL
    assert not any(other["supersedes"] == TEXTBOOK_ID for other in BY_ID.values())
    assert [r for r in BY_ID.values() if r["topic_slug"] == "textbook-list"] == [record]  # a family of one
