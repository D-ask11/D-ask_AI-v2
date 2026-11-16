"""NEIS schedule ↔ official calendar PDF reference: match / missing / only / conflict."""

from __future__ import annotations

import ast
import datetime as dt
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from dask.structured_lookup import (
    Finding,
    FindingStatus,
    OfficialCalendar,
    ScheduleRecord,
    reconcile,
)
from dask.structured_lookup.schedule_reconciliation import NAME_ALIASES, normalize_name

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "src/dask/structured_lookup/data/official_calendar_2026_0618.json"
PDF = ROOT / "evaluation/corpus/school-v1/raw/2026학년도 연간 학사일정(2026.06.18).pdf"


def D(text: str) -> dt.date:
    return dt.date.fromisoformat(text)


def neis(date: str, name: str, day_type: str = "해당없음") -> ScheduleRecord:
    return ScheduleRecord(date=D(date), event_name=name, academic_year=2026, day_type=day_type)


def official(tmp_path, *entries: dict) -> OfficialCalendar:
    path = tmp_path / "official.json"
    path.write_text(
        json.dumps({"document_id": "doc", "sha256": "0" * 64, "entries": list(entries)}),
        encoding="utf-8",
    )
    return OfficialCalendar.load(path)


def by_date(report, date: str) -> list[Finding]:
    return [f for f in report.findings if f.date == D(date)]


def statuses(report, date: str) -> list[FindingStatus]:
    return [f.status for f in by_date(report, date)]


# -- classification ----------------------------------------------------------


def test_the_same_event_on_the_same_date_matches_and_is_servable(tmp_path) -> None:
    ref = official(tmp_path, {"name": "신입생 원서접수", "dates": ["2026-10-19..2026-10-22"]})
    report = reconcile([neis(f"2026-10-{d}", "신입생 원서접수") for d in (19, 20, 21, 22)], ref)
    assert report.counts == {"MATCH": 4} and len(report.servable) == 4
    assert not report.needs_confirmation


def test_names_differing_only_in_spacing_punctuation_or_semester_prefix_match(tmp_path) -> None:
    ref = official(
        tmp_path,
        {"name": "3.1절", "dates": ["2026-03-01"]},
        {"name": "[의무귀가]", "dates": ["2026-03-06"]},
        {"name": "2학기 중간고사", "dates": ["2026-10-15"]},
        {"name": "교내해커톤 대회", "dates": ["2026-07-13"]},
    )
    report = reconcile(
        [
            neis("2026-03-01", "3·1절"),
            neis("2026-03-06", "의무귀가"),
            neis("2026-10-15", "중간고사"),
            neis("2026-07-13", "교내해커톤대회"),
        ],
        ref,
    )
    assert report.counts == {"MATCH": 4}


def test_a_registered_alias_matches_but_keeps_both_names(tmp_path) -> None:
    ref = official(tmp_path, {"name": "지방선거일", "dates": ["2026-06-03"]})
    (finding,) = reconcile([neis("2026-06-03", "전국지방선거", "공휴일")], ref).findings
    assert finding.status is FindingStatus.ALIAS_MATCH and finding.servable
    assert finding.official_names == ("지방선거일",) and finding.neis_names == ("전국지방선거",)


def test_an_event_only_in_the_pdf_is_not_servable(tmp_path) -> None:
    ref = official(tmp_path, {"name": "제1차 입학설명회", "dates": ["2026-05-09"]})
    (finding,) = reconcile([], ref).findings
    assert finding.status is FindingStatus.PDF_ONLY and not finding.servable


def test_an_event_only_in_neis_is_not_servable(tmp_path) -> None:
    ref = official(tmp_path, {"name": "청죽제", "dates": ["2026-07-10"]})
    report = reconcile([neis("2026-07-10", "청죽제"), neis("2026-12-03", "소프트웨어대전참관")], ref)
    assert statuses(report, "2026-12-03") == [FindingStatus.NEIS_ONLY]
    assert [f.servable for f in report.findings] == [True, False]


def test_different_names_on_one_date_conflict_and_nothing_is_picked(tmp_path) -> None:
    ref = official(tmp_path, {"name": "학교설명회", "dates": ["2026-03-18"]})
    (finding,) = reconcile([neis("2026-03-18", "학교교육과정설명회")], ref).findings
    assert finding.status is FindingStatus.CONFLICT and not finding.servable
    assert finding.official_names == ("학교설명회",) and finding.neis_names == ("학교교육과정설명회",)


def test_a_range_that_ends_early_is_a_boundary_conflict_across_a_weekend(tmp_path) -> None:
    ref = official(tmp_path, {"name": "신입생 전공 멘토링", "dates": ["2026-03-10..2026-03-19"]})
    report = reconcile([neis("2026-03-10", "신입생 전공 멘토링")], ref)
    assert statuses(report, "2026-03-10") == [FindingStatus.MATCH]
    assert {f.status for f in report.findings if f.date > D("2026-03-10")} == {FindingStatus.CONFLICT}
    assert len(report.needs_confirmation) == 9


def test_a_vacation_start_that_differs_is_a_conflict_and_weekends_are_not_compared(tmp_path) -> None:
    ref = official(
        tmp_path,
        {"name": "여름방학", "dates": ["2026-07-24..2026-07-27"], "kind": "vacation", "weekdays_only": True},
        {"name": "광복절", "dates": ["2026-08-15"], "kind": "holiday"},
    )
    rows = [
        neis(f"2026-07-{d}", "여름방학", "휴업일") for d in (20, 21, 22, 23, 24, 25, 26, 27)
    ] + [neis("2026-08-15", "광복절", "공휴일")]
    report = reconcile(rows, ref)
    assert [f.date.day for f in report.findings if f.status is FindingStatus.CONFLICT] == [20, 21, 22, 23]
    assert report.ignored["NEIS 방학 행(주말·공휴일)"] == 2  # Sat 25th, Sun 26th
    assert statuses(report, "2026-07-24") == [FindingStatus.MATCH]


def test_a_recurring_event_missing_on_one_date_is_not_a_boundary(tmp_path) -> None:
    """의무귀가 recurs every other Friday; a gap is a missing item, not a range boundary."""
    ref = official(tmp_path, {"name": "의무귀가", "dates": ["2026-03-06", "2026-03-20"]})
    report = reconcile([neis("2026-03-06", "의무귀가")], ref)
    assert statuses(report, "2026-03-20") == [FindingStatus.PDF_ONLY]


def test_neis_saturday_filler_rows_are_ignored_not_reported(tmp_path) -> None:
    ref = official(tmp_path, {"name": "청죽제", "dates": ["2026-07-10"]})
    report = reconcile([neis("2026-07-10", "청죽제"), neis("2026-07-11", "토요휴업일", "휴업일")], ref)
    assert report.counts == {"MATCH": 1} and report.ignored == {"NEIS 토요휴업일 행": 1}


def test_the_report_serialises_and_lists_what_needs_confirmation(tmp_path) -> None:
    ref = official(tmp_path, {"name": "제1차 입학설명회", "dates": ["2026-05-09"]})
    report = reconcile([], ref)
    assert json.loads(json.dumps(report.to_dict()))["counts"] == {"PDF_ONLY": 1}
    assert "제1차 입학설명회" in report.to_markdown() and "doc" in report.to_markdown()


def test_normalization_and_aliases_are_stable() -> None:
    assert normalize_name(" 3·1절 ") == normalize_name("3.1절") == "31절"
    assert normalize_name("<TOPCIT>") == normalize_name("TOPCIT")
    assert normalize_name("1학기 기말고사") == "기말고사"
    # not aliased on purpose: equating these would be an inference
    flat = {normalize_name(n) for pair in NAME_ALIASES for n in pair}
    assert normalize_name("학교교육과정설명회") not in flat and normalize_name("재량휴업일") not in flat


# -- the shipped reference ---------------------------------------------------


def test_the_shipped_reference_names_its_source_and_expands() -> None:
    data = json.loads(REFERENCE.read_text(encoding="utf-8"))
    assert data["document_id"] == "academic-calendar-2026-0618"
    assert data["sha256"] == "33dd1be25309158613cd58a63e25a6c9fc36b0fef2a86a2620649a27d0df213f"
    items = OfficialCalendar.load().items
    summer = [i.date for i in items if i.name == "여름방학"]
    assert summer[0] == D("2026-07-24") and summer[-1] == D("2026-08-14")
    assert all(d.weekday() < 5 for d in summer) and len(summer) == 16
    assert D("2026-10-19") in {i.date for i in items if i.name == "신입생 원서접수"}


@pytest.mark.skipif(
    not PDF.exists() or shutil.which("pdftotext") is None,
    reason="raw/ is git-ignored; needs the local PDF and pdftotext",
)
def test_every_reference_event_name_appears_in_the_pdf_text() -> None:
    """A guard against transcription typos. It checks names only, not dates."""
    assert __import__("hashlib").sha256(PDF.read_bytes()).hexdigest() == json.loads(
        REFERENCE.read_text(encoding="utf-8")
    )["sha256"]
    text = subprocess.run(
        ["pdftotext", "-raw", str(PDF), "-"], capture_output=True, text=True, check=True
    ).stdout
    squashed = "".join(c for c in text.lower() if c.isalnum())
    missing = sorted(
        {
            e["name"]
            for e in json.loads(REFERENCE.read_text(encoding="utf-8"))["entries"]
            if "".join(c for c in e["name"].lower() if c.isalnum()) not in squashed
        }
    )
    assert missing == []


def test_the_findings_of_2026_10_19_are_reproduced_from_neis_rows() -> None:
    """The cases found on 2026-10-19, against the shipped reference (rows copied from NEIS)."""
    rows = [
        *[neis(f"2026-10-{d}", "신입생 원서접수") for d in (19, 20, 21, 22)],  # agrees
        neis("2026-12-03", "소프트웨어대전참관"),  # NEIS only
        neis("2026-05-27", "연합아이디어톤"),  # NEIS only
        neis("2026-05-09", "토요휴업일", "휴업일"),  # 제1차 입학설명회 missing
        *[neis(f"2026-07-{d}", "여름방학", "휴업일") for d in (20, 21, 22, 23, 24)],
        neis("2026-07-23", "의무귀가"),
    ]
    report = reconcile(rows)
    assert statuses(report, "2026-10-21") == [FindingStatus.MATCH]
    assert statuses(report, "2026-12-03") == [FindingStatus.NEIS_ONLY]
    assert statuses(report, "2026-05-27") == [FindingStatus.NEIS_ONLY]
    assert statuses(report, "2026-05-09") == [FindingStatus.PDF_ONLY]
    vacation = {f.date.day: f.status for f in report.findings if "여름방학" in f.neis_names}
    assert vacation[20] is vacation[21] is vacation[22] is FindingStatus.CONFLICT
    assert vacation[24] is FindingStatus.MATCH
    july_23 = by_date(report, "2026-07-23")
    assert {f.status for f in july_23} == {FindingStatus.CONFLICT}
    assert any("기숙사 퇴소" in f.official_names for f in july_23)


# -- the package stays an isolated internal capability -----------------------


def _imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_structured_lookup_depends_on_no_other_dask_module() -> None:
    for path in (ROOT / "src/dask/structured_lookup").glob("*.py"):
        foreign = {m for m in _imports(path) if m.startswith("dask.") and not m.startswith("dask.structured_lookup")}
        assert foreign == set(), f"{path.name} imports {foreign}"


# R3: the structured meal and schedule paths are wired. Only these modules may import
# `dask.structured_lookup`; the rest of the service (retrieval, generation, API, conversation,
# persistence …) stays unaware of it.
_MAY_IMPORT_STRUCTURED_LOOKUP = {
    "application/meal_router.py",       # the MealType enum
    "application/structured_meal.py",   # the lookup and its result types
    "application/structured_schedule.py",  # the schedule lookup and ScheduleRecord
    "application/structured_timetable_lookup.py",  # the timetable lookup, its result types and the verification gate
    "composition_root/wiring.py",       # builds the service from settings
}


def test_only_the_structured_meal_path_and_its_wiring_import_structured_lookup() -> None:
    importers = {
        path.relative_to(ROOT / "src/dask").as_posix()
        for path in (ROOT / "src/dask").rglob("*.py")
        if "structured_lookup" not in path.parts
        and any(m.startswith("dask.structured_lookup") for m in _imports(path))
    }
    assert importers == _MAY_IMPORT_STRUCTURED_LOOKUP
