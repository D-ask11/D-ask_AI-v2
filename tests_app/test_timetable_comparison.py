"""The comparison of NEIS's timetable with an official one (`dask.structured_lookup.timetable_comparison`).

Everything here is synthetic: the "official" timetable is a CSV written by the test from (or against) a snapshot the
real refresh made from invented rows. Nothing here is a real verification, and nothing here touches the network.

What is pinned: what the official file may say, and above all the difference between a day it says has **no lessons**
and a day it does not mention; how every kind of difference is classified; that an explanation is a proposal a named
approver and a stated count turn into an acceptance; that a record is made only from a clean comparison; and that a
record made this way lets the real service answer exactly the days that were verified while they hold.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
from pathlib import Path

import pytest

from dask.structured_lookup import (
    TIMETABLE,
    JsonSnapshotStore,
    TimetableLookup,
    cell_digest,
)
from dask.structured_lookup.timetable_comparison import (
    MAX_OFFICIAL_BYTES,
    ComparisonError,
    Explanation,
    build_entry,
    build_report,
    compare_official,
    merge_into_ledger,
    parse_explanations_csv,
    parse_official_csv,
    report_bytes,
    resolve_explanations,
    serialize_record,
)
from dask.structured_lookup.timetable_lookup import TimetableDayStatus
from dask.structured_lookup.timetable_verification import (
    MismatchKind,
    parse_verification_record,
)
from tests_app.neis_support import timetable_row
from tests_app.timetable_lookup_support import (
    LOOK,
    T0,
    make_store,
    timetable_rows,
    ymd,
)

D = dt.date
K = MismatchKind
APPROVERS = ["기술 담당", "데이터 담당"]
VERIFIED_ON = D(2026, 11, 10)
PROVIDED_ON = D(2026, 11, 9)


def csv_text(rows: list[tuple]) -> bytes:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["date", "grade", "class", "kind", "period", "subject"])
    for row in rows:
        writer.writerow(row)
    return out.getvalue().encode("utf-8")


def lesson(date: str, grade: int, name: str, period: int, subject: str) -> tuple:
    return (date, grade, name, "LESSON", period, subject)


def no_lesson(date: str, grade: int, name: str) -> tuple:
    return (date, grade, name, "NO_LESSON", "", "")


def official_like_neis(store: JsonSnapshotStore, grade: int, name: str, first: dt.date, last: dt.date) -> list[tuple]:
    """An official timetable that says exactly what NEIS holds for the class from `first` to `last`: lessons where
    NEIS has rows, an explicit NO_LESSON where it has none, and nothing where NEIS cannot answer."""
    rows: list[tuple] = []
    lookup = TimetableLookup(store, clock=lambda: LOOK)
    start = first
    while start <= last:
        stop = min(start + dt.timedelta(days=30), last)  # the lookup answers at most 31 days at a time
        for day in lookup.for_range(start, stop, grade, name).days:
            if day.status is TimetableDayStatus.OK:
                rows += [lesson(day.date.isoformat(), grade, name, e.period, e.subject) for e in day.entries]
            elif day.status is TimetableDayStatus.NO_DATA:
                rows.append(no_lesson(day.date.isoformat(), grade, name))
        start = stop + dt.timedelta(days=1)
    return rows


def compare(store: JsonSnapshotStore, rows: list[tuple], now: dt.datetime = LOOK):
    return compare_official(store, parse_official_csv(csv_text(rows)), now=now)


@pytest.fixture
def store(tmp_path: Path) -> JsonSnapshotStore:
    return make_store(tmp_path)  # classes 2-1, 2-2, 3-1; 11-04..12-05 (no Sundays); periods 1-3; window 11-04..12-16


# ================================================================== the official file


def test_an_official_file_is_read_as_lessons_and_explicit_no_lesson_days() -> None:
    raw = csv_text([
        lesson("2026-11-11", 2, "1", 2, "수학"), lesson("2026-11-11", 2, "1", 1, "국어"),
        no_lesson("2026-11-15", 2, "1"),
    ])
    official = parse_official_csv(raw)
    assert [(c.date.isoformat(), c.official) for c in official.cells] == [("2026-11-11", "LESSONS"), ("2026-11-15", "NO_LESSON")]
    assert official.cells[0].entries == ((1, "국어"), (2, "수학")) and official.cells[1].entries == ()
    assert official.rows == 3 and len(official.sha256) == 64


def test_a_day_the_file_does_not_mention_is_not_in_the_verification_at_all() -> None:
    """The distinction at the heart of it: silence is not 'no lessons'."""
    official = parse_official_csv(csv_text([lesson("2026-11-11", 2, "1", 1, "국어"), no_lesson("2026-11-15", 2, "1")]))
    covered = {c.date for c in official.cells}
    assert D(2026, 11, 12) not in covered and D(2026, 11, 14) not in covered
    assert [c.no_lesson for c in official.cells if c.date == D(2026, 11, 15)] == [True]


def test_text_is_kept_exactly_and_nothing_is_collapsed() -> None:
    official = parse_official_csv(csv_text([
        lesson("2026-11-11", 2, " 1 ", 1, " 국어 "),
        lesson("2026-11-11", 2, "1", 2, "선택 A"), lesson("2026-11-11", 2, "1", 2, "선택 B"),
        lesson("2026-11-11", 2, "1", 3, "체육"), lesson("2026-11-11", 2, "1", 3, "체육"),
    ]))
    (cell,) = official.cells
    assert cell.class_name == "1"  # the class is normalised the way the lookup does
    assert cell.entries == ((1, " 국어 "), (2, "선택 A"), (2, "선택 B"), (3, "체육"), (3, "체육"))  # duplicates stay


def test_a_bom_and_crlf_are_accepted() -> None:
    raw = "﻿date,grade,class,kind,period,subject\r\n2026-11-11,2,1,LESSON,1,국어\r\n".encode()
    assert len(parse_official_csv(raw).cells) == 1


BAD_FILES = {
    "empty": b"",
    "header only": csv_text([]),
    "wrong header": b"day,grade,class,kind,period,subject\n2026-11-11,2,1,LESSON,1,x\n",
    "header with a missing column": b"date,grade,class,period,subject\n2026-11-11,2,1,1,x\n",
    "not utf-8": b"\xff\xfe date",
    "a short row": b"date,grade,class,kind,period,subject\n2026-11-11,2,1,LESSON,1\n",
    "a date not iso": csv_text([lesson("2026/11/11", 2, "1", 1, "국어")]),
    "a date not real": csv_text([lesson("2026-02-30", 2, "1", 1, "국어")]),
    "a date compact": csv_text([lesson("20261111", 2, "1", 1, "국어")]),
    "grade 4": csv_text([lesson("2026-11-11", 4, "1", 1, "국어")]),
    "grade text": csv_text([lesson("2026-11-11", "둘", "1", 1, "국어")]),
    "class blank": csv_text([lesson("2026-11-11", 2, " ", 1, "국어")]),
    "kind unknown": csv_text([("2026-11-11", 2, "1", "HOLIDAY", "", "")]),
    "kind lower-case": csv_text([("2026-11-11", 2, "1", "lesson", 1, "국어")]),
    "period missing": csv_text([("2026-11-11", 2, "1", "LESSON", "", "국어")]),
    "period negative": csv_text([lesson("2026-11-11", 2, "1", -1, "국어")]),
    "period too large": csv_text([lesson("2026-11-11", 2, "1", 99, "국어")]),
    "subject blank": csv_text([lesson("2026-11-11", 2, "1", 1, "  ")]),
    "no lesson with a period": csv_text([("2026-11-11", 2, "1", "NO_LESSON", 1, "")]),
    "no lesson with a subject": csv_text([("2026-11-11", 2, "1", "NO_LESSON", "", "국어")]),
    "a day both without lessons and with": csv_text([no_lesson("2026-11-11", 2, "1"), lesson("2026-11-11", 2, "1", 1, "국어")]),
}


@pytest.mark.parametrize("label", sorted(BAD_FILES))
def test_an_official_file_that_breaks_a_rule_is_refused(label: str) -> None:
    with pytest.raises(ComparisonError):
        parse_official_csv(BAD_FILES[label])


def test_an_official_file_over_the_limit_is_refused() -> None:
    with pytest.raises(ComparisonError, match="larger"):
        parse_official_csv(b"x" * (MAX_OFFICIAL_BYTES + 1))


# ================================================================== the comparison


def test_a_timetable_that_says_what_neis_holds_matches_everywhere(store) -> None:
    rows = official_like_neis(store, 2, "1", D(2026, 11, 4), D(2026, 11, 15))
    comparison = compare(store, rows)
    assert comparison.mismatches == () and len(comparison.cells) == 12
    snapshot = store.load()
    assert (comparison.atpt_code, comparison.school_code) == (snapshot.atpt_code, snapshot.school_code)
    assert comparison.snapshot_content_sha256 == snapshot.content_sha256 and comparison.snapshot_created_at == snapshot.created_at
    one = next(c for c in comparison.cells if c.official.date == D(2026, 11, 11))
    assert one.neis_sha256 == cell_digest(2, "1", D(2026, 11, 11), [(1, "2-1 1111 P1"), (2, "2-1 1111 P2"), (3, "2-1 1111 P3")])


def test_only_the_days_the_official_file_covers_are_compared(store) -> None:
    comparison = compare(store, [lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1")])
    assert [c.official.date for c in comparison.cells] == [D(2026, 11, 11)]  # the other days of NEIS's snapshot are out of scope
    assert [m.kind for m in comparison.mismatches] == [K.ONLY_IN_NEIS, K.ONLY_IN_NEIS]  # periods 2 and 3, which it lacks


def test_an_explicit_no_lesson_day_matches_a_day_neis_has_no_rows_for(store) -> None:
    comparison = compare(store, [no_lesson("2026-11-08", 2, "1")])  # a Sunday: the snapshot has no rows
    assert comparison.mismatches == ()
    (cell,) = comparison.cells
    assert cell.neis_entries == () and cell.neis_sha256 == cell_digest(2, "1", D(2026, 11, 8), [])


def test_no_lesson_in_the_official_file_but_rows_in_neis_is_a_difference(store) -> None:
    (mismatch,) = compare(store, [no_lesson("2026-11-11", 2, "1")]).mismatches
    assert mismatch.kind is K.OFFICIAL_NO_LESSON and mismatch.period is None
    assert mismatch.official == () and mismatch.neis == ("2-1 1111 P1", "2-1 1111 P2", "2-1 1111 P3")


def test_lessons_in_the_official_file_but_no_rows_in_neis_is_one_difference_of_the_whole_day(store) -> None:
    mismatches = compare(store, [lesson("2026-11-08", 2, "1", 1, "국어"), lesson("2026-11-08", 2, "1", 2, "수학")]).mismatches
    assert [(m.kind, m.period, m.official, m.neis) for m in mismatches] == [(K.NEIS_NO_ROWS, None, ("국어", "수학"), ())]
    assert not K.NEIS_NO_ROWS.explainable and not K.OFFICIAL_NO_LESSON.explainable


def test_the_nature_of_a_day_cannot_be_explained_away(store) -> None:
    for rows in (
        [no_lesson("2026-11-11", 2, "1")],                        # the school says no lessons; NEIS has rows
        [lesson("2026-11-08", 2, "1", 1, "국어")],                # the school has lessons; NEIS has none
    ):
        comparison = compare(store, rows)
        with pytest.raises(ComparisonError, match="cannot be explained"):
            resolve(comparison, [explain(comparison.mismatches[0])], confirm=1)
        assert not resolve(comparison, []).passed


def test_every_kind_of_difference_is_named_for_its_period(store) -> None:
    rows = [
        lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1"),      # same
        lesson("2026-11-11", 2, "1", 2, "다른 과목"),          # SUBJECT_DIFFERENT
        lesson("2026-11-11", 2, "1", 4, "네 번째"),            # ONLY_IN_OFFICIAL (NEIS has 1-3)
        # period 3: NEIS has it, the official file does not -> ONLY_IN_NEIS
    ]
    found = {(m.kind, m.period): (m.official, m.neis) for m in compare(store, rows).mismatches}
    assert found == {
        (K.SUBJECT_DIFFERENT, 2): (("다른 과목",), ("2-1 1111 P2",)),
        (K.ONLY_IN_NEIS, 3): ((), ("2-1 1111 P3",)),
        (K.ONLY_IN_OFFICIAL, 4): (("네 번째",), ()),
    }


def test_the_number_of_records_in_a_period_is_part_of_the_comparison(tmp_path: Path) -> None:
    rows = timetable_rows(classes=((2, "1"),)) + [timetable_row(ymd(D(2026, 11, 11)), 2, "1", 2, "선택 B")]
    store = make_store(tmp_path, rows)
    one = [lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1"), lesson("2026-11-11", 2, "1", 2, "2-1 1111 P2"),
           lesson("2026-11-11", 2, "1", 3, "2-1 1111 P3")]
    (mismatch,) = compare(store, one).mismatches
    assert mismatch.kind is K.SUBJECT_DIFFERENT and mismatch.official == ("2-1 1111 P2",) and mismatch.neis == ("2-1 1111 P2", "선택 B")
    assert compare(store, [*one, lesson("2026-11-11", 2, "1", 2, "선택 B")]).mismatches == ()


def test_a_repeated_official_row_is_two_records_not_one(store) -> None:
    """NEIS removes exact duplicates when it fetches; an official file that lists a lesson twice says two, and the
    comparison keeps the count rather than reading it as one."""
    rows = official_like_neis(store, 2, "1", D(2026, 11, 11), D(2026, 11, 11)) + [lesson("2026-11-11", 2, "1", 2, "2-1 1111 P2")]
    (mismatch,) = compare(store, rows).mismatches
    assert mismatch.kind is K.SUBJECT_DIFFERENT and mismatch.period == 2
    assert mismatch.official == ("2-1 1111 P2", "2-1 1111 P2") and mismatch.neis == ("2-1 1111 P2",)


def test_the_id_of_a_difference_names_what_neis_holds_too(tmp_path: Path) -> None:
    """The same official value against two different NEIS values is two differences: an explanation written for one
    cannot cover the other."""
    official = [lesson("2026-11-11", 2, "1", 1, "공식 과목")]

    def only_period_one(neis_subject: str) -> str:
        store = make_store(tmp_path / neis_subject, timetable_rows(classes=((2, "1"),), subject=lambda g, c, d, p: neis_subject))
        return next(m for m in compare(store, official).mismatches if m.period == 1).mismatch_id

    assert only_period_one("NEIS 과목 하나") != only_period_one("NEIS 과목 둘")


def test_a_record_that_the_servers_parser_would_refuse_is_not_made(store) -> None:
    comparison, resolution = clean(store)
    entry = entry_from(comparison, resolution)
    entry["cells"] = [*entry["cells"], dict(entry["cells"][0])]  # a day twice: the server would refuse the file
    with pytest.raises(ComparisonError, match="would not be valid"):
        merge_into_ledger(entry, atpt_code="G10", school_code="7430310", existing=None, today=VERIFIED_ON)


def test_spelling_is_a_difference(store) -> None:
    (mismatch,) = compare(store, official_like_neis(store, 2, "1", D(2026, 11, 11), D(2026, 11, 11))[:2]
                          + [lesson("2026-11-11", 2, "1", 3, "2-1 1111 P3 ")]).mismatches
    assert mismatch.kind is K.SUBJECT_DIFFERENT  # a trailing space is not nothing


def test_a_day_neis_cannot_answer_for_is_a_difference_nobody_can_explain(store) -> None:
    rows = [lesson("2026-12-10", 2, "1", 1, "국어"), no_lesson("2026-11-02", 2, "1")]  # not registered yet; before the window
    mismatches = compare(store, rows).mismatches
    assert [m.kind for m in mismatches] == [K.NEIS_UNKNOWN, K.NEIS_UNKNOWN] and not any(m.kind.explainable for m in mismatches)
    assert all(c.neis_entries is None for c in compare(store, rows).cells)


def test_a_class_neis_does_not_have_is_a_difference_for_each_day(store) -> None:
    mismatches = compare(store, [lesson("2026-11-11", 2, "9", 1, "국어"), lesson("2026-11-12", 2, "9", 1, "국어")]).mismatches
    assert [m.kind for m in mismatches] == [K.CLASS_NOT_IN_NEIS, K.CLASS_NOT_IN_NEIS]


def test_a_class_is_read_as_the_service_reads_it(tmp_path: Path) -> None:
    """Snapshot has '01'; the question's '1' finds it (unique numeric match): the comparison sees the same rows."""
    store = make_store(tmp_path, timetable_rows(classes=((2, "01"),)))
    assert compare(store, [no_lesson("2026-11-11", 2, "1")]).mismatches[0].neis == ("2-01 1111 P1", "2-01 1111 P2", "2-01 1111 P3")


def test_a_long_stretch_is_compared_in_pieces(store) -> None:
    rows = official_like_neis(store, 2, "1", D(2026, 11, 4), D(2026, 12, 5))  # 32 days: more than one lookup answers at a time
    comparison = compare(store, rows)
    assert comparison.mismatches == () and len(comparison.cells) == 32
    assert {c.official.date for c in comparison.cells} == {D(2026, 11, 4) + dt.timedelta(days=n) for n in range(32)}


def test_a_snapshot_nobody_would_be_served_is_not_compared(tmp_path: Path, store) -> None:
    with pytest.raises(ComparisonError, match="cannot be served"):
        compare(store, [lesson("2026-11-11", 2, "1", 1, "국어")], now=T0 + dt.timedelta(hours=100))
    with pytest.raises(ComparisonError, match="no timetable snapshot"):
        compare_official(JsonSnapshotStore(tmp_path / "empty", TIMETABLE), parse_official_csv(csv_text([no_lesson("2026-11-11", 2, "1")])), now=LOOK)
    (tmp_path / "timetable.json").write_bytes(b"\xff\xfe")
    with pytest.raises(ComparisonError, match="corrupt"):
        compare_official(JsonSnapshotStore(tmp_path, TIMETABLE), parse_official_csv(csv_text([no_lesson("2026-11-11", 2, "1")])), now=LOOK)


def test_a_naive_clock_is_refused(store) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        compare_official(store, parse_official_csv(csv_text([no_lesson("2026-11-11", 2, "1")])), now=dt.datetime(2026, 11, 11))  # noqa: DTZ001


def test_a_mismatch_id_names_exactly_this_difference(store) -> None:
    def period_two(rows):
        return next(m for m in compare(store, rows).mismatches if m.period == 2)

    first = period_two([lesson("2026-11-11", 2, "1", 2, "다른 과목")])
    again = period_two([lesson("2026-11-11", 2, "1", 2, "다른 과목")])
    other_value = period_two([lesson("2026-11-11", 2, "1", 2, "또 다른 과목")])
    other_day = period_two([lesson("2026-11-12", 2, "1", 2, "다른 과목")])
    assert first.mismatch_id == again.mismatch_id and len(first.mismatch_id) == 64
    assert len({first.mismatch_id, other_value.mismatch_id, other_day.mismatch_id}) == 3


def test_the_comparison_is_deterministic_and_in_date_order(store) -> None:
    rows = official_like_neis(store, 3, "1", D(2026, 11, 9), D(2026, 11, 12)) + official_like_neis(store, 2, "1", D(2026, 11, 9), D(2026, 11, 12))
    one, two = compare(store, rows), compare(store, list(reversed(rows)))
    keys = [c.official.key for c in one.cells]
    assert keys == sorted(keys) and keys == [c.official.key for c in two.cells]
    first = build_report(one, resolve_explanations(one, [], approvers=APPROVERS, verified_on=VERIFIED_ON, confirm_explained=None))
    second = build_report(two, resolve_explanations(two, [], approvers=APPROVERS, verified_on=VERIFIED_ON, confirm_explained=None))
    first.pop("official_file"), second.pop("official_file")  # the file's own bytes differ with its row order
    assert report_bytes(first) == report_bytes(second)


# ================================================================== explanations


def difference(store, subject="다른 과목"):
    comparison = compare(store, [lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1"), lesson("2026-11-11", 2, "1", 2, subject),
                                 lesson("2026-11-11", 2, "1", 3, "2-1 1111 P3")])
    return comparison, comparison.mismatches[0]


def explain(mismatch, by="데이터 담당", on=VERIFIED_ON, reason="표기 차이") -> Explanation:
    return Explanation(mismatch.mismatch_id, reason, by, on)


def resolve(comparison, explanations, *, confirm=None, approvers=APPROVERS, verified_on=VERIFIED_ON):
    return resolve_explanations(comparison, explanations, approvers=approvers, verified_on=verified_on, confirm_explained=confirm)


def test_a_difference_nobody_explained_is_unexplained(store) -> None:
    comparison, mismatch = difference(store)
    resolution = resolve(comparison, [])
    assert resolution.unexplained == (mismatch,) and resolution.explained == () and not resolution.passed


def test_an_explanation_approved_by_an_approver_and_confirmed_by_count_is_accepted(store) -> None:
    comparison, mismatch = difference(store)
    resolution = resolve(comparison, [explain(mismatch)], confirm=1)
    assert resolution.passed and resolution.unexplained == () and resolution.explained[0][0] == mismatch


def test_the_file_alone_approves_nothing_the_reviewed_count_must_be_stated(store) -> None:
    comparison, mismatch = difference(store)
    for confirm in (None, 0, 2):
        with pytest.raises(ComparisonError, match="--confirm-explained 1"):
            resolve(comparison, [explain(mismatch)], confirm=confirm)


def test_an_explanation_for_a_difference_that_is_not_there_is_an_error_not_a_pass(store) -> None:
    comparison, mismatch = difference(store)
    stale = Explanation("0" * 64, "표기 차이", "데이터 담당", VERIFIED_ON)
    with pytest.raises(ComparisonError, match="does not exist now"):
        resolve(comparison, [explain(mismatch), stale], confirm=2)
    moved_on, _ = difference(store, subject="바뀐 과목")  # the data changed since the explanation was written
    with pytest.raises(ComparisonError, match="does not exist now"):
        resolve(moved_on, [explain(mismatch)], confirm=1)


def test_an_explanation_cannot_cover_a_difference_it_was_not_written_for(store) -> None:
    _comparison, mismatch = difference(store)
    second = compare(store, [lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1"), lesson("2026-11-11", 2, "1", 2, "다른 과목"),
                             lesson("2026-11-11", 2, "1", 3, "세 번째 다름")])
    unexplained = resolve(second, [explain(mismatch)], confirm=1).unexplained
    assert [m.period for m in unexplained] == [3]


def test_a_difference_is_not_explained_twice(store) -> None:
    comparison, mismatch = difference(store)
    with pytest.raises(ComparisonError, match="twice"):
        resolve(comparison, [explain(mismatch), explain(mismatch)], confirm=2)


def test_a_difference_neis_cannot_answer_for_cannot_be_explained(store) -> None:
    comparison = compare(store, [lesson("2026-12-10", 2, "1", 1, "국어")])
    with pytest.raises(ComparisonError, match="cannot be explained"):
        resolve(comparison, [explain(comparison.mismatches[0])], confirm=1)


def test_the_approver_must_be_an_approver_of_the_verification_and_not_after_it(store) -> None:
    comparison, mismatch = difference(store)
    with pytest.raises(ComparisonError, match="not an approver"):
        resolve(comparison, [explain(mismatch, by="다른 사람")], confirm=1)
    with pytest.raises(ComparisonError, match="after the verification"):
        resolve(comparison, [explain(mismatch, on=D(2026, 11, 11))], confirm=1)
    assert resolve(comparison, [explain(mismatch, by=" 데이터 담당 ")], confirm=1).passed  # names are compared as words


def test_an_explanations_file_is_read_with_its_rules() -> None:
    good = ("mismatch_id,reason,approved_by,approved_on\n" + "a" * 64 + ",표기 차이,데이터 담당,2026-11-10\n").encode()
    (item,) = parse_explanations_csv(good)
    assert item == Explanation("a" * 64, "표기 차이", "데이터 담당", D(2026, 11, 10))
    for bad in (
        b"", b"id,reason,approved_by,approved_on\n", b"\xff\xfe",
        ("mismatch_id,reason,approved_by,approved_on\n" + "A" * 64 + ",r,p,2026-11-10\n").encode(),
        ("mismatch_id,reason,approved_by,approved_on\n" + "a" * 64 + ", ,p,2026-11-10\n").encode(),
        ("mismatch_id,reason,approved_by,approved_on\n" + "a" * 64 + ",r, ,2026-11-10\n").encode(),
        ("mismatch_id,reason,approved_by,approved_on\n" + "a" * 64 + ",r,p,내일\n").encode(),
        ("mismatch_id,reason,approved_by,approved_on\n" + "a" * 64 + ",r,p\n").encode(),
    ):
        with pytest.raises(ComparisonError):
            parse_explanations_csv(bad)


# ================================================================== the record


def entry_from(comparison, resolution, **over):
    args = {
        "report": report_bytes(build_report(comparison, resolution)), "verified_on": VERIFIED_ON, "approvers": APPROVERS,
        "source_kind": "SCHOOL_SCREEN", "source_description": "학교가 준 주간 화면", "source_provided_by": "교무부",
        "source_provided_on": PROVIDED_ON,
    }
    args.update(over)
    return build_entry(comparison, resolution, **args)


WEEK = (D(2026, 11, 9), D(2026, 11, 15))


def clean(store, first=WEEK[0], last=WEEK[1]):
    comparison = compare(store, official_like_neis(store, 2, "1", first, last))
    return comparison, resolve(comparison, [])


def test_a_clean_comparison_makes_a_verification_the_server_accepts(store) -> None:
    comparison, resolution = clean(store)
    entry = entry_from(comparison, resolution)
    document = merge_into_ledger(entry, atpt_code=comparison.atpt_code, school_code=comparison.school_code, existing=None, today=VERIFIED_ON)
    record = parse_verification_record(json.loads(serialize_record(document)))
    (made,) = record.entries
    assert len(made.cells) == 7 and made.approvers == tuple(APPROVERS) and made.explained == ()
    assert made.source_file_sha256 == comparison.official.sha256
    assert made.snapshot_content_sha256 == comparison.snapshot_content_sha256
    assert [c.official for c in made.cells].count("NO_LESSON") == 1  # the Sunday


def test_the_report_hash_in_the_record_is_the_hash_of_the_report_that_was_written(store) -> None:
    import hashlib

    comparison, resolution = clean(store)
    report = report_bytes(build_report(comparison, resolution))
    assert entry_from(comparison, resolution, report=report)["comparison"]["report_sha256"] == hashlib.sha256(report).hexdigest()


def test_no_record_is_made_while_a_difference_is_unexplained(store) -> None:
    comparison, _mismatch = difference(store)
    with pytest.raises(ComparisonError, match="not explained"):
        entry_from(comparison, resolve(comparison, []))


def test_no_record_is_made_from_a_day_neis_cannot_answer_for(store) -> None:
    unknown = compare(store, [lesson("2026-12-10", 2, "1", 1, "국어")])
    with pytest.raises(ComparisonError, match="not explained"):
        entry_from(unknown, resolve(unknown, []))


def test_a_record_needs_two_different_approvers(store) -> None:
    comparison, resolution = clean(store)
    for approvers in ([], ["한 사람"], ["한 사람", " 한 사람 "]):
        with pytest.raises(ComparisonError, match="approvers"):
            entry_from(comparison, resolution, approvers=approvers)


def test_an_explained_difference_is_recorded_with_who_approved_it_and_its_day_holds_neis_content(store) -> None:
    comparison, mismatch = difference(store)
    resolution = resolve(comparison, [explain(mismatch)], confirm=1)
    entry = entry_from(comparison, resolution)
    (explained,) = entry["comparison"]["explained_mismatches"]
    assert explained["mismatch_id"] == mismatch.mismatch_id and explained["approved_by"] == "데이터 담당"
    assert (explained["kind"], explained["period"], explained["reason"]) == ("SUBJECT_DIFFERENT", 2, "표기 차이")
    (cell,) = entry["cells"]
    assert cell["entries_sha256"] == cell_digest(2, "1", D(2026, 11, 11), [(1, "2-1 1111 P1"), (2, "2-1 1111 P2"), (3, "2-1 1111 P3")])  # NEIS's, not the official's
    document = merge_into_ledger(entry, atpt_code="G10", school_code="7430310", existing=None, today=VERIFIED_ON)
    assert parse_verification_record(json.loads(serialize_record(document))).entries[0].explained[0].mismatch_id == mismatch.mismatch_id


def test_the_report_names_every_difference_and_who_accepted_it(store) -> None:
    comparison, mismatch = difference(store)
    report = build_report(comparison, resolve(comparison, [explain(mismatch)], confirm=1))
    assert report["summary"] == {"cells": 1, "matched": 0, "explained": 1, "unexplained": 0, "passed": True}
    (listed,) = report["mismatches"]
    assert listed["status"] == "EXPLAINED" and listed["explanation"]["approved_by"] == "데이터 담당"
    assert report["cells"][0]["status"] == "EXPLAINED"
    assert "generated" not in json.dumps(report) and report_bytes(report) == report_bytes(report)


def test_the_ledger_grows_by_one_and_drops_what_has_expired(store) -> None:
    comparison, resolution = clean(store)
    entry = entry_from(comparison, resolution)
    first = merge_into_ledger(entry, atpt_code="G10", school_code="7430310", existing=None, today=VERIFIED_ON)
    existing = parse_verification_record(json.loads(serialize_record(first)))
    later = dict(entry, verification_id="v-20261201-bbbbbbbb", verified_on="2026-12-01")
    later["official_source"] = dict(entry["official_source"], provided_on="2026-12-01")
    grown = merge_into_ledger(later, atpt_code="G10", school_code="7430310", existing=existing, today=D(2026, 12, 1))
    assert [v["verification_id"] for v in grown["verifications"]] == [entry["verification_id"], "v-20261201-bbbbbbbb"]
    pruned = merge_into_ledger(later, atpt_code="G10", school_code="7430310", existing=existing, today=D(2027, 2, 8))
    assert [v["verification_id"] for v in pruned["verifications"]] == ["v-20261201-bbbbbbbb"]  # 90 days after 11-10
    kept = merge_into_ledger(later, atpt_code="G10", school_code="7430310", existing=existing, today=D(2027, 2, 8), keep_expired=True)
    assert len(kept["verifications"]) == 2


def test_a_ledger_refuses_a_repeated_id_and_another_school(store) -> None:
    comparison, resolution = clean(store)
    entry = entry_from(comparison, resolution)
    first = merge_into_ledger(entry, atpt_code="G10", school_code="7430310", existing=None, today=VERIFIED_ON)
    existing = parse_verification_record(json.loads(serialize_record(first)))
    with pytest.raises(ComparisonError, match="already has"):
        merge_into_ledger(entry, atpt_code="G10", school_code="7430310", existing=existing, today=VERIFIED_ON)
    with pytest.raises(ComparisonError, match="another school"):
        merge_into_ledger(dict(entry, verification_id="v-20261110-zzzzzzzz"), atpt_code="G10", school_code="0000000", existing=existing, today=VERIFIED_ON)


def test_the_serialisation_is_deterministic() -> None:
    document = {"b": [1, 2], "a": "가"}
    assert serialize_record(document) == serialize_record(dict(reversed(list(document.items()))))
    assert "가" in serialize_record(document)


# ================================================================== a record made this way, against the real service


def test_a_record_made_by_the_tool_opens_exactly_the_verified_days_and_closes_a_day_that_changed(tmp_path: Path) -> None:
    """Requirements 3 and 4 together. The snapshot is collected again with one day's subject changed: its whole-file
    hash changes, the days that were not touched are served as before, and only the changed day is closed."""
    from dask.application.structured_timetable_lookup import (
        DATA_CHANGED_GUIDANCE,
        DATE_NOT_VERIFIED_GUIDANCE,
        StructuredTimetableLookupService,
    )
    from dask.structured_lookup import VerificationGate, VerificationRecordFile
    from tests_app.structured_timetable_support import NOW, ORGANIZATION, write_record

    store = make_store(tmp_path)
    comparison, resolution = clean(store, D(2026, 11, 9), D(2026, 11, 15))  # the week of 11-09 for class 2-1 only
    document = merge_into_ledger(entry_from(comparison, resolution), atpt_code=comparison.atpt_code,
                                 school_code=comparison.school_code, existing=None, today=VERIFIED_ON)
    path = write_record(tmp_path, document)
    gate = VerificationGate(VerificationRecordFile(path), clock=lambda: NOW)
    service = StructuredTimetableLookupService(TimetableLookup(store, clock=lambda: NOW), organization=ORGANIZATION, gate=gate, clock=lambda: NOW)

    served = service.answer("2학년 1반 오늘 시간표")  # 11-11, verified
    assert served.result.structured is not None and served.result.structured.status == "OK"
    assert service.answer("2학년 1반 내일 시간표").result.structured is not None
    assert service.answer("2학년 1반 이번 주 시간표").result.structured is not None  # all seven days are in the scope
    assert service.answer("2학년 1반 11월 17일 시간표").content == DATE_NOT_VERIFIED_GUIDANCE  # next week: never compared
    assert service.answer("2학년 2반 오늘 시간표").result.structured is None  # another class: never compared

    before = store.load().content_sha256
    rows = timetable_rows(subject=lambda g, c, day, p: "바뀐 과목" if (g, c, day, p) == (2, "1", D(2026, 11, 12), 2) else f"{g}-{c} {day:%m%d} P{p}")
    make_store(tmp_path, rows, now=T0 + dt.timedelta(hours=1))  # a refresh: same lineage, other content
    assert store.load().content_sha256 != before

    assert service.answer("2학년 1반 오늘 시간표").result.structured is not None  # 11-11 did not change: still served
    changed_answer = service.answer("2학년 1반 내일 시간표")  # 11-12 did
    assert changed_answer.content == DATA_CHANGED_GUIDANCE and changed_answer.result.structured is None
    assert service.answer("2학년 1반 이번 주 시간표").content == DATA_CHANGED_GUIDANCE  # one closed day closes the week


def test_a_day_with_an_explained_difference_is_served_from_what_neis_holds_and_gated_on_that(tmp_path: Path) -> None:
    """The digest in the record is of the rows the service reads, so an explained day is served as NEIS has it (not
    as the official file has it), and it closes the moment NEIS changes it."""
    from dask.application.structured_timetable_lookup import (
        DATA_CHANGED_GUIDANCE,
        StructuredTimetableLookupService,
    )
    from dask.structured_lookup import VerificationGate, VerificationRecordFile
    from tests_app.structured_timetable_support import NOW, ORGANIZATION, write_record

    rows = timetable_rows(classes=((2, "1"),)) + [timetable_row(ymd(D(2026, 11, 11)), 2, "1", 2, "선택 B")]  # two records in period 2
    store = make_store(tmp_path, rows)
    official_rows = [lesson("2026-11-11", 2, "1", 1, "2-1 1111 P1"), lesson("2026-11-11", 2, "1", 2, "공식 표기 2교시"),
                     lesson("2026-11-11", 2, "1", 3, "2-1 1111 P3")]
    comparison = compare(store, official_rows)
    (mismatch,) = comparison.mismatches
    assert mismatch.kind is K.SUBJECT_DIFFERENT and mismatch.neis == ("2-1 1111 P2", "선택 B")
    resolution = resolve(comparison, [explain(mismatch)], confirm=1)
    document = merge_into_ledger(entry_from(comparison, resolution), atpt_code=comparison.atpt_code,
                                 school_code=comparison.school_code, existing=None, today=VERIFIED_ON)
    gate = VerificationGate(VerificationRecordFile(write_record(tmp_path, document)), clock=lambda: NOW)
    service = StructuredTimetableLookupService(TimetableLookup(store, clock=lambda: NOW), organization=ORGANIZATION, gate=gate, clock=lambda: NOW)

    answer = service.answer("2학년 1반 2026-11-11 시간표")
    assert answer.result.structured is not None
    assert "2교시: 2-1 1111 P2 / 선택 B" in answer.content and "공식 표기" not in answer.content  # NEIS's rows, both records
    changed_rows = timetable_rows(classes=((2, "1"),), subject=lambda g, c, d, p: "바뀜" if (d, p) == (D(2026, 11, 11), 3) else f"{g}-{c} {d:%m%d} P{p}")
    make_store(tmp_path, changed_rows + [timetable_row(ymd(D(2026, 11, 11)), 2, "1", 2, "선택 B")], now=T0 + dt.timedelta(hours=1))
    assert service.answer("2학년 1반 2026-11-11 시간표").content == DATA_CHANGED_GUIDANCE
