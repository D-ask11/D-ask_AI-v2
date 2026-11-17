"""The verification record (schema 2) and its gate (`dask.structured_lookup.timetable_verification`).

The record is the thing that stands between a flag and a published timetable, and since schema 2 it speaks of *days*:
what is pinned is how a day's content is hashed, which verification decides a day when several hold it, how a day is
judged against what NEIS holds now, and how the file is re-read when it is replaced.
"""

from __future__ import annotations

import datetime as dt
import json
import threading
from pathlib import Path

import pytest

from dask.structured_lookup import (
    GateReason,
    VerificationGate,
    VerificationRecordError,
    VerificationRecordFile,
    cell_digest,
)
from dask.structured_lookup import load_verification_record as load
from dask.structured_lookup.timetable_verification import (
    KST,
    MAX_ENTRIES,
    MAX_VERIFICATION_AGE_DAYS,
    MIN_APPROVERS,
    RECORD_MAX_BYTES,
    MismatchKind,
    parse_verification_record,
    record_problem,
    select_cell,
    usable_entries,
)
from tests_app.structured_timetable_support import (
    ENTRY_ID,
    changed,
    entry_data,
    replace_record,
    verification_data,
    write_record,
)

D = dt.date
TODAY = D(2026, 11, 11)


DAY = D(2026, 11, 11)


def digest(entries, grade=2, name="1", date=DAY) -> str:
    return cell_digest(grade, name, date, entries)


def cell(entries, *, grade=2, name="1", date=DAY, official=None) -> dict:
    return {
        "grade": grade, "class_name": name, "date": date.isoformat(),
        "official": official or ("LESSONS" if entries else "NO_LESSON"),
        "entries_sha256": digest(entries, grade, name, date),
    }


def entry(identifier: str, verified_on: str, cells: list[dict], **over) -> dict:
    data = entry_data(None, verification_id=identifier, verified_on=verified_on, cells=cells, **over)
    data["official_source"]["provided_on"] = verified_on  # the official file cannot come after its verification
    return data


def ledger(*entries: dict) -> dict:
    return verification_data(None, *entries)


BASE = verification_data(None)


def parse(data):
    return parse_verification_record(data)


# ================================================================== the digest


def test_the_digest_is_the_sha256_of_this_exact_text_and_is_pinned() -> None:
    """Written out by hand, so the serialisation cannot drift together with the code that produces it."""
    import hashlib

    text = '{"class_name":"1","date":"2026-11-11","entries":[[1,"국어"],[2,"수학"]],"grade":2,"v":1}'
    assert digest([(2, "수학"), (1, "국어")]) == hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert digest([(2, "수학"), (1, "국어")]) == "e6982efb35bbba3320aec1e59ff31e574fc311f9882440891af403e3fa307a4a"
    assert digest([]) == "4e679e19a2c293019c0ccdd1692cfa0fa305e6519e2b7fb3d2135f429f8747ff"


def test_the_digest_does_not_depend_on_the_order_the_pairs_come_in() -> None:
    assert digest([(2, "수학"), (1, "국어")]) == digest([(1, "국어"), (2, "수학")])
    assert digest([(1, "B"), (1, "A")]) == digest([(1, "A"), (1, "B")])


def test_two_records_of_one_period_stay_two() -> None:
    assert digest([(2, "선택 A"), (2, "선택 B")]) != digest([(2, "선택 A")])
    assert digest([(2, "선택 A"), (2, "선택 A")]) != digest([(2, "선택 A")])  # a repeated pair is not collapsed
    assert digest([(2, "선택 A"), (2, "선택 B")]) != digest([(2, "선택 A / 선택 B")])


def test_every_served_value_changes_the_digest() -> None:
    base = [(1, "국어"), (2, "수학")]
    for other in ([(1, "국어"), (2, "영어")], [(1, "국어"), (3, "수학")], [(1, "국어")], [(1, "국어"), (2, "수학"), (3, "음악")], []):
        assert digest(other) != digest(base)


def test_the_digest_is_bound_to_the_grade_class_and_date() -> None:
    entries = [(1, "국어")]
    assert digest(entries, grade=3) != digest(entries)
    assert digest(entries, name="2") != digest(entries)
    assert digest(entries, date=D(2026, 11, 12)) != digest(entries)
    assert digest([]) != digest([], date=D(2026, 11, 12))  # an empty day is a day too


def test_the_class_is_normalised_but_the_subject_is_not() -> None:
    assert digest([(1, "국어")], name=" 1 ") == digest([(1, "국어")], name="1")
    assert digest([(1, "국어 ")]) != digest([(1, "국어")])  # whitespace in a subject is a difference
    assert digest([(1, "[보강]국어")]) != digest([(1, "국어")])
    assert digest([(1, "가")]) != digest([(1, "가")])  # NFD is not NFC: nothing is normalised


def test_the_empty_day_has_a_digest_of_its_own() -> None:
    assert len(digest([])) == 64


# ================================================================== a valid record


def test_a_ledger_is_accepted_and_read_back() -> None:
    record = parse(BASE)
    assert (record.atpt_code, record.school_code) == ("G10", "7430310")
    (first,) = record.entries
    assert first.verification_id == ENTRY_ID and first.verified_on == D(2026, 11, 10)
    assert first.approvers == ("기술 담당", "데이터 담당")
    assert len(first.cells) == 3 and first.cells[0].official == "NO_LESSON"
    assert first.source_file_sha256 == "c" * 64 and first.snapshot_content_sha256 == "b" * 64


def test_class_names_are_normalised_like_the_lookup_does() -> None:
    record = parse(changed(BASE, "verifications.0.cells.0.class_name", " 1 "))
    assert record.entries[0].cells[0].class_name == "1"


def test_a_verification_with_explained_differences_is_accepted_when_each_is_approved_by_an_approver() -> None:
    explained = {
        "mismatch_id": "d" * 64, "kind": "SUBJECT_DIFFERENT", "grade": 2, "class_name": "1", "date": "2026-11-11",
        "period": 3, "reason": "표기 차이", "approved_by": "데이터 담당", "approved_on": "2026-11-10",
    }
    data = changed(BASE, "verifications.0.comparison.explained_mismatches", [explained])
    assert parse(data).entries[0].explained[0].approved_by == "데이터 담당"


# ================================================================== nothing else opens the gate


@pytest.mark.parametrize("junk", [None, "approved", "true", 1, True, [], {}, [BASE], "2026-11-10"])
def test_anything_that_is_not_a_complete_record_is_refused(junk) -> None:
    with pytest.raises(VerificationRecordError):
        parse(junk)


@pytest.mark.parametrize("key", sorted(BASE))
def test_a_record_with_a_missing_top_level_field_is_refused(key: str) -> None:
    with pytest.raises(VerificationRecordError, match="exactly the keys"):
        parse(changed(BASE, key, ...))


@pytest.mark.parametrize("key", sorted(BASE["verifications"][0]))
def test_a_verification_with_a_missing_field_is_refused(key: str) -> None:
    with pytest.raises(VerificationRecordError, match="exactly the keys"):
        parse(changed(BASE, f"verifications.0.{key}", ...))


def test_a_record_with_an_unknown_field_is_refused_at_every_level() -> None:
    for path in (
        "extra", "school.extra", "verifications.0.extra", "verifications.0.official_source.extra",
        "verifications.0.comparison.extra", "verifications.0.snapshot.extra", "verifications.0.cells.0.extra",
    ):
        with pytest.raises(VerificationRecordError, match="exactly the keys"):
            parse(changed(BASE, path, 1))


def test_a_schema_version_one_record_is_refused_with_its_reason() -> None:
    v1 = {"schema_version": 1, "result": "PASS"}
    with pytest.raises(VerificationRecordError, match="schema_version"):
        parse(v1 | {"school": {}, "verifications": []})
    with pytest.raises(VerificationRecordError, match="schema_version"):
        parse(changed(BASE, "schema_version", True))


P = "verifications.0."
EXPLAINED = {
    "mismatch_id": "d" * 64, "kind": "SUBJECT_DIFFERENT", "grade": 2, "class_name": "1", "date": "2026-11-11",
    "period": 3, "reason": "표기 차이", "approved_by": "데이터 담당", "approved_on": "2026-11-10",
}
FIELD_RULES = {
    "id too short": (P + "verification_id", "v-1"),
    "id with a space": (P + "verification_id", "v 20261110 aaaa"),
    "id not text": (P + "verification_id", 12345678),
    "result FAIL": (P + "result", "FAIL"),
    "result lower-case": (P + "result", "pass"),
    "verified_on not a date": (P + "verified_on", "2026-02-30"),
    "verified_on compact": (P + "verified_on", "20261110"),
    "approvers not a list": (P + "approvers", "a,b"),
    "approvers one": (P + "approvers", ["한 사람"]),
    "approvers the same person twice": (P + "approvers", ["한 사람", " 한 사람 "]),
    "approver blank": (P + "approvers", ["한 사람", " "]),
    "approvers too many": (P + "approvers", [f"p{i}" for i in range(21)]),
    "source kind blank": (P + "official_source.kind", " "),
    "source provided_by too long": (P + "official_source.provided_by", "가" * 201),
    "source provided after verification": (P + "official_source.provided_on", "2026-11-11"),
    "source file hash short": (P + "official_source.file_sha256", "abc"),
    "source file hash upper-case": (P + "official_source.file_sha256", "C" * 64),
    "no cells": (P + "cells", []),
    "cells not a list": (P + "cells", {}),
    "cell grade 4": (P + "cells.0.grade", 4),
    "cell grade bool": (P + "cells.0.grade", True),
    "cell grade string": (P + "cells.0.grade", "2"),
    "cell class blank": (P + "cells.0.class_name", " "),
    "cell date not a date": (P + "cells.0.date", "내일"),
    "cell official unknown": (P + "cells.0.official", "HOLIDAY"),
    "cell official lower-case": (P + "cells.0.official", "no_lesson"),
    "cell digest short": (P + "cells.0.entries_sha256", "abc"),
    "a no-lesson day with the digest of a day with lessons": (P + "cells.0.entries_sha256", digest([(1, "국어")], date=DAY)),
    "a day with lessons carrying the digest of an empty day": (P + "cells.0.official", "LESSONS"),
    "cell digest upper-case": (P + "cells.0.entries_sha256", "A" * 64),
    "cells_compared differs from the cells": (P + "comparison.cells_compared", 99),
    "cells_compared bool": (P + "comparison.cells_compared", True),
    "an unexplained difference": (P + "comparison.unexplained_mismatches", 1),
    "unexplained count missing value": (P + "comparison.unexplained_mismatches", None),
    "unexplained count false": (P + "comparison.unexplained_mismatches", False),
    "explained not a list": (P + "comparison.explained_mismatches", 2),
    "report hash short": (P + "comparison.report_sha256", "abc"),
    "snapshot created_at naive": (P + "snapshot.created_at", "2026-11-11T06:00:00"),
    "snapshot created_at not a time": (P + "snapshot.created_at", "yesterday"),
    "snapshot content hash short": (P + "snapshot.content_sha256", "abc"),
    "school blank": ("school.atpt_code", ""),
    "no verifications": ("verifications", []),
    "verifications not a list": ("verifications", {}),
}


@pytest.mark.parametrize("label", sorted(FIELD_RULES))
def test_a_record_that_breaks_a_rule_is_refused(label: str) -> None:
    path, value = FIELD_RULES[label]
    with pytest.raises(VerificationRecordError):
        parse(changed(BASE, path, value))


EXPLAINED_RULES = {
    "kind unknown": ("kind", "FIXED"),
    "kind NEIS cannot answer": ("kind", "NEIS_UNKNOWN"),
    "kind class not in NEIS": ("kind", "CLASS_NOT_IN_NEIS"),
    "kind official no lesson but NEIS has rows": ("kind", "OFFICIAL_NO_LESSON"),
    "kind official lessons but NEIS has none": ("kind", "NEIS_NO_ROWS"),
    "approver not among the approvers": ("approved_by", "다른 사람"),
    "approver blank": ("approved_by", " "),
    "approved after the verification": ("approved_on", "2026-11-11"),
    "approved before the official source": ("approved_on", "2026-11-08"),
    "reason blank": ("reason", " "),
    "reason too long": ("reason", "가" * 201),
    "period negative": ("period", -1),
    "id short": ("mismatch_id", "abc"),
    "day not in the verification": ("date", "2026-11-12"),
}


@pytest.mark.parametrize("label", sorted(EXPLAINED_RULES))
def test_an_explained_difference_that_breaks_a_rule_is_refused(label: str) -> None:
    field, value = EXPLAINED_RULES[label]
    explained = dict(EXPLAINED, **{field: value})
    with pytest.raises(VerificationRecordError):
        parse(changed(BASE, P + "comparison.explained_mismatches", [explained]))


def test_the_same_difference_is_not_explained_twice() -> None:
    with pytest.raises(VerificationRecordError, match="repeat"):
        parse(changed(BASE, P + "comparison.explained_mismatches", [EXPLAINED, EXPLAINED]))


def test_a_cell_is_not_repeated_in_a_verification() -> None:
    cells = BASE["verifications"][0]["cells"]
    with pytest.raises(VerificationRecordError, match="repeat"):
        parse(changed(BASE, P + "cells", [cells[0], cells[0]]))


def test_a_verification_id_is_not_repeated_in_a_ledger() -> None:
    second = entry(ENTRY_ID, "2026-11-10", [cell([(1, "국어")])])
    with pytest.raises(VerificationRecordError, match="repeat"):
        parse(ledger(BASE["verifications"][0], second))


def test_a_ledger_is_bounded() -> None:
    entries = [entry(f"v-20261110-{i:08d}", "2026-11-10", [cell([(1, "국어")])]) for i in range(MAX_ENTRIES + 1)]
    with pytest.raises(VerificationRecordError, match="verifications"):
        parse(ledger(*entries))
    assert parse(ledger(*entries[:MAX_ENTRIES]))


def test_the_minimum_of_approvers_is_the_one_the_design_names() -> None:
    assert MIN_APPROVERS == 2


def test_mismatch_kinds_that_nobody_can_explain() -> None:
    """The nature of the day itself: NEIS cannot answer, has no such class, has rows on a day the school says has
    none, or none on a day the school says has lessons."""
    assert sorted(k.value for k in MismatchKind if not k.explainable) == [
        "CLASS_NOT_IN_NEIS", "NEIS_NO_ROWS", "NEIS_UNKNOWN", "OFFICIAL_NO_LESSON",
    ]


def test_an_error_names_the_field_and_never_a_value_from_the_file() -> None:
    secret = "비밀-값-12345"
    with pytest.raises(VerificationRecordError) as caught:
        parse(changed(BASE, P + "official_source.kind", secret * 100))  # too long: refused
    assert secret not in str(caught.value) and "official_source.kind" in str(caught.value)


# ================================================================== the shelf life of a verification


def test_a_verification_expires_at_exactly_the_limit_and_not_a_day_before() -> None:
    (only,) = parse(BASE).entries
    assert MAX_VERIFICATION_AGE_DAYS == 90
    assert only.problem(only.verified_on) is None
    assert only.problem(only.verified_on + dt.timedelta(days=MAX_VERIFICATION_AGE_DAYS - 1)) is None
    assert only.problem(only.verified_on + dt.timedelta(days=MAX_VERIFICATION_AGE_DAYS)) is GateReason.EXPIRED
    assert only.problem(only.verified_on - dt.timedelta(days=1)) is GateReason.DATED_IN_THE_FUTURE


def test_a_record_is_unusable_only_when_no_verification_is_usable() -> None:
    old = entry("v-20260101-aaaaaaaa", "2026-01-01", [cell([(1, "국어")])])
    new = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "국어")])])
    future = entry("v-20261201-cccccccc", "2026-12-01", [cell([(1, "국어")])])
    assert record_problem(parse(ledger(old, new)), TODAY) is None
    assert [e.verification_id for e in usable_entries(parse(ledger(old, new, future)), TODAY)] == ["v-20261110-bbbbbbbb"]
    assert record_problem(parse(ledger(old)), TODAY) is GateReason.EXPIRED
    assert record_problem(parse(ledger(future)), TODAY) is GateReason.DATED_IN_THE_FUTURE
    assert record_problem(parse(ledger(old, future)), TODAY) is GateReason.EXPIRED  # renewing is the way out


# ================================================================== which verification decides a day


A_DIGEST, B_DIGEST = digest([(1, "국어")]), digest([(1, "수학")])


def pick(*entries: dict, today: dt.date = TODAY):
    return select_cell(parse(ledger(*entries)), today, 2, "1", DAY)


def test_a_day_no_verification_holds_is_not_selected() -> None:
    selection = pick(entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")], date=D(2026, 11, 12))]))
    assert selection.entries_sha256 is None and not selection.conflict


def test_the_newest_verification_of_a_day_decides() -> None:
    older = entry("v-20261105-aaaaaaaa", "2026-11-05", [cell([(1, "국어")])])
    newer = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")])])
    for order in ((older, newer), (newer, older)):
        selection = pick(*order)
        assert selection.entries_sha256 == B_DIGEST and selection.verification_id == "v-20261110-bbbbbbbb"


def test_a_newer_verification_supersedes_an_older_one_even_when_the_older_agrees_with_the_data_now() -> None:
    """Newest wins, not best fit: a later comparison is the person's last word on the day."""
    older = entry("v-20261105-aaaaaaaa", "2026-11-05", [cell([(1, "국어")])])
    newer = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")])])
    assert pick(older, newer).entries_sha256 != A_DIGEST


def test_verifications_of_the_same_day_that_agree_are_not_a_conflict() -> None:
    one = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])])
    two = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "국어")])])
    selection = pick(two, one)
    assert selection.entries_sha256 == A_DIGEST and not selection.conflict
    assert selection.verification_id == "v-20261110-aaaaaaaa"  # the lowest id, so the choice is stable


def test_verifications_of_the_same_day_that_disagree_are_a_conflict_and_nothing_is_chosen() -> None:
    one = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])])
    two = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")])])
    selection = pick(one, two)
    assert selection.conflict and selection.entries_sha256 is None


def test_a_conflict_among_older_verifications_does_not_matter_when_a_newer_one_decides() -> None:
    one = entry("v-20261101-aaaaaaaa", "2026-11-01", [cell([(1, "국어")])])
    two = entry("v-20261101-bbbbbbbb", "2026-11-01", [cell([(1, "수학")])])
    newest = entry("v-20261110-cccccccc", "2026-11-10", [cell([(1, "영어")])])
    selection = pick(one, two, newest)
    assert not selection.conflict and selection.entries_sha256 == digest([(1, "영어")])


def test_an_expired_newer_verification_is_not_in_the_running_but_an_older_one_cannot_be_newer_than_it() -> None:
    """Expiry is by `verified_on`, so the newest verification expires last: an older one is never usable when a
    newer one is not."""
    old = entry("v-20260901-aaaaaaaa", "2026-09-01", [cell([(1, "국어")])])
    newer = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")])])
    later = D(2027, 2, 8)  # 90 days after the newer one, long after the older
    assert pick(old, newer, today=later).entries_sha256 is None


def test_a_verification_dated_after_today_is_ignored_for_the_day() -> None:
    now = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])])
    ahead = entry("v-20261201-bbbbbbbb", "2026-12-01", [cell([(1, "수학")])])
    assert pick(now, ahead).entries_sha256 == A_DIGEST


def test_the_class_name_is_normalised_when_a_day_is_looked_up() -> None:
    held = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])])
    assert select_cell(parse(ledger(held)), TODAY, 2, " 1 ", DAY).entries_sha256 == A_DIGEST
    assert select_cell(parse(ledger(held)), TODAY, 3, "1", DAY).entries_sha256 is None
    assert select_cell(parse(ledger(held)), TODAY, 2, "01", DAY).entries_sha256 is None  # another spelling, another class


# ================================================================== the gate, one request


def kst(day: dt.date, hour: int = 12) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, tzinfo=KST)


def gate_over(tmp_path: Path, data, now: dt.datetime | None = None) -> VerificationGate:
    path = write_record(tmp_path, data)
    return VerificationGate(VerificationRecordFile(path), clock=lambda: now or kst(TODAY))


def day(status: str, entries=(), date=DAY):
    return (date, status, tuple(entries))


HELD = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어"), (2, "수학")]), cell([], date=D(2026, 11, 14))])


def test_before_the_lookup_a_class_the_ledger_names_is_open_and_another_is_not(tmp_path: Path) -> None:
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert view.before_lookup(2, "1") is None and view.before_lookup(2, " 1 ") is None
    for grade, name in ((2, "2"), (3, "1"), (1, "1"), (2, "01")):
        assert view.before_lookup(grade, name) is GateReason.CLASS_NOT_VERIFIED


def test_before_the_lookup_an_expired_or_future_ledger_is_closed_whatever_the_class(tmp_path: Path) -> None:
    late = gate_over(tmp_path, ledger(HELD), kst(D(2027, 2, 8))).view()
    assert late.before_lookup(2, "1") is GateReason.EXPIRED and late.before_lookup(9, "9") is GateReason.EXPIRED
    early = gate_over(tmp_path, ledger(HELD), kst(D(2026, 11, 9))).view()
    assert early.before_lookup(2, "1") is GateReason.DATED_IN_THE_FUTURE


def test_the_day_is_the_day_in_seoul(tmp_path: Path) -> None:
    """2027-02-07 23:30 UTC is already 2027-02-08 in Seoul: the 90th day."""
    gate = gate_over(tmp_path, ledger(HELD), dt.datetime(2027, 2, 7, 23, 30, tzinfo=dt.UTC))
    assert gate.view().before_lookup(2, "1") is GateReason.EXPIRED


def test_a_naive_clock_is_refused(tmp_path: Path) -> None:
    gate = VerificationGate(VerificationRecordFile(write_record(tmp_path, ledger(HELD))), clock=lambda: dt.datetime(2026, 11, 11))  # noqa: DTZ001
    with pytest.raises(ValueError, match="timezone-aware"):
        gate.view()


SAME = [(1, "국어"), (2, "수학")]
OFF = D(2026, 11, 14)  # verified in HELD as a day the school says has no lessons
STATUSES = ("OK", "NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW")


def judge(view, days, first=DAY, last=None, grade=2, name="1"):
    return view.after_lookup(grade, name, first, last or first, days)


def test_a_missing_or_broken_file_is_a_closed_gate_not_an_error(tmp_path: Path) -> None:
    gate = VerificationGate(VerificationRecordFile(tmp_path / "nothing.json"), clock=lambda: kst(TODAY))
    view = gate.view()
    assert view.record is None
    assert view.before_lookup(2, "1") is GateReason.RECORD_UNUSABLE
    assert judge(view, [day("OK", [(1, "국어")])]) is GateReason.RECORD_UNUSABLE


def test_a_day_verified_as_lessons_is_answered_only_while_neis_holds_those_lessons(tmp_path: Path) -> None:
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert judge(view, [day("OK", SAME)]) is None
    assert judge(view, [day("OK", reversed(SAME))]) is None  # the order NEIS gives them in is not the content
    for changed_rows in ([(1, "국어"), (2, "영어")], [(1, "국어")], [*SAME, (3, "음악")], [*SAME, (2, "수학")]):
        assert judge(view, [day("OK", changed_rows)]) is GateReason.DATA_CHANGED, changed_rows  # subject, period gone/added, repeated


@pytest.mark.parametrize("status", ["NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW"])
def test_a_day_verified_as_lessons_is_closed_when_neis_no_longer_holds_rows_for_it(tmp_path: Path, status: str) -> None:
    """The rows gone, the day no longer registered, or the window moved past it: what was verified cannot be shown."""
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert judge(view, [day(status)]) is GateReason.DATA_CHANGED


@pytest.mark.parametrize("status", ["NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW"])
def test_the_status_is_judged_as_well_as_the_digest(tmp_path: Path, status: str) -> None:
    """Rows that hash as verified do not make a day answerable if the lookup did not call it an OK day."""
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert judge(view, [day(status, SAME)]) is GateReason.DATA_CHANGED
    assert judge(view, [day("OK", ())], first=OFF) is GateReason.DATA_CHANGED  # a no-lesson day is NO_DATA, not an OK day without rows


def test_a_day_verified_as_no_lesson_is_answered_only_while_neis_holds_no_rows_for_a_day_it_answers_for(tmp_path: Path) -> None:
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert judge(view, [day("NO_DATA", date=OFF)], first=OFF) is None
    assert judge(view, [day("OK", [(1, "국어")], date=OFF)], first=OFF) is GateReason.DATA_CHANGED  # a row appeared
    assert judge(view, [day("NOT_YET_PUBLISHED", date=OFF)], first=OFF) is GateReason.DATA_CHANGED  # NEIS cannot say it any more
    assert judge(view, [day("OUT_OF_WINDOW", date=OFF)], first=OFF) is GateReason.DATA_CHANGED


@pytest.mark.parametrize("status", STATUSES)
def test_a_day_nobody_verified_is_closed_whatever_neis_holds_for_it(tmp_path: Path, status: str) -> None:
    """Rows or none, inside the window or outside it: not covered is never answered as 'nothing there'."""
    view = gate_over(tmp_path, ledger(HELD)).view()
    other = D(2026, 11, 20)
    rows = [(1, "국어")] if status == "OK" else []
    assert judge(view, [day(status, rows, date=other)], first=other) is GateReason.DATE_NOT_VERIFIED


def test_a_day_the_official_file_marked_no_lesson_is_not_the_same_as_a_day_it_did_not_mention(tmp_path: Path) -> None:
    view = gate_over(tmp_path, ledger(HELD)).view()
    mentioned_as_empty, never_mentioned = OFF, D(2026, 11, 15)  # both Sundays-like days: NEIS has no rows for either
    assert judge(view, [day("NO_DATA", date=mentioned_as_empty)], first=mentioned_as_empty) is None
    assert judge(view, [day("NO_DATA", date=never_mentioned)], first=never_mentioned) is GateReason.DATE_NOT_VERIFIED


def test_a_day_the_lookup_did_not_answer_for_is_judged_as_a_day_neis_cannot_state(tmp_path: Path) -> None:
    """The class is not in the snapshot: there are no days at all."""
    view = gate_over(tmp_path, ledger(HELD)).view()
    assert judge(view, []) is GateReason.DATA_CHANGED  # a verified day whose class is gone
    assert judge(view, [], first=OFF) is GateReason.DATA_CHANGED  # a verified no-lesson day whose class is gone: nothing to state
    assert judge(view, [], first=D(2026, 11, 20)) is GateReason.DATE_NOT_VERIFIED


def test_every_day_of_the_range_is_judged_and_one_closed_day_closes_the_request(tmp_path: Path) -> None:
    held = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell(SAME, date=D(2026, 11, d)) for d in (11, 12, 13)])
    view = gate_over(tmp_path, ledger(held)).view()
    week = [day("OK", SAME, date=D(2026, 11, d)) for d in (11, 12, 13)]
    assert judge(view, week, first=D(2026, 11, 11), last=D(2026, 11, 13)) is None
    assert judge(view, week, first=D(2026, 11, 11), last=D(2026, 11, 14)) is GateReason.DATE_NOT_VERIFIED  # 11-14 was not asked of NEIS
    assert judge(view, week[:2], first=D(2026, 11, 11), last=D(2026, 11, 13)) is GateReason.DATA_CHANGED  # 11-13 was not answered
    earlier = [day("OK", SAME, date=D(2026, 11, 10)), *week]
    assert judge(view, earlier, first=D(2026, 11, 10), last=D(2026, 11, 13)) is GateReason.DATE_NOT_VERIFIED  # the first day decides
    mixed = [day("OK", [(1, "다른")], date=D(2026, 11, 11)), day("OK", SAME, date=D(2026, 11, 12))]
    assert judge(view, mixed, first=D(2026, 11, 11), last=D(2026, 11, 13)) is GateReason.DATA_CHANGED  # 11-11 comes before 11-13


def test_a_conflict_closes_the_day(tmp_path: Path) -> None:
    one = entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])])
    two = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")])])
    view = gate_over(tmp_path, ledger(one, two)).view()
    assert judge(view, [day("OK", [(1, "국어")])]) is GateReason.VERIFICATION_CONFLICT


def test_the_view_is_one_version_of_the_record_whatever_happens_to_the_file(tmp_path: Path) -> None:
    path = write_record(tmp_path, ledger(HELD))
    gate = VerificationGate(VerificationRecordFile(path), clock=lambda: kst(TODAY))
    view = gate.view()
    assert view.before_lookup(2, "1") is None
    path.write_text("not json", encoding="utf-8")  # the file breaks while the request is in flight
    assert judge(view, [day("OK", SAME)]) is None  # still the version it began with
    assert gate.view().before_lookup(2, "1") is GateReason.RECORD_UNUSABLE  # the next request sees the file as it is


# ================================================================== the file


def test_a_record_file_is_loaded(tmp_path: Path) -> None:
    path = write_record(tmp_path, BASE)
    assert load(path) == parse(BASE) and load(str(path)) == parse(BASE)


def test_a_missing_file_and_a_directory_are_refused(tmp_path: Path) -> None:
    for target in (tmp_path / "nothing.json", tmp_path):
        with pytest.raises(VerificationRecordError, match="cannot be read"):
            load(target)


@pytest.mark.parametrize(
    "raw",
    [b"", b"not json", b"\xff\xfe\x00", b"[" * 100000 + b"]" * 100000, b"null", b'"PASS"', b"[]", b"{}", b'{"schema_version": 2}'],
    ids=["empty", "text", "not utf-8", "too deep", "null", "string", "list", "empty object", "partial object"],
)
def test_a_file_that_is_not_a_complete_record_is_refused(tmp_path: Path, raw: bytes) -> None:
    path = tmp_path / "record.json"
    path.write_bytes(raw)
    with pytest.raises(VerificationRecordError):
        load(path)


def test_a_file_over_the_size_limit_is_refused_without_reading_it_all(tmp_path: Path) -> None:
    path = tmp_path / "record.json"
    path.write_text(json.dumps({"pad": "x" * (RECORD_MAX_BYTES + 10)}), encoding="utf-8")
    with pytest.raises(VerificationRecordError, match="larger than"):
        load(path)


def test_a_duplicate_key_is_judged_by_its_final_content(tmp_path: Path) -> None:
    text = json.dumps(BASE, ensure_ascii=False)
    path = tmp_path / "record.json"
    path.write_text(text[:-1] + ', "schema_version": 1}', encoding="utf-8")
    with pytest.raises(VerificationRecordError, match="schema_version"):
        load(path)


def test_the_record_size_limit_fits_a_term_of_twelve_classes() -> None:
    """12 classes x 7 days x 12 weekly verifications, each day a few hundred bytes with its digest."""
    cells = [cell([(1, "국어")], grade=1 + n % 3, name=str(1 + n % 4), date=D(2026, 11, 1) + dt.timedelta(days=n // 12)) for n in range(84)]
    size = len(json.dumps(ledger(*[entry(f"v-2026111{i % 10}-{i:08d}", "2026-11-10", cells) for i in range(12)])).encode())
    assert size < RECORD_MAX_BYTES


# ================================================================== reading the file again


def test_a_replaced_file_is_read_again_without_a_restart(tmp_path: Path) -> None:
    path = write_record(tmp_path, ledger(HELD))
    source = VerificationRecordFile(path)
    first = source.current().record
    assert first is not None and source.current().record is first  # the same file is not parsed again
    other = entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")], name="2")])
    replace_record(path, ledger(other))
    second = source.current().record
    assert second is not None and second is not first
    assert second.entries[0].verification_id == "v-20261110-bbbbbbbb"


def test_an_unchanged_file_is_parsed_once(tmp_path: Path, monkeypatch) -> None:
    import dask.structured_lookup.timetable_verification as module

    calls = []
    real = module.load_verification_record
    monkeypatch.setattr(module, "load_verification_record", lambda p: (calls.append(p), real(p))[1])
    source = VerificationRecordFile(write_record(tmp_path, ledger(HELD)))
    for _ in range(5):
        assert source.current().record is not None
    assert len(calls) == 1


def test_a_file_rewritten_in_place_is_noticed_by_its_size_and_time(tmp_path: Path) -> None:
    path = write_record(tmp_path, ledger(HELD))
    source = VerificationRecordFile(path)
    assert source.current().record is not None
    path.write_text(json.dumps(ledger(HELD, entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")], name="2")]))), encoding="utf-8")
    assert len(source.current().record.entries) == 2


def test_a_broken_replacement_closes_the_gate_and_does_not_fall_back_to_the_version_before(tmp_path: Path, caplog) -> None:
    path = write_record(tmp_path, ledger(HELD))
    source = VerificationRecordFile(path)
    assert source.current().record is not None
    replace_record(path, {"schema_version": 2, "school": {}, "verifications": []})
    with caplog.at_level("ERROR", logger="dask.structured_lookup.timetable_verification"):
        loaded = source.current()
        source.current()
    assert loaded.record is None and loaded.error
    assert sum("not usable" in r.getMessage() for r in caplog.records) == 1  # logged once per version of the file
    replace_record(path, ledger(HELD))
    assert source.current().record is not None  # mended: usable again


def test_a_file_that_disappears_and_returns(tmp_path: Path) -> None:
    path = write_record(tmp_path, ledger(HELD))
    source = VerificationRecordFile(path)
    assert source.current().record is not None
    path.unlink()
    assert source.current().record is None
    write_record(tmp_path, ledger(HELD))
    assert source.current().record is not None


def test_an_atomic_replacement_is_never_seen_half_made(tmp_path: Path) -> None:
    """A writer replaces the file between two valid ledgers as fast as it can while readers ask for it: every answer
    is one whole ledger or the other, never an error and never a mixture."""
    one = ledger(entry("v-20261110-aaaaaaaa", "2026-11-10", [cell([(1, "국어")])]))
    two = ledger(entry("v-20261110-bbbbbbbb", "2026-11-10", [cell([(1, "수학")]), cell([(2, "영어")], name="2")]))
    path = write_record(tmp_path, one)
    source = VerificationRecordFile(path)
    stop = threading.Event()
    seen: set[str] = set()
    problems: list[str] = []

    def writer() -> None:
        flip = 0
        while not stop.is_set():
            replace_record(path, (one, two)[flip % 2])
            flip += 1

    def reader() -> None:
        for _ in range(400):
            loaded = source.current()
            if loaded.record is None:
                problems.append(str(loaded.error))
                continue
            (verification,) = loaded.record.entries
            seen.add(verification.verification_id)
            expected = 1 if verification.verification_id.endswith("aaaaaaaa") else 2
            if len(verification.cells) != expected:
                problems.append("a mixture")

    threads = [threading.Thread(target=writer)] + [threading.Thread(target=reader) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads[1:]:
        thread.join()
    stop.set()
    threads[0].join()
    assert problems == [] and seen <= {"v-20261110-aaaaaaaa", "v-20261110-bbbbbbbb"}
