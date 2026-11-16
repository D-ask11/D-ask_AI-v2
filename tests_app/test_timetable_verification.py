"""The verification record and its gate (`dask.structured_lookup.timetable_verification`).

The record is the thing that stands between a flag and a published timetable. What is pinned: a record is accepted
only when it is complete, has no unknown field and says PASS with no unexplained difference; it expires at exactly
`MAX_VERIFICATION_AGE_DAYS`; and the gate admits a lookup only for a verified class and for the snapshot lineage
the record names. A string, an empty object, an old record or a record made for another snapshot opens nothing.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from dask.structured_lookup import (
    GateReason,
    VerificationGate,
    VerificationRecordError,
    load_verification_record,
)
from dask.structured_lookup.timetable_verification import (
    KST,
    MAX_VERIFICATION_AGE_DAYS,
    MIN_APPROVERS,
    MIN_WEEKS,
    RECORD_MAX_BYTES,
    parse_verification_record,
    verification_problem,
)
from tests_app.structured_timetable_support import (
    changed,
    verification_data,
    write_record,
)
from tests_app.timetable_lookup_support import T0

D = dt.date
BASE = verification_data()  # verified_on 2026-11-10; snapshot lineage T0


def parse(data):
    return parse_verification_record(data)


# ------------------------------------------------------------------ a valid record


def test_a_complete_record_is_accepted_and_read_back() -> None:
    record = parse(BASE)
    assert record.verified_on == D(2026, 11, 10)
    assert record.classes == ((2, "1"), (2, "2"), (3, "1"))
    assert record.weeks == (D(2026, 11, 2), D(2026, 11, 9))
    assert record.cells_compared == 180 and record.explained_mismatches == 2
    assert record.snapshot_created_at == T0
    assert (record.atpt_code, record.school_code) == ("G10", "7430310")


def test_class_names_are_normalised_like_the_lookup_does() -> None:
    record = parse(changed(BASE, "scope.classes", [{"grade": 2, "class_name": " 1 "}]))
    assert record.classes == ((2, "1"),)


# ------------------------------------------------------------------ nothing else opens the gate


@pytest.mark.parametrize("junk", [None, "approved", "true", 1, True, [], {}, [BASE], "2026-11-10"])
def test_anything_that_is_not_a_complete_record_is_refused(junk) -> None:
    with pytest.raises(VerificationRecordError):
        parse(junk)


@pytest.mark.parametrize("key", sorted(BASE))
def test_a_record_with_a_missing_top_level_field_is_refused(key: str) -> None:
    with pytest.raises(VerificationRecordError, match="exactly the keys"):
        parse(changed(BASE, key, ...))


def test_a_record_with_an_unknown_field_is_refused_at_every_level() -> None:
    for path in ("extra", "official_source.extra", "scope.extra", "comparison.extra", "snapshot.extra"):
        with pytest.raises(VerificationRecordError, match="exactly the keys"):
            parse(changed(BASE, path, 1))


FIELD_RULES = {
    "schema version 2": ("schema_version", 2),
    "schema version true": ("schema_version", True),
    "result FAIL": ("result", "FAIL"),
    "result lower-case": ("result", "pass"),
    "result missing value": ("result", None),
    "verified_on not a string": ("verified_on", 20261110),
    "verified_on not a date": ("verified_on", "2026-02-30"),
    "verified_on compact": ("verified_on", "20261110"),
    "approvers not a list": ("approvers", "a,b"),
    "approvers one": ("approvers", ["한 사람"]),
    "approvers the same person twice": ("approvers", ["한 사람", " 한 사람 "]),
    "approver blank": ("approvers", ["한 사람", " "]),
    "approver not text": ("approvers", ["한 사람", 7]),
    "approvers too many": ("approvers", [f"p{i}" for i in range(21)]),
    "source kind blank": ("official_source.kind", " "),
    "source description missing text": ("official_source.description", None),
    "source provided_by too long": ("official_source.provided_by", "가" * 201),
    "source provided after verification": ("official_source.provided_on", "2026-11-11"),
    "source provided_on not a date": ("official_source.provided_on", "어제"),
    "no classes": ("scope.classes", []),
    "classes not a list": ("scope.classes", {"grade": 2, "class_name": "1"}),
    "class grade 4": ("scope.classes", [{"grade": 4, "class_name": "1"}]),
    "class grade bool": ("scope.classes", [{"grade": True, "class_name": "1"}]),
    "class grade string": ("scope.classes", [{"grade": "2", "class_name": "1"}]),
    "class name blank": ("scope.classes", [{"grade": 2, "class_name": " "}]),
    "class repeated": ("scope.classes", [{"grade": 2, "class_name": "1"}, {"grade": 2, "class_name": " 1"}]),
    "class entry with an extra key": ("scope.classes", [{"grade": 2, "class_name": "1", "department": "x"}]),
    "one week only": ("scope.weeks", ["2026-11-02"]),
    "no weeks": ("scope.weeks", []),
    "the same week twice": ("scope.weeks", ["2026-11-02", "2026-11-02"]),
    "a week that is not a Monday": ("scope.weeks", ["2026-11-02", "2026-11-04"]),
    "a week after the verification": ("scope.weeks", ["2026-11-02", "2026-11-16"]),
    "a week not a date": ("scope.weeks", ["2026-11-02", "다음 주"]),
    "cells fewer than classes x weeks": ("comparison.cells_compared", 5),
    "cells not an integer": ("comparison.cells_compared", "180"),
    "cells bool": ("comparison.cells_compared", True),
    "an unexplained difference": ("comparison.unexplained_mismatches", 1),
    "unexplained count missing value": ("comparison.unexplained_mismatches", None),
    "unexplained count bool false": ("comparison.unexplained_mismatches", False),
    "explained count negative": ("comparison.explained_mismatches", -1),
    "report hash short": ("comparison.report_sha256", "abc"),
    "report hash upper-case": ("comparison.report_sha256", "A" * 64),
    "report hash not hex": ("comparison.report_sha256", "g" * 64),
    "snapshot created_at naive": ("snapshot.created_at", "2026-11-11T06:00:00"),
    "snapshot created_at not a time": ("snapshot.created_at", "yesterday"),
    "snapshot created_at not text": ("snapshot.created_at", 1),
    "snapshot content hash short": ("snapshot.content_sha256", "abc"),
    "snapshot school blank": ("snapshot.school_code", ""),
}


@pytest.mark.parametrize("label", sorted(FIELD_RULES))
def test_a_record_that_breaks_a_rule_is_refused(label: str) -> None:
    path, value = FIELD_RULES[label]
    with pytest.raises(VerificationRecordError):
        parse(changed(BASE, path, value))


def test_the_minimums_are_the_ones_the_design_names() -> None:
    assert (MIN_APPROVERS, MIN_WEEKS) == (2, 2)
    assert len(parse(BASE).approvers) >= MIN_APPROVERS and len(parse(BASE).weeks) >= MIN_WEEKS


def test_an_error_names_the_field_and_never_a_value_from_the_file() -> None:
    secret = "비밀-값-12345"
    with pytest.raises(VerificationRecordError) as caught:
        parse(changed(BASE, "official_source.kind", secret * 100))  # too long: refused
    assert secret not in str(caught.value) and "official_source.kind" in str(caught.value)


# ------------------------------------------------------------------ the shelf life


def test_a_record_expires_at_exactly_the_limit_and_not_a_day_before() -> None:
    record = parse(BASE)
    last_good = record.verified_on + dt.timedelta(days=MAX_VERIFICATION_AGE_DAYS - 1)
    first_bad = record.verified_on + dt.timedelta(days=MAX_VERIFICATION_AGE_DAYS)
    assert verification_problem(record, record.verified_on) is None
    assert verification_problem(record, last_good) is None
    assert verification_problem(record, first_bad) is GateReason.EXPIRED
    assert verification_problem(record, first_bad + dt.timedelta(days=400)) is GateReason.EXPIRED


def test_a_record_dated_after_today_is_refused() -> None:
    record = parse(BASE)
    assert verification_problem(record, record.verified_on - dt.timedelta(days=1)) is GateReason.DATED_IN_THE_FUTURE


def test_the_limit_is_ninety_days() -> None:
    assert MAX_VERIFICATION_AGE_DAYS == 90


# ------------------------------------------------------------------ the gate


def make_gate(now: dt.datetime, **over) -> VerificationGate:
    return VerificationGate(parse(verification_data(**over)), clock=lambda: now)


def kst(day: dt.date, hour: int = 12) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, tzinfo=KST)


def test_the_gate_is_open_for_a_verified_class_today() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.before_lookup(2, "1") is None
    assert gate.before_lookup(3, "1") is None


def test_the_gate_is_closed_for_a_class_the_record_does_not_name() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.before_lookup(2, "3") is GateReason.CLASS_NOT_VERIFIED
    assert gate.before_lookup(1, "1") is GateReason.CLASS_NOT_VERIFIED  # same class number, another grade
    assert gate.before_lookup(2, "01") is GateReason.CLASS_NOT_VERIFIED  # a different spelling is a different class


def test_the_class_name_is_compared_after_normalisation() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.before_lookup(2, " 1 ") is None


def test_the_gate_closes_when_the_record_expires_without_a_restart() -> None:
    clock = [kst(D(2026, 11, 11))]
    gate = VerificationGate(parse(BASE), clock=lambda: clock[0])
    assert gate.before_lookup(2, "1") is None
    clock[0] = kst(D(2027, 2, 7))  # 89 days after 2026-11-10
    assert gate.before_lookup(2, "1") is None
    clock[0] = kst(D(2027, 2, 8))  # 90 days
    assert gate.before_lookup(2, "1") is GateReason.EXPIRED


def test_the_day_is_the_day_in_seoul() -> None:
    """2027-02-07 23:30 UTC is already 2027-02-08 in Seoul: the 90th day."""
    gate = VerificationGate(parse(BASE), clock=lambda: dt.datetime(2027, 2, 7, 23, 30, tzinfo=dt.UTC))
    assert gate.before_lookup(2, "1") is GateReason.EXPIRED


def test_the_gate_is_closed_before_the_verification_day() -> None:
    gate = make_gate(kst(D(2026, 11, 9)))
    assert gate.before_lookup(2, "1") is GateReason.DATED_IN_THE_FUTURE


def test_expiry_is_judged_before_the_class() -> None:
    gate = make_gate(kst(D(2027, 6, 1)))
    assert gate.before_lookup(2, "9") is GateReason.EXPIRED


def test_a_naive_clock_is_refused() -> None:
    gate = VerificationGate(parse(BASE), clock=lambda: dt.datetime(2026, 11, 11, 12))  # noqa: DTZ001 - naive on purpose
    with pytest.raises(ValueError, match="timezone-aware"):
        gate.before_lookup(2, "1")


HASH = "b" * 64  # the content hash `verification_data` records


def test_the_gate_admits_only_the_snapshot_lineage_the_record_names() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.after_lookup(T0, HASH) is None
    assert gate.after_lookup(T0.astimezone(dt.UTC), HASH) is None  # the same instant in another zone
    assert gate.after_lookup(T0 + dt.timedelta(seconds=1), HASH) is GateReason.SNAPSHOT_NOT_VERIFIED
    assert gate.after_lookup(T0 - dt.timedelta(days=1), HASH) is GateReason.SNAPSHOT_NOT_VERIFIED
    assert gate.after_lookup(None, HASH) is GateReason.SNAPSHOT_NOT_VERIFIED
    assert gate.after_lookup(None, None) is GateReason.SNAPSHOT_NOT_VERIFIED


def test_the_lineage_alone_does_not_open_the_gate_the_content_must_be_the_one_compared() -> None:
    """`created_at` survives every refresh; the content hash does not. Both are compared on every request."""
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.after_lookup(T0, HASH) is None
    assert gate.after_lookup(T0, "c" * 64) is GateReason.CONTENT_CHANGED
    assert gate.after_lookup(T0, HASH[:-1] + "a") is GateReason.CONTENT_CHANGED  # one hex digit
    assert gate.after_lookup(T0, HASH.upper()) is GateReason.CONTENT_CHANGED
    assert gate.after_lookup(T0, "") is GateReason.CONTENT_CHANGED
    assert gate.after_lookup(T0, None) is GateReason.CONTENT_CHANGED


def test_the_lineage_is_judged_before_the_content() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.after_lookup(T0 + dt.timedelta(days=1), "c" * 64) is GateReason.SNAPSHOT_NOT_VERIFIED


def test_the_school_of_the_snapshot_must_be_the_records() -> None:
    gate = make_gate(kst(D(2026, 11, 11)))
    assert gate.check_school("G10", "7430310") is True
    assert gate.check_school("G10", "0000000") is False
    assert gate.check_school("B10", "7430310") is False


# ------------------------------------------------------------------ the file


def test_a_record_file_is_loaded(tmp_path: Path) -> None:
    path = write_record(tmp_path, BASE)
    assert load_verification_record(path) == parse(BASE)
    assert load_verification_record(str(path)) == parse(BASE)


def test_a_missing_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(VerificationRecordError, match="cannot be read"):
        load_verification_record(tmp_path / "nothing.json")


def test_a_directory_is_refused(tmp_path: Path) -> None:
    with pytest.raises(VerificationRecordError, match="cannot be read"):
        load_verification_record(tmp_path)


@pytest.mark.parametrize(
    "raw",
    [b"", b"not json", b"\xff\xfe\x00", b"[" * 100000 + b"]" * 100000, b"null", b'"PASS"', b"[]", b"{}", b'{"result": "PASS"}'],
    ids=["empty", "text", "not utf-8", "too deep", "null", "string", "list", "empty object", "partial object"],
)
def test_a_file_that_is_not_a_complete_record_is_refused(tmp_path: Path, raw: bytes) -> None:
    path = tmp_path / "record.json"
    path.write_bytes(raw)
    with pytest.raises(VerificationRecordError):
        load_verification_record(path)


def test_a_file_over_the_size_limit_is_refused_without_reading_it_all(tmp_path: Path) -> None:
    path = tmp_path / "record.json"
    path.write_text(json.dumps({"pad": "x" * (RECORD_MAX_BYTES + 10)}), encoding="utf-8")
    with pytest.raises(VerificationRecordError, match="larger than"):
        load_verification_record(path)


def test_a_record_with_a_duplicate_key_is_still_judged_by_its_final_content(tmp_path: Path) -> None:
    """JSON keeps the last of two equal keys; a record that only passes by that is judged by what it ends up as."""
    text = json.dumps(BASE, ensure_ascii=False)
    doubled = text[:-1] + ', "result": "FAIL"}'
    path = tmp_path / "record.json"
    path.write_text(doubled, encoding="utf-8")
    with pytest.raises(VerificationRecordError, match="PASS"):
        load_verification_record(path)
