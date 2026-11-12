"""parse_timetable_rows: every row becomes a record, as given; nothing is merged, dropped or interpreted."""

from __future__ import annotations

import dataclasses
import datetime as dt

import pytest

from dask.structured_lookup import NeisSchemaError, TimetableRecord
from dask.structured_lookup.neis_parsing import TIMETABLE_FIELDS, parse_timetable_rows
from tests_app.neis_support import config, timetable_row

D = "20261112"


def parse(*rows):
    return parse_timetable_rows(rows, config())


# ------------------------------------------------------------------------------------ a good row


def test_a_row_becomes_one_record_with_every_field_mapped() -> None:
    [r] = parse(timetable_row(D, "3", "2", "5", "자료 구조", department="임베디드소프트웨어과", classroom="7", load="20261108"))
    assert r == TimetableRecord(
        date=dt.date(2026, 11, 12), grade=3, class_name="2", period=5, subject="자료 구조",
        academic_year=2026, semester=2, department="임베디드소프트웨어과", classroom="7", track="공업계",
        course_time="주간", neis_loaded_on=dt.date(2026, 11, 8),
    )


def test_numbers_may_arrive_as_numbers() -> None:
    [r] = parse(timetable_row(D, 2, 1, 4, ay=2026, sem=2))
    assert (r.grade, r.class_name, r.period, r.academic_year, r.semester) == (2, "1", 4, 2026, 2)


@pytest.mark.parametrize(
    "subject",
    ["[보강]논술", "* 펌웨어 구현", "[보강]* 프로그래밍 언어 응용", "토요휴업일", "대체공휴일", "추석", "개천절",
     "신입생 2차전형", "취업역량강화캠프진로활동", "자율·자치활동", "개학식", "  앞뒤 공백  ", ""],
)
def test_the_subject_is_kept_exactly_and_nothing_is_read_into_it(subject: str) -> None:
    [r] = parse(timetable_row(D, subject=subject))
    assert r.subject == subject


def test_a_record_has_no_field_that_says_what_the_row_means() -> None:
    """The parser returns the same type for a lesson, a holiday and an event: it cannot tell them apart."""
    lesson, holiday, event = parse(
        timetable_row(D, period="1", subject="자료 구조"),
        timetable_row(D, period="2", subject="추석"),
        timetable_row(D, period="3", subject="소프트웨어대전참관진로활동"),
    )
    assert type(lesson) is type(holiday) is type(event) is TimetableRecord
    # They differ in the two fields the rows differ in, and in nothing else: no classification was made.
    def rest(r: TimetableRecord) -> dict:
        return {k: v for k, v in dataclasses.asdict(r).items() if k not in ("period", "subject")}

    assert rest(lesson) == rest(holiday) == rest(event)


def test_optional_fields_default_to_empty_when_absent_or_null() -> None:
    [r] = parse(timetable_row(D, department=None, drop=("CLRM_NM", "ORD_SC_NM", "DGHT_CRSE_SC_NM")))
    assert (r.department, r.classroom, r.track, r.course_time) == ("", "", "", "")


def test_a_missing_load_date_is_none_not_an_error() -> None:
    assert parse(timetable_row(D, load=None))[0].neis_loaded_on is None
    assert parse(timetable_row(D, drop=("LOAD_DTM",)))[0].neis_loaded_on is None


def test_fields_outside_the_known_sixteen_are_ignored_by_the_parser() -> None:
    [r] = parse(timetable_row(D, extra={"BRAND_NEW": "x"}))
    assert not hasattr(r, "BRAND_NEW") and "BRAND_NEW" not in TIMETABLE_FIELDS


def test_the_known_fields_are_the_sixteen_observed() -> None:
    assert len(TIMETABLE_FIELDS) == 16 and set(timetable_row(D)) == TIMETABLE_FIELDS


# --------------------------------------------------------------------- several rows, one slot


def test_rows_in_one_slot_with_different_content_are_all_kept() -> None:
    rows = [
        timetable_row(D, period="3", subject="서버프로그래밍"),
        timetable_row(D, period="3", subject="웹 개발 입문"),
        timetable_row(D, period="3", subject="서버프로그래밍", classroom="실습실"),
    ]
    records = parse(*rows)
    assert len(records) == 3 and len({r.slot for r in records}) == 1
    assert {(r.subject, r.classroom) for r in records} == {
        ("서버프로그래밍", "1"), ("웹 개발 입문", "1"), ("서버프로그래밍", "실습실"),
    }


def test_there_is_no_limit_on_the_rows_in_one_slot() -> None:
    """The refresh must not fail on a number someone picked; what is acceptable is decided on observation."""
    records = parse(*(timetable_row(D, period="3", subject=f"과목 {n}") for n in range(40)))
    assert len(records) == 40 and len({r.slot for r in records}) == 1


def test_rows_that_differ_only_in_their_load_date_are_both_kept() -> None:
    records = parse(timetable_row(D, load="20261108"), timetable_row(D, load="20261111"))
    assert [r.neis_loaded_on for r in records] == [dt.date(2026, 11, 8), dt.date(2026, 11, 11)]
    assert records[0].key == records[1].key


def test_the_order_does_not_depend_on_the_order_of_the_rows() -> None:
    rows = [
        timetable_row("20261113", "1", "2", "7"), timetable_row(D, "3", "1", "1"),
        timetable_row(D, "2", "10", "2"), timetable_row(D, "2", "2", "2"), timetable_row(D, "2", "2", "1"),
    ]
    forward, backward = parse(*rows), parse(*reversed(rows))
    assert forward == backward
    assert [(r.date.day, r.grade, r.class_name, r.period) for r in forward] == [
        (12, 2, "2", 1), (12, 2, "2", 2), (12, 2, "10", 2), (12, 3, "1", 1), (13, 1, "2", 7),
    ]


def test_no_rows_is_an_empty_list() -> None:
    assert parse() == []


# ------------------------------------------------------------------------------ fail closed


def test_a_row_of_another_school_fails_the_whole_parse() -> None:
    with pytest.raises(NeisSchemaError, match="different school"):
        parse(timetable_row(D), timetable_row(D, school="9999999"))
    with pytest.raises(NeisSchemaError, match="different school"):
        parse(timetable_row(D, atpt="B10"))


@pytest.mark.parametrize("name", ["ALL_TI_YMD", "GRADE", "CLASS_NM", "PERIO", "AY", "SEM", "ITRT_CNTNT"])
def test_a_row_without_an_identifying_field_fails_the_whole_parse(name: str) -> None:
    with pytest.raises(NeisSchemaError, match=name):
        parse(timetable_row(D), timetable_row(D, drop=(name,)))
    with pytest.raises(NeisSchemaError, match=name):
        parse(timetable_row(D, extra={name: None}))


@pytest.mark.parametrize("ymd", ["2026-11-12", "261112", "20261340", "20260230", "", "abcdefgh"])
def test_a_date_that_is_not_a_real_yyyymmdd_fails(ymd: str) -> None:
    with pytest.raises(NeisSchemaError, match="ALL_TI_YMD"):
        parse(timetable_row(ymd))


@pytest.mark.parametrize("field, kwargs", [
    ("GRADE", {"grade": "0"}), ("GRADE", {"grade": "x"}), ("GRADE", {"grade": ""}), ("GRADE", {"grade": "-1"}),
    ("PERIO", {"period": "0"}), ("PERIO", {"period": "일"}), ("PERIO", {"period": "1.5"}),
    ("AY", {"ay": "year"}), ("SEM", {"sem": "0"}),
])
def test_a_number_that_is_not_a_positive_integer_fails(field: str, kwargs: dict) -> None:
    with pytest.raises(NeisSchemaError, match=field):
        parse(timetable_row(D, **kwargs))


@pytest.mark.parametrize("class_name", ["", "   "])
def test_an_empty_class_name_fails(class_name: str) -> None:
    with pytest.raises(NeisSchemaError, match="CLASS_NM"):
        parse(timetable_row(D, class_name=class_name))


@pytest.mark.parametrize("value", [["a"], {"a": 1}, True])
def test_a_value_of_an_unexpected_type_fails(value) -> None:
    with pytest.raises(NeisSchemaError, match="unexpected type"):
        parse(timetable_row(D, subject=value))


def test_a_bad_load_date_fails() -> None:
    with pytest.raises(NeisSchemaError, match="LOAD_DTM"):
        parse(timetable_row(D, load="11/11"))


def test_one_bad_row_means_no_records_at_all() -> None:
    good = [timetable_row(D, period=str(n)) for n in range(1, 6)]
    with pytest.raises(NeisSchemaError):
        parse(*good, timetable_row(D, grade="x"))


def test_the_class_name_is_not_stripped_but_a_blank_one_is_refused() -> None:
    assert parse(timetable_row(D, class_name=" 1"))[0].class_name == " 1"
