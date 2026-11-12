"""TimetableRecord: a NEIS row kept as given, with a lossless dict round trip and a stable identity."""

from __future__ import annotations

import dataclasses
import datetime as dt

import pytest

from dask.structured_lookup import TimetableRecord

D = dt.date(2026, 11, 12)


def record(**over) -> TimetableRecord:
    base = {"date": D, "grade": 2, "class_name": "1", "period": 3, "subject": "자료 구조", "academic_year": 2026, "semester": 2}
    return TimetableRecord(**{**base, **over})


def test_the_record_holds_exactly_what_neis_gave_and_nothing_derived() -> None:
    """A guard against reading anything into the data at this layer: no flag for a holiday, an event, a
    make-up lesson or a lesson at all. Adding such a field is a decision for a later, reviewed step."""
    assert {f.name for f in dataclasses.fields(TimetableRecord)} == {
        "date", "grade", "class_name", "period", "subject", "academic_year", "semester", "department",
        "classroom", "track", "course_time", "neis_loaded_on", "source",
    }


def test_the_dict_form_is_the_snapshot_format() -> None:
    """The keys of one record in `timetable.json`. A change here is a change of the file format."""
    assert list(record(department="소프트웨어개발과", classroom="1").to_dict()) == [
        "date", "grade", "class_name", "period", "subject", "department", "academic_year", "semester",
        "classroom", "track", "course_time", "neis_loaded_on", "source",
    ]


@pytest.mark.parametrize(
    "subject",
    ["자료 구조", "[보강]논술", "* 펌웨어 구현", "[보강]* 프로그래밍 언어 응용", "토요휴업일", "추석",
     "취업역량강화캠프진로활동", "  앞뒤 공백  ", "", "A/B", '따옴표 "x" 와 \\ 역슬래시'],
)
def test_a_subject_survives_the_round_trip_exactly(subject: str) -> None:
    r = record(subject=subject, department="소프트웨어개발과", classroom="1", track="공업계",
               course_time="주간", neis_loaded_on=dt.date(2026, 11, 11))
    again = TimetableRecord.from_dict(r.to_dict())
    assert again == r and again.subject == subject


def test_a_record_without_a_load_date_round_trips() -> None:
    r = record(neis_loaded_on=None)
    assert r.to_dict()["neis_loaded_on"] is None and TimetableRecord.from_dict(r.to_dict()) == r


def test_the_optional_fields_default_to_empty_when_a_snapshot_lacks_them() -> None:
    data = record().to_dict()
    for name in ("department", "classroom", "track", "course_time", "neis_loaded_on", "source"):
        data.pop(name)
    r = TimetableRecord.from_dict(data)
    assert (r.department, r.classroom, r.track, r.course_time, r.neis_loaded_on) == ("", "", "", "", None)


@pytest.mark.parametrize("missing", ["date", "grade", "class_name", "period", "subject", "academic_year", "semester"])
def test_a_snapshot_record_without_an_identifying_field_is_refused(missing: str) -> None:
    data = record().to_dict()
    data.pop(missing)
    with pytest.raises(KeyError):
        TimetableRecord.from_dict(data)


def test_a_record_is_immutable() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        record().subject = "x"  # type: ignore[misc]


def test_the_slot_is_where_a_lesson_is_not_what_it_says() -> None:
    assert record().slot == (D, 2, "1", 3)
    assert record(subject="다른 과목").slot == record().slot


def test_the_key_distinguishes_content_and_ignores_the_load_date() -> None:
    a = record(neis_loaded_on=dt.date(2026, 11, 8))
    b = record(neis_loaded_on=dt.date(2026, 11, 11))
    assert a.key == b.key and a != b  # a reload with a new load date is not a change of what it says
    assert record(subject="다른 과목").key != a.key
    assert record(classroom="다른 교실").key != a.key
    assert record(department="다른 학과").key != a.key


def test_the_key_names_the_slot_in_its_first_part() -> None:
    where, _ = record().key
    assert where == "2026-11-12 2-1 3"


def test_a_subject_with_the_key_separator_cannot_collide_with_another_field() -> None:
    assert record(subject="a", classroom="b").key != record(subject="a\",\"b", classroom="").key


def test_records_sort_by_date_grade_class_and_period_with_classes_in_natural_order() -> None:
    items = [
        record(class_name="10"), record(class_name="2"), record(class_name="A"),
        record(period=2), record(period=10, class_name="2"),
        record(date=dt.date(2026, 11, 11)), record(grade=1), record(),
    ]
    ordered = sorted(items, key=lambda r: r.sort_key)
    assert [(r.date.day, r.grade, r.class_name, r.period) for r in ordered] == [
        (11, 2, "1", 3),
        (12, 1, "1", 3),
        (12, 2, "1", 2),
        (12, 2, "1", 3),
        (12, 2, "2", 3),
        (12, 2, "2", 10),
        (12, 2, "10", 3),
        (12, 2, "A", 3),
    ]


def test_equal_content_sorts_deterministically_whatever_the_input_order() -> None:
    a = record(subject="가", neis_loaded_on=dt.date(2026, 11, 8))
    b = record(subject="가", neis_loaded_on=dt.date(2026, 11, 11))
    c = record(subject="나")
    assert sorted([c, b, a], key=lambda r: r.sort_key) == sorted([a, c, b], key=lambda r: r.sort_key) == [a, b, c]
