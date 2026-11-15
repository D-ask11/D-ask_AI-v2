"""TimetableLookup: what a class's days say, judged only from the snapshot's own registered range.

The statuses describe the snapshot — never the school. There is no HOLIDAY, a row named 추석 is an ordinary entry,
and the clock never decides a date's status. The snapshots here are made by the real refresh from synthetic rows.
"""

from __future__ import annotations

import datetime as dt
import unicodedata

import pytest

from dask.structured_lookup import (
    MEALS,
    TIMETABLE,
    ClassMatch,
    DayTimetable,
    JsonSnapshotStore,
    TimetableDayStatus,
    TimetableLookup,
    TimetableRecord,
    TimetableStatus,
    normalize_class_name,
)
from dask.structured_lookup.timetable_lookup import _overall
from tests_app.neis_support import timetable_row
from tests_app.timetable_lookup_support import (
    CLASSES,
    EMPTY_ANSWER,
    T0,
    WINDOW,
    collect,
    d,
    lookup,
    make_store,
    school_days,
    timetable_rows,
    ymd,
)

DS = TimetableDayStatus
ST = TimetableStatus


def school_days_from(first: dt.date) -> list[dt.date]:
    return school_days(first, d(12, 5))


def a_record() -> TimetableRecord:
    return TimetableRecord(d(11, 9), 2, "1", 1, "x", 2026, 2)


def one(store, day: dt.date, grade: int = 2, class_name: str = "1", **kw):
    return lookup(store, **kw).for_date(day, grade, class_name)


# ============================================================================== the object itself


def test_a_store_of_another_dataset_is_refused(tmp_path) -> None:
    with pytest.raises(ValueError, match="timetable snapshot store"):
        TimetableLookup(JsonSnapshotStore(tmp_path, MEALS))


GOOD = {"first": d(11, 12), "last": d(11, 12), "grade": 2, "class_name": "1"}


@pytest.mark.parametrize(
    "bad",
    [
        {"first": "2026-11-12"}, {"first": dt.datetime(2026, 11, 12, 9, 0, tzinfo=dt.UTC)}, {"last": None},
        {"last": 20261112},
        {"first": d(11, 13), "last": d(11, 12)},
        {"first": d(11, 1), "last": d(12, 2)},  # 32 days
        {"grade": 0}, {"grade": -1}, {"grade": True}, {"grade": "2"}, {"grade": 2.0}, {"grade": None},
        {"class_name": ""}, {"class_name": "   "}, {"class_name": " \t"}, {"class_name": 1}, {"class_name": None},
        {"class_name": "9" * 51},
    ],
    ids=lambda b: "-".join(f"{k}={type(v).__name__}" for k, v in b.items()),
)
def test_a_wrong_argument_is_a_value_error_and_no_snapshot_is_needed_to_say_so(tmp_path, bad) -> None:
    no_snapshot = JsonSnapshotStore(tmp_path, TIMETABLE)
    with pytest.raises(ValueError):
        lookup(no_snapshot).for_range(**{**GOOD, **bad})


def test_a_range_of_31_days_is_answered_and_one_of_32_is_not(tmp_path) -> None:
    store = make_store(tmp_path)
    result = lookup(store).for_range(d(11, 4), d(12, 4), 2, "1")
    assert len(result.days) == 31 and result.status is ST.OK
    with pytest.raises(ValueError, match="at most 31"):
        lookup(store).for_range(d(11, 4), d(12, 5), 2, "1")


def test_the_clock_must_know_its_timezone(tmp_path) -> None:
    store = make_store(tmp_path)
    naive = dt.datetime(2026, 11, 11, 8, 0)  # noqa: DTZ001 - no timezone, on purpose
    for clock in (lambda: naive, lambda: "2026-11-11", lambda: None):
        with pytest.raises(ValueError, match="timezone-aware"):
            TimetableLookup(store, clock=clock).for_date(d(11, 12), 2, "1")


def test_there_is_no_holiday_status_anywhere() -> None:
    assert not [s for s in (*ST, *DS) if "HOLIDAY" in s.value or "VACATION" in s.value]


# ============================================================================== the status of a day


@pytest.fixture
def store(tmp_path):
    return make_store(tmp_path)  # classes 2-1, 2-2, 3-1; Mon-Sat 11-04 .. 12-05; periods 1-3; no Sundays


def test_a_day_with_rows_is_ok_and_carries_every_row(store) -> None:
    result = one(store, d(11, 9))
    assert result.status is ST.OK and [day.status for day in result.days] == [DS.OK]
    [day] = result.days
    assert [(r.period, r.subject) for r in day.entries] == [(1, "2-1 1109 P1"), (2, "2-1 1109 P2"), (3, "2-1 1109 P3")]
    assert day.others_have_rows is None
    assert result.class_match is ClassMatch.EXACT and result.matched_class_names == ("1",)


def test_the_first_and_last_registered_days_are_ok(store) -> None:
    assert one(store, d(11, 4)).status is ST.OK
    assert one(store, d(12, 5)).status is ST.OK
    result = one(store, d(11, 4))
    assert (result.registered_from, result.registered_through) == (d(11, 4), d(12, 5))
    assert result.cache.published_through == d(12, 5)


def test_a_day_nobody_has_rows_inside_the_registered_range_is_no_data_and_says_so(store) -> None:
    for sunday in (d(11, 8), d(11, 15), d(11, 22), d(11, 29)):
        result = one(store, sunday)
        [day] = result.days
        assert result.status is ST.NO_DATA and day.status is DS.NO_DATA and day.entries == ()
        assert day.others_have_rows is False


def test_a_day_only_this_class_lacks_is_no_data_and_says_others_have_rows(tmp_path) -> None:
    store = make_store(tmp_path, timetable_rows(skip=[(2, "2", d(11, 10))]))
    [day] = one(store, d(11, 10), 2, "2").days
    assert day.status is DS.NO_DATA and day.others_have_rows is True
    assert one(store, d(11, 10), 2, "1").status is ST.OK  # the other classes are untouched


def test_the_day_of_the_last_registered_row_without_the_class_is_no_data_and_the_next_day_is_not_yet(tmp_path) -> None:
    store = make_store(tmp_path, timetable_rows(skip=[(2, "1", d(12, 5))]))
    on_the_day = one(store, d(12, 5))
    assert on_the_day.status is ST.NO_DATA and on_the_day.days[0].others_have_rows is True
    assert one(store, d(12, 5), 3, "1").status is ST.OK
    after = one(store, d(12, 6))
    assert after.status is ST.NOT_YET_PUBLISHED and after.days[0].others_have_rows is None


@pytest.mark.parametrize("day", [d(12, 6), d(12, 7), d(12, 10), d(12, 16)], ids=str)
def test_a_day_after_the_last_registered_row_inside_the_window_is_not_yet_published(store, day) -> None:
    result = one(store, day)
    assert result.status is ST.NOT_YET_PUBLISHED and result.days[0].entries == ()


@pytest.mark.parametrize("day", [d(11, 3), d(11, 1), d(10, 1), d(12, 17), d(12, 18), dt.date(2027, 3, 1)], ids=str)
def test_a_day_outside_the_window_is_out_of_window(store, day) -> None:
    assert one(store, day).status is ST.OUT_OF_WINDOW


def test_the_window_is_inclusive_at_both_ends(tmp_path) -> None:
    rows = timetable_rows(days=[d(11, 4)]) + timetable_rows(days=[d(12, 16)])
    store = make_store(tmp_path, rows)
    assert (WINDOW[0], WINDOW[1]) == (d(11, 4), d(12, 16))
    assert one(store, WINDOW[0]).status is ST.OK and one(store, WINDOW[1]).status is ST.OK
    assert one(store, d(11, 3)).status is ST.OUT_OF_WINDOW and one(store, d(12, 17)).status is ST.OUT_OF_WINDOW


def test_a_day_before_the_first_registered_row_but_inside_the_window_is_no_data(tmp_path) -> None:
    store = make_store(tmp_path, timetable_rows(days=school_days_from(d(11, 16))))
    result = one(store, d(11, 9))
    assert result.status is ST.NO_DATA and result.days[0].others_have_rows is False
    assert (result.registered_from, result.registered_through) == (d(11, 16), d(12, 5))


def test_the_status_of_a_day_does_not_depend_on_the_clock(store) -> None:
    """Only the snapshot's registered range decides. Within the fresh hours the whole result is the same."""
    results = [
        lookup(store, T0 + dt.timedelta(hours=h)).for_range(d(12, 3), d(12, 8), 2, "1") for h in (0, 1, 6, 12, 23)
    ]
    assert all(r == results[0] for r in results)
    assert [day.status for day in results[0].days] == [DS.OK, DS.OK, DS.OK, DS.NOT_YET_PUBLISHED, DS.NOT_YET_PUBLISHED, DS.NOT_YET_PUBLISHED]
    # ... and a date in the past is not judged differently from one in the future
    sunday_past = lookup(store, T0 + dt.timedelta(hours=20)).for_date(d(11, 8), 2, "1")
    assert sunday_past.status is ST.NO_DATA


# ============================================================================== a range of days


def test_a_week_lists_every_day_in_order_with_its_own_status(store) -> None:
    result = lookup(store).for_range(d(11, 9), d(11, 15), 2, "1")
    assert [day.date for day in result.days] == [d(11, 9) + dt.timedelta(days=n) for n in range(7)]
    assert [day.status for day in result.days] == [DS.OK] * 6 + [DS.NO_DATA]
    assert result.status is ST.OK


def test_the_convenience_entry_points_use_the_calendar_in_seoul(tmp_path) -> None:
    store = make_store(tmp_path)
    late_utc = dt.datetime(2026, 11, 11, 15, 30, tzinfo=dt.UTC)  # 00:30 on the 12th in Seoul
    look = lookup(store, late_utc)
    assert look.today(2, "1").days[0].date == d(11, 12)
    assert look.tomorrow(2, "1").days[0].date == d(11, 13)
    week = look.this_week(2, "1")
    assert (week.first, week.last) == (d(11, 9), d(11, 15)) and len(week.days) == 7
    assert (look.week_of(d(11, 15), 2, "1").first, look.week_of(d(11, 16), 2, "1").first) == (d(11, 9), d(11, 16))
    assert look.for_date(d(11, 12), 2, "1").days[0].date == d(11, 12)


@pytest.mark.parametrize(
    "first, last, expected",
    [
        ((12, 4), (12, 7), ST.OK),                 # ok, ok, no..not yet: any ok wins
        ((12, 6), (12, 8), ST.NOT_YET_PUBLISHED),
        ((12, 15), (12, 18), ST.NOT_YET_PUBLISHED),  # not yet, not yet, out, out: unknown beats unknown-outside
        ((12, 17), (12, 19), ST.OUT_OF_WINDOW),
        ((11, 1), (11, 3), ST.OUT_OF_WINDOW),
    ],
)
def test_the_status_of_a_range_prefers_ok_then_the_unknowns(store, first, last, expected) -> None:
    assert lookup(store).for_range(d(*first), d(*last), 2, "1").status is expected


def test_no_data_loses_to_out_of_window_and_to_not_yet_published(tmp_path) -> None:
    store = make_store(tmp_path, timetable_rows(skip=[(2, "2", d(11, 4))]))
    nd_and_out = lookup(store).for_range(d(11, 3), d(11, 4), 2, "2")
    assert [day.status for day in nd_and_out.days] == [DS.OUT_OF_WINDOW, DS.NO_DATA]
    assert nd_and_out.status is ST.OUT_OF_WINDOW
    only_no_data = lookup(store).for_range(d(11, 4), d(11, 4), 2, "2")
    assert only_no_data.status is ST.NO_DATA
    after_the_end = lookup(store).for_range(d(12, 6), d(12, 6), 2, "2")
    assert after_the_end.status is ST.NOT_YET_PUBLISHED


@pytest.mark.parametrize(
    "statuses, expected",
    [
        ([DS.NO_DATA], ST.NO_DATA),
        ([DS.NO_DATA, DS.OUT_OF_WINDOW], ST.OUT_OF_WINDOW),
        ([DS.NO_DATA, DS.NOT_YET_PUBLISHED], ST.NOT_YET_PUBLISHED),
        ([DS.OUT_OF_WINDOW, DS.NOT_YET_PUBLISHED], ST.NOT_YET_PUBLISHED),
        ([DS.NO_DATA, DS.OUT_OF_WINDOW, DS.NOT_YET_PUBLISHED], ST.NOT_YET_PUBLISHED),
        ([DS.OK, DS.NO_DATA, DS.OUT_OF_WINDOW, DS.NOT_YET_PUBLISHED], ST.OK),
    ],
)
def test_the_overall_precedence(statuses, expected) -> None:
    days = [
        DayTimetable(d(11, 9), s, entries=(a_record(),) if s is DS.OK else (), others_have_rows=False if s is DS.NO_DATA else None)
        for s in statuses
    ]
    assert _overall(days) is expected


def test_a_day_object_cannot_be_inconsistent() -> None:
    with pytest.raises(ValueError):
        DayTimetable(d(11, 9), DS.OK)  # an OK day has entries
    with pytest.raises(ValueError):
        DayTimetable(d(11, 9), DS.NO_DATA, (a_record(),), False)  # an absent day has none
    with pytest.raises(ValueError):
        DayTimetable(d(11, 9), DS.NO_DATA)  # NO_DATA says whether others have rows
    with pytest.raises(ValueError):
        DayTimetable(d(11, 9), DS.NOT_YET_PUBLISHED, others_have_rows=True)


# ============================================================================== several records in one slot


def _slot_rows(*subjects: str, period: int = 2, **kw) -> list[dict]:
    return [timetable_row("20261112", 2, "1", period, s, **kw) for s in subjects]


def test_records_sharing_a_period_are_all_kept(tmp_path) -> None:
    rows = _slot_rows("서버프로그래밍", "웹 개발 입문") + _slot_rows("자료 구조", period=1)
    [day] = one(make_store(tmp_path, rows), d(11, 12)).days
    assert len(day.entries) == 3
    assert [(p, sorted(r.subject for r in rs)) for p, rs in day.by_period()] == [
        (1, ["자료 구조"]), (2, sorted(["서버프로그래밍", "웹 개발 입문"])),
    ]


def test_no_number_of_records_in_a_period_is_cut_or_merged(tmp_path) -> None:
    rows = _slot_rows(*(f"과목 {n:02d}" for n in range(25)))
    [day] = one(make_store(tmp_path, rows), d(11, 12)).days
    assert len(day.entries) == 25 and len({r.subject for r in day.entries}) == 25
    assert [len(rs) for _, rs in day.by_period()] == [25]


def test_records_that_differ_only_in_the_load_date_are_both_returned(tmp_path) -> None:
    rows = [timetable_row("20261112", 2, "1", 2, "자료 구조", load="20261108"),
            timetable_row("20261112", 2, "1", 2, "자료 구조", load="20261111")]
    [day] = one(make_store(tmp_path, rows), d(11, 12)).days
    assert [r.neis_loaded_on for r in day.entries] == [dt.date(2026, 11, 8), dt.date(2026, 11, 11)]


def test_the_order_of_the_entries_does_not_depend_on_the_order_of_the_rows(tmp_path) -> None:
    rows = timetable_rows(days=[d(11, 12)]) + _slot_rows("가", "나", "다")
    a = lookup(make_store(tmp_path / "a", rows)).for_date(d(11, 12), 2, "1")
    b = lookup(make_store(tmp_path / "b", list(reversed(rows)))).for_date(d(11, 12), 2, "1")
    assert a.days == b.days and len(a.days[0].entries) == 6


def test_the_entries_are_the_stored_records_unchanged(tmp_path) -> None:
    store = make_store(tmp_path, timetable_rows(days=[d(11, 12)]))
    [day] = one(store, d(11, 12)).days
    stored = [r for r in store.load().records if r.grade == 2 and r.class_name == "1"]
    assert list(day.entries) == stored


@pytest.mark.parametrize(
    "subject",
    ["추석", "개천절", "토요휴업일", "대체공휴일", "신입생 2차전형", "[보강]논술", "* 펌웨어 구현", "[보강]* 프로그래밍 언어 응용",
     "소프트웨어대전참관진로활동", "  앞뒤 공백  ", ""],
)
def test_whatever_neis_calls_a_period_is_returned_as_an_ordinary_entry(tmp_path, subject) -> None:
    result = one(make_store(tmp_path, _slot_rows(subject)), d(11, 12))
    [day] = result.days
    assert result.status is ST.OK and day.status is DS.OK  # nothing is read into a holiday's name
    assert [r.subject for r in day.entries] == [subject]


def test_a_whole_day_named_like_a_holiday_is_still_just_entries(tmp_path) -> None:
    rows = [timetable_row("20261112", 2, "1", p, "추석") for p in range(1, 4)]
    result = one(make_store(tmp_path, rows), d(11, 12))
    assert result.status is ST.OK and [r.subject for r in result.days[0].entries] == ["추석"] * 3


# ============================================================================== which class


def _names_store(tmp_path, *names: str, grade: int = 2):
    rows = [timetable_row("20261112", grade, n, 1, f"과목 {n!r}") for n in names]
    return make_store(tmp_path, rows)


def test_normalisation_of_the_query() -> None:
    assert normalize_class_name("  1 ") == "1" and normalize_class_name("1  반") == "1 반"
    assert normalize_class_name(unicodedata.normalize("NFD", "가")) == unicodedata.normalize("NFC", "가")
    assert normalize_class_name("A  b\tc") == "A b c"


@pytest.mark.parametrize("query", ["1", " 1", "1 ", "\t1\n", " 1"])
def test_a_query_is_matched_after_whitespace_normalisation(tmp_path, query) -> None:
    result = one(_names_store(tmp_path, "1"), d(11, 12), class_name=query)
    assert result.status is ST.OK and result.class_name == "1" and result.class_match is ClassMatch.EXACT


def test_a_stored_name_is_matched_normalised_but_returned_as_stored(tmp_path) -> None:
    nfd = unicodedata.normalize("NFD", "가")
    result = one(_names_store(tmp_path, nfd), d(11, 12), class_name=unicodedata.normalize("NFC", "가"))
    assert result.status is ST.OK and result.matched_class_names == (nfd,)
    assert result.days[0].entries[0].class_name == nfd  # the stored text is not touched
    again = one(_names_store(tmp_path / "x", "가"), d(11, 12), class_name=nfd)
    assert again.status is ST.OK and again.matched_class_names == ("가",)


def test_inner_whitespace_is_normalised_on_both_sides(tmp_path) -> None:
    result = one(_names_store(tmp_path, "1  반"), d(11, 12), class_name="1 반")
    assert result.status is ST.OK and result.matched_class_names == ("1  반",)


def test_spellings_that_normalise_alike_are_one_class_and_all_named(tmp_path) -> None:
    rows = [timetable_row("20261112", 2, " 1", 1, "가"), timetable_row("20261112", 2, "1", 2, "나")]
    result = one(make_store(tmp_path, rows), d(11, 12))
    assert result.matched_class_names == (" 1", "1") and [r.period for r in result.days[0].entries] == [1, 2]


def test_a_plain_number_matches_the_one_class_whose_number_is_equal(tmp_path) -> None:
    result = one(_names_store(tmp_path, "01", "02"), d(11, 12), class_name="1")
    assert result.status is ST.OK and result.class_match is ClassMatch.NUMERIC
    assert result.matched_class_names == ("01",) and result.days[0].entries[0].subject == "과목 '01'"


def test_an_exact_match_wins_over_a_numeric_one(tmp_path) -> None:
    store = _names_store(tmp_path, "1", "01")
    one_ = one(store, d(11, 12), class_name="1")
    zero_one = one(store, d(11, 12), class_name="01")
    assert (one_.class_match, one_.matched_class_names, one_.days[0].entries[0].subject) == (ClassMatch.EXACT, ("1",), "과목 '1'")
    assert (zero_one.class_match, zero_one.matched_class_names, zero_one.days[0].entries[0].subject) == (ClassMatch.EXACT, ("01",), "과목 '01'")


def test_an_ambiguous_number_is_not_merged_and_not_chosen(tmp_path) -> None:
    store = _names_store(tmp_path, "1", "01")
    result = one(store, d(11, 12), class_name="001")
    assert result.status is ST.CLASS_NOT_FOUND and result.days == ()
    assert result.class_match is None and result.matched_class_names == ()
    assert result.ambiguous_class_names == ("01", "1")           # equal as numbers, then by text
    assert result.known_classes == ((2, "01"), (2, "1"))
    assert one(store, d(11, 12), class_name="1").days[0].entries[0].subject == "과목 '1'"  # ... and only that class's


def test_the_ambiguous_names_are_listed_in_a_fixed_order(tmp_path) -> None:
    a = one(make_store(tmp_path / "a", [timetable_row("20261112", 2, "1", 1, "x"), timetable_row("20261112", 2, "01", 1, "y")]), d(11, 12), class_name="001")
    b = one(make_store(tmp_path / "b", [timetable_row("20261112", 2, "01", 1, "y"), timetable_row("20261112", 2, "1", 1, "x")]), d(11, 12), class_name="001")
    assert a.ambiguous_class_names == b.ambiguous_class_names and a.known_classes == b.known_classes


def test_the_number_fallback_does_not_cross_grades(tmp_path) -> None:
    store = _names_store(tmp_path, "01", grade=3)
    assert one(store, d(11, 12), grade=2, class_name="1").status is ST.CLASS_NOT_FOUND
    assert one(store, d(11, 12), grade=3, class_name="1").status is ST.OK


@pytest.mark.parametrize(
    "stored, query",
    [("A", "a"), ("1.0", "1"), ("１", "1"), ("1", "１"), ("1반", "1"), ("1", "1반"), ("0x1", "1"), ("-1", "1"), ("9" * 40, "9" * 41)],
    ids=["case", "decimal", "fullwidth stored", "fullwidth query", "suffix stored", "suffix query", "hex", "negative", "very long"],
)
def test_only_plain_ascii_numbers_get_the_number_fallback(tmp_path, stored, query) -> None:
    assert one(_names_store(tmp_path, stored), d(11, 12), class_name=query).status is ST.CLASS_NOT_FOUND


def test_a_long_number_is_compared_as_text_and_does_not_crash(tmp_path) -> None:
    long_name = "1" * 40
    assert one(_names_store(tmp_path, long_name), d(11, 12), class_name=long_name).status is ST.OK


def test_an_unknown_class_or_grade_is_not_found_and_the_known_ones_are_named(store) -> None:
    for grade, name in ((2, "9"), (4, "1"), (1, "1"), (3, "2")):
        result = one(store, d(11, 12), grade, name)
        assert result.status is ST.CLASS_NOT_FOUND and result.days == ()
        assert result.known_classes == CLASSES and result.class_match is None
        assert result.cache.freshness.value == "FRESH" and result.registered_through == d(12, 5)


def test_the_known_classes_are_in_natural_order(tmp_path) -> None:
    store = _names_store(tmp_path, "10", "2", "1")
    assert one(store, d(11, 12), class_name="9").known_classes == ((2, "1"), (2, "2"), (2, "10"))


# ============================================================================== priorities between statuses


def test_a_class_that_is_not_there_is_not_reported_as_a_day_outside_the_window(store) -> None:
    gone = lookup(store).for_date(d(11, 1), 2, "9")            # no such class, and a day before the window
    assert gone.status is ST.CLASS_NOT_FOUND and gone.days == ()
    there = lookup(store).for_date(d(11, 1), 2, "1")           # the class exists: now it is the day that is unknown
    assert there.status is ST.OUT_OF_WINDOW and there.days[0].status is DS.OUT_OF_WINDOW


def test_a_missing_class_beats_every_day_status(store) -> None:
    for day in (d(11, 1), d(11, 8), d(12, 6), d(12, 20), d(11, 12)):
        assert lookup(store).for_date(day, 2, "9").status is ST.CLASS_NOT_FOUND


# ============================================================================== nothing registered at all


def test_an_empty_snapshot_judges_no_day_as_absent(tmp_path) -> None:
    store = make_store(tmp_path, [])
    for day in (d(11, 4), d(11, 12), d(12, 5), d(12, 16)):
        result = one(store, day)
        assert result.status is ST.NOT_YET_PUBLISHED and result.days[0].entries == ()
    for day in (d(11, 3), d(12, 17)):
        assert one(store, day).status is ST.OUT_OF_WINDOW
    result = one(store, d(11, 12))
    assert (result.registered_from, result.registered_through) == (None, None)
    assert result.cache.published_through is None
    assert (result.cache.window_from, result.cache.window_to) == WINDOW and result.cache.last_success_at == T0


def test_an_empty_snapshot_cannot_say_a_class_does_not_exist(tmp_path) -> None:
    store = make_store(tmp_path, [])
    for grade, name in ((2, "1"), (9, "zzz")):
        result = one(store, d(11, 12), grade, name)
        assert result.status is ST.NOT_YET_PUBLISHED and result.known_classes == () and result.class_match is None
    assert one(store, d(11, 1), 2, "zzz").status is ST.OUT_OF_WINDOW  # the window still speaks


def test_after_the_term_the_window_moves_on_and_everything_in_it_is_not_yet_published(tmp_path) -> None:
    """The data layer's vacation case: data once, then an empty answer that is stored because the window has
    moved past every record (40 days on, the window starts on 12-14; the last record is 12-05)."""
    store = make_store(tmp_path)
    later = T0 + dt.timedelta(days=40)
    _, outcome = collect(tmp_path, EMPTY_ANSWER, now=later)
    assert outcome.status.value == "UPDATED" and store.load().records == ()
    result = lookup(store, later + dt.timedelta(hours=1)).for_range(d(12, 12), d(12, 17), 2, "1")
    assert [day.status for day in result.days] == [DS.OUT_OF_WINDOW] * 2 + [DS.NOT_YET_PUBLISHED] * 4
    assert result.status is ST.NOT_YET_PUBLISHED and result.registered_through is None
    assert result.known_classes == () and (result.cache.window_from, result.cache.window_to) == (d(12, 14), dt.date(2027, 1, 25))


# ============================================================================== a stray row far ahead


def test_a_stray_row_far_ahead_moves_the_registered_end_and_the_days_between_become_no_data(tmp_path) -> None:
    """Pinned, not repaired. The statuses describe the snapshot, and the snapshot does hold a row on 12-15, so
    the days between the real end (12-05) and the stray are absences *before the latest registered day*. What
    keeps that from misleading is the evidence: `registered_through` names the stray day, and `others_have_rows`
    says that on those days no class has anything — a gap, not a class missing a day."""
    rows = timetable_rows() + [timetable_row(ymd(d(12, 15)), 3, "1", 1, "낙오된 행")]
    store = make_store(tmp_path, rows)
    result = lookup(store).for_range(d(12, 5), d(12, 16), 2, "1")
    statuses = {day.date: (day.status, day.others_have_rows) for day in result.days}
    assert statuses[d(12, 5)] == (DS.OK, None)
    for gap in range(6, 15):
        assert statuses[d(12, gap)] == (DS.NO_DATA, False), gap          # not NOT_YET_PUBLISHED, and day-wide
    assert statuses[d(12, 15)] == (DS.NO_DATA, True)                     # one class has a row, this one does not
    assert statuses[d(12, 16)] == (DS.NOT_YET_PUBLISHED, None)
    assert result.registered_through == d(12, 15) and result.cache.published_through == d(12, 15)
    assert lookup(store).for_date(d(12, 15), 3, "1").status is ST.OK    # and the stray row itself is served


def test_a_stray_row_in_the_past_moves_the_registered_start_only(tmp_path) -> None:
    rows = timetable_rows(days=school_days_from(d(11, 16))) + [timetable_row(ymd(d(11, 4)), 3, "1", 1, "낙오된 행")]
    store = make_store(tmp_path, rows)
    result = one(store, d(11, 9))
    assert result.status is ST.NO_DATA and result.registered_from == d(11, 4) and result.registered_through == d(12, 5)
    assert one(store, d(12, 6)).status is ST.NOT_YET_PUBLISHED


def test_the_end_of_the_registered_range_follows_the_latest_row_of_any_class(tmp_path) -> None:
    rows = timetable_rows(classes=[(2, "1")], days=school_days_from(d(11, 4))[:10]) + timetable_rows(classes=[(3, "1")])
    store = make_store(tmp_path, rows)
    assert one(store, d(12, 4)).status is ST.NO_DATA and one(store, d(12, 4)).days[0].others_have_rows is True
    assert one(store, d(12, 6)).status is ST.NOT_YET_PUBLISHED


def test_the_entries_of_a_day_are_in_period_order_whatever_the_spellings_of_the_class(tmp_path) -> None:
    rows = [
        timetable_row("20261112", 2, "1", 3, "다"), timetable_row("20261112", 2, " 1", 1, "가"),
        timetable_row("20261112", 2, "1", 2, "나"), timetable_row("20261112", 2, "1 ", 1, "하"),
    ]
    [day] = one(make_store(tmp_path, rows), d(11, 12)).days
    assert [(r.period, r.subject) for r in day.entries] == [(1, "가"), (1, "하"), (2, "나"), (3, "다")]
    assert [p for p, _ in day.by_period()] == [1, 2, 3]
