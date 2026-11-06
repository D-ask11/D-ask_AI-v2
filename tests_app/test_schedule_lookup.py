"""ScheduleLookup over a real JSON snapshot built from NEIS-shaped rows (no network)."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    NeisClient,
    ScheduleLookup,
    ScheduleRecord,
    ScheduleStatus,
    applies_to_grade,
    refresh,
)
from dask.structured_lookup.meal_lookup import Freshness, FreshnessPolicy
from tests_app.neis_support import SEOUL, FakeTransport, config, ok, schedule_row
from tests_app.structured_schedule_scenarios import FETCHED, ROWS, WINDOW, build_lookup

D = dt.date
H = dt.timedelta


def lookup_for(tmp: Path, rows, *, now_after: dt.timedelta = H(hours=2), window=WINDOW):
    store = JsonSnapshotStore(tmp, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", rows)), sleep=lambda _s: None)
    refresh(client, store, SCHEDULE, window=window, now=FETCHED)
    return ScheduleLookup(store, policy=FreshnessPolicy(), clock=lambda: FETCHED + now_after), store


def test_a_single_date_returns_its_events_sorted(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    found = lookup.for_date(D(2026, 11, 6))
    assert found.status is ScheduleStatus.OK
    assert [e.event_name for e in found.events] == ["재량휴업일", "프로젝트 발표회"]
    assert found.cache.source.endswith("SchoolSchedule")


def test_today_and_tomorrow_follow_the_clock_in_seoul(tmp_path: Path) -> None:
    store = JsonSnapshotStore(tmp_path, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", ROWS)), sleep=lambda _s: None)
    refresh(client, store, SCHEDULE, window=WINDOW, now=dt.datetime(2026, 11, 5, 22, 0, tzinfo=dt.UTC))
    # 2026-11-05 23:30 UTC is already 11-06 08:30 in Seoul.
    clock = lambda: dt.datetime(2026, 11, 5, 23, 30, tzinfo=dt.UTC)  # noqa: E731
    lookup = ScheduleLookup(store, clock=clock)
    assert lookup.today().first == D(2026, 11, 6)
    assert lookup.tomorrow().first == D(2026, 11, 7)
    assert [e.event_name for e in lookup.tomorrow().events] == ["토요휴업일"]


def test_this_week_is_monday_to_sunday(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    week = lookup.week_of(D(2026, 11, 6))  # a Friday
    assert (week.first, week.last) == (D(2026, 11, 2), D(2026, 11, 8))
    assert {e.date for e in week.events} == {D(2026, 11, 2), D(2026, 11, 4), D(2026, 11, 5), D(2026, 11, 6), D(2026, 11, 7)}
    assert lookup.week_of(D(2026, 11, 8)).first == D(2026, 11, 2)  # a Sunday belongs to the week before


def test_a_date_range_includes_both_ends(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    found = lookup.for_range(D(2026, 11, 4), D(2026, 11, 6))
    assert {e.date for e in found.events} == {D(2026, 11, 4), D(2026, 11, 5), D(2026, 11, 6)}
    with pytest.raises(ValueError):
        lookup.for_range(D(2026, 11, 6), D(2026, 11, 4))


def test_several_events_on_one_day_are_all_returned(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    assert len(lookup.for_date(D(2026, 11, 6)).events) == 2


def test_a_day_without_events_inside_the_window_is_no_data(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    found = lookup.for_date(D(2026, 11, 8))
    assert found.status is ScheduleStatus.NO_DATA and found.events == ()
    assert found.cache.published_through is None  # the last event date is never a publication marker


def test_there_is_no_not_yet_published_status() -> None:
    assert "NOT_YET_PUBLISHED" not in {s.value for s in ScheduleStatus}


def test_days_after_the_last_event_but_inside_the_window_are_still_no_data(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)  # the last event is 2027-02-26, the window ends 2027-02-28
    assert lookup.for_date(D(2027, 2, 27)).status is ScheduleStatus.NO_DATA
    only_early = [schedule_row("20260302", "개학식")]
    early, _ = lookup_for(tmp_path / "early", only_early)
    assert early.for_date(D(2026, 12, 1)).status is ScheduleStatus.NO_DATA  # months after the only event


# -- grades ------------------------------------------------------------------


def test_applies_to_grade_reads_only_y_and_n() -> None:
    record = ScheduleRecord(
        date=D(2026, 11, 2), event_name="x", academic_year=2026, day_type="해당없음",
        grade_flags={1: "Y", 2: "N", 3: "", 4: "*"},
    )
    assert applies_to_grade(record, 1) is True
    assert applies_to_grade(record, 2) is False
    assert applies_to_grade(record, 3) is None  # empty is not read
    assert applies_to_grade(record, 4) is None  # `*` is not read
    assert applies_to_grade(record, 5) is None  # absent


def test_a_grade_filter_keeps_only_events_flagged_y_and_counts_the_rest(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    week = lookup.week_of(D(2026, 11, 2), grade=2)
    assert [e.event_name for e in week.events] == ["교육과정설명회", "진로체험의 날", "재량휴업일", "프로젝트 발표회", "토요휴업일"]
    assert week.omitted_by_grade == 1  # 전국연합학력평가 is grade 1 only
    assert lookup.week_of(D(2026, 11, 2)).omitted_by_grade == 0  # no grade asked → nothing omitted


def test_a_grade_filter_with_only_other_grades_events_is_no_data_with_the_count(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    found = lookup.for_date(D(2026, 11, 5), grade=1)  # 진로체험의 날 is grade 2 only
    assert found.status is ScheduleStatus.NO_DATA and found.omitted_by_grade == 1


def test_star_flags_are_never_treated_as_applying(tmp_path: Path) -> None:
    lookup, _ = lookup_for(tmp_path, [schedule_row("20261102", "행사", grades="YYY")])
    assert lookup.for_date(D(2026, 11, 2), grade=1).status is ScheduleStatus.OK
    star_only = [schedule_row("20261102", "행사", grades="***")]
    other, _ = lookup_for(tmp_path / "star", star_only)
    found = other.for_date(D(2026, 11, 2), grade=1)
    assert found.status is ScheduleStatus.NO_DATA and found.omitted_by_grade == 1


# -- academic-year boundary ---------------------------------------------------


def test_the_window_edges_are_inside_and_the_next_day_is_outside(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    assert lookup.for_date(D(2027, 2, 28)).status is ScheduleStatus.NO_DATA   # last day of the window
    assert lookup.for_date(D(2027, 3, 1)).status is ScheduleStatus.OUT_OF_WINDOW
    assert lookup.for_date(D(2026, 3, 1)).status is ScheduleStatus.NO_DATA    # first day of the window
    assert lookup.for_date(D(2026, 2, 28)).status is ScheduleStatus.OUT_OF_WINDOW


def test_a_range_across_the_boundary_is_answered_for_the_part_inside(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    across = lookup.for_range(D(2027, 2, 26), D(2027, 3, 4))
    assert across.status is ScheduleStatus.OK
    assert [e.event_name for e in across.events] == ["종업식"]
    assert lookup.for_range(D(2027, 2, 27), D(2027, 3, 4)).status is ScheduleStatus.NO_DATA
    assert lookup.for_range(D(2027, 3, 1), D(2027, 3, 7)).status is ScheduleStatus.OUT_OF_WINDOW


# -- cache state ---------------------------------------------------------------


def test_no_cache_is_unavailable_not_no_data(tmp_path: Path) -> None:
    lookup = ScheduleLookup(JsonSnapshotStore(tmp_path, SCHEDULE), clock=lambda: FETCHED)
    found = lookup.for_date(D(2026, 11, 6))
    assert found.status is ScheduleStatus.CACHE_UNAVAILABLE and found.events == ()
    assert found.cache.freshness is Freshness.UNAVAILABLE


def test_a_corrupt_cache_is_unavailable_not_no_data(tmp_path: Path) -> None:
    lookup, store = build_lookup(tmp_path)
    store.snapshot_path.write_text("{not json", encoding="utf-8")
    assert lookup.for_date(D(2026, 11, 6)).status is ScheduleStatus.CACHE_UNAVAILABLE


def test_a_tampered_cache_is_unavailable(tmp_path: Path) -> None:
    lookup, store = build_lookup(tmp_path)
    document = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    document["records"][0]["event_name"] = "바뀐 행사"  # the recorded hash no longer matches
    store.snapshot_path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf-8")
    assert lookup.for_date(D(2026, 11, 6)).status is ScheduleStatus.CACHE_UNAVAILABLE


def test_an_old_cache_warns_and_a_too_old_one_is_refused(tmp_path: Path) -> None:
    fresh, _ = build_lookup(tmp_path / "a", clock_after=H(hours=2))
    assert fresh.for_date(D(2026, 11, 6)).cache.freshness is Freshness.FRESH
    warn, _ = build_lookup(tmp_path / "b", clock_after=H(days=3))
    found = warn.for_date(D(2026, 11, 6))
    assert found.status is ScheduleStatus.OK and found.stale_warning
    refused, _ = build_lookup(tmp_path / "c", clock_after=H(days=8))
    gone = refused.for_date(D(2026, 11, 6))
    assert gone.status is ScheduleStatus.STALE_REFUSED and gone.events == ()  # no event is returned


def test_a_failed_refresh_keeps_answering_from_the_last_good_snapshot(tmp_path: Path) -> None:
    lookup, store = build_lookup(tmp_path)
    from tests_app.neis_support import timeout_error

    bad = NeisClient(config(), transport=FakeTransport(*[timeout_error()] * 6), sleep=lambda _s: None)
    refresh(bad, store, SCHEDULE, window=WINDOW, now=FETCHED + H(hours=1))
    found = lookup.for_date(D(2026, 11, 6))
    assert found.status is ScheduleStatus.OK and found.cache.last_error_code is not None
    assert found.cache.last_success_at == FETCHED  # freshness is judged on the last *success*


def test_the_lookup_refuses_the_wrong_store(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        ScheduleLookup(JsonSnapshotStore(tmp_path, MEALS))


def test_the_lookup_never_calls_the_network(tmp_path: Path) -> None:
    """It is constructed from a store alone: there is no client, key or transport to call."""
    lookup, _ = build_lookup(tmp_path)
    assert not hasattr(lookup, "_client") and "client" not in ScheduleLookup.__init__.__code__.co_varnames


def test_utc_clock_inputs_are_accepted(tmp_path: Path) -> None:
    store = JsonSnapshotStore(tmp_path, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", ROWS)), sleep=lambda _s: None)
    refresh(client, store, SCHEDULE, window=WINDOW, now=FETCHED)
    lookup = ScheduleLookup(store, clock=lambda: dt.datetime(2026, 10, 19, 7, 0, tzinfo=dt.UTC))
    assert lookup.for_date(D(2026, 11, 6)).cache.freshness is Freshness.FRESH
    assert SEOUL.utcoffset(None) == H(hours=9)
