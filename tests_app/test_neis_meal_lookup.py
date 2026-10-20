"""Meal lookup over a cached snapshot: today / tomorrow / date / week, and every non-answer."""

from __future__ import annotations

import datetime as dt

import pytest

from dask.structured_lookup import (
    MEALS,
    DayStatus,
    Freshness,
    FreshnessPolicy,
    JsonSnapshotStore,
    MealLookup,
    MealType,
    NeisClient,
    refresh,
)
from tests_app.neis_support import SEOUL, FakeTransport, config, meal_row, ok, timeout_error

WINDOW = (dt.date(2026, 3, 1), dt.date(2027, 2, 28))
FETCHED = dt.datetime(2026, 10, 19, 6, 0, tzinfo=SEOUL)  # a Monday


def _rows() -> list[dict]:
    rows = []
    for d in (19, 20, 21, 22, 23):  # Mon–Fri: all three meals
        rows += [meal_row(f"202610{d}", c, dishes=f"{n}{d}밥 (1)") for c, n in (("1", "조"), ("2", "중"), ("3", "석"))]
    rows += [meal_row("20261024", "1", dishes="토조식 (1)"), meal_row("20261024", "2", dishes="토중식 (1)")]
    rows.append(meal_row("20261026", "2", dishes="월중식 (1)"))
    return rows  # Sat 24th: no dinner; Sun 25th: nothing, yet NEIS published past it (26th)


@pytest.fixture
def store(tmp_path) -> JsonSnapshotStore:
    s = JsonSnapshotStore(tmp_path, MEALS)
    client = NeisClient(
        config(), transport=FakeTransport(ok("mealServiceDietInfo", _rows())), sleep=lambda _x: None
    )
    refresh(client, s, MEALS, window=WINDOW, now=FETCHED)
    return s


def lookup(store, now=FETCHED + dt.timedelta(hours=2), **policy) -> MealLookup:
    return MealLookup(store, policy=FreshnessPolicy(**policy), clock=lambda: now)


def names(day) -> dict[str, list[str]]:
    return {m.meal_type.value: [d.name for d in m.dishes] for m in day.meals}


def test_today_returns_all_three_meal_types(store) -> None:
    day = lookup(store).today()
    assert day.date == dt.date(2026, 10, 19) and day.status is DayStatus.OK
    assert names(day) == {"조식": ["조19밥"], "중식": ["중19밥"], "석식": ["석19밥"]}
    assert day.cache.source.startswith("NEIS") and day.cache.last_success_at == FETCHED
    assert day.cache.created_at == FETCHED


def test_tomorrow_and_a_given_date(store) -> None:
    lk = lookup(store)
    assert lk.tomorrow().date == dt.date(2026, 10, 20) and names(lk.tomorrow())["중식"] == ["중20밥"]
    assert names(lk.for_date(dt.date(2026, 10, 22)))["석식"] == ["석22밥"]


def test_today_is_judged_in_seoul_time_not_utc(store) -> None:
    utc_evening = dt.datetime(2026, 10, 19, 16, 30, tzinfo=dt.UTC)  # already the 20th in Seoul
    assert lookup(store, utc_evening).today().date == dt.date(2026, 10, 20)


def test_a_meal_type_filter_returns_only_that_type(store) -> None:
    day = lookup(store).for_date(dt.date(2026, 10, 20), MealType.LUNCH)
    assert [m.meal_type for m in day.meals] == [MealType.LUNCH]


def test_a_meal_the_school_did_not_serve_is_not_invented(store) -> None:
    saturday = lookup(store).for_date(dt.date(2026, 10, 24))
    assert set(names(saturday)) == {"조식", "중식"}
    no_dinner = lookup(store).for_date(dt.date(2026, 10, 24), MealType.DINNER)
    assert no_dinner.status is DayStatus.NO_DATA and no_dinner.meals == ()


def test_a_day_inside_the_published_range_with_no_meals_is_no_data(store) -> None:
    sunday = lookup(store).for_date(dt.date(2026, 10, 25))
    assert sunday.status is DayStatus.NO_DATA and sunday.meals == ()


def test_a_day_after_the_latest_published_meal_is_not_yet_published_not_no_data(store) -> None:
    day = lookup(store).for_date(dt.date(2026, 11, 2))
    assert day.status is DayStatus.NOT_YET_PUBLISHED and day.meals == ()


def test_a_day_outside_the_cached_academic_year_is_out_of_window(store) -> None:
    assert lookup(store).for_date(dt.date(2027, 3, 2)).status is DayStatus.OUT_OF_WINDOW
    assert lookup(store).for_date(dt.date(2026, 2, 27)).status is DayStatus.OUT_OF_WINDOW


def test_the_week_is_monday_to_sunday(store) -> None:
    week = lookup(store).week_of(dt.date(2026, 10, 22))  # a Thursday
    assert week.monday == dt.date(2026, 10, 19) and len(week.days) == 7
    assert [d.status for d in week.days] == [
        *[DayStatus.OK] * 6,  # Mon..Sat
        DayStatus.NO_DATA,  # Sun: NEIS published past it (Mon 26th), nothing served
    ]
    assert lookup(store).this_week().monday == dt.date(2026, 10, 19)


def test_a_week_past_the_published_range_is_not_yet_published(store) -> None:
    week = lookup(store).week_of(dt.date(2026, 11, 9))
    assert {d.status for d in week.days} == {DayStatus.NOT_YET_PUBLISHED}


# -- freshness and failure ---------------------------------------------------


def test_an_old_cache_answers_with_a_warning(store) -> None:
    day = lookup(store, FETCHED + dt.timedelta(days=3)).for_date(dt.date(2026, 10, 20))
    assert day.status is DayStatus.OK and day.stale_warning
    assert day.cache.freshness is Freshness.STALE_WARNING


def test_a_very_old_cache_is_refused_not_served(store) -> None:
    day = lookup(store, FETCHED + dt.timedelta(days=8)).for_date(dt.date(2026, 10, 20))
    assert day.status is DayStatus.STALE_REFUSED and day.meals == ()
    assert day.cache.freshness is Freshness.STALE_REFUSED
    assert day.cache.last_success_at == FETCHED  # still told when it was last good


def test_no_cache_is_unavailable_not_no_data(tmp_path) -> None:
    day = lookup(JsonSnapshotStore(tmp_path, MEALS)).today()
    assert day.status is DayStatus.CACHE_UNAVAILABLE
    assert day.cache.freshness is Freshness.UNAVAILABLE


def test_a_corrupt_cache_is_unavailable(store) -> None:
    store.snapshot_path.write_text("{oops", encoding="utf-8")
    assert lookup(store).today().status is DayStatus.CACHE_UNAVAILABLE


def test_an_api_outage_keeps_serving_the_last_good_data_and_says_so(store) -> None:
    later = FETCHED + dt.timedelta(hours=20)
    client = NeisClient(config(), transport=FakeTransport(timeout_error()), sleep=lambda _x: None)
    refresh(client, store, MEALS, window=WINDOW, now=later)
    day = lookup(store, later + dt.timedelta(minutes=1)).for_date(dt.date(2026, 10, 20))
    assert day.status is DayStatus.OK  # not "no meal": the data is old, not absent
    assert day.cache.last_success_at == FETCHED and day.cache.last_attempt_at == later
    assert day.cache.last_error_code == "NEIS_TRANSPORT"


def test_the_freshness_policy_validates_itself() -> None:
    with pytest.raises(ValueError):
        FreshnessPolicy(warn_after=dt.timedelta(days=2), refuse_after=dt.timedelta(days=1))


def test_a_schedule_store_cannot_back_a_meal_lookup(tmp_path) -> None:
    from dask.structured_lookup import SCHEDULE

    with pytest.raises(ValueError):
        MealLookup(JsonSnapshotStore(tmp_path, SCHEDULE))
