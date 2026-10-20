"""Meal lookup over the cached NEIS snapshot — today, tomorrow, a date, a week.

This is an internal capability. It is not wired to the chat pipeline and produces
no `AssistantResult`: how a structured answer reaches the user is a separate,
unapproved contract step. The result types below carry what that step will need —
source, collection time, freshness — as data.

A day can be answered in six different ways and they are never merged:

    OK                  meals found (only the meal types NEIS has — none invented)
    NO_DATA             NEIS has published past this date and has nothing for it
                        (weekend, holiday, a meal type the school does not serve)
    NOT_YET_PUBLISHED   the date is after the latest published meal: unknown
    OUT_OF_WINDOW       the date is outside the cached academic year
    STALE_REFUSED       the cache is older than the hard limit: no meals are returned
    CACHE_UNAVAILABLE   no usable cache (never fetched, or the file is corrupt)

An outage is therefore never reported as "no meal today": while the provider is
down the last good snapshot keeps answering until it crosses the freshness limit,
and after that the answer is STALE_REFUSED, which says the data is not current.

"Week" is Monday–Sunday of the week containing the date. Dates are Asia/Seoul.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from zoneinfo import ZoneInfo

from dask.structured_lookup.errors import SnapshotCorruptError
from dask.structured_lookup.models import MEAL_SOURCE, MealRecord, MealType
from dask.structured_lookup.snapshot import MEALS, JsonSnapshotStore, Snapshot

__all__ = [
    "KST",
    "CacheInfo",
    "DayLookup",
    "DayStatus",
    "Freshness",
    "FreshnessPolicy",
    "MealLookup",
    "WeekLookup",
]

KST = ZoneInfo("Asia/Seoul")


class DayStatus(StrEnum):
    OK = "OK"
    NO_DATA = "NO_DATA"
    NOT_YET_PUBLISHED = "NOT_YET_PUBLISHED"
    OUT_OF_WINDOW = "OUT_OF_WINDOW"
    STALE_REFUSED = "STALE_REFUSED"
    CACHE_UNAVAILABLE = "CACHE_UNAVAILABLE"


class Freshness(StrEnum):
    FRESH = "FRESH"
    STALE_WARNING = "STALE_WARNING"
    STALE_REFUSED = "STALE_REFUSED"
    UNAVAILABLE = "UNAVAILABLE"


@dataclass(frozen=True, slots=True)
class FreshnessPolicy:
    """Age of the last *successful* fetch. Defaults suit a daily refresh timer."""

    warn_after: dt.timedelta = dt.timedelta(hours=48)
    refuse_after: dt.timedelta = dt.timedelta(days=7)

    def __post_init__(self) -> None:
        if not dt.timedelta(0) < self.warn_after <= self.refuse_after:
            raise ValueError("require 0 < warn_after <= refuse_after")

    def classify(self, age: dt.timedelta) -> Freshness:
        if age > self.refuse_after:
            return Freshness.STALE_REFUSED
        if age > self.warn_after:
            return Freshness.STALE_WARNING
        return Freshness.FRESH


@dataclass(frozen=True, slots=True)
class CacheInfo:
    """What the user-facing step needs to state provenance and currency."""

    source: str
    freshness: Freshness
    created_at: dt.datetime | None = None
    last_success_at: dt.datetime | None = None
    last_changed_at: dt.datetime | None = None
    last_attempt_at: dt.datetime | None = None
    last_error_code: str | None = None  # the most recent refresh failed, if set
    published_through: dt.date | None = None
    # The cached academic-year window: a date outside it is OUT_OF_WINDOW (it is unknown, not absent).
    window_from: dt.date | None = None
    window_to: dt.date | None = None


@dataclass(frozen=True, slots=True)
class DayLookup:
    date: dt.date
    status: DayStatus
    meals: tuple[MealRecord, ...]
    cache: CacheInfo

    @property
    def stale_warning(self) -> bool:
        return self.cache.freshness is Freshness.STALE_WARNING


@dataclass(frozen=True, slots=True)
class WeekLookup:
    monday: dt.date
    days: tuple[DayLookup, ...]
    cache: CacheInfo


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


class MealLookup:
    def __init__(
        self,
        store: JsonSnapshotStore,
        *,
        policy: FreshnessPolicy = FreshnessPolicy(),
        clock: Callable[[], dt.datetime] = _default_clock,
    ) -> None:
        if store.spec is not MEALS:  # a wrong store is a wiring bug
            raise ValueError("MealLookup needs the meals snapshot store")
        self._store = store
        self._policy = policy
        self._clock = clock

    def today(self) -> DayLookup:
        return self.for_date(self._clock().astimezone(KST).date())

    def tomorrow(self) -> DayLookup:
        return self.for_date(self._clock().astimezone(KST).date() + dt.timedelta(days=1))

    def for_date(self, date: dt.date, meal_type: MealType | None = None) -> DayLookup:
        snapshot, cache = self._load()
        return self._day(snapshot, cache, date, meal_type)

    def week_of(self, date: dt.date, meal_type: MealType | None = None) -> WeekLookup:
        monday = date - dt.timedelta(days=date.weekday())
        snapshot, cache = self._load()
        days = tuple(
            self._day(snapshot, cache, monday + dt.timedelta(days=i), meal_type) for i in range(7)
        )
        return WeekLookup(monday=monday, days=days, cache=cache)

    def this_week(self, meal_type: MealType | None = None) -> WeekLookup:
        return self.week_of(self._clock().astimezone(KST).date(), meal_type)

    # -- internals ---------------------------------------------------------

    def _load(self) -> tuple[Snapshot | None, CacheInfo]:
        status = self._store.load_status() or {}
        attempt = _parse_time(status.get("last_attempt_at"))
        error = (status.get("last_error") or {}).get("code") if status else None
        try:
            snapshot = self._store.load()
        except SnapshotCorruptError:
            snapshot = None
        if snapshot is None:
            return None, CacheInfo(
                source=MEAL_SOURCE,
                freshness=Freshness.UNAVAILABLE,
                last_attempt_at=attempt,
                last_error_code=error,
            )
        age = self._clock() - snapshot.last_success_at
        return snapshot, CacheInfo(
            source=MEAL_SOURCE,
            freshness=self._policy.classify(age),
            created_at=snapshot.created_at,
            last_success_at=snapshot.last_success_at,
            last_changed_at=snapshot.last_changed_at,
            last_attempt_at=attempt,
            last_error_code=error,
            published_through=snapshot.latest_record_date,
            window_from=snapshot.window_from,
            window_to=snapshot.window_to,
        )

    @staticmethod
    def _day(
        snapshot: Snapshot | None, cache: CacheInfo, date: dt.date, meal_type: MealType | None
    ) -> DayLookup:
        def result(status: DayStatus, meals: tuple[MealRecord, ...] = ()) -> DayLookup:
            return DayLookup(date=date, status=status, meals=meals, cache=cache)

        if snapshot is None:
            return result(DayStatus.CACHE_UNAVAILABLE)
        if cache.freshness is Freshness.STALE_REFUSED:
            return result(DayStatus.STALE_REFUSED)
        if not snapshot.window_from <= date <= snapshot.window_to:
            return result(DayStatus.OUT_OF_WINDOW)
        meals = tuple(
            m
            for m in snapshot.records
            if m.date == date and (meal_type is None or m.meal_type is meal_type)
        )
        if meals:
            return result(DayStatus.OK, meals)
        published = snapshot.latest_record_date
        if published is None or date > published:
            return result(DayStatus.NOT_YET_PUBLISHED)
        return result(DayStatus.NO_DATA)


def _parse_time(value: object) -> dt.datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return dt.datetime.fromisoformat(value)
    except ValueError:
        return None
