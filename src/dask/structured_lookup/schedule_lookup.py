"""Academic-schedule lookup over the cached NEIS snapshot — a day, a week, a date range.

Internal capability, like `meal_lookup`: it reads the local snapshot file only (it never builds a
`NeisClient` and never needs `NEIS_API_KEY`) and produces no `AssistantResult`. How the answer reaches
the user is the Application layer's job (`dask.application.structured_schedule`).

A range can be answered in five ways and they are never merged:

    OK                  at least one event is registered in the range (and, when a grade was
                        asked for, applies to that grade)
    NO_DATA             the range lies inside the cached academic year and NEIS has no event for it
    OUT_OF_WINDOW       the whole range is outside the cached academic year: unknown, not absent
    STALE_REFUSED       the cache is older than the hard limit: nothing is returned
    CACHE_UNAVAILABLE   no usable cache (never fetched, or the file is corrupt)

There is deliberately **no** NOT_YET_PUBLISHED. The meal lookup can say "NEIS has published past this
date" because meals are published day by day and the latest meal date is a publication marker. A school
schedule is published for the whole academic year at once, and the date of the last *event* says
nothing about what NEIS has published: using it that way would call the quiet weeks after the last
event "not yet published". Inside the cached window a date without events is NO_DATA — "NEIS has no
event registered", which is all the data can say.

Grade flags. NEIS gives a `Y` / `N` / `*` per grade. Observed on the school's real snapshot
(2026-11-06): grades 1–3 carry `Y` or `N`, grades 4–6 carry `*` on every row. Only `Y` and `N` are
interpreted ("the event applies" / "does not apply"); `*` and anything else is never read as either, so
a grade filter keeps an event only when its flag for that grade is exactly `Y`.

"Week" is Monday–Sunday of the week containing the date. Dates are Asia/Seoul.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from dask.structured_lookup.errors import SnapshotCorruptError
from dask.structured_lookup.meal_lookup import (
    KST,
    CacheInfo,
    Freshness,
    FreshnessPolicy,
    _parse_time,
)
from dask.structured_lookup.models import SCHEDULE_SOURCE, ScheduleRecord
from dask.structured_lookup.snapshot import SCHEDULE, JsonSnapshotStore, Snapshot

__all__ = [
    "ScheduleLookup",
    "ScheduleStatus",
    "RangeLookup",
    "applies_to_grade",
]


class ScheduleStatus(StrEnum):
    OK = "OK"
    NO_DATA = "NO_DATA"
    OUT_OF_WINDOW = "OUT_OF_WINDOW"
    STALE_REFUSED = "STALE_REFUSED"
    CACHE_UNAVAILABLE = "CACHE_UNAVAILABLE"


@dataclass(frozen=True, slots=True)
class RangeLookup:
    """`first`..`last` inclusive. `events` are sorted by (date, name) and never invented.

    `omitted_by_grade` is set only when a grade was asked for: how many events in the range were
    left out because their flag for that grade is not `Y`.
    """

    first: dt.date
    last: dt.date
    status: ScheduleStatus
    events: tuple[ScheduleRecord, ...]
    cache: CacheInfo
    grade: int | None = None
    omitted_by_grade: int = 0

    @property
    def stale_warning(self) -> bool:
        return self.cache.freshness is Freshness.STALE_WARNING


def applies_to_grade(record: ScheduleRecord, grade: int) -> bool | None:
    """`True` for NEIS `Y`, `False` for `N`, `None` for `*`, empty or anything else (not interpreted)."""
    flag = record.grade_flags.get(grade)
    if flag == "Y":
        return True
    if flag == "N":
        return False
    return None


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


class ScheduleLookup:
    def __init__(
        self,
        store: JsonSnapshotStore,
        *,
        policy: FreshnessPolicy = FreshnessPolicy(),
        clock: Callable[[], dt.datetime] = _default_clock,
    ) -> None:
        if store.spec is not SCHEDULE:  # a wrong store is a wiring bug
            raise ValueError("ScheduleLookup needs the schedule snapshot store")
        self._store = store
        self._policy = policy
        self._clock = clock

    def today(self, grade: int | None = None) -> RangeLookup:
        return self.for_date(self._clock().astimezone(KST).date(), grade)

    def tomorrow(self, grade: int | None = None) -> RangeLookup:
        return self.for_date(self._clock().astimezone(KST).date() + dt.timedelta(days=1), grade)

    def for_date(self, date: dt.date, grade: int | None = None) -> RangeLookup:
        return self.for_range(date, date, grade)

    def week_of(self, date: dt.date, grade: int | None = None) -> RangeLookup:
        monday = date - dt.timedelta(days=date.weekday())
        return self.for_range(monday, monday + dt.timedelta(days=6), grade)

    def this_week(self, grade: int | None = None) -> RangeLookup:
        return self.week_of(self._clock().astimezone(KST).date(), grade)

    def for_range(
        self, first: dt.date, last: dt.date, grade: int | None = None
    ) -> RangeLookup:
        if last < first:
            raise ValueError("last must not be before first")
        snapshot, cache = self._load()

        def result(
            status: ScheduleStatus,
            events: tuple[ScheduleRecord, ...] = (),
            omitted: int = 0,
        ) -> RangeLookup:
            return RangeLookup(first, last, status, events, cache, grade, omitted)

        if snapshot is None:
            return result(ScheduleStatus.CACHE_UNAVAILABLE)
        if cache.freshness is Freshness.STALE_REFUSED:
            return result(ScheduleStatus.STALE_REFUSED)
        if last < snapshot.window_from or first > snapshot.window_to:
            return result(ScheduleStatus.OUT_OF_WINDOW)

        in_range = tuple(r for r in snapshot.records if first <= r.date <= last)
        if grade is None:
            kept, omitted = in_range, 0
        else:
            kept = tuple(r for r in in_range if applies_to_grade(r, grade) is True)
            omitted = len(in_range) - len(kept)
        return result(ScheduleStatus.OK if kept else ScheduleStatus.NO_DATA, kept, omitted)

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
                source=SCHEDULE_SOURCE,
                freshness=Freshness.UNAVAILABLE,
                last_attempt_at=attempt,
                last_error_code=error,
            )
        age = self._clock() - snapshot.last_success_at
        return snapshot, CacheInfo(
            source=SCHEDULE_SOURCE,
            freshness=self._policy.classify(age),
            created_at=snapshot.created_at,
            last_success_at=snapshot.last_success_at,
            last_changed_at=snapshot.last_changed_at,
            last_attempt_at=attempt,
            last_error_code=error,
            # Deliberately not the latest event date: for a schedule that is not a publication marker.
            published_through=None,
            window_from=snapshot.window_from,
            window_to=snapshot.window_to,
        )
