"""Builders for the timetable lookup tests.

Snapshots are made by the real refresh path (`refresh` with `FakeTransport`) from synthetic NEIS rows, so what a
lookup reads is exactly what the data layer writes. The contents are invented; only the row layout follows the
real endpoint. No test here touches the network.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Iterable

from dask.structured_lookup import (
    TIMETABLE,
    JsonSnapshotStore,
    NeisClient,
    TimetableLookup,
    refresh,
)
from tests_app.neis_support import (
    SEOUL,
    FakeTransport,
    config,
    ok,
    result_only,
    timetable_row,
)

# When the snapshot is collected. Its window is 2026-11-04 .. 2026-12-16 (today -7 days .. +35 days).
T0 = dt.datetime(2026, 11, 11, 6, 0, tzinfo=SEOUL)
LOOK = T0 + dt.timedelta(hours=2)  # the lookup's clock in most tests: two hours after the collection
WINDOW = (dt.date(2026, 11, 4), dt.date(2026, 12, 16))
CLASSES = ((2, "1"), (2, "2"), (3, "1"))
EMPTY_ANSWER = result_only("INFO-200")


def d(month: int, day: int) -> dt.date:
    return dt.date(2026, month, day)


def ymd(day: dt.date) -> str:
    return day.strftime("%Y%m%d")


def school_days(first: dt.date | None = None, last: dt.date | None = None) -> list[dt.date]:
    """Monday to Saturday between the two dates (default 11-04 .. 12-05). Sundays have no rows, as in the
    real data."""
    first, last = first or d(11, 4), last or d(12, 5)
    days, day = [], first
    while day <= last:
        if day.weekday() != 6:
            days.append(day)
        day += dt.timedelta(days=1)
    return days


def timetable_rows(
    classes: Iterable[tuple[int, str]] = CLASSES,
    days: Iterable[dt.date] | None = None,
    periods: Iterable[int] = (1, 2, 3),
    *,
    subject: Callable[[int, str, dt.date, int], str] | None = None,
    skip: Iterable[tuple[int, str, dt.date]] = (),
) -> list[dict]:
    """One row per class, day and period. `skip` leaves out a whole class-day."""
    skipped = set(skip)
    name = subject or (lambda g, c, day, p: f"{g}-{c} {day:%m%d} P{p}")
    rows = []
    for grade, class_name in classes:
        for day in days if days is not None else school_days():
            if (grade, class_name, day) in skipped:
                continue
            for period in periods:
                rows.append(
                    timetable_row(ymd(day), grade, class_name, period, name(grade, class_name, day, period))
                )
    return rows


def collect(tmp_path, answer: bytes, *, now: dt.datetime = T0):
    """Run the real refresh once with `answer`; returns (store, outcome)."""
    store = JsonSnapshotStore(tmp_path, TIMETABLE)
    client = NeisClient(config(), transport=FakeTransport(answer), sleep=lambda _s: None)
    outcome = refresh(client, store, TIMETABLE, window=TIMETABLE.window_for(now.date()), now=now)
    return store, outcome


def make_store(tmp_path, rows: list[dict] | None = None, *, now: dt.datetime = T0) -> JsonSnapshotStore:
    """A snapshot of `rows` (the standard rows by default; `[]` makes an empty snapshot) collected at `now`."""
    rows = timetable_rows() if rows is None else rows
    answer = ok("hisTimetable", rows) if rows else EMPTY_ANSWER
    store, outcome = collect(tmp_path, answer, now=now)
    assert outcome.status.value in ("UPDATED", "UNCHANGED"), outcome
    return store


def lookup(store: JsonSnapshotStore, now: dt.datetime = LOOK, **kwargs) -> TimetableLookup:
    return TimetableLookup(store, clock=lambda: now, **kwargs)
