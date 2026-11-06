"""The SCHEDULE contract scenarios, built from the backend's real schedule path.

NEIS-shaped rows → `parse_schedule_rows` → `refresh` (JSON snapshot) → `ScheduleLookup` →
`project_schedule` → the real API mapper. Every golden file under
`docs/product/contracts/structured-schedule-v1/` is the output of one scenario here;
`tests_app/test_structured_schedule_contract.py` fails if a file and its scenario disagree.
Event names are synthetic (the dates and flags exercise every status).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

from dask.api.v1.mappers import to_structured_response
from dask.application.structured_schedule import project_schedule
from dask.structured_lookup import SCHEDULE, JsonSnapshotStore, NeisClient, ScheduleLookup, refresh
from dask.structured_lookup.meal_lookup import FreshnessPolicy
from tests_app.neis_support import SEOUL, FakeTransport, config, ok, schedule_row
from tests_app.structured_meal_scenarios import bundle_sha256 as _bundle_sha256
from tests_app.structured_meal_scenarios import format_golden

__all__ = [
    "CONTRACT_DIR", "FETCHED", "ORGANIZATION", "ROWS", "SCENARIOS", "WINDOW",
    "build_lookup", "bundle_sha256", "format_golden", "structured_json",
]

WINDOW = (dt.date(2026, 3, 1), dt.date(2027, 2, 28))
FETCHED = dt.datetime(2026, 10, 19, 15, 0, tzinfo=SEOUL)  # 06:00 UTC — the contract publishes UTC
ORGANIZATION = "대덕소프트웨어마이스터고등학교"
CONTRACT_DIR = (
    Path(__file__).resolve().parent.parent / "docs" / "product" / "contracts" / "structured-schedule-v1"
)

ROWS = [
    schedule_row("20261102", "전국연합학력평가", grades="YNN"),            # Monday: grade 1 only
    schedule_row("20261104", "교육과정설명회", grades="YYY"),
    schedule_row("20261105", "진로체험의 날", grades="NYN"),               # grade 2 only
    schedule_row("20261106", "재량휴업일", day_type="휴업일", grades="YYY"),
    schedule_row("20261106", "프로젝트 발표회", grades="NYY"),             # two events on one day
    schedule_row("20261107", "토요휴업일", day_type="휴업일", grades="YYY"),  # Saturday filler row
    schedule_row("20261109", "졸업생 초청 특강", grades="YYN"),
    schedule_row("20261226", "겨울방학식", grades="YYY"),
    schedule_row("20270226", "종업식", grades="YYY"),                      # inside the window, 2 days before its end
]


def build_lookup(
    tmp: Path, *, clock_after: dt.timedelta = dt.timedelta(hours=2)
) -> tuple[ScheduleLookup, JsonSnapshotStore]:
    store = JsonSnapshotStore(tmp, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(ok("SchoolSchedule", ROWS)), sleep=lambda _s: None)
    refresh(client, store, SCHEDULE, window=WINDOW, now=FETCHED)
    lookup = ScheduleLookup(store, policy=FreshnessPolicy(), clock=lambda: FETCHED + clock_after)
    return lookup, store


def structured_json(
    tmp: Path, first: dt.date, last: dt.date, *, grade: int | None = None,
    clock_after: dt.timedelta = dt.timedelta(hours=2),
) -> dict[str, Any]:
    lookup, _ = build_lookup(tmp, clock_after=clock_after)
    result = project_schedule(lookup.for_range(first, last, grade), organization=ORGANIZATION)
    # Through the real API mapper and serializer: what a client receives.
    return to_structured_response(result).model_dump(mode="json")


def bundle_sha256(directory: Path = CONTRACT_DIR) -> str:
    return _bundle_sha256(directory)


D = dt.date
SCENARIOS: dict[str, Callable[[Path], dict[str, Any]]] = {
    "schedule-ok-day": lambda p: structured_json(p, D(2026, 11, 6), D(2026, 11, 6)),
    "schedule-ok-week-with-quiet-days": lambda p: structured_json(p, D(2026, 11, 2), D(2026, 11, 8)),
    "schedule-ok-grade-filtered": lambda p: structured_json(p, D(2026, 11, 2), D(2026, 11, 8), grade=2),
    "schedule-ok-stale": lambda p: structured_json(p, D(2026, 11, 4), D(2026, 11, 4), clock_after=dt.timedelta(days=3)),
    "schedule-ok-partly-outside-window": lambda p: structured_json(p, D(2027, 2, 26), D(2027, 3, 4)),
    "schedule-no-data": lambda p: structured_json(p, D(2026, 11, 8), D(2026, 11, 8)),
    "schedule-no-data-grade-filtered": lambda p: structured_json(p, D(2026, 11, 5), D(2026, 11, 5), grade=1),
    "schedule-out-of-window": lambda p: structured_json(p, D(2027, 3, 3), D(2027, 3, 3)),
}
