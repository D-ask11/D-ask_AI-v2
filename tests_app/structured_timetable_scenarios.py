"""The TIMETABLE contract scenarios, built from the backend's real timetable path.

NEIS-shaped rows → `parse_timetable_rows` → `refresh` (JSON snapshot) → `TimetableLookup` →
`project_timetable` → the real API mapper. Every golden file under
`docs/product/contracts/structured-timetable-v1/` is the output of one scenario here;
`tests_app/test_structured_timetable_contract.py` fails if a file and its scenario disagree.
Subjects are synthetic (the layout follows the real endpoint; no real timetable is kept in the repository).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

from dask.api.v1.mappers import to_structured_response
from dask.application.structured_timetable_lookup import project_timetable
from dask.structured_lookup import TimetableLookup
from tests_app.neis_support import timetable_row
from tests_app.structured_meal_scenarios import bundle_sha256 as _bundle_sha256
from tests_app.structured_meal_scenarios import format_golden
from tests_app.timetable_lookup_support import (
    T0,
    make_store,
    school_days,
    timetable_rows,
    ymd,
)

__all__ = [
    "CONTRACT_DIR",
    "ORGANIZATION",
    "SCENARIOS",
    "bundle_sha256",
    "format_golden",
    "scenario_rows",
    "structured_json",
]

ORGANIZATION = "대덕소프트웨어마이스터고등학교"
CONTRACT_DIR = (
    Path(__file__).resolve().parent.parent / "docs" / "product" / "contracts" / "structured-timetable-v1"
)

D = dt.date
_SUBJECTS = ("국어", "수학", "영어", "프로그래밍", "데이터베이스", "자료구조", "네트워크")


def _subject(grade: int, class_name: str, day: dt.date, period: int) -> str:
    if (grade, class_name) == (2, "1") and day == D(2026, 11, 11):
        return {1: "[보강]수학", 3: "* 프로그래밍 응용"}.get(period, _SUBJECTS[period - 1])
    if day.weekday() == 5:  # every Saturday of the synthetic data is registered as a day-off name
        return "토요휴업일"
    return _SUBJECTS[(period - 1 + day.day) % len(_SUBJECTS)]


def scenario_rows() -> list[dict]:
    """Three classes, Monday to Saturday from 11-04 to 12-05, three periods a day; 2-1 has no row on 11-10;
    3-1 has two different records in its second period on 11-12."""
    rows = timetable_rows(subject=_subject, skip=[(2, "1", D(2026, 11, 10))])
    rows.append(timetable_row(ymd(D(2026, 11, 12)), 3, "1", 2, "선택 B"))
    return rows


def structured_json(
    tmp: Path,
    first: dt.date,
    last: dt.date,
    grade: int,
    class_name: str,
    *,
    period: int | None = None,
    clock_after: dt.timedelta = dt.timedelta(hours=2),
    rows: list[dict] | None = None,
) -> dict[str, Any]:
    store = make_store(tmp, scenario_rows() if rows is None else rows)
    lookup = TimetableLookup(store, clock=lambda: T0 + clock_after)
    result = project_timetable(lookup.for_range(first, last, grade, class_name), period=period, organization=ORGANIZATION)
    # Through the real API mapper and serializer: what a client receives.
    return to_structured_response(result).model_dump(mode="json")


def bundle_sha256(directory: Path = CONTRACT_DIR) -> str:
    return _bundle_sha256(directory)


def _ambiguous(tmp: Path) -> dict[str, Any]:
    rows = timetable_rows(classes=((2, "1"), (2, "01")), days=school_days(D(2026, 11, 9), D(2026, 11, 13)))
    return structured_json(tmp, D(2026, 11, 11), D(2026, 11, 11), 2, "001", rows=rows)


SCENARIOS: dict[str, Callable[[Path], dict[str, Any]]] = {
    "timetable-ok-day": lambda p: structured_json(p, D(2026, 11, 11), D(2026, 11, 11), 2, "1"),
    "timetable-ok-week-with-quiet-days": lambda p: structured_json(p, D(2026, 11, 9), D(2026, 11, 15), 2, "1"),
    "timetable-ok-period-filter": lambda p: structured_json(p, D(2026, 11, 11), D(2026, 11, 11), 2, "1", period=3),
    "timetable-ok-same-period-multiple": lambda p: structured_json(p, D(2026, 11, 12), D(2026, 11, 12), 3, "1"),
    "timetable-ok-day-off-name-as-subject": lambda p: structured_json(p, D(2026, 11, 14), D(2026, 11, 14), 2, "1"),
    "timetable-ok-stale": lambda p: structured_json(
        p, D(2026, 11, 11), D(2026, 11, 11), 2, "1", clock_after=dt.timedelta(hours=30)
    ),
    "timetable-ok-partly-not-yet-published": lambda p: structured_json(p, D(2026, 12, 3), D(2026, 12, 8), 2, "1"),
    "timetable-ok-partly-outside-window": lambda p: structured_json(p, D(2026, 11, 2), D(2026, 11, 5), 2, "1"),
    "timetable-no-data": lambda p: structured_json(p, D(2026, 11, 10), D(2026, 11, 10), 2, "1"),
    "timetable-no-data-at-that-period": lambda p: structured_json(
        p, D(2026, 11, 11), D(2026, 11, 11), 2, "1", period=5
    ),
    "timetable-not-yet-published": lambda p: structured_json(p, D(2026, 12, 10), D(2026, 12, 10), 2, "1"),
    "timetable-out-of-window": lambda p: structured_json(p, D(2027, 3, 3), D(2027, 3, 3), 2, "1"),
    "timetable-class-not-found": lambda p: structured_json(p, D(2026, 11, 11), D(2026, 11, 11), 2, "9"),
    "timetable-class-not-found-ambiguous": _ambiguous,
}
