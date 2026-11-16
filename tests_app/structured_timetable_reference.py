"""Independent checker of the TIMETABLE data contract (api-specification §5.4.4).

`assert_timetable_contract` is written only from the contract's rules and looks only at the JSON. It shares no
code with `dask.application.structured_timetable_lookup`, so a producer bug and a checker bug do not cancel out.
The production projection is the only producer; this checker is what holds it to the published rules.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping
from typing import Any

MAX_RANGE_DAYS = 31
MAX_ENTRIES = 300
MAX_TEXT = 500
MAX_CLASS_NAME = 50
MAX_KNOWN_CLASSES = 100
MAX_PERIOD_ASKED = 9
STATUSES = ("OK", "NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW", "CLASS_NOT_FOUND")
DAY_STATUSES = ("OK", "NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW")

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_AS_OF = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")


class ContractViolation(ValueError):
    """A payload that breaks the TIMETABLE contract."""


def _fail(message: str) -> None:
    raise ContractViolation(message)


def _keys(value: Any, expected: set[str], where: str, optional: set[str] = frozenset()) -> None:  # type: ignore[assignment]
    if not isinstance(value, Mapping):
        _fail(f"{where} must be an object")
    keys = set(value)
    if not expected <= keys or not keys <= expected | set(optional):
        _fail(f"{where} has keys {sorted(keys)}, expected {sorted(expected)} (+ optional {sorted(optional)})")


def _date(value: Any, where: str) -> dt.date:
    if not isinstance(value, str) or not _DATE.match(value):
        _fail(f"{where} must be YYYY-MM-DD")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        _fail(f"{where} is not a calendar date")
        raise


def _int(value: Any, where: str, low: int, high: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < low or (high is not None and value > high):
        _fail(f"{where} must be an integer >= {low}" + ("" if high is None else f" and <= {high}"))
    return value


def _text(value: Any, where: str, limit: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\x00" in value:
        _fail(f"{where} must be non-blank text of at most {limit} code points without NUL")
    return value


def assert_timetable_contract(structured: Mapping[str, Any]) -> None:
    _keys(structured, {"schema_version", "kind", "status", "source", "as_of", "freshness", "query", "data"}, "structured")
    if structured["schema_version"] != 1 or isinstance(structured["schema_version"], bool):
        _fail("schema_version must be 1")
    if structured["kind"] != "TIMETABLE":
        _fail("kind must be TIMETABLE")
    status = structured["status"]
    if status not in STATUSES:
        _fail(f"status {status!r} is not one of {STATUSES}")
    _keys(structured["source"], {"kind", "name", "organization"}, "source")  # no cross_check: nothing was compared
    if structured["source"]["kind"] != "NEIS_OPENAPI":
        _fail("source.kind must be NEIS_OPENAPI")
    _text(structured["source"]["name"], "source.name", 200)
    if structured["source"]["organization"] is not None:
        _text(structured["source"]["organization"], "source.organization", 200)
    if not isinstance(structured["as_of"], str) or not _AS_OF.match(structured["as_of"]):
        _fail("as_of must be an RFC 3339 UTC time ending in Z")
    if structured["freshness"] not in ("FRESH", "STALE_WARNING"):
        _fail("freshness must be FRESH or STALE_WARNING")

    query = structured["query"]
    _keys(query, {"from", "to", "grade", "class_name", "period"}, "query")
    first, last = _date(query["from"], "query.from"), _date(query["to"], "query.to")
    if last < first:
        _fail("query.to is before query.from")
    if (last - first).days + 1 > MAX_RANGE_DAYS:
        _fail(f"a range is at most {MAX_RANGE_DAYS} days")
    grade = _int(query["grade"], "query.grade", 1, 3)
    asked_name = _text(query["class_name"], "query.class_name", MAX_CLASS_NAME)
    period = query["period"]
    if period is not None:
        _int(period, "query.period", 0, MAX_PERIOD_ASKED)

    data = structured["data"]
    base = {"window", "registered_through"}
    if status == "CLASS_NOT_FOUND":
        _keys(data, base | {"known_classes"}, "data", optional={"ambiguous_class_names"})
    else:
        _keys(data, base | {"class", "days"}, "data")
    _keys(data["window"], {"from", "to"}, "data.window")
    window_from, window_to = _date(data["window"]["from"], "data.window.from"), _date(data["window"]["to"], "data.window.to")
    if window_to < window_from:
        _fail("data.window is reversed")
    through = None if data["registered_through"] is None else _date(data["registered_through"], "data.registered_through")

    if status == "CLASS_NOT_FOUND":
        known = data["known_classes"]
        if not isinstance(known, list) or not 1 <= len(known) <= MAX_KNOWN_CLASSES:
            _fail("data.known_classes must be a non-empty list")
        for item in known:
            _keys(item, {"grade", "class_name"}, "data.known_classes[]")
            _int(item["grade"], "data.known_classes[].grade", 1, 3)
            _text(item["class_name"], "data.known_classes[].class_name", MAX_CLASS_NAME)
        if (grade, asked_name) in {(k["grade"], k["class_name"]) for k in known}:
            _fail("the class is among the known classes, so it was found")
        if "ambiguous_class_names" in data:
            names = data["ambiguous_class_names"]
            if not isinstance(names, list) or len(names) < 2:
                _fail("data.ambiguous_class_names must list at least two names")
            for name in names:
                _text(name, "data.ambiguous_class_names[]", MAX_CLASS_NAME)
        return

    _keys(data["class"], {"grade", "class_name"}, "data.class")
    if data["class"]["grade"] != grade:
        _fail("data.class.grade differs from query.grade")
    _text(data["class"]["class_name"], "data.class.class_name", MAX_CLASS_NAME)

    days = data["days"]
    expected = [(first + dt.timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]
    if not isinstance(days, list) or [d.get("date") if isinstance(d, Mapping) else None for d in days] != expected:
        _fail("days must hold every day of the range once, ascending")
    total = 0
    for day in days:
        date = dt.date.fromisoformat(day["date"])
        _keys(day, {"date", "status"}, "day", optional={"entries"})
        state = day["status"]
        if state not in DAY_STATUSES:
            _fail(f"day status {state!r} is not one of {DAY_STATUSES}")
        inside = window_from <= date <= window_to
        if (state == "OUT_OF_WINDOW") is inside:
            _fail(f"{day['date']}: OUT_OF_WINDOW exactly when the day is outside the window")
        if state in ("OK", "NO_DATA") and (through is None or date > through):
            _fail(f"{day['date']}: {state} needs a registered day at or after it")
        if state == "NOT_YET_PUBLISHED" and through is not None and date <= through:
            _fail(f"{day['date']}: NOT_YET_PUBLISHED is after the latest registered day")
        if (state == "OK") is ("entries" not in day):
            _fail(f"{day['date']}: entries exactly for OK days")
        if state == "OK":
            entries = day["entries"]
            if not isinstance(entries, list) or not entries:
                _fail(f"{day['date']}: an OK day has at least one entry")
            periods = []
            for entry in entries:
                _keys(entry, {"period", "subject"}, "entry")
                periods.append(_int(entry["period"], "entry.period", 0))
                _text(entry["subject"], "entry.subject", MAX_TEXT)
                if period is not None and entry["period"] != period:
                    _fail("an entry is outside the asked period")
            if periods != sorted(periods):
                _fail(f"{day['date']}: entries must be ordered by period")
            total += len(entries)
    if total > MAX_ENTRIES:
        _fail(f"at most {MAX_ENTRIES} entries")

    present = {d["status"] for d in days}
    want = "OK" if "OK" in present else next(s for s in ("NOT_YET_PUBLISHED", "OUT_OF_WINDOW", "NO_DATA") if s in present)
    if status != want:
        _fail(f"status is {status}, the days say {want}")
