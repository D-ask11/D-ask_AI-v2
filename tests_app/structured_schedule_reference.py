"""Independent checker of the SCHEDULE data contract (api-specification §5.4.2).

`assert_schedule_contract` is written only from the contract's rules and looks only at the JSON. It
shares no code with `dask.application.structured_schedule`, so a producer bug and a checker bug do not
cancel out. (Unlike the meal contract there is no second reference projection: the production
projection is the only producer, and this checker is what holds it to the published rules.)
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping
from typing import Any

MAX_RANGE_DAYS = 31
MAX_EVENTS = 200
MAX_TEXT = 500
GRADE_KEYS = ("1", "2", "3", "4", "5", "6")
STATUSES = ("OK", "NO_DATA", "OUT_OF_WINDOW")

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_AS_OF = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")


class ContractViolation(ValueError):
    """A payload that breaks the SCHEDULE contract."""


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


def _text(value: Any, where: str, *, allow_empty: bool) -> str:
    if not isinstance(value, str) or len(value) > MAX_TEXT or "\x00" in value:
        _fail(f"{where} must be a string of at most {MAX_TEXT} code points without NUL")
    if not allow_empty and not value.strip():
        _fail(f"{where} must not be blank")
    return value


def assert_schedule_contract(structured: Mapping[str, Any]) -> None:
    _keys(structured, {"schema_version", "kind", "status", "source", "as_of", "freshness", "query", "data"}, "structured")
    version = structured["schema_version"]
    if type(version) is not int or version != 1:
        _fail("schema_version must be the integer 1")
    if structured["kind"] != "SCHEDULE":
        _fail("kind must be SCHEDULE")
    status = structured["status"]
    if status not in STATUSES:
        _fail(f"status {status!r} is not defined")

    _keys(structured["source"], {"kind", "name", "organization"}, "source")
    source = structured["source"]
    if source["kind"] != "NEIS_OPENAPI" or source["name"] != "NEIS 교육정보 개방 포털 학사일정":
        _fail("source must be the NEIS academic-schedule source")
    if source["organization"] is not None:
        _text(source["organization"], "source.organization", allow_empty=False)

    as_of = structured["as_of"]
    if not isinstance(as_of, str) or not _AS_OF.match(as_of):
        _fail("as_of must be a UTC instant ending in Z")
    if structured["freshness"] not in ("FRESH", "STALE_WARNING"):
        _fail("freshness must be FRESH or STALE_WARNING")

    query = structured["query"]
    _keys(query, {"from", "to", "grade"}, "query")
    first, last = _date(query["from"], "query.from"), _date(query["to"], "query.to")
    if first > last or (last - first).days + 1 > MAX_RANGE_DAYS:
        _fail(f"query must satisfy from <= to and at most {MAX_RANGE_DAYS} days")
    grade = query["grade"]
    if grade is not None and (type(grade) is not int or grade not in (1, 2, 3)):
        _fail("query.grade must be null or 1, 2 or 3")

    data = structured["data"]
    _keys(data, {"window"}, "data", optional={"events", "omitted_by_grade"})
    _keys(data["window"], {"from", "to"}, "data.window")
    window_from, window_to = _date(data["window"]["from"], "window.from"), _date(data["window"]["to"], "window.to")
    if window_from > window_to:
        _fail("window.from must not be after window.to")

    inside = window_from <= last and first <= window_to  # does the range touch the window at all?
    if status == "OUT_OF_WINDOW" and inside:
        _fail("OUT_OF_WINDOW requires the whole range to lie outside the window")
    if status != "OUT_OF_WINDOW" and not inside:
        _fail("a range entirely outside the window must be OUT_OF_WINDOW")

    if (status == "OK") != ("events" in data):
        _fail("events is present exactly when status is OK")
    if "omitted_by_grade" in data:
        omitted = data["omitted_by_grade"]
        if type(omitted) is not int or omitted < 1 or grade is None:
            _fail("omitted_by_grade is a positive integer and only with query.grade")
        if status == "OUT_OF_WINDOW":
            _fail("OUT_OF_WINDOW carries no omitted_by_grade")

    if status != "OK":
        return
    events = data["events"]
    if not isinstance(events, list) or not 1 <= len(events) <= MAX_EVENTS:
        _fail(f"events must hold 1..{MAX_EVENTS} items")
    previous: tuple[str, str] | None = None
    for index, event in enumerate(events):
        where = f"events[{index}]"
        _keys(event, {"date", "event_name", "event_content", "day_type", "grade_flags"}, where)
        day = _date(event["date"], f"{where}.date")
        if not first <= day <= last:
            _fail(f"{where}.date is outside the query")
        if not window_from <= day <= window_to:
            _fail(f"{where}.date is outside the window")
        _text(event["event_name"], f"{where}.event_name", allow_empty=False)
        _text(event["event_content"], f"{where}.event_content", allow_empty=True)
        _text(event["day_type"], f"{where}.day_type", allow_empty=True)
        flags = event["grade_flags"]
        if not isinstance(flags, Mapping) or not set(flags) <= set(GRADE_KEYS) or not all(v in ("Y", "N") for v in flags.values()):
            _fail(f"{where}.grade_flags holds only grades 1..6 with Y or N")
        if grade is not None and flags.get(str(grade)) != "Y":
            _fail(f"{where} does not apply to the queried grade")
        key = (event["date"], event["event_name"])
        if previous is not None and key <= previous:
            _fail("events must be ascending by (date, event_name) with no duplicates")
        previous = key
