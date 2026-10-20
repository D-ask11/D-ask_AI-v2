"""Reference implementation and checker of the MEAL data contract (api-specification §5.4.1).

Two independent pieces, deliberately in one test-support module:

`project_meal`
    The reference **projection** from the backend's real meal lookup results
    (`dask.structured_lookup.meal_lookup.DayLookup`) to a `StructuredResult`. It is the
    executable form of the decision "the conversion happens in the Application layer, not in
    `structured_lookup` (which must not know Conversation) and not in the API mapper (which
    adds no meaning)". It is NOT production code and nothing in `src/` imports it: R3's
    Application code must produce byte-identical output for the same inputs and is tested against
    the same golden files. It fails closed — a value the contract cannot carry raises
    `ContractViolation` instead of being repaired, clipped or dropped.

`assert_meal_contract`
    A checker written only from the contract's rules, looking only at the JSON. It does not
    share code with the projection, so a producer bug and a checker bug do not cancel out.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping, Sequence
from typing import Any

from dask.conversation.structured import StructuredResult, StructuredSource
from dask.structured_lookup.meal_lookup import DayLookup, DayStatus, Freshness
from dask.structured_lookup.models import MealRecord, MealType

SOURCE_KIND = "NEIS_OPENAPI"
SOURCE_NAME = "NEIS 교육정보 개방 포털 급식식단정보"

# Limits of the contract (§5.4.1). They are the consumer's limits (the frontend drops a payload
# that exceeds them) and are the producer's obligations.
MAX_RANGE_DAYS = 31
MAX_MEALS = 500
MAX_DISHES = 100
MAX_TEXT = 500
ALLERGEN_MIN, ALLERGEN_MAX = 1, 99

MEAL_TYPES = ("조식", "중식", "석식")
_PRECEDENCE = (DayStatus.NOT_YET_PUBLISHED, DayStatus.OUT_OF_WINDOW, DayStatus.NO_DATA)
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ContractViolation(ValueError):
    """A value the MEAL contract cannot carry (producer side), or a payload that breaks it."""


# ------------------------------------------------------------------ projection


def _meal_json(record: MealRecord) -> dict[str, Any]:
    if not 1 <= len(record.dishes) <= MAX_DISHES:
        raise ContractViolation(f"{record.key}: dishes must be 1..{MAX_DISHES}")
    dishes = []
    for dish in record.dishes:
        if not dish.name.strip() or len(dish.name) > MAX_TEXT:
            raise ContractViolation(f"{record.key}: dish name must be 1..{MAX_TEXT} code points")
        for number in dish.allergens:
            if not ALLERGEN_MIN <= number <= ALLERGEN_MAX:
                raise ContractViolation(f"{record.key}: allergen {number} is outside 1..99")
        dishes.append({"name": dish.name, "allergens": list(dish.allergens)})
    if record.calories is not None and (not record.calories.strip() or len(record.calories) > MAX_TEXT):
        raise ContractViolation(f"{record.key}: calories must be null or 1..{MAX_TEXT} code points")
    return {
        "date": record.date.isoformat(),
        "meal_type": record.meal_type.value,
        "dishes": dishes,
        "calories": record.calories,
    }


def project_meal(
    days: Sequence[DayLookup],
    *,
    meal_type: MealType | None,
    organization: str | None,
    window: tuple[dt.date, dt.date] | None,
) -> StructuredResult:
    """`days` — the requested days, ascending and contiguous, from one cache read.

    `window` is the cached academic-year window. `DayLookup` does not carry it today (a gap R3 must
    close); the reference reads it from the snapshot and passes it in.
    """
    if not days:
        raise ContractViolation("at least one day")
    first, last = days[0].date, days[-1].date
    if (last - first).days + 1 != len(days) or any(
        later.date - earlier.date != dt.timedelta(days=1) for earlier, later in zip(days, days[1:])
    ):
        raise ContractViolation("days must be contiguous and ascending")
    if len(days) > MAX_RANGE_DAYS:
        raise ContractViolation(f"a range is at most {MAX_RANGE_DAYS} days")
    cache = days[0].cache
    for day in days:
        # A refused or missing cache is a System Failure (§5.4), never a structured answer.
        if day.status in (DayStatus.STALE_REFUSED, DayStatus.CACHE_UNAVAILABLE):
            raise ContractViolation(f"{day.status.value} is a System Failure, not a structured answer")
    if cache.freshness not in (Freshness.FRESH, Freshness.STALE_WARNING) or cache.last_success_at is None:
        raise ContractViolation("only a usable cache carries structured data")

    records = [meal for day in days for meal in day.meals]
    if len(records) > MAX_MEALS:
        raise ContractViolation(f"at most {MAX_MEALS} meals")
    missing = [{"date": d.date.isoformat(), "status": d.status.value} for d in days if not d.meals]
    published = cache.published_through.isoformat() if cache.published_through else None

    data: dict[str, Any]
    if records:
        status = "OK"
        data = {"meals": [_meal_json(r) for r in records]}
        if missing and len(days) > 1:
            data["missing_days"] = missing
    else:
        present = {d.status for d in days}
        status = next(s for s in _PRECEDENCE if s in present).value
        if status == DayStatus.OUT_OF_WINDOW.value:
            if window is None:
                raise ContractViolation("OUT_OF_WINDOW needs the cached window")
            data = {"window": {"from": window[0].isoformat(), "to": window[1].isoformat()}}
        else:
            data = {"published_through": published}
        if len(days) > 1:
            data["missing_days"] = missing

    return StructuredResult(
        schema_version=1,
        kind="MEAL",
        status=status,
        source=StructuredSource(SOURCE_KIND, SOURCE_NAME, organization),
        as_of=cache.last_success_at.astimezone(dt.UTC),  # the API publishes UTC (§5.4)
        freshness=cache.freshness.value,
        query={
            "from": first.isoformat(),
            "to": last.isoformat(),
            "meal_type": None if meal_type is None else meal_type.value,
        },
        data=data,
    )


# --------------------------------------------------------------------- checker


def _fail(path: str, message: str) -> None:
    raise ContractViolation(f"{path}: {message}")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _date(value: Any, path: str) -> dt.date:
    if not isinstance(value, str) or not _DATE.match(value):
        _fail(path, f"must be a YYYY-MM-DD string, got {value!r}")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        _fail(path, f"is not a calendar date: {value!r}")
        raise  # unreachable


def _text(value: Any, path: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > MAX_TEXT:
        _fail(path, f"must be a non-blank string of at most {MAX_TEXT} code points")
    if "\x00" in value:
        _fail(path, "must not contain NUL")
    return value


def _keys(obj: Any, path: str, *, required: set[str], optional: set[str] = frozenset()) -> None:
    if not isinstance(obj, Mapping):
        _fail(path, "must be an object")
    missing = required - set(obj)
    extra = set(obj) - required - optional
    if missing:
        _fail(path, f"missing keys {sorted(missing)}")
    if extra:
        _fail(path, f"keys outside the contract {sorted(extra)}")  # the producer's whitelist


def _meal(meal: Any, path: str, lo: dt.date, hi: dt.date, only: str | None) -> tuple[dt.date, int]:
    _keys(meal, path, required={"date", "meal_type", "dishes", "calories"})
    date = _date(meal["date"], f"{path}.date")
    if not lo <= date <= hi:
        _fail(f"{path}.date", "is outside the queried range")
    kind = meal["meal_type"]
    if kind not in MEAL_TYPES:
        _fail(f"{path}.meal_type", f"must be one of {MEAL_TYPES}")
    if only is not None and kind != only:
        _fail(f"{path}.meal_type", "does not match the query's meal_type")
    dishes = meal["dishes"]
    if not isinstance(dishes, list) or not 1 <= len(dishes) <= MAX_DISHES:
        _fail(f"{path}.dishes", f"must be an array of 1..{MAX_DISHES}")
    for i, dish in enumerate(dishes):
        _keys(dish, f"{path}.dishes[{i}]", required={"name", "allergens"})
        _text(dish["name"], f"{path}.dishes[{i}].name")
        allergens = dish["allergens"]
        if not isinstance(allergens, list):
            _fail(f"{path}.dishes[{i}].allergens", "must be an array (empty when there are none)")
        for number in allergens:
            if not _is_int(number) or not ALLERGEN_MIN <= number <= ALLERGEN_MAX:
                _fail(f"{path}.dishes[{i}].allergens", f"must hold integers 1..99, got {number!r}")
    calories = meal["calories"]
    if calories is not None:
        _text(calories, f"{path}.calories")
    return date, MEAL_TYPES.index(kind)


def assert_meal_contract(structured: Mapping[str, Any]) -> None:
    """Raise `ContractViolation` unless `structured` is a valid MEAL v1 object (§5.4.1)."""
    _keys(
        structured,
        "structured",
        required={"schema_version", "kind", "status", "source", "as_of", "freshness", "query", "data"},
    )
    if structured["schema_version"] != 1 or not _is_int(structured["schema_version"]):
        _fail("schema_version", "must be the integer 1")
    if structured["kind"] != "MEAL":
        _fail("kind", "must be MEAL")

    source = structured["source"]
    _keys(source, "source", required={"kind", "name", "organization"})
    if source["kind"] != SOURCE_KIND:
        _fail("source.kind", f"must be {SOURCE_KIND}")
    _text(source["name"], "source.name")
    if source["organization"] is not None:
        _text(source["organization"], "source.organization")

    as_of = structured["as_of"]
    if not isinstance(as_of, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z", as_of
    ):
        _fail("as_of", "must be a UTC RFC 3339 instant ending in Z")
    try:
        dt.datetime.fromisoformat(as_of.replace("Z", "+00:00"))
    except ValueError:
        _fail("as_of", "is not a real instant")
    if structured["freshness"] not in ("FRESH", "STALE_WARNING"):
        _fail("freshness", "must be FRESH or STALE_WARNING (a refused cache is a System Failure)")

    query = structured["query"]
    _keys(query, "query", required={"from", "to", "meal_type"})
    lo, hi = _date(query["from"], "query.from"), _date(query["to"], "query.to")
    if hi < lo or (hi - lo).days + 1 > MAX_RANGE_DAYS:
        _fail("query", f"from..to must be 1..{MAX_RANGE_DAYS} days")
    only = query["meal_type"]
    if only is not None and only not in MEAL_TYPES:
        _fail("query.meal_type", f"must be null or one of {MEAL_TYPES}")
    is_range = hi > lo

    status, data = structured["status"], structured["data"]
    if not isinstance(data, Mapping):
        _fail("data", "must be an object")

    def missing_days(required: bool) -> list[dict[str, Any]]:
        if "missing_days" not in data:
            if required:
                _fail("data.missing_days", "is required for a non-OK range")
            return []
        if not is_range:
            _fail("data.missing_days", "is only for range queries")
        items = data["missing_days"]
        if not isinstance(items, list) or not items:
            _fail("data.missing_days", "must be a non-empty array when present")
        seen: list[dt.date] = []
        for i, item in enumerate(items):
            _keys(item, f"data.missing_days[{i}]", required={"date", "status"})
            day = _date(item["date"], f"data.missing_days[{i}].date")
            if not lo <= day <= hi:
                _fail(f"data.missing_days[{i}].date", "is outside the queried range")
            if item["status"] not in ("NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW"):
                _fail(f"data.missing_days[{i}].status", "is not a day-level status")
            seen.append(day)
        if seen != sorted(set(seen)):
            _fail("data.missing_days", "must be ascending without duplicates")
        return items

    if status == "OK":
        _keys(data, "data", required={"meals"}, optional={"missing_days"})
        meals = data["meals"]
        if not isinstance(meals, list) or not 1 <= len(meals) <= MAX_MEALS:
            _fail("data.meals", f"must be an array of 1..{MAX_MEALS}")
        order = [_meal(m, f"data.meals[{i}]", lo, hi, only) for i, m in enumerate(meals)]
        if order != sorted(order) or len(set(order)) != len(order):
            _fail("data.meals", "must be sorted by date, then 조식 < 중식 < 석식, one entry per pair")
        missing = missing_days(False)
        have = {m["date"] for m in meals}
        if {i["date"] for i in missing} & have:
            _fail("data.missing_days", "must not list a day that has meals")
        # Every day of the range is either in meals or in missing_days (range queries only).
        if is_range:
            span = {(lo + dt.timedelta(days=n)).isoformat() for n in range((hi - lo).days + 1)}
            if span != have | {i["date"] for i in missing}:
                _fail("data", "every day of the range must appear in meals or missing_days")
    elif status in ("NO_DATA", "NOT_YET_PUBLISHED"):
        _keys(data, "data", required={"published_through"}, optional={"missing_days"})
        through = data["published_through"]
        if through is None:
            if status == "NO_DATA":
                _fail("data.published_through", "NO_DATA implies the source published past the date")
        else:
            _date(through, "data.published_through")
        missing_days(is_range)
    elif status == "OUT_OF_WINDOW":
        _keys(data, "data", required={"window"}, optional={"missing_days"})
        window = data["window"]
        _keys(window, "data.window", required={"from", "to"})
        if _date(window["from"], "data.window.from") > _date(window["to"], "data.window.to"):
            _fail("data.window", "from must not be after to")
        missing_days(is_range)
    else:
        _fail("status", "must be OK, NO_DATA, NOT_YET_PUBLISHED or OUT_OF_WINDOW")
