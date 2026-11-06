"""Structured meal answers — projection to the MEAL v1 contract, and the answer text (R3).

    question ──► meal_router ──► MealLookup (NEIS snapshot cache, read-only)
                                      │
                                      ▼
                      `project_meal`  →  `StructuredResult`   (api-specification §5.4.1)
                      `render_meal_answer`  →  `answer` text  (deterministic, no model)

This is where the conversion that §5.4.1 assigns to the Application layer happens: the lookup
(`dask.structured_lookup`) does not know Conversation, and the API mapper adds no meaning. The
request path **only reads the cache files**: it never calls NEIS and never reads `NEIS_API_KEY`.

Fail closed. A lookup that cannot be served — a cache that is missing, corrupt or older than the
refusal limit — is a System Failure (§31), never "no meal today" and never INSUFFICIENT_EVIDENCE. A
value the contract cannot carry (an allergen number outside 1..99, a name over 500 code points …)
fails the whole answer: nothing is clipped, dropped or sent partially, because a payload the
frontend rejects whole would be worse than an error the user can retry.

`tests_app/structured_meal_reference.py` is the independent oracle: the golden JSON files under
`docs/product/contracts/structured-meal-v1/` are produced from it and this module must reproduce
them exactly (`tests_app/test_structured_meal_service.py`).
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from dask.application.meal_router import (
    KST,
    MealIntent,
    MealRoute,
    RouteScope,
    UnsupportedReason,
    classify_meal_question,
)
from dask.conversation.models import AssistantResult, ResultType, StructuredResult
from dask.conversation.structured import StructuredSource, thaw
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup.meal_lookup import DayLookup, DayStatus, Freshness, MealLookup
from dask.structured_lookup.models import MealRecord, MealType

__all__ = [
    "MAX_DISHES",
    "MAX_MEALS",
    "MAX_RANGE_DAYS",
    "MealContractViolation",
    "StructuredAnswer",
    "StructuredMealService",
    "project_meal",
    "render_meal_answer",
    "render_unsupported_meal_answer",
]

_logger = logging.getLogger("dask.application.structured_meal")

SOURCE_KIND = "NEIS_OPENAPI"
SOURCE_NAME = "NEIS 교육정보 개방 포털 급식식단정보"
SOURCE_SHORT = "NEIS 교육정보 개방 포털(급식식단정보)"

# §5.4.1 limits. They are the consumer's limits (the frontend drops a payload that exceeds them).
MAX_RANGE_DAYS = 31
MAX_MEALS = 500
MAX_DISHES = 100
MAX_TEXT = 500
ALLERGEN_MIN, ALLERGEN_MAX = 1, 99

_WEEKDAYS = "월화수목금토일"
_PRECEDENCE = (DayStatus.NOT_YET_PUBLISHED, DayStatus.OUT_OF_WINDOW, DayStatus.NO_DATA)
_UNSERVABLE = (DayStatus.STALE_REFUSED, DayStatus.CACHE_UNAVAILABLE)


class MealContractViolation(ValueError):
    """A value the MEAL v1 contract cannot carry. Messages name fields, never meal content."""


# ----------------------------------------------------------------------- projection


def _meal_json(record: MealRecord) -> dict[str, Any]:
    where = f"{record.date.isoformat()} {record.meal_type.value}"
    if not 1 <= len(record.dishes) <= MAX_DISHES:
        raise MealContractViolation(f"{where}: a meal needs 1..{MAX_DISHES} dishes")
    dishes = []
    for dish in record.dishes:
        if not dish.name.strip() or len(dish.name) > MAX_TEXT:
            raise MealContractViolation(f"{where}: a dish name must be 1..{MAX_TEXT} code points")
        for number in dish.allergens:
            if not ALLERGEN_MIN <= number <= ALLERGEN_MAX:
                raise MealContractViolation(f"{where}: an allergen number is outside 1..99")
        dishes.append({"name": dish.name, "allergens": list(dish.allergens)})
    calories = record.calories
    if calories is not None and (not calories.strip() or len(calories) > MAX_TEXT):
        raise MealContractViolation(f"{where}: calories must be null or 1..{MAX_TEXT} code points")
    return {
        "date": record.date.isoformat(),
        "meal_type": record.meal_type.value,
        "dishes": dishes,
        "calories": calories,
    }


def project_meal(
    days: Sequence[DayLookup], *, meal_type: MealType | None, organization: str | None
) -> StructuredResult:
    """`days` — the requested days, ascending and contiguous, all read from one cache snapshot.

    Raises `MealContractViolation` for anything §5.4.1 cannot carry, and for a lookup that is a
    System Failure rather than an answer (the caller maps those to `SystemFailure`).
    """
    if not days:
        raise MealContractViolation("at least one day is required")
    first, last = days[0].date, days[-1].date
    if (last - first).days + 1 != len(days) or any(
        later.date - earlier.date != dt.timedelta(days=1) for earlier, later in zip(days, days[1:])
    ):
        raise MealContractViolation("days must be contiguous and ascending")
    if len(days) > MAX_RANGE_DAYS:
        raise MealContractViolation(f"a range is at most {MAX_RANGE_DAYS} days")
    for day in days:
        if day.status in _UNSERVABLE:
            raise MealContractViolation(f"the meal cache is not servable ({day.status.value})")
    cache = days[0].cache
    if cache.freshness not in (Freshness.FRESH, Freshness.STALE_WARNING) or cache.last_success_at is None:
        raise MealContractViolation("the meal cache is not servable")

    records = [meal for day in days for meal in day.meals]
    if len(records) > MAX_MEALS:
        raise MealContractViolation(f"at most {MAX_MEALS} meals")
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
            if cache.window_from is None or cache.window_to is None:
                raise MealContractViolation("OUT_OF_WINDOW needs the cached window")
            data = {"window": {"from": cache.window_from.isoformat(), "to": cache.window_to.isoformat()}}
        else:
            data = {"published_through": published}
        if len(days) > 1:
            data["missing_days"] = missing

    return StructuredResult(
        schema_version=1,
        kind="MEAL",
        status=status,
        source=StructuredSource(SOURCE_KIND, SOURCE_NAME, organization),
        as_of=cache.last_success_at.astimezone(dt.UTC),  # the API publishes UTC
        freshness=cache.freshness.value,
        query={
            "from": first.isoformat(),
            "to": last.isoformat(),
            "meal_type": None if meal_type is None else meal_type.value,
        },
        data=data,
    )


# ------------------------------------------------------------------------ answer text

_ALLERGEN_NOTE = "알레르기 번호는 NEIS 표기 그대로이며, 정확한 정보는 학교 공지를 확인해 주세요."
_STALE_NOTE = "※ 마지막 확인 이후 시간이 지난 데이터입니다. 최신 정보는 학교 공지를 확인해 주세요."


def _weekday(date: dt.date) -> str:
    return _WEEKDAYS[date.weekday()]


def _day_phrase(route: MealRoute) -> str:
    """How the question's day(s) are named in the answer. Relative words always carry the date."""
    first, last = route.first, route.last
    plain = f"{first.isoformat()} {_weekday(first)}"
    if route.scope is RouteScope.TODAY:
        return f"오늘({plain})"
    if route.scope is RouteScope.TOMORROW:
        return f"내일({plain})"
    if route.scope is RouteScope.WEEK:
        return f"이번 주({first.isoformat()} {_weekday(first)} ~ {last.isoformat()} {_weekday(last)})"
    return f"{first.isoformat()}({_weekday(first)})"


def _short_day(iso: str) -> str:
    date = dt.date.fromisoformat(iso)
    return f"{date.month}월 {date.day}일 ({_weekday(date)})"


def _dish_text(dish: Mapping[str, Any]) -> str:
    allergens = dish["allergens"]
    # NEIS writes `이름 (1.2.5)`; the space keeps a name's own parenthesis (`땡초주먹밥(셀프)`) apart.
    return dish["name"] + (f" ({'.'.join(str(n) for n in allergens)})" if allergens else "")


def _meal_line(meal: Mapping[str, Any]) -> str:
    line = f"[{meal['meal_type']}] " + ", ".join(_dish_text(d) for d in meal["dishes"])
    return line if meal["calories"] is None else f"{line} · {meal['calories']}"


def _missing_lines(missing: Sequence[Mapping[str, str]]) -> list[str]:
    titles = {
        "NO_DATA": "NEIS에 급식 정보가 없는 날",
        "NOT_YET_PUBLISHED": "아직 게시되지 않은 날",
        "OUT_OF_WINDOW": "조회할 수 있는 기간 밖의 날",
    }
    lines = []
    for status in ("NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW"):
        dates = [_short_day(m["date"]) for m in missing if m["status"] == status]
        if dates:
            lines.append(f"{titles[status]}: {', '.join(dates)}")
    return lines


def render_meal_answer(route: MealRoute, result: StructuredResult) -> str:
    """The `answer` text for a projected result. A pure function of the two: same inputs, same text.

    It is built from the *projected* data, not from the lookup, so the text and `structured` cannot
    disagree. Nothing is invented: only the meals and days present in `structured` are named.
    """
    data = thaw(result.data)
    phrase = _day_phrase(route)
    kind = "" if route.meal_type is None else f" {route.meal_type.value}"
    single = route.first == route.last
    body: list[str] = []

    if result.status == "OK":
        body.append(f"{phrase}{kind} 급식입니다.")
        meals = data["meals"]
        if single:
            body.extend(["", *(_meal_line(m) for m in meals)])
        else:
            for date in dict.fromkeys(m["date"] for m in meals):
                body.extend(["", _short_day(date), *(_meal_line(m) for m in meals if m["date"] == date)])
        if data.get("missing_days"):
            body.extend(["", *_missing_lines(data["missing_days"])])
        body.extend(["", _ALLERGEN_NOTE])
    else:
        through = data.get("published_through")
        if result.status == "NO_DATA":
            body.append(f"{phrase}{kind}의 급식 정보가 NEIS에 없습니다.")
            body.append(f"NEIS가 게시한 마지막 날짜는 {through}입니다.")
        elif result.status == "NOT_YET_PUBLISHED":
            body.append(f"{phrase}{kind}의 급식은 아직 NEIS에 게시되지 않았습니다.")
            body.append(f"확인 가능한 마지막 날짜는 {through}입니다." if through else "게시된 급식이 아직 없습니다.")
        else:  # OUT_OF_WINDOW
            window = data["window"]
            body.append(
                f"{phrase}{kind}의 급식은 조회할 수 있는 기간({window['from']} ~ {window['to']}) 밖이라 확인할 수 없습니다."
            )
        if data.get("missing_days"):
            body.extend(["", *_missing_lines(data["missing_days"])])

    if result.freshness == "STALE_WARNING":
        body.extend(["", _STALE_NOTE])
    kst = result.as_of.astimezone(KST)
    body.extend(["", f"출처: {SOURCE_SHORT} · 마지막 확인 {kst:%Y-%m-%d %H:%M} (KST)"])
    return "\n".join(body).strip("\n")


# --------------------------------------------------------------------------- service


_UNSUPPORTED_REASON_LINES = {
    UnsupportedReason.DATE_EXPRESSION: "이 날짜 표현은 아직 조회할 수 없어요.",
    UnsupportedReason.AMBIGUOUS_DATE: "한 번에 하나의 날짜만 조회할 수 있어요.",
    UnsupportedReason.AMBIGUOUS_MEAL_TYPE: "한 번에 한 끼니(조식·중식·석식)만 조회할 수 있어요.",
    UnsupportedReason.INVALID_DATE: "존재하지 않는 날짜예요.",
    UnsupportedReason.NO_DATE: "어느 날의 급식인지 알려 주세요.",
}
_UNSUPPORTED_HOW_TO_ASK = "'오늘', '내일', '이번 주', '10월 23일', '2026-10-23'처럼 날짜를 넣어 물어봐 주세요."


def render_unsupported_meal_answer(reason: UnsupportedReason) -> str:
    """The fixed guidance for a meal question this path does not read.

    It states no menu, no date and no source: nothing was looked up, so there is nothing to attribute.
    It is a pure function of `reason`, so the same question always gets the same text.
    """
    return "\n".join(
        ["급식 질문으로 이해했지만, 이 질문으로는 급식 정보를 찾을 수 없어요.", _UNSUPPORTED_REASON_LINES[reason], _UNSUPPORTED_HOW_TO_ASK]
    )


@dataclass(frozen=True, slots=True)
class StructuredAnswer:
    """What the chat use case stores: the answer text and the `AssistantResult` carrying `structured`.

    For a meal question this path does not read, `result` is an `INSUFFICIENT_EVIDENCE` with no
    sources and no `structured`, `content` is the fixed guidance, and `unsupported_reason` says why
    (for the log). Nothing was looked up and no failure occurred, so it is neither a STRUCTURED_ANSWER
    nor a System Failure.
    """

    content: str
    result: AssistantResult
    unsupported_reason: StrEnum | None = None  # a meal or a schedule `UnsupportedReason`; only `.value` is read


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


class StructuredMealService:
    """Answer a meal question from the NEIS snapshot cache, decline one it cannot read, or say it is not one.

    SUPPORTED_MEAL → a STRUCTURED_ANSWER from the cache; UNSUPPORTED_MEAL → fixed guidance as an
    INSUFFICIENT_EVIDENCE (no retrieval, no cache read); NOT_MEAL → `None`, the RAG path.
    """

    def __init__(
        self,
        lookup: MealLookup,
        *,
        organization: str,
        clock: Callable[[], dt.datetime] = _default_clock,
    ) -> None:
        if not organization.strip():
            raise ValueError("organization must be non-empty")
        self._lookup = lookup
        self._organization = organization
        self._clock = clock

    def answer(self, query: str) -> StructuredAnswer | None:
        classification = classify_meal_question(query, self._clock())
        if classification.intent is MealIntent.NOT_MEAL:
            return None
        if classification.intent is MealIntent.UNSUPPORTED_MEAL:
            # Clearly about meals but not readable: answered here, never retrieved. No cache read, so
            # this works whatever state the cache is in, and no model is called.
            reason = classification.reason
            assert reason is not None  # MealClassification enforces it
            return StructuredAnswer(
                content=render_unsupported_meal_answer(reason),
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, ()),
                unsupported_reason=reason,
            )
        route = classification.route
        assert route is not None
        count = (route.last - route.first).days + 1
        days = [
            self._lookup.for_date(route.first + dt.timedelta(days=n), route.meal_type)
            for n in range(count)
        ]
        try:
            result = project_meal(days, meal_type=route.meal_type, organization=self._organization)
        except MealContractViolation as violation:
            # A System Failure (§31): the cache cannot be served as the contract says. The message
            # names the rule that failed, not the data; the user's question is not logged.
            _logger.error(
                "structured meal answer refused",
                extra={"reason": str(violation), "scope": route.scope.value},
            )
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER, f"structured meal data cannot be served: {violation}"
            ) from None
        return StructuredAnswer(
            content=render_meal_answer(route, result),
            result=AssistantResult(ResultType.STRUCTURED_ANSWER, (), result),
        )
