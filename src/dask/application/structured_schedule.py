"""Structured academic-schedule answers — projection to the SCHEDULE v1 contract, and the answer text.

    question ──► schedule_router ──► ScheduleLookup (NEIS snapshot cache, read-only)
                                          │
                                          ▼
                        `project_schedule`  →  `StructuredResult`   (api-specification §5.4.2)
                        `render_schedule_answer`  →  `answer` text  (deterministic, no model)

The sibling of `structured_meal`, with the same split of duties and the same fail-closed stance. The
request path only reads the cache files: it never calls NEIS and never reads `NEIS_API_KEY`.

What this answer is, and is not. The events are NEIS's registered academic schedule, passed through as
NEIS gave them. They are **not** cross-checked against the school's official academic-calendar PDF
(`schedule_reconciliation` exists, but its reference data is still awaiting human review and the
decisions that depend on it — design doc D-5 / D-6 — are open), so every answer says so in a fixed
line, and `structured.source` carries no `cross_check`. Nothing is added to what NEIS registered: no
event is generated, merged, renamed or inferred, and a day without events is "NEIS has none
registered", never "nothing happens that day".

Fail closed. A lookup that cannot be served (missing, corrupt or too-old cache) is a System Failure
(§31), not "no schedule". A value the contract cannot carry (a name over 500 code points, more than
200 events, a range over 31 days) fails the whole answer: nothing is clipped or dropped.

`tests_app/structured_schedule_reference.py` is the independent oracle: the golden JSON files under
`docs/product/contracts/structured-schedule-v1/` come from it and this module must reproduce them.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable, Mapping
from typing import Any

from dask.application.meal_router import KST, RouteScope
from dask.application.schedule_router import (
    GRADES,
    ScheduleIntent,
    ScheduleRoute,
    UnsupportedScheduleReason,
    classify_schedule_question,
)
from dask.application.structured_meal import StructuredAnswer
from dask.conversation.models import AssistantResult, ResultType, StructuredResult
from dask.conversation.structured import StructuredSource, thaw
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup.meal_lookup import Freshness
from dask.structured_lookup.models import ScheduleRecord
from dask.structured_lookup.schedule_lookup import RangeLookup, ScheduleLookup, ScheduleStatus

__all__ = [
    "MAX_EVENTS",
    "MAX_RANGE_DAYS",
    "ScheduleContractViolation",
    "StructuredScheduleService",
    "project_schedule",
    "render_schedule_answer",
    "render_unsupported_schedule_answer",
]

_logger = logging.getLogger("dask.application.structured_schedule")

SOURCE_KIND = "NEIS_OPENAPI"
SOURCE_NAME = "NEIS 교육정보 개방 포털 학사일정"
SOURCE_SHORT = "NEIS 교육정보 개방 포털(학사일정)"

# §5.4.2 limits: the consumer's limits (the frontend drops a payload that exceeds them).
MAX_RANGE_DAYS = 31
MAX_EVENTS = 200
MAX_TEXT = 500

_WEEKDAYS = "월화수목금토일"
_SERVABLE_STATUSES = {
    ScheduleStatus.OK: "OK",
    ScheduleStatus.NO_DATA: "NO_DATA",
    ScheduleStatus.OUT_OF_WINDOW: "OUT_OF_WINDOW",
}
_OFF_DAY_TYPES = ("휴업일", "공휴일")


class ScheduleContractViolation(ValueError):
    """A value the SCHEDULE v1 contract cannot carry. Messages name fields, never schedule content."""


# ----------------------------------------------------------------------- projection


def _event_json(record: ScheduleRecord) -> dict[str, Any]:
    where = record.date.isoformat()
    if not record.event_name.strip() or len(record.event_name) > MAX_TEXT:
        raise ScheduleContractViolation(f"{where}: event_name must be 1..{MAX_TEXT} code points")
    if len(record.event_content) > MAX_TEXT or len(record.day_type) > MAX_TEXT:
        raise ScheduleContractViolation(f"{where}: event_content and day_type are at most {MAX_TEXT} code points")
    return {
        "date": record.date.isoformat(),
        "event_name": record.event_name,
        "event_content": record.event_content,
        "day_type": record.day_type,
        # Only NEIS's own Y / N are carried; `*` or anything else is not interpreted, so it is absent.
        "grade_flags": {
            str(grade): flag
            for grade, flag in sorted(record.grade_flags.items())
            if flag in ("Y", "N")
        },
    }


def project_schedule(lookup: RangeLookup, *, organization: str | None) -> StructuredResult:
    """`lookup` — one range read from one cache snapshot.

    Raises `ScheduleContractViolation` for anything §5.4.2 cannot carry, and for a lookup that is a
    System Failure rather than an answer (the caller maps those to `SystemFailure`).
    """
    if lookup.status not in _SERVABLE_STATUSES:
        raise ScheduleContractViolation(f"the schedule cache is not servable ({lookup.status.value})")
    if (lookup.last - lookup.first).days + 1 > MAX_RANGE_DAYS:
        raise ScheduleContractViolation(f"a range is at most {MAX_RANGE_DAYS} days")
    cache = lookup.cache
    if cache.freshness not in (Freshness.FRESH, Freshness.STALE_WARNING) or cache.last_success_at is None:
        raise ScheduleContractViolation("the schedule cache is not servable")
    if cache.window_from is None or cache.window_to is None:
        raise ScheduleContractViolation("the cached window is required")
    if len(lookup.events) > MAX_EVENTS:
        raise ScheduleContractViolation(f"at most {MAX_EVENTS} events")
    if lookup.grade is not None and lookup.grade not in GRADES:
        raise ScheduleContractViolation("grade is outside the school's grades")

    records = sorted(lookup.events, key=lambda r: r.sort_key)
    if len({r.key for r in records}) != len(records):
        raise ScheduleContractViolation("an event appears twice")
    if any(not lookup.first <= r.date <= lookup.last for r in records):
        raise ScheduleContractViolation("an event lies outside the queried range")

    data: dict[str, Any] = {
        "window": {"from": cache.window_from.isoformat(), "to": cache.window_to.isoformat()}
    }
    if lookup.status is ScheduleStatus.OK:
        data["events"] = [_event_json(r) for r in records]
    if lookup.grade is not None and lookup.omitted_by_grade > 0:
        data["omitted_by_grade"] = lookup.omitted_by_grade

    return StructuredResult(
        schema_version=1,
        kind="SCHEDULE",
        status=_SERVABLE_STATUSES[lookup.status],
        source=StructuredSource(SOURCE_KIND, SOURCE_NAME, organization),
        as_of=cache.last_success_at.astimezone(dt.UTC),  # the API publishes UTC
        freshness=cache.freshness.value,
        query={"from": lookup.first.isoformat(), "to": lookup.last.isoformat(), "grade": lookup.grade},
        data=data,
    )


# ------------------------------------------------------------------------ answer text

_NEIS_NOTE = (
    "이 일정은 NEIS에 등록된 정보이며 학교 공식 학사일정과 대조하지 않았습니다. "
    "중요한 일정은 학교 공지를 확인해 주세요."
)
_STALE_NOTE = "※ 마지막 확인 이후 시간이 지난 데이터입니다. 최신 정보는 학교 공지를 확인해 주세요."


def _weekday(date: dt.date) -> str:
    return _WEEKDAYS[date.weekday()]


def _day_phrase(route: ScheduleRoute) -> str:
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


def _short_day(date: dt.date) -> str:
    return f"{date.month}월 {date.day}일 ({_weekday(date)})"


def _event_line(event: Mapping[str, Any]) -> str:
    line = f"- {event['event_name']}"
    if event["day_type"] in _OFF_DAY_TYPES:
        line += f" [{event['day_type']}]"
    applies = [g for g, flag in event["grade_flags"].items() if flag == "Y"]
    if applies:
        line += f" (대상: {'·'.join(applies)}학년)"
    if event["event_content"]:
        line += f" — {event['event_content']}"
    return line


def _days(first: dt.date, last: dt.date) -> list[dt.date]:
    return [first + dt.timedelta(days=n) for n in range((last - first).days + 1)]


def render_schedule_answer(route: ScheduleRoute, result: StructuredResult) -> str:
    """The `answer` text for a projected result. A pure function of the two: same inputs, same text.

    It is built from the *projected* data, not from the lookup, so the text and `structured` cannot
    disagree. Only the events and days present in `structured` are named.
    """
    data = thaw(result.data)
    query = thaw(result.query)
    window_from = dt.date.fromisoformat(data["window"]["from"])
    window_to = dt.date.fromisoformat(data["window"]["to"])
    grade = "" if query["grade"] is None else f"{query['grade']}학년 "
    not_applicable = "" if query["grade"] is None else f"{query['grade']}학년에 "
    phrase = _day_phrase(route)
    single = route.first == route.last
    omitted = data.get("omitted_by_grade", 0)
    body: list[str] = []

    if result.status == "OK":
        body.append(f"{phrase} {grade}학사일정입니다.")
        events = data["events"]
        if single:
            body.extend(["", *(_event_line(e) for e in events)])
        else:
            for date in dict.fromkeys(e["date"] for e in events):
                body.extend(
                    [
                        "",
                        _short_day(dt.date.fromisoformat(date)),
                        *(_event_line(e) for e in events if e["date"] == date),
                    ]
                )
            with_events = {e["date"] for e in events}
            quiet = [
                d for d in _days(route.first, route.last)
                if window_from <= d <= window_to and d.isoformat() not in with_events
            ]
            outside = [d for d in _days(route.first, route.last) if not window_from <= d <= window_to]
            if quiet:
                body.extend(["", "NEIS에 등록된 일정이 없는 날: " + ", ".join(_short_day(d) for d in quiet)])
            if outside:
                body.extend(["", "조회할 수 있는 기간 밖의 날: " + ", ".join(_short_day(d) for d in outside)])
        if omitted:
            body.extend(["", f"{not_applicable}해당하지 않는 일정 {omitted}건은 제외했습니다."])
    elif result.status == "NO_DATA":
        body.append(f"{phrase}의 {grade}학사일정이 NEIS에 등록되어 있지 않습니다.")
        if omitted:
            body.append(f"{not_applicable}해당하지 않는 일정 {omitted}건은 제외했습니다.")
        body.append(f"NEIS에서 확인한 기간은 {window_from.isoformat()} ~ {window_to.isoformat()}입니다.")
    else:  # OUT_OF_WINDOW
        body.append(
            f"{phrase}의 학사일정은 조회할 수 있는 기간({window_from.isoformat()} ~ {window_to.isoformat()}) "
            "밖이라 확인할 수 없습니다."
        )

    body.extend(["", _NEIS_NOTE])
    if result.freshness == "STALE_WARNING":
        body.append(_STALE_NOTE)
    kst = result.as_of.astimezone(KST)
    body.extend(["", f"출처: {SOURCE_SHORT} · 마지막 확인 {kst:%Y-%m-%d %H:%M} (KST)"])
    return "\n".join(body).strip("\n")


# --------------------------------------------------------------------------- service

_UNSUPPORTED_REASON_LINES = {
    UnsupportedScheduleReason.DATE_EXPRESSION: "이 날짜 표현은 아직 조회할 수 없어요.",
    UnsupportedScheduleReason.AMBIGUOUS_DATE: "한 번에 하나의 날짜만 조회할 수 있어요.",
    UnsupportedScheduleReason.INVALID_DATE: "존재하지 않는 날짜예요.",
    UnsupportedScheduleReason.NO_DATE: "어느 날의 학사일정인지 알려 주세요.",
    UnsupportedScheduleReason.INVALID_GRADE: "학년은 1학년, 2학년, 3학년만 지정할 수 있어요.",
    UnsupportedScheduleReason.AMBIGUOUS_GRADE: "한 번에 한 학년만 조회할 수 있어요.",
}
_UNSUPPORTED_HOW_TO_ASK = (
    "'오늘', '내일', '이번 주', '11월 10일', '2026-11-10'처럼 날짜를 넣어 물어봐 주세요. "
    "학년을 지정하려면 '2학년'처럼 함께 적어 주세요."
)


def render_unsupported_schedule_answer(reason: UnsupportedScheduleReason) -> str:
    """The fixed guidance for a schedule question this path does not read.

    It states no event, no date and no source: nothing was looked up, so there is nothing to attribute.
    """
    return "\n".join(
        [
            "학사일정 질문으로 이해했지만, 이 질문으로는 학사일정을 찾을 수 없어요.",
            _UNSUPPORTED_REASON_LINES[reason],
            _UNSUPPORTED_HOW_TO_ASK,
        ]
    )


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


class StructuredScheduleService:
    """Answer a schedule question from the NEIS snapshot cache, decline one it cannot read, or say it is not one.

    SUPPORTED_SCHEDULE → a STRUCTURED_ANSWER from the cache; UNSUPPORTED_SCHEDULE → fixed guidance as an
    INSUFFICIENT_EVIDENCE (no retrieval, no cache read); NOT_SCHEDULE → `None`, the next path.
    """

    def __init__(
        self,
        lookup: ScheduleLookup,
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
        classification = classify_schedule_question(query, self._clock())
        if classification.intent is ScheduleIntent.NOT_SCHEDULE:
            return None
        if classification.intent is ScheduleIntent.UNSUPPORTED_SCHEDULE:
            reason = classification.reason
            assert reason is not None  # ScheduleClassification enforces it
            return StructuredAnswer(
                content=render_unsupported_schedule_answer(reason),
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, ()),
                unsupported_reason=reason,
            )
        route = classification.route
        assert route is not None
        lookup = self._lookup.for_range(route.first, route.last, route.grade)
        try:
            result = project_schedule(lookup, organization=self._organization)
        except ScheduleContractViolation as violation:
            # A System Failure (§31): the cache cannot be served as the contract says. The message
            # names the rule that failed, not the data; the user's question is not logged.
            _logger.error(
                "structured schedule answer refused",
                extra={"reason": str(violation), "scope": route.scope.value},
            )
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER,
                f"structured schedule data cannot be served: {violation}",
            ) from None
        return StructuredAnswer(
            content=render_schedule_answer(route, result),
            result=AssistantResult(ResultType.STRUCTURED_ANSWER, (), result),
        )
