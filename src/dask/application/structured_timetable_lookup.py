"""Structured class-timetable answers — projection to the TIMETABLE v1 contract, and the answer text.

    question ──► timetable_router.read_timetable_request ──► VerificationGate (is this class verified today?)
                                                                │
                                           TimetableLookup (NEIS snapshot, read-only)
                                                                │
                                      VerificationGate (is each day read the day that was verified?)
                                                                │
                   `project_timetable` → `StructuredResult`   (api-specification §5.4.4)
                   `render_timetable_answer` → `answer` text  (deterministic, no model)

The sibling of `structured_schedule`, with the same split of duties and the same fail-closed stance. The request
path reads the snapshot file only: it never calls NEIS and never reads `NEIS_API_KEY`.

What this answer is, and is not. The rows are what NEIS registered, passed through exactly as NEIS gave them:
`subject` is NEIS's text verbatim (a `[보강]` or `* ` prefix, a name such as `추석` or `토요휴업일`, an event) and
nothing is merged, chosen, renamed, completed or inferred. There is deliberately **no `HOLIDAY` status**: telling a
holiday's name from a subject needs a reviewed list that does not exist yet, so a holiday's name is shown as the
subject it is registered as, and every answer with entries says so in a fixed line. `registered_through` is the
latest date of any record in the snapshot — not a date up to which anyone confirmed publication. The answer is not
compared with the school's official timetable *per answer*; a person's comparison of the data against the official
one is what opens the gate (`timetable_verification`), and the text says that it is NEIS's information.

Two things are *not* a System Failure: a gate that is closed and a question this reader cannot read (fixed guidance
saying what to add). A closed gate is judged for every day asked for (`timetable_verification`): a class no
verification names, a day of a verified class that was never compared — whether NEIS holds rows for it or none, inside
its window or outside — and a day that was compared and that NEIS no longer holds as it was each get their own fixed
guidance. With the gate in place only verified days are answered, so only `OK` and `NO_DATA` (a day verified as having
no lessons) reach the user; the other statuses stay in the contract for the days nobody can verify; a record that is missing, expired, dated ahead or contradicting itself gets the guidance of the feature
being off — and the log says why. A request is judged against one version of the record, and **all** of its days must
pass: one closed day closes the answer. A snapshot that cannot be served — missing, corrupt, too old — and a value
the contract cannot carry **are** a System Failure (§31), never an answer and never the guidance.

`tests_app/structured_timetable_reference.py` is the independent checker: the golden JSON files under
`docs/product/contracts/structured-timetable-v1/` come from the real path and are held to it.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections import defaultdict
from collections.abc import Callable, Mapping
from typing import Any, Protocol

from dask.application.meal_router import KST, RouteScope
from dask.application.structured_meal import StructuredAnswer
from dask.application.structured_timetable import TIMETABLE_GUIDANCE
from dask.application.timetable_router import (
    MAX_PERIOD,
    TimetableRoute,
    UnsupportedTimetableReason,
    read_timetable_request,
)
from dask.conversation.models import AssistantResult, ResultType, StructuredResult
from dask.conversation.structured import StructuredSource, thaw
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup.meal_lookup import Freshness
from dask.structured_lookup.timetable_lookup import (
    TimetableDayStatus,
    TimetableLookupResult,
    TimetableStatus,
    normalize_class_name,
)
from dask.structured_lookup.timetable_verification import GateReason, VerificationGate

__all__ = [
    "CLASS_NOT_VERIFIED_GUIDANCE",
    "DATA_CHANGED_GUIDANCE",
    "DATE_NOT_VERIFIED_GUIDANCE",
    "MAX_ENTRIES",
    "MAX_RANGE_DAYS",
    "StructuredTimetableLookupService",
    "TimetableContractViolation",
    "project_timetable",
    "render_timetable_answer",
    "render_unsupported_timetable_answer",
]

_logger = logging.getLogger("dask.application.structured_timetable_lookup")

SOURCE_KIND = "NEIS_OPENAPI"
SOURCE_NAME = "NEIS 교육정보 개방 포털 고등학교 시간표"
SOURCE_SHORT = "NEIS 교육정보 개방 포털(시간표)"

# §5.4.4 limits: the consumer's limits (a payload over them is not stored).
MAX_RANGE_DAYS = 31
MAX_ENTRIES = 300
MAX_TEXT = 500
MAX_KNOWN_CLASSES = 100

_WEEKDAYS = "월화수목금토일"
_UNSERVABLE = (TimetableStatus.CACHE_UNAVAILABLE, TimetableStatus.STALE_REFUSED)
_OVERALL_ORDER = ("NOT_YET_PUBLISHED", "OUT_OF_WINDOW", "NO_DATA")  # "unknown" outranks "absent"


# Said for a class the verification record does not name. It is not the A-stage text ("the lookup is not
# supported"): the lookup exists, this class has not been compared with the official timetable. It names no
# grade, class or day — nothing was looked up.
CLASS_NOT_VERIFIED_GUIDANCE = (
    "이 학급의 시간표는 아직 학교 공식 시간표와 대조되지 않아 조회할 수 없습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)


# Said when the class is verified but this day of it is not, and when the day was verified and NEIS holds something
# else now. They name no grade, class, day or subject. Every other closed gate (a record that is missing, expired,
# dated ahead or contradicting itself) gives the guidance the feature has when it is off.
DATE_NOT_VERIFIED_GUIDANCE = (
    "요청하신 날짜의 시간표는 아직 학교 공식 시간표와 대조되지 않아 조회할 수 없습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)
DATA_CHANGED_GUIDANCE = (
    "요청하신 날짜의 시간표는 학교 공식 시간표와 대조한 뒤 NEIS의 내용이 바뀌었거나 더 이상 확인되지 않아, "
    "다시 확인되기 전까지 조회할 수 없습니다. "
    "정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요."
)
_GATE_TEXT = {
    GateReason.CLASS_NOT_VERIFIED: CLASS_NOT_VERIFIED_GUIDANCE,
    GateReason.DATE_NOT_VERIFIED: DATE_NOT_VERIFIED_GUIDANCE,
    GateReason.DATA_CHANGED: DATA_CHANGED_GUIDANCE,
}


class TimetableContractViolation(ValueError):
    """A value the TIMETABLE v1 contract cannot carry. Messages name fields, never timetable content."""


# ----------------------------------------------------------------------- projection


def _entry_json(period: int, subject: str, where: str) -> dict[str, Any]:
    if isinstance(period, bool) or not isinstance(period, int) or period < 0:
        raise TimetableContractViolation(f"{where}: period must be a non-negative integer")
    if not subject.strip() or len(subject) > MAX_TEXT:
        raise TimetableContractViolation(f"{where}: subject must be 1..{MAX_TEXT} code points")
    return {"period": period, "subject": subject}  # NEIS's text, verbatim


def _classes_json(known: tuple[tuple[int, str], ...]) -> list[dict[str, Any]]:
    if len(known) > MAX_KNOWN_CLASSES:
        raise TimetableContractViolation(f"at most {MAX_KNOWN_CLASSES} known classes")
    return [{"grade": grade, "class_name": name} for grade, name in known]


def project_timetable(
    result: TimetableLookupResult, *, period: int | None, organization: str | None
) -> StructuredResult:
    """`result` — one range read from one snapshot; `period` the period the question asked about, if any.

    Raises `TimetableContractViolation` for anything §5.4.4 cannot carry, and for a lookup that is a System
    Failure rather than an answer (the caller maps those to `SystemFailure`).
    """
    if result.status in _UNSERVABLE:
        reason = "" if result.unavailable_reason is None else f", {result.unavailable_reason.value}"
        raise TimetableContractViolation(f"the timetable snapshot is not servable ({result.status.value}{reason})")
    if (result.last - result.first).days + 1 > MAX_RANGE_DAYS:
        raise TimetableContractViolation(f"a range is at most {MAX_RANGE_DAYS} days")
    cache = result.cache
    if cache.freshness not in (Freshness.FRESH, Freshness.STALE_WARNING) or cache.last_success_at is None:
        raise TimetableContractViolation("the timetable snapshot is not servable")
    if cache.window_from is None or cache.window_to is None:
        raise TimetableContractViolation("the cached window is required")
    if period is not None and not 0 <= period <= MAX_PERIOD:
        raise TimetableContractViolation("period is outside what a question may ask for")

    data: dict[str, Any] = {
        "window": {"from": cache.window_from.isoformat(), "to": cache.window_to.isoformat()},
        "registered_through": None if result.registered_through is None else result.registered_through.isoformat(),
    }
    if result.status is TimetableStatus.CLASS_NOT_FOUND:
        data["known_classes"] = _classes_json(result.known_classes)
        if result.ambiguous_class_names:
            data["ambiguous_class_names"] = [normalize_class_name(n) for n in result.ambiguous_class_names]
        status = "CLASS_NOT_FOUND"
    else:
        stored = tuple(dict.fromkeys(normalize_class_name(n) for n in result.matched_class_names))
        data["class"] = {"grade": result.grade, "class_name": stored[0] if len(stored) == 1 else result.class_name}
        days: list[dict[str, Any]] = []
        total = 0
        for day in result.days:
            where = day.date.isoformat()
            if not result.first <= day.date <= result.last:
                raise TimetableContractViolation("a day lies outside the queried range")
            day_status = day.status.value
            entries: list[dict[str, Any]] = []
            if day.status is TimetableDayStatus.OK:
                chosen = [e for e in day.entries if period is None or e.period == period]
                entries = [_entry_json(e.period, e.subject, where) for e in chosen]
                if not entries:
                    day_status = "NO_DATA"  # rows exist that day, none of them at the asked period
            elif day.entries:
                raise TimetableContractViolation(f"{where}: entries belong to an OK day only")
            item: dict[str, Any] = {"date": where, "status": day_status}
            if day_status == "OK":
                item["entries"] = entries
                total += len(entries)
            days.append(item)
        if total > MAX_ENTRIES:
            raise TimetableContractViolation(f"at most {MAX_ENTRIES} entries")
        if [d["date"] for d in days] != sorted({d["date"] for d in days}):
            raise TimetableContractViolation("days must be ascending and not repeat")
        data["days"] = days
        present = {d["status"] for d in days}
        status = "OK" if "OK" in present else next((s for s in _OVERALL_ORDER if s in present), "NO_DATA")

    return StructuredResult(
        schema_version=1,
        kind="TIMETABLE",
        status=status,
        source=StructuredSource(SOURCE_KIND, SOURCE_NAME, organization),
        as_of=cache.last_success_at.astimezone(dt.UTC),  # the API publishes UTC
        freshness=cache.freshness.value,
        query={
            "from": result.first.isoformat(),
            "to": result.last.isoformat(),
            "grade": result.grade,
            "class_name": result.class_name,
            "period": period,
        },
        data=data,
    )


# ------------------------------------------------------------------------ answer text

_NEIS_NOTE = (
    "이 시간표는 NEIS에 등록된 정보를 그대로 보여 드린 것이며, 이 답변을 학교 공식 시간표와 대조한 것은 아닙니다. "
    "변경 사항은 학교 공지를 확인해 주세요."
)
_NAMES_NOTE = (
    "과목 칸에는 휴업일·공휴일·행사의 이름이 수업처럼 들어 있을 수 있고, '[보강]'·'*' 같은 표기도 "
    "NEIS에 등록된 그대로입니다."
)
_STALE_NOTE = "※ 마지막 확인 이후 시간이 지난 데이터입니다. 최신 정보는 학교 공지를 확인해 주세요."


def _weekday(date: dt.date) -> str:
    return _WEEKDAYS[date.weekday()]


def _day_phrase(route: TimetableRoute) -> str:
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


def _entry_lines(entries: list[Mapping[str, Any]]) -> list[str]:
    by_period: dict[int, list[str]] = defaultdict(list)
    for entry in entries:
        by_period[entry["period"]].append(entry["subject"])
    lines = []
    for period in sorted(by_period):
        subjects = by_period[period]
        line = f"{period}교시: " + " / ".join(subjects)
        if len(subjects) > 1:
            line += f" (같은 교시에 {len(subjects)}건이 등록되어 있습니다)"
        lines.append(line)
    return lines


def _known_classes_text(known: list[Mapping[str, Any]]) -> str:
    by_grade: dict[int, list[str]] = defaultdict(list)
    for item in known:
        by_grade[item["grade"]].append(item["class_name"])
    return ", ".join(f"{grade}학년 {'·'.join(names)}반" for grade, names in sorted(by_grade.items()))


def render_timetable_answer(route: TimetableRoute, result: StructuredResult) -> str:
    """The `answer` text for a projected result. A pure function of the two: same inputs, same text.

    It is built from the *projected* data, not from the lookup, so the text and `structured` cannot disagree.
    Only the days and entries present in `structured` are named.
    """
    data = thaw(result.data)
    query = thaw(result.query)
    window_from = dt.date.fromisoformat(data["window"]["from"])
    window_to = dt.date.fromisoformat(data["window"]["to"])
    through = data["registered_through"]
    period = query["period"]
    asked = f"{query['grade']}학년 {query['class_name']}반" + ("" if period is None else f" {period}교시")
    phrase = _day_phrase(route)
    body: list[str] = []
    through_line = (
        []
        if through is None
        else [f"NEIS에 등록된 시간표 중 가장 늦은 날짜는 {through}입니다(학교의 게시 완료 시점을 뜻하지 않습니다)."]
    )

    if result.status == "CLASS_NOT_FOUND":
        body.append(f"{query['grade']}학년 {query['class_name']}반은 NEIS에서 확인한 학급에 없습니다.")
        if data.get("ambiguous_class_names"):
            names = ", ".join(f"'{n}'" for n in data["ambiguous_class_names"])
            body.append(f"같은 번호의 학급이 {names} 표기로 둘 이상 있어 하나를 고를 수 없습니다.")
        body.append(f"NEIS에서 확인한 학급: {_known_classes_text(data['known_classes'])}")
    else:
        days = data["days"]
        single = route.first == route.last
        by_status: dict[str, list[dt.date]] = defaultdict(list)
        for day in days:
            by_status[day["status"]].append(dt.date.fromisoformat(day["date"]))
        if result.status == "OK":
            body.append(f"{phrase} {asked} 시간표입니다.")
            for day in days:
                if day["status"] != "OK":
                    continue
                lines = _entry_lines(day["entries"])
                if single:
                    body.extend(["", *lines])
                else:
                    body.extend(["", _short_day(dt.date.fromisoformat(day["date"])), *lines])
            for status, label in (
                ("NO_DATA", "NEIS에 등록된 시간표가 없는 날"),
                ("NOT_YET_PUBLISHED", "아직 NEIS에 등록되지 않은 것으로 확인되는 날(수업이 없다는 뜻이 아닙니다)"),
                ("OUT_OF_WINDOW", "조회할 수 있는 기간 밖의 날"),
            ):
                if by_status.get(status):
                    body.extend(["", f"{label}: " + ", ".join(_short_day(d) for d in by_status[status])])
            if through_line and any(status in by_status for status in ("NOT_YET_PUBLISHED", "NO_DATA")):
                body.extend(["", *through_line])
        elif result.status == "NO_DATA":
            body.append(f"{phrase} {asked} 시간표에 해당하는 내용이 NEIS에 등록되어 있지 않습니다.")
            body.append(f"NEIS에서 확인한 기간은 {window_from.isoformat()} ~ {window_to.isoformat()}입니다.")
            body.extend(through_line)
        elif result.status == "NOT_YET_PUBLISHED":
            body.append(
                f"{phrase} {asked} 시간표는 아직 NEIS에 등록되지 않은 것으로 확인됩니다. "
                "등록되지 않았다는 뜻이며, 수업이 없다는 뜻은 아닙니다."
            )
            body.extend(through_line)
        else:  # OUT_OF_WINDOW
            body.append(
                f"{phrase}의 시간표는 조회할 수 있는 기간({window_from.isoformat()} ~ {window_to.isoformat()}) "
                "밖이라 확인할 수 없습니다."
            )

    body.extend(["", _NEIS_NOTE])
    if result.status == "OK":
        body.append(_NAMES_NOTE)
    if result.freshness == "STALE_WARNING":
        body.append(_STALE_NOTE)
    kst = result.as_of.astimezone(KST)
    body.extend(["", f"출처: {SOURCE_SHORT} · 마지막 확인 {kst:%Y-%m-%d %H:%M} (KST)"])
    return "\n".join(body).strip("\n")


# --------------------------------------------------------------------------- service

_UNSUPPORTED_REASON_LINES = {
    UnsupportedTimetableReason.DATE_EXPRESSION: "이 날짜 표현은 아직 조회할 수 없어요.",
    UnsupportedTimetableReason.AMBIGUOUS_DATE: "한 번에 하나의 날짜만 조회할 수 있어요.",
    UnsupportedTimetableReason.INVALID_DATE: "존재하지 않는 날짜예요.",
    UnsupportedTimetableReason.NO_DATE: "어느 날의 시간표인지 알려 주세요.",
    UnsupportedTimetableReason.NO_CLASS: "학년과 반을 함께 알려 주세요.",
    UnsupportedTimetableReason.INVALID_GRADE: "학년은 1학년, 2학년, 3학년만 지정할 수 있어요.",
    UnsupportedTimetableReason.AMBIGUOUS_GRADE: "한 번에 한 학년만 조회할 수 있어요.",
    UnsupportedTimetableReason.INVALID_CLASS: "반 번호를 확인해 주세요.",
    UnsupportedTimetableReason.AMBIGUOUS_CLASS: "한 번에 한 반만 조회할 수 있어요.",
    UnsupportedTimetableReason.INVALID_PERIOD: "교시는 1교시부터 9교시까지만 지정할 수 있어요.",
    UnsupportedTimetableReason.AMBIGUOUS_PERIOD: "한 번에 한 교시만 조회할 수 있어요.",
}
_UNSUPPORTED_HOW_TO_ASK = (
    "'2학년 1반 오늘 시간표'처럼 학년과 반, 날짜를 함께 적어 주세요. "
    "날짜는 '오늘', '내일', '이번 주', '11월 12일', '2026-11-12'로, 교시는 '3교시'처럼 적을 수 있어요."
)


def render_unsupported_timetable_answer(reason: UnsupportedTimetableReason) -> str:
    """The fixed guidance for a timetable question this path does not read.

    It states no class, day, period or source: nothing was looked up, so there is nothing to attribute.
    """
    return "\n".join(
        [
            "시간표 질문으로 이해했지만, 이 질문으로는 시간표를 찾을 수 없어요.",
            _UNSUPPORTED_REASON_LINES[reason],
            _UNSUPPORTED_HOW_TO_ASK,
        ]
    )


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


class _Lookup(Protocol):
    def for_range(self, first: dt.date, last: dt.date, grade: int, class_name: str) -> TimetableLookupResult: ...


class StructuredTimetableLookupService:
    """Answer a timetable question from the NEIS snapshot, decline one it cannot read, or say it is not one.

    A readable question → a STRUCTURED_ANSWER from the snapshot **when the verification gate is open**;
    a gate that is closed, or a question it cannot read → fixed guidance as an `INSUFFICIENT_EVIDENCE`
    (no retrieval; closed: no snapshot read); not a timetable question → `None`, the next path.
    The gate is required: there is no way to build this service that serves without one.
    """

    def __init__(
        self,
        lookup: _Lookup,
        *,
        organization: str,
        gate: VerificationGate,
        clock: Callable[[], dt.datetime] = _default_clock,
    ) -> None:
        if not organization.strip():
            raise ValueError("organization must be non-empty")
        if not isinstance(gate, VerificationGate):
            raise TypeError("a VerificationGate is required")
        self._lookup = lookup
        self._organization = organization
        self._gate = gate
        self._clock = clock

    def _guidance(self, text: str, reason: Any) -> StructuredAnswer:
        return StructuredAnswer(
            content=text,
            result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, ()),
            unsupported_reason=reason,
        )

    def _closed(self, reason: GateReason, route: TimetableRoute) -> StructuredAnswer:
        _logger.warning("structured timetable gate is closed", extra={"reason": reason.value, "scope": route.scope.value})
        return self._guidance(_GATE_TEXT.get(reason, TIMETABLE_GUIDANCE), reason)

    def answer(self, query: str) -> StructuredAnswer | None:
        read = read_timetable_request(query, self._clock())
        if read is None:
            return None
        if read.reason is not None:
            return self._guidance(render_unsupported_timetable_answer(read.reason), read.reason)
        route = read.route
        assert route is not None  # TimetableRead enforces it

        view = self._gate.view()  # one version of the record for the whole request, whatever happens to the file
        closed = view.before_lookup(route.grade, route.class_name)
        if closed is not None:
            return self._closed(closed, route)

        looked = self._lookup.for_range(route.first, route.last, route.grade, route.class_name)
        if looked.status not in _UNSERVABLE:
            closed = view.after_lookup(
                route.grade,
                route.class_name,
                route.first,
                route.last,
                [(day.date, day.status.value, tuple((e.period, e.subject) for e in day.entries)) for day in looked.days],
            )
            if closed is not None:
                return self._closed(closed, route)
        try:
            result = project_timetable(looked, period=route.period, organization=self._organization)
        except TimetableContractViolation as violation:
            # A System Failure (§31): the snapshot cannot be served as the contract says. The message names
            # the rule that failed, not the data; the user's question is not logged.
            _logger.error(
                "structured timetable answer refused",
                extra={"reason": str(violation), "scope": route.scope.value},
            )
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER,
                f"structured timetable data cannot be served: {violation}",
            ) from None
        return StructuredAnswer(
            content=render_timetable_answer(route, result),
            result=AssistantResult(ResultType.STRUCTURED_ANSWER, (), result),
        )
