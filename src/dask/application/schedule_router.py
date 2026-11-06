"""Rule-based router for academic-schedule questions (`api-specification.md` §5.4.2).

The sibling of `meal_router`, with the same three-way sort and the same conservatism:

  SUPPORTED_SCHEDULE    a schedule question this router can answer from the NEIS cache;
  UNSUPPORTED_SCHEDULE  clearly a request for the school schedule, but in a form it does not read
                        (다음 주, 이번 달, 금요일, two dates, 4학년, no date at all, …). Answered with
                        fixed guidance, never retrieved;
  NOT_SCHEDULE          everything else. These take the unchanged RAG path.

What counts as "clearly a request for the school schedule" is deliberately narrow, because a
mistaken guidance answer hides a question RAG could have answered:

  * a STRONG schedule term — 학사일정, 학교 일정, 학교 행사, 교내 일정/행사, 행사 일정 — is enough to
    make a question UNSUPPORTED_SCHEDULE when its date cannot be read;
  * a WEAK term — a bare 일정 or 행사 — makes it SUPPORTED_SCHEDULE only when exactly one supported
    date is present and nothing else is wrong; otherwise it is NOT_SCHEDULE and goes to RAG.

A question is SUPPORTED_SCHEDULE only when **every** one of these holds:

  * a strong or weak schedule term is present;
  * no meal word (급식 · 식단 · 점심 · 중식 · 조식 · 석식 · 메뉴 · 반찬). This is what keeps the two
    routers disjoint: the meal router needs a meal word, this one forbids it, so no question is
    ever claimed by both (`tests_app/test_schedule_router.py` holds the conflict corpus);
  * none of the words that turn it into a different question — an administrative one (규정, 신청,
    방법, 성적, …) or one about a particular kind of event or about times (시험, 방학, 개학, 시간표,
    언제, 몇 시, …) — and no class reference (`2반`);
  * exactly **one** supported date expression — 오늘, 내일, 이번 주, `YYYY-MM-DD`, `YYYY년 M월 D일` or
    `M월 D일` — and no expression this router does not read (어제, 다음 주, 이번 달, 요일, 부터, 학기 …);
  * at most one grade, and only 1–3 (`N학년`).

So "다음 시험 언제야?", "다음 방학은 언제야?" and "2학년 1반 내일 시간표 알려줘" are NOT_SCHEDULE: they
carry no schedule term, or a topic word. This router never *converts* them into a schedule lookup.

The router sees only the question, calls no model, and is deterministic for a given `now`. Dates are
Asia/Seoul; a date without a year is read inside the academic year that contains `now`; one that is
not a real date (2월 30일) is not routed.

The date patterns repeat `meal_router`'s on purpose: its patterns are private, the two contracts may
diverge, and this change does not refactor the meal path.
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from dataclasses import dataclass
from enum import StrEnum

from dask.application.meal_router import KST, MAX_QUERY_LENGTH, RouteScope

__all__ = [
    "GRADES",
    "ScheduleClassification",
    "ScheduleIntent",
    "ScheduleRoute",
    "UnsupportedScheduleReason",
    "classify_schedule_question",
    "route_schedule_question",
]

# The school's grades. NEIS carries Y/N for 1–3 and `*` for 4–6 on every row of its snapshot
# (observed 2026-11-06), so 4–6 would always read as "applies to nobody" — a wrong "no events".
GRADES = (1, 2, 3)


class ScheduleIntent(StrEnum):
    SUPPORTED_SCHEDULE = "SUPPORTED_SCHEDULE"
    UNSUPPORTED_SCHEDULE = "UNSUPPORTED_SCHEDULE"
    NOT_SCHEDULE = "NOT_SCHEDULE"


class UnsupportedScheduleReason(StrEnum):
    """Why a schedule question is not answered from the cache. A code, never the question's words."""

    DATE_EXPRESSION = "DATE_EXPRESSION"  # 어제, 다음 주, 이번 달, 금요일, 부터 … — not read
    AMBIGUOUS_DATE = "AMBIGUOUS_DATE"    # two supported dates in one question
    INVALID_DATE = "INVALID_DATE"        # 2월 30일, 13월 1일 — not a real date
    NO_DATE = "NO_DATE"                  # asks for the schedule but names no day
    INVALID_GRADE = "INVALID_GRADE"      # 4학년 — the school has grades 1–3
    AMBIGUOUS_GRADE = "AMBIGUOUS_GRADE"  # 1학년 2학년 together


@dataclass(frozen=True, slots=True)
class ScheduleRoute:
    """What a schedule question resolved to. `first`..`last` is inclusive; one day has first == last."""

    scope: RouteScope
    first: dt.date
    last: dt.date
    grade: int | None


_STRONG = re.compile(r"학사\s*일정|학교\s*(?:일정|행사)|교내\s*(?:일정|행사)|행사\s*일정")
_WEAK_WORDS = ("일정", "행사")

# Present → the question is about a meal; the meal router owns it (or RAG does).
_MEAL_WORDS = ("급식", "식단", "점심", "중식", "조식", "석식", "메뉴", "반찬")

# Present → the question is about something other than "what is on the calendar on that day".
_OTHER_QUESTION_WORDS = (
    # administrative / policy
    "규정", "신청", "방법", "기준", "절차", "서류", "제출", "참여", "참가", "비용", "성적", "처리", "어떻게",
    "왜", "누가", "얼마", "가능", "허용", "금지", "면제", "지원", "공지", "모집", "채용", "위치", "장소",
    "어디", "마감", "시작", "종료",
    # times, timetables, lessons
    "시간", "몇 시", "몇시", "교시", "수업", "언제",
    # a particular kind of event: a different question than the day's list
    "시험", "고사", "방학", "개학", "졸업", "입학", "수행평가", "체험학습", "수학여행", "면담", "상담",
)

# A date expression this router does not read: the question is not routed rather than guessed.
_UNSUPPORTED_DATE_WORDS = (
    "어제", "그제", "그저께", "엊그제", "모레", "글피", "내일모레", "다음", "다다음", "차주", "지난", "저번",
    "이번 달", "이번달", "이달", "금월", "올해", "내년", "작년", "학기", "상반기", "하반기",
    "부터", "까지", "앞으로", "이후", "이전", "곧", "가까운",
    "월요일", "화요일", "수요일", "목요일", "금요일", "토요일", "일요일", "주말", "평일", "매일", "매주",
    "요즘", "최근",
)

_CLASS_REF = re.compile(r"\d+\s*반")
_GRADE = re.compile(r"(?<!\d)(\d+)\s*학년(?!도)")
_ISO = re.compile(r"(?<![\d-])(\d{4})-(\d{1,2})-(\d{1,2})(?![\d-])")
_KOREAN_FULL = re.compile(r"(?<!\d)(\d{4})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일")
_KOREAN_MD = re.compile(r"(?<![\d년])(?<!\d\s)(\d{1,2})\s*월\s*(\d{1,2})\s*일")
_TODAY = re.compile(r"오늘")
_TOMORROW = re.compile(r"내일")
_THIS_WEEK = re.compile(r"이번\s*주|금주")


def _normalise(query: str) -> str:
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", query)).strip()


def _real_date(year: int, month: int, day: int) -> dt.date | None:
    if not 1900 <= year <= 2100:
        return None
    try:
        return dt.date(year, month, day)
    except ValueError:
        return None


def _month_day(month: int, day: int, today: dt.date) -> dt.date | None:
    start = today.year if today.month >= 3 else today.year - 1
    return _real_date(start if month >= 3 else start + 1, month, day)


@dataclass(frozen=True, slots=True)
class ScheduleClassification:
    """`route` is set exactly for SUPPORTED_SCHEDULE and `reason` exactly for UNSUPPORTED_SCHEDULE."""

    intent: ScheduleIntent
    route: ScheduleRoute | None = None
    reason: UnsupportedScheduleReason | None = None

    def __post_init__(self) -> None:
        if (self.route is not None) is not (self.intent is ScheduleIntent.SUPPORTED_SCHEDULE):
            raise ValueError("a route belongs to SUPPORTED_SCHEDULE only")
        if (self.reason is not None) is not (self.intent is ScheduleIntent.UNSUPPORTED_SCHEDULE):
            raise ValueError("a reason belongs to UNSUPPORTED_SCHEDULE only")


_NOT_SCHEDULE = ScheduleClassification(ScheduleIntent.NOT_SCHEDULE)


def classify_schedule_question(query: str, now: dt.datetime) -> ScheduleClassification:
    """Which of the three intents `query` has at `now`. See the module docstring."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    text = _normalise(query)
    if not text or len(text) > MAX_QUERY_LENGTH:
        return _NOT_SCHEDULE
    today = now.astimezone(KST).date()

    if any(word in text for word in _MEAL_WORDS):
        return _NOT_SCHEDULE
    strong = _STRONG.search(text) is not None
    if not (strong or any(word in text for word in _WEAK_WORDS)):
        return _NOT_SCHEDULE
    if any(word in text for word in _OTHER_QUESTION_WORDS) or _CLASS_REF.search(text):
        return _NOT_SCHEDULE

    def unsupported(reason: UnsupportedScheduleReason) -> ScheduleClassification:
        # Only a strong term is certain enough to answer with guidance; a bare 일정/행사 goes to RAG.
        if not strong:
            return _NOT_SCHEDULE
        return ScheduleClassification(ScheduleIntent.UNSUPPORTED_SCHEDULE, reason=reason)

    if any(word in text for word in _UNSUPPORTED_DATE_WORDS):
        return unsupported(UnsupportedScheduleReason.DATE_EXPRESSION)

    # Exactly one date expression. Remove what each pattern consumed so that "2026년 10월 20일"
    # is not also read as "10월 20일".
    found: list[tuple[RouteScope, dt.date, dt.date]] = []
    rest = text

    def take(pattern: re.Pattern[str]) -> list[re.Match[str]]:
        nonlocal rest
        matches = list(pattern.finditer(rest))
        rest = pattern.sub(" ", rest)
        return matches

    for match in take(_ISO) + take(_KOREAN_FULL):
        date = _real_date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        if date is None:
            return unsupported(UnsupportedScheduleReason.INVALID_DATE)
        found.append((RouteScope.DATE, date, date))
    for match in take(_KOREAN_MD):
        date = _month_day(int(match.group(1)), int(match.group(2)), today)
        if date is None:
            return unsupported(UnsupportedScheduleReason.INVALID_DATE)
        found.append((RouteScope.DATE, date, date))
    if _TODAY.search(rest):
        found.append((RouteScope.TODAY, today, today))
    if _TOMORROW.search(rest):
        tomorrow = today + dt.timedelta(days=1)
        found.append((RouteScope.TOMORROW, tomorrow, tomorrow))
    if _THIS_WEEK.search(rest):
        monday = today - dt.timedelta(days=today.weekday())
        found.append((RouteScope.WEEK, monday, monday + dt.timedelta(days=6)))

    if len(found) > 1:
        return unsupported(UnsupportedScheduleReason.AMBIGUOUS_DATE)
    if not found:
        return unsupported(UnsupportedScheduleReason.NO_DATE)

    grades = {int(g) for g in _GRADE.findall(text)}
    if len(grades) > 1:
        return unsupported(UnsupportedScheduleReason.AMBIGUOUS_GRADE)
    grade = next(iter(grades), None)
    if grade is not None and grade not in GRADES:
        return unsupported(UnsupportedScheduleReason.INVALID_GRADE)

    scope, first, last = found[0]
    return ScheduleClassification(
        ScheduleIntent.SUPPORTED_SCHEDULE,
        route=ScheduleRoute(scope=scope, first=first, last=last, grade=grade),
    )


def route_schedule_question(query: str, now: dt.datetime) -> ScheduleRoute | None:
    """The schedule route for `query` at `now`, or `None` when it is not certainly a supported one."""
    return classify_schedule_question(query, now).route
