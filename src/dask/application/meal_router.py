"""Rule-based router for school-meal questions (R3, `api-specification.md` §5.4.1).

`classify_meal_question` sorts a question into one of three intents:

  SUPPORTED_MEAL    a meal question this router can answer from the NEIS cache;
  UNSUPPORTED_MEAL  clearly a meal question, but in a form it does not read (어제, 다음 주, 금요일,
                    two dates, a missing date, …). It is answered with a fixed guidance text and
                    **never** goes to RAG: the document corpus holds no menus, and a retrieval
                    model asked for "어제 급식" can only produce a plausible wrong menu;
  NOT_MEAL          everything else — administrative questions about meals (급식비, 점심시간,
                    알레르기 신청, …), other topics, follow-ups. These take the unchanged RAG path.

A question is SUPPORTED_MEAL only when **every** one of these holds:

  * a meal word is present (급식 · 식단 · 점심 · 중식 · 조식 · 석식; 아침 · 저녁 only together with
    a food word, because 저녁 자습 and 아침 조회 are not meals);
  * exactly **one** supported date expression is present — 오늘, 내일, 이번 주, `YYYY-MM-DD`,
    `YYYY년 M월 D일` or `M월 D일`;
  * no word that turns the question into something other than "what is served" (시간, 신청,
    급식비, …) — that makes it NOT_MEAL whatever else it says — and no date expression this router
    does not understand (어제, 모레, 다음 주, 월요일, 부터 …);
  * at most one meal type (점심 저녁 together is ambiguous, not "all").

A meal question that fails only the date or meal-type conditions is UNSUPPORTED_MEAL. A question
with a meal word and no date at all is UNSUPPORTED_MEAL only when it also asks for the menu (메뉴,
식단, 뭐 나와, 반찬 …); otherwise it is NOT_MEAL, so that "급식 만족도" is not hijacked.

The supported expressions are deliberately few and this module adds none for the unsupported
path: it only decides what to do with what it already cannot read.

`route_meal_question` is the pre-existing entry point: the route of a SUPPORTED_MEAL question,
`None` otherwise. The router sees only the question. It never reads the conversation, so a
follow-up such as "그럼 내일은?" is not recognised and goes to RAG (out of scope for R3). It is
deterministic and calls no model: the same question and the same clock give the same result.

Dates are Asia/Seoul. A date without a year is read inside the academic year that contains `now`
(March – the end of February); one that is not a real date (2월 30일) is UNSUPPORTED_MEAL.
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from dataclasses import dataclass
from enum import StrEnum
from zoneinfo import ZoneInfo

from dask.structured_lookup.models import MealType

__all__ = [
    "KST",
    "MAX_QUERY_LENGTH",
    "MealClassification",
    "MealIntent",
    "MealRoute",
    "RouteScope",
    "UnsupportedReason",
    "classify_meal_question",
    "route_meal_question",
]

KST = ZoneInfo("Asia/Seoul")
MAX_QUERY_LENGTH = 120


class RouteScope(StrEnum):
    TODAY = "TODAY"
    TOMORROW = "TOMORROW"
    DATE = "DATE"
    WEEK = "WEEK"


class MealIntent(StrEnum):
    SUPPORTED_MEAL = "SUPPORTED_MEAL"
    UNSUPPORTED_MEAL = "UNSUPPORTED_MEAL"
    NOT_MEAL = "NOT_MEAL"


class UnsupportedReason(StrEnum):
    """Why a meal question is not answered from the cache. A code, never the question's words."""

    DATE_EXPRESSION = "DATE_EXPRESSION"        # 어제, 다음 주, 금요일, 부터 … — not read
    AMBIGUOUS_DATE = "AMBIGUOUS_DATE"          # two supported dates in one question
    AMBIGUOUS_MEAL_TYPE = "AMBIGUOUS_MEAL_TYPE"  # 점심 and 저녁 together
    INVALID_DATE = "INVALID_DATE"              # 2월 30일, 13월 1일 — not a real date
    NO_DATE = "NO_DATE"                        # asks for the menu but names no day


@dataclass(frozen=True, slots=True)
class MealRoute:
    """What a meal question resolved to. `first`..`last` is inclusive; one day has first == last."""

    scope: RouteScope
    first: dt.date
    last: dt.date
    meal_type: MealType | None


_STRONG_MEAL_WORDS = ("급식", "식단", "점심", "중식", "조식", "석식")
_WEAK_MEAL_WORDS = ("아침", "저녁")
_FOOD_WORDS = ("급식", "식단", "메뉴", "밥", "먹", "반찬", "음식", "뭐 나", "뭐가 나")
# A meal question with no date is still a menu request only if it says so.
_MENU_INTENT_WORDS = ("메뉴", "식단", "뭐 나", "뭐가 나", "뭐 먹", "뭘 먹", "반찬")
_TYPE_WORDS: dict[MealType, tuple[str, ...]] = {
    MealType.BREAKFAST: ("조식", "아침"),
    MealType.LUNCH: ("중식", "점심"),
    MealType.DINNER: ("석식", "저녁"),
}

# The question is about something other than the menu.
_NOT_A_MENU_QUESTION = (
    "시간", "언제", "몇 시", "몇시", "신청", "비용", "요금", "급식비", "납부", "면제", "지원", "규정",
    "방법", "어디", "자습", "외출", "귀사", "점호", "운영", "수업", "일정", "행사", "방학", "시험",
    "학사", "시작", "마감", "왜", "어떻게", "누가", "얼마", "가능", "허용", "금지", "약속", "같이", "만나",
    "공지", "모집", "채용", "도우미", "급식실", "만족도", "위치",
)
# A date expression this router does not read: the question is not routed rather than guessed.
_UNSUPPORTED_DATE_WORDS = (
    "어제", "그제", "그저께", "엊그제", "모레", "글피", "다음 주", "다음주", "차주", "지난 주", "지난주",
    "저번 주", "저번주", "다다음", "이번 달", "이번달", "이달", "다음 달", "다음달", "지난달", "지난 달",
    "내일모레", "부터", "까지", "월요일", "화요일", "수요일", "목요일", "금요일", "토요일", "일요일",
    "주말", "평일", "매일", "매주", "요즘", "최근",
)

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


def _academic_year_start(today: dt.date) -> int:
    return today.year if today.month >= 3 else today.year - 1


def _month_day(month: int, day: int, today: dt.date) -> dt.date | None:
    start = _academic_year_start(today)
    return _real_date(start if month >= 3 else start + 1, month, day)


@dataclass(frozen=True, slots=True)
class MealClassification:
    """`route` is set exactly for SUPPORTED_MEAL and `reason` exactly for UNSUPPORTED_MEAL."""

    intent: MealIntent
    route: MealRoute | None = None
    reason: UnsupportedReason | None = None

    def __post_init__(self) -> None:
        if (self.route is not None) is not (self.intent is MealIntent.SUPPORTED_MEAL):
            raise ValueError("a route belongs to SUPPORTED_MEAL only")
        if (self.reason is not None) is not (self.intent is MealIntent.UNSUPPORTED_MEAL):
            raise ValueError("a reason belongs to UNSUPPORTED_MEAL only")


_NOT_MEAL = MealClassification(MealIntent.NOT_MEAL)


def _unsupported(reason: UnsupportedReason) -> MealClassification:
    return MealClassification(MealIntent.UNSUPPORTED_MEAL, reason=reason)


def classify_meal_question(query: str, now: dt.datetime) -> MealClassification:
    """Which of the three intents `query` has at `now`. See the module docstring."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    text = _normalise(query)
    if not text or len(text) > MAX_QUERY_LENGTH:
        return _NOT_MEAL
    today = now.astimezone(KST).date()

    # An administrative question about meals is not a menu question, whatever dates it mentions.
    if any(word in text for word in _NOT_A_MENU_QUESTION):
        return _NOT_MEAL

    strong = any(word in text for word in _STRONG_MEAL_WORDS)
    weak = any(word in text for word in _WEAK_MEAL_WORDS) and any(w in text for w in _FOOD_WORDS)
    if not (strong or weak):
        return _NOT_MEAL

    # From here the question is about a meal. What cannot be read is not guessed at and not retrieved.
    if any(word in text for word in _UNSUPPORTED_DATE_WORDS):
        return _unsupported(UnsupportedReason.DATE_EXPRESSION)

    meal_types = {kind for kind, words in _TYPE_WORDS.items() if any(w in text for w in words)}
    if len(meal_types) > 1:
        return _unsupported(UnsupportedReason.AMBIGUOUS_MEAL_TYPE)
    meal_type = next(iter(meal_types), None)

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
            return _unsupported(UnsupportedReason.INVALID_DATE)  # a date that does not exist
        found.append((RouteScope.DATE, date, date))
    for match in take(_KOREAN_MD):
        date = _month_day(int(match.group(1)), int(match.group(2)), today)
        if date is None:
            return _unsupported(UnsupportedReason.INVALID_DATE)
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
        return _unsupported(UnsupportedReason.AMBIGUOUS_DATE)
    if not found:
        if any(word in text for word in _MENU_INTENT_WORDS):
            return _unsupported(UnsupportedReason.NO_DATE)
        return _NOT_MEAL
    scope, first, last = found[0]
    route = MealRoute(scope=scope, first=first, last=last, meal_type=meal_type)
    return MealClassification(MealIntent.SUPPORTED_MEAL, route=route)


def route_meal_question(query: str, now: dt.datetime) -> MealRoute | None:
    """The meal route for `query` at `now`, or `None` when the question is not certainly a supported one."""
    return classify_meal_question(query, now).route
