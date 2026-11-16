"""Rule-based router for class-timetable questions (`api-specification.md` §5.4.3 and §5.4.4).

By default D-ask does not look timetables up (no NEIS `hisTimetable` call, no snapshot, no cache): what this
router's gate does is keep a question that *asks for* a timetable away from the document-retrieval path:
the corpus holds no timetable (AGENTS.md §3), so retrieval and generation can only produce a
plausible-looking answer that is wrong, and they take seconds to do it.

A question is sorted into one of two intents:

  TIMETABLE_LOOKUP   clearly a request to look at a class timetable: "오늘 시간표", "2학년 1반 내일
                     시간표", "오늘 1교시 뭐야?", "오늘 수업 뭐 있어?", "내일 시간표 바뀌었어?". It is answered
                     with a fixed guidance text and **never** goes to retrieval;
  NOT_TIMETABLE      everything else. These take the unchanged path, including every question that
                     merely *mentions* a timetable: where to find it, how a change is requested, a rule
                     about class hours, an exam or after-school timetable, the curriculum plan.

The router is deliberately narrow, because a wrong "not supported" hides a question retrieval could
have answered. A question is TIMETABLE_LOOKUP only when **one** of these holds —

  * the word 시간표 is present;
  * a period (`N교시`) is asked about with a question word (뭐, 무슨, 어떤, 과목);
  * 수업 is asked about with a question word *and* a day or a class (`오늘 수업 뭐 있어?`); a grade
    alone is not enough, because "2학년 수업 무슨 과목 있어?" is a curriculum question

— **and** none of the words that turn the question into something else is present:

  * administrative / how-to / where (규정, 신청, 방법, 기준, 절차, 어디, 어떻게, 가능, …). A question
    about *whether* the timetable changed is a lookup; a question about *how to request* a change, or
    the rule for it, is administrative and stays on the retrieval path;
  * the length of a lesson or the clock time of one (수업 시간, 쉬는 시간, 몇 시, 시작, 끝나, …);
  * another topic (시험, 방학, 방과후, 동아리, 교육과정, 편성, 시수, 면접, 전형, 캠프, 기숙사, 자습, …);
  * a meal word or a schedule word (급식 … 아침 · 저녁 / 일정 · 행사 · 학사). Mixed questions are left to
    the path they take today. This is also what keeps this router disjoint from the other two: the meal
    router needs one of those meal words, the schedule router needs 일정 / 행사, and this one refuses
    all of them — so no question is claimed by two routers, whatever order they are asked in. (The
    meal router refuses 시간 / 수업 and the schedule router refuses 시간 / 교시 / 수업 / `N반`, so the
    other direction holds too for 시간표, `N교시` and 수업.) `tests_app/test_timetable_router.py` holds
    the conflict corpus and an exhaustive check over short combinations of these words.

`classify_timetable_question` does not read a day, a grade or a class: with the lookup off the guidance is the
same whatever is missing, and nothing is looked up. `read_timetable_request` is what the lookup path asks
*after* this gate said TIMETABLE_LOOKUP: it reads the day (오늘, 내일, 이번 주, a date), the grade (1–3), the
class (`N반`) and an optional period (`N교시`), or says in a code why it cannot. The gate itself is unchanged,
so every question the two functions are asked about is sorted exactly as before.

The router sees only the question, never the conversation (a follow-up such as "내일은?" is not
recognised), calls no model and is deterministic. A question without an explicit timetable word
("내일 뭐 배워?") is not recognised either; that is a known limit of a rule-based router.
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from dataclasses import dataclass
from enum import StrEnum

from dask.application.meal_router import KST, MAX_QUERY_LENGTH, RouteScope
from dask.application.schedule_router import GRADES

__all__ = [
    "MAX_PERIOD",
    "TimetableClassification",
    "TimetableIntent",
    "TimetableRead",
    "TimetableRoute",
    "UnsupportedTimetableReason",
    "classify_timetable_question",
    "read_timetable_request",
]


class TimetableIntent(StrEnum):
    TIMETABLE_LOOKUP = "TIMETABLE_LOOKUP"
    NOT_TIMETABLE = "NOT_TIMETABLE"


class UnsupportedTimetableReason(StrEnum):
    """Why a timetable question is not answered. A code, never the question's words."""

    LOOKUP_NOT_IMPLEMENTED = "LOOKUP_NOT_IMPLEMENTED"  # the lookup is off: every timetable question gets the guidance
    # The lookup is on, but the question is not in a form it reads:
    DATE_EXPRESSION = "DATE_EXPRESSION"    # 어제, 다음 주, 금요일, 부터 … — not read
    AMBIGUOUS_DATE = "AMBIGUOUS_DATE"      # two supported dates in one question
    INVALID_DATE = "INVALID_DATE"          # 2월 30일 — not a real date
    NO_DATE = "NO_DATE"                    # asks for a timetable but names no day
    NO_CLASS = "NO_CLASS"                  # the grade, the class or both are missing
    INVALID_GRADE = "INVALID_GRADE"        # 4학년 — the school has grades 1–3
    AMBIGUOUS_GRADE = "AMBIGUOUS_GRADE"    # 1학년 2학년 together
    INVALID_CLASS = "INVALID_CLASS"        # 0반
    AMBIGUOUS_CLASS = "AMBIGUOUS_CLASS"    # 1반 2반 together
    INVALID_PERIOD = "INVALID_PERIOD"      # 0교시, 12교시
    AMBIGUOUS_PERIOD = "AMBIGUOUS_PERIOD"  # 1교시 2교시 together


@dataclass(frozen=True, slots=True)
class TimetableClassification:
    """`reason` is set exactly for TIMETABLE_LOOKUP."""

    intent: TimetableIntent
    reason: UnsupportedTimetableReason | None = None

    def __post_init__(self) -> None:
        if (self.reason is not None) is not (self.intent is TimetableIntent.TIMETABLE_LOOKUP):
            raise ValueError("a reason belongs to TIMETABLE_LOOKUP only")


_NOT_TIMETABLE = TimetableClassification(TimetableIntent.NOT_TIMETABLE)
_LOOKUP = TimetableClassification(
    TimetableIntent.TIMETABLE_LOOKUP, UnsupportedTimetableReason.LOOKUP_NOT_IMPLEMENTED
)

_TIMETABLE_WORD = "시간표"

# Present → the question is about something other than "what is on the timetable". The words are
# matched on the question with 시간표 removed, so that "수업 시간표" is not read as "수업 시간".
_BLOCKING_WORDS = (
    # administrative / how-to / where. 변경 is deliberately absent: "시간표 바뀌었어?" is a lookup,
    # "변경 신청 방법" and "변경 규정" are stopped by 신청 / 방법 / 규정.
    "규정", "신청", "방법", "기준", "절차", "서류", "제출", "어떻게", "어디", "왜", "누가", "가능",
    "허용", "금지", "공지", "모집", "비용", "수업료",
    # the length or the clock time of a lesson, not what is taught
    "몇 시", "몇시", "시작", "종료", "끝나", "수업 시간", "수업시간", "쉬는 시간", "쉬는시간",
    # another topic. The curriculum plan, the admission guide, the camp notices and the after-school
    # notice are corpus documents: their questions stay on retrieval, and a "timetable" of an
    # interview, a camp, the dormitory or evening study is not the class timetable.
    "시험", "고사", "수행평가", "방학", "개학", "방과후", "방과 후", "동아리", "체험학습", "면담", "상담",
    "교육과정", "편성", "시수", "학점", "이수", "수강", "납부", "면접", "전형", "입학", "졸업", "원서", "합격",
    "캠프", "기숙사", "생활관", "점호", "귀사", "자습", "셔틀", "통학",
    # the programme of an event is a "시간표" too, but not the class timetable
    "대회", "축제", "수련회", "수학여행", "소풍", "설명회", "오리엔테이션", "공연", "발표",
    # the meal and schedule paths (and mixed questions) keep what they have today. Every word the meal
    # router can start from is here (its strong words, and its weak 아침 / 저녁), and every word the
    # schedule router can start from (일정, 행사, and 학사일정 through 학사): that is what makes the three
    # routers disjoint without depending on the order they are asked in.
    "급식", "식단", "점심", "중식", "조식", "석식", "메뉴", "반찬", "아침", "저녁", "일정", "행사", "학사",
)

_ASK_WORDS = ("뭐", "무슨", "어떤", "뭘", "과목")
_PERIOD = re.compile(r"\d+\s*교시")
_LESSON = "수업"

# A day or a class: enough context for a bare 수업 question to be a timetable lookup. A grade alone is
# not: "2학년 수업 무슨 과목 있어?" asks what a grade studies, which the curriculum plan answers.
_CONTEXT = re.compile(
    r"오늘|내일|모레|어제|그제|이번\s*주|금주|다음\s*주|지난\s*주|[월화수목금토일]요일"
    r"|\d{4}-\d{1,2}-\d{1,2}|\d{1,2}\s*월\s*\d{1,2}\s*일|\d+\s*반"
)


def _normalise(query: str) -> str:
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", query)).strip()


def classify_timetable_question(query: str) -> TimetableClassification:
    """Which of the two intents `query` has. See the module docstring."""
    text = _normalise(query)
    if not text or len(text) > MAX_QUERY_LENGTH:
        return _NOT_TIMETABLE

    rest = text.replace(_TIMETABLE_WORD, " ")
    if any(word in rest for word in _BLOCKING_WORDS):
        return _NOT_TIMETABLE

    asks = any(word in rest for word in _ASK_WORDS)
    if (
        _TIMETABLE_WORD in text
        or (asks and _PERIOD.search(rest) is not None)
        or (asks and _LESSON in rest and _CONTEXT.search(rest) is not None)
    ):
        return _LOOKUP
    return _NOT_TIMETABLE


# --------------------------------------------------------------------------- reading the request

# A period is sanity-bounded, not checked against the school: the snapshot has 1–7 today, and a period it does
# not have is an answer ("no row"), not a refusal to read the question.
MAX_PERIOD = 9
_MAX_CLASS_NUMBER = 99


@dataclass(frozen=True, slots=True)
class TimetableRoute:
    """What a timetable question resolved to. `first`..`last` is inclusive; one day has first == last.

    `class_name` is the number as NEIS spells a class (`"1"`): the question's `1반` read as text.
    """

    scope: RouteScope
    first: dt.date
    last: dt.date
    grade: int
    class_name: str
    period: int | None


@dataclass(frozen=True, slots=True)
class TimetableRead:
    """Exactly one of `route` (read) and `reason` (a code for why it could not be)."""

    route: TimetableRoute | None = None
    reason: UnsupportedTimetableReason | None = None

    def __post_init__(self) -> None:
        if (self.route is None) is (self.reason is None):
            raise ValueError("a timetable read has a route or a reason, not both and not neither")


# A date expression this reader does not read: the question gets the guidance rather than a guess.
_UNSUPPORTED_DATE_WORDS = (
    "어제", "그제", "그저께", "엊그제", "모레", "글피", "내일모레", "다음", "다다음", "차주", "지난", "저번",
    "이번 달", "이번달", "이달", "금월", "올해", "내년", "작년", "학기", "부터", "까지", "앞으로", "이후", "이전",
    "월요일", "화요일", "수요일", "목요일", "금요일", "토요일", "일요일", "주말", "평일", "매일", "매주",
    "요즘", "최근",
)
_GRADE = re.compile(r"(?<!\d)(\d+)\s*학년(?!도)")
_CLASS = re.compile(r"(?<!\d)(\d+)\s*반")
_PERIOD_NUMBER = re.compile(r"(?<!\d)(\d+)\s*교시")
_ISO = re.compile(r"(?<![\d-])(\d{4})-(\d{1,2})-(\d{1,2})(?![\d-])")
_KOREAN_FULL = re.compile(r"(?<!\d)(\d{4})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일")
_KOREAN_MD = re.compile(r"(?<![\d년])(?<!\d\s)(\d{1,2})\s*월\s*(\d{1,2})\s*일")
_TODAY = re.compile(r"오늘")
_TOMORROW = re.compile(r"내일")
_THIS_WEEK = re.compile(r"이번\s*주|금주")


def _real_date(year: int, month: int, day: int) -> dt.date | None:
    if not 1900 <= year <= 2100:
        return None
    try:
        return dt.date(year, month, day)
    except ValueError:
        return None


def _month_day(month: int, day: int, today: dt.date) -> dt.date | None:
    """A date without a year is read inside the academic year (March to February) that contains `today`."""
    start = today.year if today.month >= 3 else today.year - 1
    return _real_date(start if month >= 3 else start + 1, month, day)


def _refused(reason: UnsupportedTimetableReason) -> TimetableRead:
    return TimetableRead(reason=reason)


def read_timetable_request(query: str, now: dt.datetime) -> TimetableRead | None:
    """`None` when `query` is not a timetable lookup (the gate above says so); otherwise the route it resolved
    to at `now`, or the reason it cannot be read. Deterministic; sees only the question."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if classify_timetable_question(query).intent is TimetableIntent.NOT_TIMETABLE:
        return None
    text = _normalise(query)
    today = now.astimezone(KST).date()

    if any(word in text for word in _UNSUPPORTED_DATE_WORDS):
        return _refused(UnsupportedTimetableReason.DATE_EXPRESSION)

    # Exactly one date expression. What each pattern consumed is removed, so that "2026년 10월 20일" is not
    # also read as "10월 20일".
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
            return _refused(UnsupportedTimetableReason.INVALID_DATE)
        found.append((RouteScope.DATE, date, date))
    for match in take(_KOREAN_MD):
        date = _month_day(int(match.group(1)), int(match.group(2)), today)
        if date is None:
            return _refused(UnsupportedTimetableReason.INVALID_DATE)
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
        return _refused(UnsupportedTimetableReason.AMBIGUOUS_DATE)
    if not found:
        return _refused(UnsupportedTimetableReason.NO_DATE)

    grades = {int(g) for g in _GRADE.findall(rest)}
    classes = {int(c) for c in _CLASS.findall(rest)}
    periods = {int(p) for p in _PERIOD_NUMBER.findall(rest)}
    if len(grades) > 1:
        return _refused(UnsupportedTimetableReason.AMBIGUOUS_GRADE)
    if len(classes) > 1:
        return _refused(UnsupportedTimetableReason.AMBIGUOUS_CLASS)
    if len(periods) > 1:
        return _refused(UnsupportedTimetableReason.AMBIGUOUS_PERIOD)
    grade = next(iter(grades), None)
    class_number = next(iter(classes), None)
    period = next(iter(periods), None)
    if grade is not None and grade not in GRADES:
        return _refused(UnsupportedTimetableReason.INVALID_GRADE)
    if class_number is not None and not 1 <= class_number <= _MAX_CLASS_NUMBER:
        return _refused(UnsupportedTimetableReason.INVALID_CLASS)
    if period is not None and not 1 <= period <= MAX_PERIOD:
        return _refused(UnsupportedTimetableReason.INVALID_PERIOD)
    if grade is None or class_number is None:
        return _refused(UnsupportedTimetableReason.NO_CLASS)

    scope, first, last = found[0]
    return TimetableRead(
        route=TimetableRoute(
            scope=scope, first=first, last=last, grade=grade, class_name=str(class_number), period=period
        )
    )
