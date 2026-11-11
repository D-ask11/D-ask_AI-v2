"""Rule-based router for class-timetable questions (`api-specification.md` §5.4.3).

D-ask does not look timetables up (no NEIS `hisTimetable` call, no snapshot, no cache). What this
router does is keep a question that *asks for* a timetable away from the document-retrieval path:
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

A day, a grade and a class are **not** read: the guidance is the same whatever is missing, and nothing
is looked up. When the lookup is built, this is where it will start to read them.

The router sees only the question, never the conversation (a follow-up such as "내일은?" is not
recognised), calls no model and is deterministic. A question without an explicit timetable word
("내일 뭐 배워?") is not recognised either; that is a known limit of a rule-based router.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from enum import StrEnum

from dask.application.meal_router import MAX_QUERY_LENGTH

__all__ = [
    "TimetableClassification",
    "TimetableIntent",
    "UnsupportedTimetableReason",
    "classify_timetable_question",
]


class TimetableIntent(StrEnum):
    TIMETABLE_LOOKUP = "TIMETABLE_LOOKUP"
    NOT_TIMETABLE = "NOT_TIMETABLE"


class UnsupportedTimetableReason(StrEnum):
    """Why a timetable question is not answered. A code, never the question's words."""

    LOOKUP_NOT_IMPLEMENTED = "LOOKUP_NOT_IMPLEMENTED"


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
