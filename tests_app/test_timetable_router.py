"""The timetable router: which questions are a request to look at a class timetable.

Only the sorting is tested here. What is answered, and that nothing is retrieved or generated, is
`test_structured_timetable_service.py` and `test_structured_timetable_chat.py`.
"""

from __future__ import annotations

import dataclasses
import json
import unicodedata
from pathlib import Path

import pytest

from dask.application.meal_router import MAX_QUERY_LENGTH, MealIntent, classify_meal_question
from dask.application.schedule_router import ScheduleIntent, classify_schedule_question
from dask.application.timetable_router import (
    TimetableClassification,
    TimetableIntent,
    UnsupportedTimetableReason,
    classify_timetable_question,
)
from tests_app.test_schedule_router import EVERYTHING as SCHEDULE_AND_MEAL_QUESTIONS
from tests_app.test_schedule_router import NOW

LOOKUP_NAMED = [  # the questions the task names
    "오늘 시간표",
    "내일 시간표",
    "이번 주 시간표",
    "2학년 1반 내일 시간표",
    "오늘 1교시 뭐야?",
    "오늘 수업 뭐 있어?",
]

LOOKUP_SPELLINGS = [
    "오늘 시간표 알려줘",
    "내일 시간표 알려줘",
    "이번주 시간표 알려줘",
    "2학년 1반 내일 시간표 알려줘",
    "수업 시간표 알려줘",  # 수업 시간표 is not the blocked 수업 시간
    "수업시간표 보여줘",
    "임시시간표 알려줘",
    "  오늘   시간표  ",
    "오늘 시간표 좀 보여줘",
]

# Information missing: no day, no grade, no class, or only one of them. The guidance is the same.
LOOKUP_PARTIAL = [
    "시간표",
    "시간표 알려줘",
    "2학년 시간표",
    "2학년 시간표 알려줘",
    "1반 시간표 알려줘",
    "3학년 2반 시간표",
    "금요일 3반 시간표",
    "3학년 2반 월요일 시간표",
    "2026-11-12 시간표",
    "11월 12일 시간표 알려줘",
    "내일 1반 시간표 뭐야?",
]

LOOKUP_PERIOD_OR_LESSON = [
    "3교시 뭐야?",
    "내일 2교시 무슨 과목이야?",
    "2학년 1반 오늘 3교시 과목 알려줘",
    "내일 수업 뭐야?",
    "이번 주 수업 뭐 있어?",
    "2학년 1반 수업 뭐 있어?",
    "월요일 수업 무슨 과목이야?",
    "밥 먹고 3교시 무슨 과목이야?",  # 밥 · 먹 alone do not make a meal question: the meal router does not claim it
]

# Whether the timetable changed is a lookup; how to request a change, or the rule for it, is not.
LOOKUP_CHANGED = [
    "내일 시간표 바뀌었어?",
    "시간표 변경됐어?",
    "오늘 시간표 변경 있어?",
]

LOOKUP = LOOKUP_NAMED + LOOKUP_SPELLINGS + LOOKUP_PARTIAL + LOOKUP_PERIOD_OR_LESSON + LOOKUP_CHANGED

NOT_TIMETABLE_ADMIN = [  # a timetable is mentioned, but the question is administrative → retrieval
    "시간표는 어디서 확인해?",
    "수업 시간 변경 규정",
    "시간표 변경 신청 방법 알려줘",
    "시간표 변경 규정이 뭐야?",
    "수업 시간표 변경은 어떻게 신청해?",
    "시간표 확인 가능해?",
    "시간표 공지 어디 있어?",
    "시간표 변경 기준이 뭐야?",
]

NOT_TIMETABLE_CLOCK = [  # the length or clock time of a lesson, not what is taught
    "1교시 몇 시에 시작해?",
    "1교시는 몇 시야?",
    "수업 시간은 몇 분이야?",
    "쉬는 시간 몇 분이야?",
    "수업 끝나는 시간 알려줘",
]

NOT_TIMETABLE_OTHER_TOPIC = [
    "기말고사 시간표 알려줘",
    "시험 시간표 언제 나와?",
    "중간고사 시간표",
    "방과후 시간표 알려줘",
    "방학 중 캠프 시간표",
    "동아리 시간표 알려줘",
    "2학년 교육과정 시간표 알려줘",
    "3학년 교육과정 편성표 알려줘",
    "1학년 시수 알려줘",
    "수업료 얼마야?",
    # a "timetable" of something that is not the class timetable, and that a corpus document covers
    "면접 시간표 알려줘",
    "입학 전형 시간표 알려줘",
    "캠프 시간표 알려줘",
    "기숙사 시간표 알려줘",
    "야간 자습 시간표",
    "방과후학교 수강 시간표",
    "수강신청 시간표",
    # the programme of an event
    "체육대회 시간표 알려줘",
    "수련회 시간표 알려줘",
    "학교 축제 시간표",
]

NOT_TIMETABLE_CURRICULUM = [  # what a grade studies: the curriculum plan answers it, a timetable does not
    "2학년 수업 무슨 과목 있어?",
    "3학년 1학기 수업 과목 알려줘",
    "1학년 수업 어떤 과목이 있어?",
]

NOT_TIMETABLE_MIXED = [  # a meal or schedule word: left to the path the question takes today
    "오늘 급식이랑 시간표 알려줘",
    "오늘 점심 시간표",
    "오늘 학사일정이랑 시간표 알려줘",
    "오늘 일정 시간표 알려줘",
    "내일 행사 시간표",
    "수업 일정 알려줘",
    # found by exhaustive search: the meal router's weak words (아침 / 저녁 with 밥 · 먹 · 뭐 나 …) also claimed these
    "아침 3교시 화요일 뭐 나",
    "아침 1교시 뭐 나와?",
    "저녁 먹고 2교시 뭐야?",
]

NOT_TIMETABLE_NO_EXPLICIT_WORD = [  # a known limit of a rule-based router, accepted for this step
    "내일 뭐 배워?",
    "내일 수업 있어?",
    "오늘 수업",
    "수업 뭐야?",  # 수업 with a question word but no day, grade or class
    "1교시",
    "2학년 1반 내일 뭐 해?",
]

NOT_TIMETABLE_OTHER = [
    "학교 행사 참여 규정이 뭐야?",
    "체험학습 신청 방법 알려줘",
    "시험 성적 처리 기준이 뭐야?",
    "다음 시험 언제야?",
    "다음 방학은 언제야?",
    "귀사 시간이 언제야?",
    "방과후학교 수강료 납부 안내 알려줘",
    "2027학년도 입학전형 요강 알려줘",
    "기숙사 귀사 시간 알려줘",
    "오늘 급식 알려줘",
    "오늘 학사일정 알려줘",
]

NOT_TIMETABLE = (
    NOT_TIMETABLE_ADMIN
    + NOT_TIMETABLE_CLOCK
    + NOT_TIMETABLE_OTHER_TOPIC
    + NOT_TIMETABLE_CURRICULUM
    + NOT_TIMETABLE_MIXED
    + NOT_TIMETABLE_NO_EXPLICIT_WORD
    + NOT_TIMETABLE_OTHER
)


def lookup(question: str) -> bool:
    return classify_timetable_question(question).intent is TimetableIntent.TIMETABLE_LOOKUP


# ------------------------------------------------------------------ what is a lookup


@pytest.mark.parametrize("question", LOOKUP)
def test_a_request_to_look_at_a_timetable_is_a_timetable_lookup(question: str) -> None:
    classification = classify_timetable_question(question)
    assert classification.intent is TimetableIntent.TIMETABLE_LOOKUP, question
    assert classification.reason is UnsupportedTimetableReason.LOOKUP_NOT_IMPLEMENTED


@pytest.mark.parametrize("question", LOOKUP_NAMED)
def test_the_named_questions_are_lookups(question: str) -> None:
    assert lookup(question)


@pytest.mark.parametrize("question", LOOKUP_PARTIAL)
def test_a_missing_day_grade_or_class_does_not_change_the_classification(question: str) -> None:
    """Nothing is read from the question, so what is missing cannot matter."""
    assert lookup(question)


@pytest.mark.parametrize("question", NOT_TIMETABLE)
def test_everything_else_is_not_a_timetable_question(question: str) -> None:
    classification = classify_timetable_question(question)
    assert classification.intent is TimetableIntent.NOT_TIMETABLE, question
    assert classification.reason is None


@pytest.mark.parametrize("question", NOT_TIMETABLE_ADMIN)
def test_an_administrative_question_about_a_timetable_stays_on_the_retrieval_path(question: str) -> None:
    assert not lookup(question)


def test_whether_the_timetable_changed_is_a_lookup_but_how_to_change_it_is_not() -> None:
    assert lookup("내일 시간표 바뀌었어?") and lookup("시간표 변경됐어?")
    assert not lookup("시간표 변경 신청 방법 알려줘")
    assert not lookup("시간표 변경 규정이 뭐야?")
    assert not lookup("수업 시간 변경 규정")


def test_where_to_find_the_timetable_is_not_a_lookup() -> None:
    assert not lookup("시간표는 어디서 확인해?")


def test_a_grade_alone_is_not_enough_context_for_a_lesson_question_but_a_class_or_a_day_is() -> None:
    """"2학년 수업 무슨 과목 있어?" is a curriculum question; "2학년 1반 수업 …" and "오늘 수업 …" are not."""
    assert not lookup("2학년 수업 무슨 과목 있어?")
    assert lookup("2학년 1반 수업 무슨 과목 있어?")
    assert lookup("오늘 수업 무슨 과목 있어?")
    assert lookup("2학년 시간표")  # an explicit timetable word needs no further context


# The words api-specification §5.4.3 lists, written out here so that the specification and the code cannot drift
# apart: each one, on its own, keeps an otherwise clear lookup on the retrieval path.
SPEC_ADMIN_WORDS = [
    "규정", "신청", "방법", "기준", "절차", "서류", "제출", "어떻게", "어디", "왜", "누가", "가능", "허용", "금지",
    "공지", "모집", "비용", "수업료",
]
SPEC_CLOCK_WORDS = ["몇 시", "몇시", "시작", "종료", "끝나", "수업 시간", "수업시간", "쉬는 시간", "쉬는시간"]
SPEC_OTHER_TOPIC_WORDS = [
    "시험", "고사", "수행평가", "방학", "개학", "방과후", "방과 후", "동아리", "체험학습", "면담", "상담", "교육과정",
    "편성", "시수", "학점", "이수", "수강", "납부", "면접", "전형", "입학", "졸업", "원서", "합격", "캠프", "기숙사",
    "생활관", "점호", "귀사", "자습", "셔틀", "통학", "대회", "축제", "수련회", "수학여행", "소풍", "설명회",
    "오리엔테이션", "공연", "발표",
]
SPEC_OTHER_PATH_WORDS = [
    "급식", "식단", "점심", "중식", "조식", "석식", "메뉴", "반찬", "아침", "저녁", "일정", "행사", "학사",
]


@pytest.mark.parametrize(
    "word", SPEC_ADMIN_WORDS + SPEC_CLOCK_WORDS + SPEC_OTHER_TOPIC_WORDS + SPEC_OTHER_PATH_WORDS
)
def test_every_word_the_specification_lists_keeps_a_clear_lookup_on_the_retrieval_path(word: str) -> None:
    assert lookup("내일 시간표 알려줘")  # the control: without the word it is a lookup
    assert not lookup(f"내일 {word} 시간표 알려줘"), word


def test_a_change_word_is_not_among_the_blocking_words() -> None:
    """Whether the timetable changed is a lookup; only 신청 / 방법 / 규정 make a change question administrative."""
    for question in ("내일 시간표 변경됐어?", "내일 시간표 바뀌었어?", "내일 시간표 조정됐어?", "내일 시간표 교체됐어?"):
        assert lookup(question), question


# ------------------------------------------------------------------ the edges


def test_an_empty_or_blank_question_is_not_a_timetable_question() -> None:
    assert not lookup("") and not lookup("   ") and not lookup("\n\t")


def test_the_length_cap_is_the_only_reason_a_long_question_is_refused() -> None:
    assert lookup("오늘 시간표 알려줘")
    assert not lookup("오늘 시간표 알려줘 " + "가" * MAX_QUERY_LENGTH)


def test_the_unicode_form_of_the_question_does_not_matter() -> None:
    for question in ("오늘 시간표 알려줘", "시간표는 어디서 확인해?"):
        assert lookup(unicodedata.normalize("NFD", question)) is lookup(question)


def test_the_classification_is_deterministic_and_needs_no_clock() -> None:
    assert classify_timetable_question("내일 시간표") == classify_timetable_question("내일 시간표")


def test_a_reason_belongs_to_a_lookup_only() -> None:
    with pytest.raises(ValueError):
        TimetableClassification(TimetableIntent.NOT_TIMETABLE, UnsupportedTimetableReason.LOOKUP_NOT_IMPLEMENTED)
    with pytest.raises(ValueError):
        TimetableClassification(TimetableIntent.TIMETABLE_LOOKUP)


def test_the_classification_is_immutable() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        classify_timetable_question("오늘 시간표").intent = TimetableIntent.NOT_TIMETABLE  # type: ignore[misc]


# ------------------------------------------------------------------ the three routers are disjoint


def _claimed_by(question: str) -> list[str]:
    claimed = []
    if classify_meal_question(question, NOW).intent is not MealIntent.NOT_MEAL:
        claimed.append("meal")
    if classify_schedule_question(question, NOW).intent is not ScheduleIntent.NOT_SCHEDULE:
        claimed.append("schedule")
    if lookup(question):
        claimed.append("timetable")
    return claimed


@pytest.mark.parametrize("question", SCHEDULE_AND_MEAL_QUESTIONS + LOOKUP + NOT_TIMETABLE)
def test_no_question_is_claimed_by_two_routers(question: str) -> None:
    assert len(_claimed_by(question)) <= 1, (question, _claimed_by(question))


@pytest.mark.parametrize("question", SCHEDULE_AND_MEAL_QUESTIONS)
def test_no_meal_or_schedule_question_is_taken_for_a_timetable_question(question: str) -> None:
    """Every question the meal and schedule routers are tested with keeps the path it has."""
    meal_or_schedule = (
        classify_meal_question(question, NOW).intent is not MealIntent.NOT_MEAL
        or classify_schedule_question(question, NOW).intent is not ScheduleIntent.NOT_SCHEDULE
    )
    if meal_or_schedule:
        assert not lookup(question), question


@pytest.mark.parametrize("question", LOOKUP)
def test_a_timetable_lookup_is_neither_a_meal_nor_a_schedule_question(question: str) -> None:
    assert classify_meal_question(question, NOW).intent is MealIntent.NOT_MEAL
    assert classify_schedule_question(question, NOW).intent is ScheduleIntent.NOT_SCHEDULE


# Words each router can start from, the questions they refuse, the dates and the fillers. Every combination
# of one to three of them is classified by all three routers: the claim "no question is claimed by two
# routers" is about every question, and a list of examples cannot show that.
DISJOINTNESS_VOCABULARY = [
    "급식", "점심", "아침", "저녁", "밥", "먹", "뭐 나", "메뉴", "학사일정", "일정", "행사", "시간표", "1교시", "수업",
    "오늘", "내일", "이번 주", "11월 20일", "2학년", "4학년", "1반", "뭐야?", "알려줘", "무슨 과목", "바뀌었어?",
    "어제", "다음 주", "금요일", "규정", "신청", "시간", "언제", "몇 시", "방학", "시험", "어디", "변경",
]


def test_no_combination_of_up_to_three_words_is_claimed_by_two_routers() -> None:
    import itertools

    violations = []
    for size in (1, 2, 3):
        for words in itertools.product(DISJOINTNESS_VOCABULARY, repeat=size):
            question = " ".join(words)
            if len(_claimed_by(question)) > 1:
                violations.append((question, _claimed_by(question)))
    assert violations == [], violations[:10]


# ------------------------------------------------------------------ nothing that retrieval answers is taken


GOLDEN = Path(__file__).resolve().parents[1] / "evaluation" / "datasets" / "golden-v1.jsonl"


def test_no_golden_v1_question_is_taken_from_the_retrieval_path() -> None:
    queries = [json.loads(line)["query"] for line in GOLDEN.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert queries, "the Golden file is empty or moved"
    assert [q for q in queries if lookup(q)] == []
