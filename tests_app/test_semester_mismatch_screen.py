"""Semester-mismatch evidence screen — ADR-014 addendum A (M7-9B; M7-6 Q10).

    question names the 2nd semester, evidence is titled "1학기 …"  →  the evidence is not passed on

Three tiers, none of which needs raw sources or a provider:

  1. the semester vocabulary and the screen's rule, on constructed evidence;
  2. the real `school-v1` / `pilot-v0.1` manifest titles and the real M7-6 question
     texts and Golden v1 queries (committed files), to pin what is kept and what is lost;
  3. the pipeline: the model never sees a dropped item, an emptied retrieval takes the
     existing INSUFFICIENT path with no provider call, and no screens means no change.

What the rule must NOT do is tested as hard as what it must do: undeclared documents,
both-semester or unclear questions, and body text that mentions a semester are never
a reason to remove evidence.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from pathlib import Path

import pytest

from dask.ai.evidence import EvidenceStatus
from dask.ai.evidence_screen import (
    REASON_SEMESTER_MISMATCH,
    EvidenceScreen,
    ScreenOutcome,
    SemesterMismatchScreen,
    semesters_in,
    verify_outcome,
)
from dask.ai.generation.response import ResponseType
from dask.ai.generation.service import GenerationService
from dask.ai.pipeline import AIPipeline
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.contextualization import QueryContextualizer
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.ai.retrieval.service import DENSE_STRATEGY, RetrievalService
from dask.ai.sufficiency import RetrievalPresencePolicy, SufficiencyReason

ROOT = Path(__file__).resolve().parents[1]
NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)

# --------------------------------------------------------------------------- fixtures


def manifest_titles(package: str) -> dict[str, str]:
    path = ROOT / "evaluation/corpus" / package / "manifest.jsonl"
    records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return {record["document_id"]: record["title"] for record in records}


SCHOOL = manifest_titles("school-v1")
PILOT = manifest_titles("pilot-v0.1")

# The five documents M7-9B and the frozen M7-6 question set were designed on (what `school-v1` served
# with active-only on after M7-9A), in an arbitrary retrieval order. M7-12 registered a sixth served
# document, the 2nd-semester credit notice (CREDIT_S2); it is added by the tests that are about it, so
# the pipeline fixtures below (top_k=5 over these five) keep the shape they were reviewed with.
SERVED = [
    "afterschool-course-2026-s1",
    "afterschool-fee-2026-s1",
    "afterschool-course-2026-s2",
    "curriculum-plan-2026",
    "admission-guide-2027",
]
S1_DOCS = {"afterschool-course-2026-s1", "afterschool-fee-2026-s1"}
S2_DOCS = {"afterschool-course-2026-s2"}
CREDIT_S2 = "curriculum-plan-2026-credit-s2"  # title: "2026학년도 2학기 학점이수 인정기준 및 최소 성취수준 보장 예방지도 안내"
SERVED_WITH_CREDIT = [*SERVED, CREDIT_S2]  # all six documents `school-v1` serves with active-only on

# The semester-bearing questions of the frozen M7-6 set (texts copied verbatim).
Q06 = "1학기 방과후학교 수강료 환불 규정을 알려줘."  # correct in M7-6; answer lives in the 1st-semester fee notice
Q08 = "2학기 방과후학교 온라인 수강 신청 기간은 언제야?"  # correct; answer lives in the 2nd-semester course notice
Q09 = "1학기 방과후학교는 언제부터 언제까지 운영해?"  # correct; answer lives in the 1st-semester course notice
Q10 = "2학기 방과후학교 수강료는 언제 인출돼?"  # the failure: 1st-semester withdrawal dates given as 2nd's
NO_SEMESTER = "방과후학교 수강료는 1강좌에 얼마야?"  # M7-6 Q05


def item(document_id: str, title: str | None = None, *, content: str | None = None, index: int = 1) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=document_id,
        chunk_id=f"c0-{document_id}",
        content=content or f"{document_id} 내용",
        source=SourceRef(
            source_type="PDF",
            title=title if title is not None else SCHOOL[document_id],
            source_name=f"{document_id}.pdf",
        ),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
        retrieval_score=1.0 / index,
    )


def retrieval_of(items: Sequence[RetrievedEvidence], top_k: int = 5) -> RetrievalResult:
    return RetrievalResult(
        evidence=tuple(items),
        trace=RetrievalTrace(strategy=DENSE_STRATEGY, requested_top_k=top_k, returned_count=len(items)),
    )


def served_retrieval(order: Sequence[str] = SERVED) -> RetrievalResult:
    return retrieval_of([item(doc, index=i) for i, doc in enumerate(order, start=1)])


def credit_retrieval() -> RetrievalResult:
    """All six served documents (the service's top_k=5 would return five of them; the screen is order-independent)."""
    return retrieval_of([item(doc, index=i) for i, doc in enumerate(SERVED_WITH_CREDIT, start=1)], top_k=len(SERVED_WITH_CREDIT))


def ask(text: str) -> QueryContext:
    return QueryContext(text, NO_CONTEXT)


def kept_ids(outcome: ScreenOutcome) -> list[str]:
    return [e.document_id for e in outcome.retrieval.evidence]


SCREEN = SemesterMismatchScreen()

# ----------------------------------------------------------------- 1. the vocabulary


@pytest.mark.parametrize(
    "text, expected",
    [
        ("2학기 방과후학교", {2}),
        ("2026학년도 1학기 방과후학교 수강료 납부 안내", {1}),
        ("3학년 2학기 교과", {2}),  # "3학년" is a grade, not a semester
        ("1학기와 2학기를 비교해줘", {1, 2}),
        ("2027학년도 1,2학기 대전온라인학교 과목 개설", {1, 2}),  # a list: the 1 has no 학기 of its own
        ("1·2학기", {1, 2}),
        ("1~2학기", {1, 2}),
        ("1과 2학기", {1, 2}),
        ("2026학년도 연간 학사일정", set()),  # 학년도 is not 학기
        ("21학기", set()),
        ("3학기", set()),
        ("방과후학교 수강료는 얼마야?", set()),
    ],
)
def test_the_semesters_a_text_names(text: str, expected: set[int]) -> None:
    assert semesters_in(text) == frozenset(expected)


# ------------------------------------------------------------------- 2. the rule


def test_q10_a_second_semester_question_does_not_get_the_first_semester_withdrawal_dates() -> None:
    fee = item("afterschool-fee-2026-s1", content="3. 인출일: 1차- 7. 10.(금), 2차- 7. 15.(수) / 학교 CMS 통장에서 인출 예정", index=2)
    rest = [item(d, index=i) for i, d in enumerate(SERVED, start=1) if d != "afterschool-fee-2026-s1"]
    outcome = SCREEN.screen(ask(Q10), retrieval_of([rest[0], fee, *rest[1:]]))
    assert [e.document_id for e in outcome.dropped] == ["afterschool-course-2026-s1", "afterschool-fee-2026-s1"]
    assert not any("7. 10." in e.content for e in outcome.retrieval.evidence)
    assert kept_ids(outcome) == ["afterschool-course-2026-s2", "curriculum-plan-2026", "admission-guide-2027"]
    assert outcome.reason == REASON_SEMESTER_MISMATCH and outcome.detail == "query_semester=2"


def test_a_first_semester_question_keeps_its_evidence_and_loses_only_the_second_semester() -> None:
    outcome = SCREEN.screen(ask(Q09), served_retrieval())
    assert {e.document_id for e in outcome.dropped} == S2_DOCS
    assert kept_ids(outcome) == [d for d in SERVED if d not in S2_DOCS]
    assert S1_DOCS <= set(kept_ids(outcome))


def test_a_second_semester_question_keeps_its_evidence_and_loses_only_the_first_semester() -> None:
    outcome = SCREEN.screen(ask(Q08), served_retrieval())
    assert {e.document_id for e in outcome.dropped} == S1_DOCS
    assert kept_ids(outcome) == [d for d in SERVED if d not in S1_DOCS]
    assert S2_DOCS <= set(kept_ids(outcome))


def test_a_question_that_names_no_semester_is_returned_untouched() -> None:
    retrieval = served_retrieval()
    outcome = SCREEN.screen(ask(NO_SEMESTER), retrieval)
    assert outcome.retrieval is retrieval and outcome.dropped == () and outcome.reason is None


@pytest.mark.parametrize(
    "unclear",
    ["1학기와 2학기 방과후학교 수강료를 비교해줘", "1,2학기 방과후학교 수강 신청은?", "1·2학기 방과후 일정", "방과후학교 학기별 수강료"],
)
def test_an_unclear_semester_is_never_guessed(unclear: str) -> None:
    retrieval = served_retrieval()
    outcome = SCREEN.screen(ask(unclear), retrieval)
    assert outcome.retrieval is retrieval and outcome.dropped == ()


def test_documents_that_state_no_semester_are_never_removed() -> None:
    for text in (Q08, Q09, Q10):
        kept = kept_ids(SCREEN.screen(ask(text), served_retrieval()))
        assert "curriculum-plan-2026" in kept and "admission-guide-2027" in kept


def test_a_document_that_names_both_semesters_is_kept_for_either_question() -> None:
    both = item("online-school", "2027학년도 1,2학기 대전온라인학교 과목 개설 신청 안내", index=1)
    for text in (Q08, Q09):
        outcome = SCREEN.screen(ask(text), retrieval_of([both]))
        assert outcome.retrieval.evidence == (both,) and outcome.dropped == ()


def test_only_the_official_title_is_read_not_the_body() -> None:
    # The body of an untitled-by-semester document may mention either semester; that is not a conflict.
    body_says_first = item("curriculum-plan-2026", content="2026학년도 1학기 3학년 이수 학점 표", index=1)
    outcome = SCREEN.screen(ask(Q08), retrieval_of([body_says_first]))
    assert outcome.dropped == () and outcome.retrieval.evidence == (body_says_first,)


def test_a_semester_carried_over_from_an_earlier_turn_is_not_acted_on() -> None:
    # §34 Case B: the retrieval ran on a contextualized query, but the user did not say "2학기".
    context = ContextUsage(True, True, ContextUsageReason.CONTEXT_USED)
    query = QueryContext("수강료는 언제 인출돼?", context, contextualized_query="2학기 방과후학교 수강료는 언제 인출돼?")
    retrieval = served_retrieval()
    outcome = SCREEN.screen(query, retrieval)
    assert outcome.retrieval is retrieval and outcome.dropped == ()


def test_the_screen_only_drops_it_keeps_order_ids_and_an_honest_trace() -> None:
    retrieval = served_retrieval()
    outcome = SCREEN.screen(ask(Q10), retrieval)
    original = list(retrieval.evidence)
    survivors = [e for e in original if e.document_id not in S1_DOCS]
    assert list(outcome.retrieval.evidence) == survivors  # same objects, same order, same evidence ids
    assert [e.evidence_id for e in outcome.retrieval.evidence] == [e.evidence_id for e in survivors]
    trace = outcome.retrieval.trace
    assert trace.strategy == DENSE_STRATEGY and trace.requested_top_k == 5
    assert trace.returned_count == len(survivors) == len(outcome.retrieval.evidence)
    assert list(retrieval.evidence) == original  # the input is not mutated


def test_a_screen_must_say_why_it_dropped() -> None:
    with pytest.raises(ValueError):
        ScreenOutcome(retrieval_of([item("curriculum-plan-2026")]), dropped=(item("curriculum-plan-2026"),))
    with pytest.raises(ValueError):
        ScreenOutcome(retrieval_of([item("curriculum-plan-2026")]), reason="X")


def test_it_satisfies_the_screen_protocol() -> None:
    assert isinstance(SCREEN, EvidenceScreen) and SCREEN.name == "semester-mismatch"


@pytest.mark.parametrize("defect", ["adds", "reorders", "replaces", "forgets", "double-counts"])
def test_a_screen_that_does_more_than_drop_is_refused(defect: str) -> None:
    before = served_retrieval()
    first, second, *rest = before.evidence
    extra = item("admission-guide-2027", index=9)
    other = item("curriculum-plan-2026", index=2)  # same evidence_id as `second`, a different object
    outcome = {
        "adds": ScreenOutcome(retrieval_of([*before.evidence, extra], top_k=6)),
        "reorders": ScreenOutcome(retrieval_of([second, first, *rest])),
        "replaces": ScreenOutcome(retrieval_of([first, other, *rest])),
        "forgets": ScreenOutcome(retrieval_of([first, *rest]), dropped=(), reason=None),  # lost `second` unreported
        "double-counts": ScreenOutcome(retrieval_of(before.evidence), dropped=(first,), reason="X"),
    }[defect]
    with pytest.raises(ValueError, match="only drop"):
        verify_outcome(before, outcome)


def test_an_honest_drop_and_an_untouched_retrieval_both_verify() -> None:
    before = served_retrieval()
    verify_outcome(before, SCREEN.screen(ask(Q10), before))
    verify_outcome(before, SCREEN.screen(ask(NO_SEMESTER), before))


def test_the_pipeline_refuses_a_misbehaving_screen() -> None:
    class Adds:
        name = "adds"

        def screen(self, query_context, retrieval):
            return ScreenOutcome(retrieval_of([*retrieval.evidence, item("curriculum-plan-2026", index=9)], top_k=6))

    built, llm = pipeline(q10_results(), screens=(Adds(),))
    with pytest.raises(ValueError, match="only drop"):
        built.execute(ask(NO_SEMESTER))
    assert llm.prompts == []


# ------------------------------------------------- 3. what the real files say it does


def test_the_school_v1_titles_that_state_a_semester_are_the_three_after_school_notices_and_the_second_semester_credit_notice() -> None:
    stated = {doc: sorted(semesters_in(title)) for doc, title in SCHOOL.items() if semesters_in(title)}
    assert stated == {
        "afterschool-course-2026-s1": [1],
        "afterschool-fee-2026-s1": [1],
        "afterschool-course-2026-s2": [2],
        CREDIT_S2: [2],  # registered in M7-12; its official title says "2학기"
    }  # the calendar chain, the other curriculum plans, the admission guide and the 2025 documents say none


def test_the_second_semester_credit_notice_is_kept_for_a_second_semester_question_and_withheld_from_a_first_semester_one() -> None:
    q_second = "2학기 최소 성취수준 보장 예방지도는 언제 운영해?"
    q_first = "1학기 최소 성취수준 보장지도는 언제 운영해?"
    kept = kept_ids(SCREEN.screen(ask(q_second), credit_retrieval()))
    assert CREDIT_S2 in kept and not S1_DOCS & set(kept)  # the unrelated 1st-semester after-school notices go, as before
    outcome = SCREEN.screen(ask(q_first), credit_retrieval())
    assert {e.document_id for e in outcome.dropped} == {*S2_DOCS, CREDIT_S2}
    assert outcome.reason == REASON_SEMESTER_MISMATCH and outcome.detail == "query_semester=1"
    # The 1st-semester credit notice is a scanned PDF held out of the corpus, so a 1st-semester credit
    # question now finds nothing: "not found" is the safe side, as for the refund rule below.
    assert CREDIT_S2 not in kept_ids(outcome)
    # A question that names no semester is untouched, and so is the notice's own semester-free neighbour.
    plain = credit_retrieval()
    assert SCREEN.screen(ask("졸업하려면 총 몇 학점을 이수해야 해?"), plain).retrieval is plain


def test_no_correct_m7_6_answer_loses_the_document_that_holds_its_answer() -> None:
    # (question, the served document whose evidence answered it correctly in the real M7-6 run)
    for text, answer_doc in ((Q06, "afterschool-fee-2026-s1"), (Q08, "afterschool-course-2026-s2"), (Q09, "afterschool-course-2026-s1")):
        assert answer_doc in kept_ids(SCREEN.screen(ask(text), served_retrieval())), text
    # The five questions of the same run that name no semester are untouched.
    for text in (NO_SEMESTER, "방과후학교 수강 신청자가 몇 명 미만이면 강좌가 폐강돼?", "졸업하려면 총 몇 학점을 이수해야 해?"):
        retrieval = served_retrieval()
        assert SCREEN.screen(ask(text), retrieval).retrieval is retrieval


def test_a_second_semester_refund_question_is_withheld_the_one_known_conservative_loss() -> None:
    # The refund rule exists only in the 1st-semester fee notice. Withholding it from a 2nd-semester
    # question is the documented cost of a title-only rule (module doc): "not found", never a guess.
    outcome = SCREEN.screen(ask("2학기 방과후학교 수강료 환불 규정은?"), served_retrieval())
    assert "afterschool-fee-2026-s1" not in kept_ids(outcome)


def test_golden_v1_on_the_pilot_corpus_is_not_affected() -> None:
    # The evaluation path stays as measured: no Golden v1 query removes any Pilot document.
    queries = [
        json.loads(line)["query"]
        for line in (ROOT / "evaluation/datasets/golden-v1.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(queries) == 15
    pilot_items = [item(doc, title, index=i) for i, (doc, title) in enumerate(PILOT.items(), start=1)]
    for query in queries:
        retrieval = retrieval_of(pilot_items, top_k=len(pilot_items))
        outcome = SCREEN.screen(ask(query), retrieval)
        assert outcome.dropped == (), query


# ------------------------------------------------------------------- 4. the pipeline


COMPLETION = '{"answer": "확인된 내용입니다.", "evidence_ids": ["%s"]}'


class FakeEmbedding:
    def embed_documents(self, texts):
        raise AssertionError("generation must not embed documents")

    def embed_query(self, text: str):
        return [1.0, 0.0]


class FakeSearch:
    def __init__(self, results: Sequence[RetrievedEvidence]):
        self._results = list(results)

    def search(self, query_vector, *, top_k: int):
        return self._results[:top_k]


class FakeLLM:
    def __init__(self, evidence_id: str):
        self.prompts: list[str] = []
        self._completion = COMPLETION % evidence_id

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        return self._completion


class SpyPolicy(RetrievalPresencePolicy):
    __slots__ = ()
    seen: list[RetrievalResult] = []

    def decide(self, retrieval):
        SpyPolicy.seen.append(retrieval)
        return super().decide(retrieval)


def pipeline(results, *, screens=(SCREEN,), evidence_id: str = "ev-003", policy=None):
    llm = FakeLLM(evidence_id)
    built = AIPipeline(
        retrieval=RetrievalService(FakeEmbedding(), FakeSearch(results), default_top_k=5),
        sufficiency=policy or RetrievalPresencePolicy(),
        generation=GenerationService(llm),
        contextualizer=QueryContextualizer(llm),
        evidence_screens=screens,
    )
    return built, llm


def q10_results() -> list[RetrievedEvidence]:
    contents = {"afterschool-fee-2026-s1": "3. 인출일: 1차- 7. 10.(금), 2차- 7. 15.(수) / 학교 CMS 통장에서 인출 예정"}
    return [item(doc, content=contents.get(doc), index=i) for i, doc in enumerate(SERVED, start=1)]


def test_the_model_never_sees_the_dropped_evidence_and_cannot_cite_it() -> None:
    built, llm = pipeline(q10_results(), evidence_id="ev-003")
    result = built.execute(ask(Q10))
    prompt = llm.prompts[0]
    assert "7. 10." not in prompt and "ev-002" not in prompt and "ev-001" not in prompt
    assert "ev-003" in prompt and "curriculum-plan-2026 내용" in prompt
    assert [e.evidence_id for e in result.retrieval.evidence] == ["ev-003", "ev-004", "ev-005"]
    assert [c.evidence_id for c in result.response.citations] == ["ev-003"]
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER


def test_the_sufficiency_decision_is_made_on_the_screened_retrieval() -> None:
    SpyPolicy.seen = []
    built, _ = pipeline(q10_results(), policy=SpyPolicy())
    built.execute(ask(Q10))
    assert len(SpyPolicy.seen) == 1 and SpyPolicy.seen[0].trace.returned_count == 3


def test_a_retrieval_emptied_by_the_screen_takes_the_existing_insufficient_path() -> None:
    only_first_semester = [item("afterschool-fee-2026-s1", index=1), item("afterschool-course-2026-s1", index=2)]
    built, llm = pipeline(only_first_semester)
    result = built.execute(ask(Q10))
    assert result.retrieval.is_empty
    assert result.evidence_decision.status is EvidenceStatus.INSUFFICIENT
    assert result.evidence_decision.reason == SufficiencyReason.EMPTY_RETRIEVAL
    assert result.response.response_type is ResponseType.INSUFFICIENT_EVIDENCE
    assert result.response.citations == ()
    assert llm.prompts == []  # no provider call


def test_an_unconflicting_question_reaches_the_model_with_all_its_evidence() -> None:
    built, llm = pipeline(q10_results(), evidence_id="ev-001")
    result = built.execute(ask(NO_SEMESTER))
    assert len(result.retrieval.evidence) == 5
    assert all(f"ev-00{i}" in llm.prompts[0] for i in range(1, 6))


def test_without_screens_the_pipeline_is_what_it_was() -> None:
    built, llm = pipeline(q10_results(), screens=(), evidence_id="ev-002")
    assert built.evidence_screens == ()
    result = built.execute(ask(Q10))
    assert len(result.retrieval.evidence) == 5 and "7. 10." in llm.prompts[0]


def test_a_screen_that_dropped_something_is_logged_without_query_text_or_content(caplog) -> None:
    built, _ = pipeline(q10_results())
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        built.execute(ask(Q10))
    records = [r for r in caplog.records if r.getMessage() == "evidence screened"]
    assert len(records) == 1
    record = records[0]
    assert record.screen == "semester-mismatch" and record.screen_reason == REASON_SEMESTER_MISMATCH
    assert record.dropped_count == 2 and record.returned_count == 3
    assert record.dropped_document_ids == ["afterschool-course-2026-s1", "afterschool-fee-2026-s1"]
    text = " ".join(str(v) for v in vars(record).values())
    assert Q10 not in text and "7. 10." not in text  # NFR-S05: no query text, no evidence content


def test_a_screen_that_dropped_nothing_leaves_no_trace_in_the_log(caplog) -> None:
    built, _ = pipeline(q10_results())
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        built.execute(ask(NO_SEMESTER))
    assert not [r for r in caplog.records if r.getMessage() == "evidence screened"]


# ------------------------------------------------------------------ 5. the wiring


def test_the_production_stack_wires_the_screen_and_the_retrieval_service_is_untouched() -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_stack

    class HashEmbedding:
        def embed_documents(self, texts):
            return [[1.0, 0.0] for _ in texts]

        def embed_query(self, text):
            return [1.0, 0.0]

    class StubLLM:
        def generate(self, prompt: str) -> str:
            raise AssertionError("not called")

    stack = build_stack(Settings(), embedding=HashEmbedding(), llm=StubLLM())
    assert [type(s) for s in stack.pipeline.evidence_screens] == [SemesterMismatchScreen]
    assert isinstance(stack.retrieval, RetrievalService)
