"""The evidence-screen switch — `Settings.evidence_screens_enabled` / `DASK_EVIDENCE_SCREENS_ENABLED`.

ADR-014 addendum A. Default on; off must be the pipeline exactly as it was before the screens
existed. The behaviour of the screen itself is `test_semester_mismatch_screen.py`; this file holds
what the switch adds: the setting's parsing, the wiring, and an end-to-end run through the real
`build_stack` (real parser, chunker, in-memory index) with the switch on and off.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence

import pytest

from dask.ai.evidence_screen import SemesterMismatchScreen
from dask.ai.generation.response import ResponseType
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.composition_root import Settings, load_settings
from dask.composition_root.wiring import build_stack
from dask.knowledge.document import SourceDocument
from tests_app.test_hwpx_parser import package, section_xml, text_para

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)

Q10 = "2학기 방과후학교 수강료는 언제 인출돼?"
FEE_TEXT = "3. 인출일: 1차- 7. 10.(금), 2차- 7. 15.(수) / 학교 CMS 통장에서 인출 예정"

# (document_id, official title, body) — titles as in the school-v1 manifest; one body has no semester.
DOCUMENTS = [
    ("afterschool-fee-2026-s1", "2026학년도 1학기 방과후학교 수강료 납부 안내", f"방과후학교 수강료 납부 안내 {FEE_TEXT}"),
    ("afterschool-course-2026-s2", "2026학년도 2학기 방과후학교 강좌 안내 및 신청", "방과후학교 온라인 수강 신청 기간 9. 2. 16:40 ~ 9. 3. 24:00"),
    ("curriculum-plan-2026", "2026학년도 입학생 3개 학년 교육과정 편성표(안)", "교육과정 편성표 총 이수 학점 192"),
]


class HashEmbedding:
    dimension = 16

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for index, char in enumerate(text):
            counts[(ord(char) + index) % self.dimension] += 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]):
        return [self._vector(text) for text in texts]

    def embed_query(self, text: str):
        return self._vector(text)


class CitingLLM:
    """Cites the first evidence id offered; records every prompt."""

    def __init__(self) -> None:
        self.prompts: list[str] = []

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        first = re.search(r"ev-\d+", prompt.split("[근거]", 1)[1]).group(0)
        return json.dumps({"answer": "확인된 내용입니다.", "evidence_ids": [first]}, ensure_ascii=False)


def settings(**overrides) -> Settings:
    base = {"app_name": "d-ask-test", "environment": "test", "log_level": "WARNING", "hwp_python_path": None}
    return Settings(**{**base, **overrides})


def loaded_stack(**overrides):
    llm = CitingLLM()
    stack = build_stack(settings(**overrides), embedding=HashEmbedding(), llm=llm)
    for document_id, title, body in DOCUMENTS:
        stack.indexing.index_document(
            SourceDocument(
                document_id=document_id,
                source_type="HWPX",
                title=title,
                source_name=f"{document_id}.hwpx",
                content=package([section_xml(text_para(body))]),
            )
        )
    stack.search_index.mark_ready()
    return stack, llm


# ------------------------------------------------------------------------- the setting


def test_the_screens_are_on_by_default() -> None:
    assert Settings().evidence_screens_enabled is True
    assert load_settings({}).evidence_screens_enabled is True


@pytest.mark.parametrize("raw, expected", [("true", True), ("1", True), (" TRUE ", True), ("false", False), ("0", False), ("False", False)])
def test_the_environment_variable_is_read_like_the_other_flags(raw: str, expected: bool) -> None:
    assert load_settings({"DASK_EVIDENCE_SCREENS_ENABLED": raw}).evidence_screens_enabled is expected


@pytest.mark.parametrize("raw", ["yes", "", "enabled", "2"])
def test_an_unreadable_value_is_refused_not_guessed(raw: str) -> None:
    with pytest.raises(ValueError, match="DASK_EVIDENCE_SCREENS_ENABLED must be true or false"):
        load_settings({"DASK_EVIDENCE_SCREENS_ENABLED": raw})


# ------------------------------------------------------------------------- the wiring


def test_on_wires_the_semester_screen_and_off_wires_none() -> None:
    on = build_stack(settings(), embedding=HashEmbedding(), llm=CitingLLM())
    off = build_stack(settings(evidence_screens_enabled=False), embedding=HashEmbedding(), llm=CitingLLM())
    assert [type(s) for s in on.pipeline.evidence_screens] == [SemesterMismatchScreen]
    assert off.pipeline.evidence_screens == ()


# ------------------------------------------------------- end to end, real stack, switch on/off


def test_on_the_first_semester_withdrawal_dates_never_reach_the_model_for_a_second_semester_question() -> None:
    stack, llm = loaded_stack()
    result = stack.pipeline.execute(QueryContext(Q10, NO_CONTEXT))
    documents = [e.document_id for e in result.retrieval.evidence]
    assert "afterschool-fee-2026-s1" not in documents
    assert {"afterschool-course-2026-s2", "curriculum-plan-2026"} <= set(documents)
    assert "7. 10." not in llm.prompts[0] and "7. 15." not in llm.prompts[0]
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER


def test_off_the_model_gets_exactly_what_the_retriever_returned() -> None:
    stack, llm = loaded_stack(evidence_screens_enabled=False)
    query = QueryContext(Q10, NO_CONTEXT)
    retrieved = stack.retrieval.retrieve(query)  # what the pipeline had before the screens existed
    result = stack.pipeline.execute(query)
    assert [e.evidence_id for e in result.retrieval.evidence] == [e.evidence_id for e in retrieved.evidence]
    assert [e.content for e in result.retrieval.evidence] == [e.content for e in retrieved.evidence]
    assert result.retrieval.trace == retrieved.trace
    assert "afterschool-fee-2026-s1" in [e.document_id for e in result.retrieval.evidence]
    assert "7. 10." in llm.prompts[0]  # the trap evidence is delivered again: the switch is a real rollback


def test_on_and_off_agree_for_a_question_that_names_no_semester() -> None:
    query = QueryContext("방과후학교 수강료는 얼마야?", NO_CONTEXT)
    on_stack, _ = loaded_stack()
    off_stack, _ = loaded_stack(evidence_screens_enabled=False)
    on = on_stack.pipeline.execute(query)
    off = off_stack.pipeline.execute(query)
    assert [e.evidence_id for e in on.retrieval.evidence] == [e.evidence_id for e in off.retrieval.evidence]
    assert [e.content for e in on.retrieval.evidence] == [e.content for e in off.retrieval.evidence]
