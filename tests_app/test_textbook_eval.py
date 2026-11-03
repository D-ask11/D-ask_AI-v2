"""The measured behaviour of the held 2026 textbook list (M7-13), pinned so a parser or chunker change shows up.

`evaluation/crawl/tools/textbook_eval.py` runs the production parser, the C0 chunker, the BM25 index and the
citation mapper over 16 queries whose answers were transcribed by eye from the official PDF. These numbers are
why `textbook-list-2026` is held (`POLICY_HOLD`). If one of them improves, the hold is not lifted by this test:
lifting it is a corpus-policy decision (ADR-011). Skips without the git-ignored raw source or `pdftotext`.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from evaluation.crawl.tools import textbook_eval as tb

RAW = tb.PACKAGE / "raw/9655550"

pytestmark = [
    pytest.mark.skipif(shutil.which("pdftotext") is None, reason="pdftotext is not installed"),
    pytest.mark.skipif(not RAW.is_dir() or not any(RAW.glob("*.pdf")) or not (tb.PACKAGE / "raw").is_dir(),
                       reason="school-v1 raw sources are not present (git-ignored)"),
]


@pytest.fixture(scope="module")
def production() -> dict:
    return tb.evaluate(tb.PACKAGE, "production")


def test_the_production_path_reads_the_table_in_twelve_whitespace_padded_chunks(production) -> None:
    assert production["summary"]["chunks_in_document"] == 12


def test_the_representative_chunk_carries_the_answer_for_nine_of_sixteen_queries(production) -> None:
    summary = production["summary"]
    assert summary["queries"] == 16
    assert summary["representative_chunk_is_gold"] == 9 and summary["linkable"] == 9
    assert summary["gold_found_in_some_chunk"] == 14  # two answers are split across chunks in the production text


def test_the_citation_always_names_the_right_source_even_when_the_excerpt_lacks_the_answer(production) -> None:
    summary = production["summary"]
    assert summary["citation_complete"] == 16  # title, file name, page 1 and the official URL are right every time
    assert summary["citation_excerpt_has_answer"] == 9  # the right source with insufficient evidence in the other seven


def test_the_textbook_list_is_found_among_the_served_documents(production) -> None:
    assert production["summary"]["document_in_top3"] == 16
    assert production["summary"]["document_rank1"] == 7


def test_the_half_page_diagnostic_is_better_but_is_not_a_parser_change() -> None:
    halves = tb.evaluate(tb.PACKAGE, "halves")["summary"]
    assert halves["chunks_in_document"] == 4
    assert halves["representative_chunk_is_gold"] == 14 and halves["gold_found_in_some_chunk"] == 15
