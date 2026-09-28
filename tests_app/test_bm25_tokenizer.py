"""BM25 tokenizer — the M4-2 provisional sparse baseline.

Checks what the tokenizer promises: deterministic, the same for queries and
documents, no empty tokens, punctuation as a separator, and Korean text that
matches across particles and spacing. It does not measure retrieval quality.
"""

from __future__ import annotations

import pytest

from dask.infrastructure.search.tokenizer import TOKENIZER_ID, tokenize


@pytest.mark.parametrize(
    "text,expected",
    [
        ("2026학년도 학사일정", ("2026", "학년", "년도", "학사", "사일", "일정")),
        ("기숙사 귀사 시간", ("기숙", "숙사", "귀사", "시간")),
        ("현장체험학습 신청", ("현장", "장체", "체험", "험학", "학습", "신청")),
    ],
)
def test_korean_queries_become_syllable_bigrams(text: str, expected: tuple[str, ...]) -> None:
    assert tokenize(text) == expected


def test_a_particle_or_a_space_does_not_prevent_a_match() -> None:
    # The reason for bigrams: whole-word tokens would share nothing here.
    assert set(tokenize("기숙사")) <= set(tokenize("기숙사에서는"))
    assert set(tokenize("학사일정")) & set(tokenize("학사 일정")) == {"학사", "일정"}
    assert set(tokenize("현장체험학습")) <= set(tokenize("현장체험학습을 신청합니다"))


def test_a_single_hangul_syllable_is_kept_whole() -> None:
    assert tokenize("반 1층") == ("반", "1", "층")


def test_digits_and_latin_are_split_from_hangul_and_kept_whole() -> None:
    assert tokenize("3학년 AI반") == ("3", "학년", "ai", "반")


@pytest.mark.parametrize("text", ["", "   ", "...", "!?·—()[]", "\n\t", "___"])
def test_text_without_letters_or_digits_has_no_tokens(text: str) -> None:
    assert tokenize(text) == ()


def test_punctuation_separates_and_is_never_a_token() -> None:
    tokens = tokenize("신청서(양식), 제출: 3/15까지!")
    assert tokens == ("신청", "청서", "양식", "제출", "3", "15", "까지")
    assert all(token and token.isalnum() for token in tokens)


def test_nfkc_and_casefold_make_width_and_case_variants_equal() -> None:
    assert tokenize("ＡＢＣ　１２３") == tokenize("abc 123") == ("abc", "123")
    assert tokenize("NEIS Neis neis") == ("neis", "neis", "neis")


def test_decomposed_hangul_is_normalized_to_the_same_tokens() -> None:
    import unicodedata

    decomposed = unicodedata.normalize("NFD", "학사일정")
    assert decomposed != "학사일정"
    assert tokenize(decomposed) == tokenize("학사일정")


def test_tokenization_is_deterministic_and_order_preserving() -> None:
    text = "2026학년도 1학기 방과후학교 수강료 납부 안내"
    assert len({tokenize(text) for _ in range(20)}) == 1
    assert tokenize(text)[:3] == ("2026", "학년", "년도")


def test_repeats_are_kept_for_term_frequency() -> None:
    assert tokenize("일정 일정 일정").count("일정") == 3


def test_a_non_string_is_refused() -> None:
    with pytest.raises(TypeError):
        tokenize(None)  # type: ignore[arg-type]


def test_the_tokenizer_is_identified_for_run_records() -> None:
    assert TOKENIZER_ID == "nfkc-casefold-word-hangul-bigram-v1"
