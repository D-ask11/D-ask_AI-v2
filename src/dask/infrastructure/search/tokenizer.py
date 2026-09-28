"""The BM25 index's tokenizer — M4-2 provisional sparse baseline.

System-Architecture §22.1 leaves the sparse tokenizer to the Phase 2 benchmark.
This is the smallest deterministic tokenizer the BM25 leg can run on, recorded
under `TOKENIZER_ID` so a run can say which one it measured; it is not a
tokenizer decision. It lives beside the index because §12 keeps tokenizers out
of Knowledge and the port never exposes terms.

    text
      → NFKC, casefold
      → words: maximal runs of Unicode letters/digits (`[^\\W_]+`)
          whitespace, punctuation, symbols and `_` separate words and are
          never tokens
      → each word split where it changes between Hangul and anything else
          Hangul run of 2+   → overlapping syllable bigrams
          Hangul run of 1    → the syllable itself
          any other run      → the run whole (digits, Latin, Hanja, …)

    "2026학년도 학사일정" → 2026 학년 년도 학사 사일 일정

Why bigrams for Hangul: Korean attaches particles and endings to the word and
writes compounds with or without spaces, so a whole-word token misses most
matches. "기숙사에서" never equals "기숙사", and "학사일정" never equals
"학사 일정". Syllable bigrams match both without a morphological analyzer, and
they are what Lucene's CJK bigram analyzer does for the same reason. A
morphological analyzer would add a dictionary and a model version to every run
identity. Nothing in this slice shows it is needed, so none is used.

The same function tokenizes documents and queries. Output depends only on the
input string: no dictionary, no locale, no state. A text with no letter or
digit yields no tokens, never an empty token.
"""

from __future__ import annotations

import re
import unicodedata
from itertools import groupby

__all__ = ["TOKENIZER_ID", "tokenize"]

TOKENIZER_ID = "nfkc-casefold-word-hangul-bigram-v1"

_WORD = re.compile(r"[^\W_]+")


def _is_hangul(character: str) -> bool:
    # Syllables, then the conjoining and compatibility jamo blocks.
    return (
        "가" <= character <= "힣"
        or "ᄀ" <= character <= "ᇿ"
        or "㄰" <= character <= "㆏"
    )


def _script_runs(word: str) -> list[tuple[bool, str]]:
    """`word` split where it changes between Hangul and anything else.

    Linear in the word: each run is joined once. Growing a run with `+` copied
    it on every character, which was quadratic in one long unbroken word.
    """
    return [(hangul, "".join(run)) for hangul, run in groupby(word, key=_is_hangul)]


def tokenize(text: str) -> tuple[str, ...]:
    """The terms of `text`, in order, with repeats."""
    if not isinstance(text, str):
        raise TypeError("tokenize takes a str")
    tokens: list[str] = []
    for word in _WORD.findall(unicodedata.normalize("NFKC", text).casefold()):
        for hangul, run in _script_runs(word):
            if hangul and len(run) > 1:
                tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
            else:
                tokens.append(run)
    return tuple(tokens)
