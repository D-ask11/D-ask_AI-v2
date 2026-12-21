"""Synthetic fixtures for the offline probe. No model or private crawl data."""
import pytest

from scripts.passage_selection_probe import PassagePool, locate, replay


def chunk(key, text, start=0, doc="school", page=1):
    return dict(chunk_id=key, document_id=doc, raw_text=text, char_start=start, provenance={"page": page})


def test_tied_legs_preserve_the_other_passage_without_changing_the_representative():
    first = chunk("a", "영문 발급 안내")
    second = chunk("b", "학생 | 졸업증명서 | 수수료 면제", 800)
    pool = PassagePool([first, second])
    legs = {"dense": [first], "sparse": [second]}
    assert pool.select("졸업증명서 수수료", first, "other_leg", legs) == ["a", "b"]
    assert pool.select("졸업증명서 수수료", first, "phrase", legs) == ["a", "b"]
    legs["sparse"] = [first]
    assert pool.select("수수료", first, "other_leg", legs) == ["a"]


def test_phrase_prefers_contiguous_terms_and_breaks_ties_by_source_order():
    first = chunk("a", "안내")
    rows = [first, chunk("b", "제출 방법 및 서류와 증빙", 100),
            chunk("c", "제출 서류 및 증빙", 300), chunk("z", "제출 서류 및 증빙", 200),
            chunk("x", "제출 서류 및 증빙 방법", doc="other")]
    for chunks in (rows, reversed(rows)):
        pool = PassagePool(chunks)
        assert pool.select("제출 서류 및 증빙 방법", first, "phrase", {}) == ["a", "z"]
        assert pool.select("제출", first, "phrase", {}) == ["a"]


def test_wrong_document_and_duplicate_identity_fail_closed():
    first = chunk("a", "안내")
    with pytest.raises(ValueError, match="duplicate"):
        PassagePool([first, first])
    pool = PassagePool([first])
    with pytest.raises(ValueError, match="wrong document"):
        pool.select("안내", dict(first, document_id="other"), "representative", {})


def test_page_and_literal_quote_are_independent_checks():
    ref = dict(document_id="school", page=2, quote="방문 제출")
    item = {"id": "q", "evidence_groups": [{"items": [ref]}, {"items": [ref]}]}
    matches = locate(item, [chunk("a", "방문 제출"), chunk("b", "우편 제출", page=2)])
    assert matches == {("school", 2, None): True, ("school", 2, "방문 제출"): False}


def test_first_document_budget_and_no_label_leakage():
    hits = [chunk("a", "안내"), chunk("b", "안내", doc="other")]
    pool = PassagePool(hits + [chunk("c", "신입생 입학"), chunk("d", "신입생 입학", doc="other")])
    run = {"evaluation": {"evaluable_item_ids": ["q"]}, "rankings": {"q": hits}}
    for doc in ("school", "other"):
        item = {"query": "신입생 입학", "evidence_groups": [{"items": [{"document_id": doc, "page": 1}]}]}
        row = replay(pool, {"q": item}, run, "phrase_first", 2)["rows"][0]
        assert row["choices"] == [["a", "c"], ["b"]]
        assert row["chunks"] == 3


def test_budget_keeps_whole_representatives_and_uses_fitting_passages_in_rank_order():
    query = "신입생 입학 제출 방법"
    hits = [chunk("a", "가" * 100), chunk("b", "나" * 100, doc="other")]
    oversized = chunk("long", query + "가" * 200)
    first_extra = chunk("short", "신입생 입학" + "가" * 10)
    second_extra = chunk("next", query + "나" * 22, doc="other")
    pool = PassagePool(hits + [oversized, first_extra, second_extra])
    run = {"evaluation": {"evaluable_item_ids": ["q"]}, "rankings": {"q": hits}}
    items = {"q": {"query": query, "evidence_groups": []}}
    zero = replay(pool, items, run, "phrase", 2, extra_percent=0)["rows"][0]
    assert zero["choices"] == [["a"], ["b"]]
    limited = replay(pool, items, run, "phrase", 2, extra_percent=20)["rows"][0]
    assert limited["choices"] == [["a", "short"], ["b"]]
    assert limited["extra_character_budget"] == 40
    assert limited["characters"] == 200 + len(first_extra["raw_text"])
