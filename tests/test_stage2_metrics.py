"""Hand-computed Stage 2 metric fixtures; no embeddings or retrieval execution.

Every expected value below is derived by hand from Benchmark Plan §3.2-§3.5
and written as an exact fraction so a definition change cannot pass silently.
"""
from fractions import Fraction
import json
import unittest
from pathlib import Path

try:
    import numpy as np
except ImportError:
    np = None

from scripts import golden_tools
from scripts import stage2_metrics as metrics

ROOT = Path(__file__).resolve().parents[1]

# Normalized parsed text: NFC + whitespace collapse + trim is applied by the
# metric, so the raw fixtures deliberately carry irregular whitespace.
PARSED_TEXTS = {
    "A": "alpha beta\n  gamma",
    "B": "delta epsilon",
    "C": "table  cell   value",
    "D": "ddd", "E": "eee", "F": "fff", "G": "ggg",
}


def evidence(document_id, form, quote=None):
    record = dict(document_id=document_id, page=1, evidence_form=form,
                  semantic_note="fixture")
    if quote is not None:
        record["quote"] = quote
    return record


def item(identity, groups):
    return dict(id=identity, query="q", question_type="ADMISSION",
                query_temporal_resolution=False,
                evidence_groups=[dict(items=group) for group in groups],
                reference_answer="a", required_facts=["f"], forbidden_claims=[])


# i1 single document, PROSE quote present in A
# i2 one group needing BOTH A and B (AND), TABLE without quote
# i3 two singleton groups A / C (OR) - the §3.3.2 divergence structure
# i4 relevant document G never retrieved
# i5 LIST quote that is absent from B's parsed text
# i6 TABLE evidence that does carry a quote
ITEMS = [
    item("i1", [[evidence("A", "PROSE", "alpha")]]),
    item("i2", [[evidence("A", "TABLE"), evidence("B", "TABLE")]]),
    item("i3", [[evidence("A", "TABLE")], [evidence("C", "TABLE")]]),
    item("i4", [[evidence("G", "TABLE")]]),
    item("i5", [[evidence("B", "LIST", "not present here")]]),
    item("i6", [[evidence("C", "TABLE", "table cell")]]),
]

RANKINGS = {
    "i1": ["A", "B", "C", "D", "E"],
    "i2": ["B", "C", "A", "D", "E"],
    "i3": ["D", "C", "E", "A", "B"],
    "i4": ["A", "B", "C", "D", "E"],
    "i5": ["B", "A", "C", "D", "E"],
    "i6": ["D", "E", "C", "A", "B"],
}

UNANSWERABLE = item("i0", [])


def evaluate(items=None, rankings=None, **kwargs):
    return metrics.evaluate(items if items is not None else ITEMS,
                            rankings if rankings is not None else RANKINGS,
                            parsed_texts=PARSED_TEXTS, **kwargs)


class ReuseTests(unittest.TestCase):
    def test_canonical_predicate_and_normalizer_are_reused_not_reimplemented(self):
        self.assertIs(metrics.sufficient, golden_tools.sufficient)
        self.assertIs(metrics.normalize, golden_tools.normalize)

    def test_protocol_defaults_match_the_plan(self):
        self.assertEqual(metrics.K_VALUES, (1, 3, 5))
        self.assertEqual(sorted(metrics.EVIDENCE_FORMS), ["LIST", "PROSE", "TABLE"])


class PerItemTests(unittest.TestCase):
    """§3.2/§3.3/§3.4 per item, before any aggregation."""

    def test_sufficiency_needs_the_whole_group(self):
        # i2's only group is {A, B}; B alone at K=1 does not complete it.
        self.assertFalse(metrics.sufficiency_at_k(ITEMS[1], RANKINGS["i2"], 1))
        self.assertTrue(metrics.sufficiency_at_k(ITEMS[1], RANKINGS["i2"], 3))

    def test_partial_group_retrieval_is_not_sufficient_but_is_recalled(self):
        self.assertFalse(metrics.sufficiency_at_k(ITEMS[1], RANKINGS["i2"], 1))
        self.assertEqual(metrics.document_recall_at_k(ITEMS[1], RANKINGS["i2"], 1), (1, 2))

    def test_or_groups_diverge_from_document_recall(self):
        # §3.3.2 worked example: one singleton group suffices while the union
        # of both groups is only half covered.
        self.assertTrue(metrics.sufficiency_at_k(ITEMS[2], RANKINGS["i3"], 3))
        self.assertEqual(metrics.document_recall_at_k(ITEMS[2], RANKINGS["i3"], 3), (1, 2))

    def test_relevant_set_is_the_union_of_all_groups(self):
        self.assertEqual(metrics.relevant_documents(ITEMS[2]), {"A", "C"})
        self.assertEqual(metrics.relevant_documents(ITEMS[1]), {"A", "B"})

    def test_reciprocal_rank_follows_first_relevant_rank(self):
        for identity, expected in [("i1", 1.0), ("i2", 1.0), ("i3", 0.5),
                                   ("i5", 1.0), ("i6", Fraction(1, 3))]:
            with self.subTest(item=identity):
                got = metrics.reciprocal_rank(
                    next(i for i in ITEMS if i["id"] == identity), RANKINGS[identity])
                self.assertAlmostEqual(got, float(expected))

    def test_no_relevant_document_in_ranking_scores_zero(self):
        self.assertEqual(metrics.reciprocal_rank(ITEMS[3], RANKINGS["i4"]), 0.0)
        self.assertFalse(metrics.sufficiency_at_k(ITEMS[3], RANKINGS["i4"], 5))
        self.assertEqual(metrics.document_recall_at_k(ITEMS[3], RANKINGS["i4"], 5), (0, 1))

    def test_reciprocal_rank_is_not_truncated_by_any_k(self):
        # §3.4 is K-free: C sits at rank 3 and still scores 1/3.
        self.assertAlmostEqual(metrics.reciprocal_rank(ITEMS[5], RANKINGS["i6"]), 1 / 3)


class QuoteHitTests(unittest.TestCase):
    """§3.5: document-level diagnostic with V7 N/A semantics."""

    def hit(self, identity, k, form=None):
        chosen = next(i for i in ITEMS if i["id"] == identity)
        return metrics.quote_hit_at_k(chosen, RANKINGS[identity], k, PARSED_TEXTS, form)

    def test_quote_hit_when_document_retrieved_and_quote_present(self):
        self.assertTrue(self.hit("i1", 1))

    def test_quote_miss_when_quote_absent_from_parsed_text(self):
        # B is retrieved at rank 1, so this is a genuine miss, not N/A.
        self.assertIs(self.hit("i5", 1), False)

    def test_quote_miss_when_document_not_in_top_k(self):
        self.assertIs(self.hit("i6", 1), False)
        self.assertIs(self.hit("i6", 3), True)

    def test_table_evidence_with_quote_is_scored(self):
        self.assertIs(self.hit("i6", 3), True)
        self.assertIs(self.hit("i6", 3, "TABLE"), True)

    def test_table_without_quote_is_not_applicable_not_a_miss(self):
        for identity in ("i2", "i3", "i4"):
            with self.subTest(item=identity):
                self.assertIsNone(self.hit(identity, 5))
                self.assertIsNone(self.hit(identity, 5, "TABLE"))

    def test_matching_applies_nfc_and_whitespace_collapse_only(self):
        decomposed = item("x", [[evidence("A", "PROSE", "alpha  beta")]])
        self.assertTrue(metrics.quote_hit_at_k(decomposed, ["A"], 1, PARSED_TEXTS))
        cased = item("x", [[evidence("A", "PROSE", "ALPHA")]])
        # No casefolding: §3.5.2 forbids it.
        self.assertIs(metrics.quote_hit_at_k(cased, ["A"], 1, PARSED_TEXTS), False)

    def test_whitespace_is_collapsed_not_removed(self):
        # §3.5.2 step 2 replaces whitespace RUNS with one space; it never deletes
        # the separator. Removing it instead would let unrelated tokens match.
        for quote, expected in (("alpha  beta", True),      # run collapses to one space
                                ("alpha\t\n beta", True),    # tab/newline are whitespace
                                ("beta   gamma", True),     # spans the source newline
                                ("alphabeta", False),       # separator must survive
                                ("betagamma", False)):
            with self.subTest(quote=quote):
                probe = item("w", [[evidence("A", "PROSE", quote)]])
                self.assertIs(metrics.quote_hit_at_k(probe, ["A"], 1, PARSED_TEXTS), expected)

    def test_missing_parsed_text_for_a_retrieved_document_is_an_error(self):
        with self.assertRaises(ValueError):
            metrics.quote_hit_at_k(ITEMS[0], ["A"], 1, {"B": "x"})


class AggregateTests(unittest.TestCase):
    """Hand-computed aggregates over the six evaluable fixture items."""

    SUFFICIENCY = {1: Fraction(2, 6), 3: Fraction(5, 6), 5: Fraction(5, 6)}
    RECALL_MACRO = {1: Fraction(5, 12), 3: Fraction(3, 4), 5: Fraction(5, 6)}
    RECALL_MICRO = {1: Fraction(3, 8), 3: Fraction(6, 8), 5: Fraction(7, 8)}
    QUOTE_HIT = {1: Fraction(1, 3), 3: Fraction(2, 3), 5: Fraction(2, 3)}
    MRR = Fraction(23, 36)

    def test_sufficiency_at_k(self):
        result = evaluate()
        for k, expected in self.SUFFICIENCY.items():
            with self.subTest(k=k):
                self.assertAlmostEqual(result["at_k"][k]["sufficiency"], float(expected))

    def test_document_recall_macro_and_micro_differ(self):
        result = evaluate()
        for k in (1, 3, 5):
            with self.subTest(k=k):
                self.assertAlmostEqual(result["at_k"][k]["document_recall_macro"],
                                       float(self.RECALL_MACRO[k]))
                self.assertAlmostEqual(result["at_k"][k]["document_recall_micro"],
                                       float(self.RECALL_MICRO[k]))
        # Macro and micro genuinely disagree here; neither is post-hoc chosen.
        self.assertNotAlmostEqual(result["at_k"][1]["document_recall_macro"],
                                  result["at_k"][1]["document_recall_micro"])

    def test_mrr_is_reported_once_and_is_k_free(self):
        result = evaluate()
        self.assertAlmostEqual(result["mrr"], float(self.MRR))
        self.assertNotIn("mrr", result["at_k"][1])

    def test_quote_hit_aggregate_and_na_partition(self):
        result = evaluate()
        for k, expected in self.QUOTE_HIT.items():
            with self.subTest(k=k):
                quote = result["at_k"][k]["quote_hit"]
                self.assertEqual(quote["denominator"], 3)
                self.assertEqual(quote["not_applicable"], 3)
                self.assertEqual(quote["not_applicable_item_ids"], ("i2", "i3", "i4"))
                self.assertAlmostEqual(quote["rate"], float(expected))

    def test_quote_hit_evidence_form_segments(self):
        result = evaluate()
        expected = {
            1: {"PROSE": (1, 1, 0), "TABLE": (0, 1, 3), "LIST": (0, 1, 0)},
            3: {"PROSE": (1, 1, 0), "TABLE": (1, 1, 3), "LIST": (0, 1, 0)},
            5: {"PROSE": (1, 1, 0), "TABLE": (1, 1, 3), "LIST": (0, 1, 0)},
        }
        for k, forms in expected.items():
            for form, (hits, denominator, na) in forms.items():
                with self.subTest(k=k, form=form):
                    slice_ = result["at_k"][k]["quote_hit"]["by_evidence_form"][form]
                    self.assertEqual(
                        (slice_["hits"], slice_["denominator"], slice_["not_applicable"]),
                        (hits, denominator, na))

    def test_na_items_are_excluded_from_the_quote_denominator_only(self):
        result = evaluate()
        # The same items still count toward Sufficiency/Recall/MRR.
        self.assertEqual(result["evaluable_item_count"], 6)
        self.assertEqual(result["at_k"][1]["quote_hit"]["denominator"], 3)


class KBoundaryTests(unittest.TestCase):
    def test_k_larger_than_ranking_uses_the_whole_ranking(self):
        self.assertEqual(metrics.top_k(["A", "B"], 7), ["A", "B"])
        wide = evaluate(k_values=(5, 7, 99))
        for k in (7, 99):
            with self.subTest(k=k):
                self.assertAlmostEqual(wide["at_k"][k]["sufficiency"],
                                       wide["at_k"][5]["sufficiency"])
                self.assertAlmostEqual(wide["at_k"][k]["document_recall_micro"],
                                       wide["at_k"][5]["document_recall_micro"])

    def test_k_must_be_a_positive_integer(self):
        for bad in (0, -1, 1.0, True, "1"):
            with self.subTest(k=bad):
                with self.assertRaises(ValueError):
                    metrics.top_k(["A", "B"], bad)

    def test_k_one_three_five_are_monotone_on_this_fixture(self):
        result = evaluate()
        values = [result["at_k"][k]["document_recall_micro"] for k in (1, 3, 5)]
        self.assertEqual(values, sorted(values))


class DeterminismTests(unittest.TestCase):
    def test_item_input_order_does_not_change_aggregates(self):
        reference = evaluate()
        shuffled = evaluate(items=list(reversed(ITEMS)))
        self.assertEqual(shuffled["evaluable_item_ids"], reference["evaluable_item_ids"])
        self.assertEqual(shuffled["mrr"], reference["mrr"])
        for k in (1, 3, 5):
            for field in ("sufficiency", "document_recall_macro", "document_recall_micro"):
                with self.subTest(k=k, field=field):
                    self.assertEqual(shuffled["at_k"][k][field], reference["at_k"][k][field])

    def test_repeated_evaluation_is_bit_identical(self):
        def flat(result):
            return json.dumps([
                result["mrr"],
                [[result["at_k"][k][f] for f in ("sufficiency", "document_recall_macro",
                                                 "document_recall_micro")] for k in (1, 3, 5)],
                [result["at_k"][k]["quote_hit"]["rate"] for k in (1, 3, 5)],
            ], sort_keys=True)
        self.assertEqual(flat(evaluate()), flat(evaluate()))

    def test_evaluable_ids_are_reported_in_canonical_order(self):
        self.assertEqual(evaluate()["evaluable_item_ids"],
                         ("i1", "i2", "i3", "i4", "i5", "i6"))


class PartitionBoundaryTests(unittest.TestCase):
    """§3.2.1/§4.3: unanswerable items are excluded, never scored as false."""

    def test_unanswerable_item_is_rejected_not_scored_zero(self):
        with self.assertRaises(ValueError) as caught:
            metrics.sufficiency_at_k(UNANSWERABLE, ["A"], 1)
        self.assertIn("unanswerable", str(caught.exception))
        # The reused predicate would have silently returned False.
        self.assertFalse(golden_tools.sufficient(UNANSWERABLE, ["A"]))

    def test_evaluate_rejects_an_unanswerable_item_in_the_partition(self):
        with self.assertRaises(ValueError):
            evaluate(items=ITEMS + [UNANSWERABLE],
                     rankings=dict(RANKINGS, i0=["A", "B"]))

    def test_empty_partition_is_rejected(self):
        with self.assertRaises(ValueError):
            evaluate(items=[])

    def test_missing_ranking_is_rejected(self):
        with self.assertRaises(ValueError):
            evaluate(rankings={k: v for k, v in RANKINGS.items() if k != "i3"})

    def test_duplicate_item_id_is_rejected(self):
        with self.assertRaises(ValueError):
            evaluate(items=ITEMS + [ITEMS[0]])

    def test_ranking_must_be_deduplicated_and_well_formed(self):
        for bad in (["A", "A"], ["A", ""], ["A", None]):
            with self.subTest(ranking=bad):
                with self.assertRaises(ValueError):
                    metrics.top_k(bad, 1)


GOLDEN = ROOT / "evaluation/datasets/golden-v1.jsonl"
CHUNKS = ROOT / "evaluation/chunked/pilot-v0.1/c0/chunks/common.json"
PARSE_REPORT = ROOT / "evaluation/parsed/pilot-v0.1/parse-report.json"
TEXT_DIR = ROOT / "evaluation/parsed/pilot-v0.1/text"


@unittest.skipUnless(GOLDEN.is_file() and CHUNKS.is_file() and TEXT_DIR.is_dir(),
                     "requires the frozen P0/C0 artifacts on disk")
@unittest.skipIf(np is None, "requires requirements-stage1.lock")
class S0IntegrationTests(unittest.TestCase):
    """S0 ranking -> metrics with synthetic vectors; not a benchmark result."""

    @classmethod
    def setUpClass(cls):
        cls.items = [json.loads(line) for line in
                     GOLDEN.read_text(encoding="utf-8").splitlines() if line.strip()]
        cls.chunks = json.loads(CHUNKS.read_text(encoding="utf-8"))
        report = json.loads(PARSE_REPORT.read_text(encoding="utf-8"))
        cls.documents = {d["document_id"]: d for d in report["documents"]}
        cls.texts = {d: (TEXT_DIR / f"{d}.txt").read_text(encoding="utf-8")
                     for d in cls.documents}

    def partition(self):
        eligible = {d for d, r in self.documents.items() if r["parse_status"] == "SUCCESS"}
        evaluable, excluded = [], []
        for entry in self.items:
            groups = entry["evidence_groups"]
            if groups and any({e["document_id"] for e in g["items"]} <= eligible
                              for g in groups):
                evaluable.append(entry)
            else:
                excluded.append(entry["id"])
        return evaluable, excluded

    def test_partition_matches_the_frozen_baseline(self):
        evaluable, excluded = self.partition()
        self.assertEqual(len(evaluable), 12)
        self.assertEqual(excluded, ["gd-010", "gd-011", "gd-014"])

    def test_s0_ranking_feeds_the_metrics(self):
        from scripts.s0_search import search

        evaluable, _ = self.partition()
        rng = np.random.default_rng(0)
        result = search(rng.normal(size=(len(evaluable), 8)),
                        rng.normal(size=(len(self.chunks), 8)),
                        self.chunks, document_ids=sorted(self.documents))
        rankings = {entry["id"]: [d for d, _ in row.documents]
                    for entry, row in zip(evaluable, result.queries)}
        self.assertTrue(all(len(r) == 7 for r in rankings.values()))

        scores = metrics.evaluate(evaluable, rankings, parsed_texts=self.texts)
        self.assertEqual(scores["evaluable_item_count"], 12)
        for k in metrics.K_VALUES:
            with self.subTest(k=k):
                self.assertGreaterEqual(scores["at_k"][k]["sufficiency"], 0.0)
                self.assertLessEqual(scores["at_k"][k]["sufficiency"], 1.0)
        # Golden v1 carries four quoted evidence items across four items.
        self.assertEqual(scores["at_k"][5]["quote_hit"]["denominator"], 4)
        self.assertEqual(scores["at_k"][5]["quote_hit"]["not_applicable"], 8)
        forms = scores["at_k"][5]["quote_hit"]["by_evidence_form"]
        self.assertEqual(forms["TABLE"]["denominator"], 0)
        self.assertEqual(forms["TABLE"]["not_applicable"], 8)
        self.assertEqual(forms["LIST"]["denominator"], 3)
        self.assertEqual(forms["PROSE"]["denominator"], 1)

    def test_quotes_are_present_in_the_frozen_p0_text(self):
        # Retrieval-independent: every Golden v1 quote survives P0 extraction,
        # so a Stage 2 quote miss will mean a ranking miss, not a parser loss.
        evaluable, _ = self.partition()
        for entry in evaluable:
            for candidate in metrics.quoted_evidence(entry):
                with self.subTest(item=entry["id"]):
                    self.assertIn(golden_tools.normalize(candidate["quote"]),
                                  golden_tools.normalize(self.texts[candidate["document_id"]]))


if __name__ == "__main__":
    unittest.main()
