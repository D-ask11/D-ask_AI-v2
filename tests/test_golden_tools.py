import copy
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.golden_tools import inspect_dataset, inspect_item, load_items, sufficient


ROOT = Path(__file__).resolve().parents[1]


class GoldenToolsTest(unittest.TestCase):
    def setUp(self):
        self.base = json.loads((ROOT / "tests/fixtures/golden/semantic-valid.json").read_text())
        self.docs = {key: {"title": f"Synthetic {key}"} for key in "abcde"}

    def rules(self, item):
        return {e["rule"] for e in inspect_item(item, self.docs)["errors"]}

    def test_shared_support_is_valid_and_predicate_is_or_of_and(self):
        self.assertEqual(self.rules(self.base), set())
        for retrieved, expected in [([], False), (["a"], False), (["b", "c"], False),
                                    (["a", "b"], True), (["a", "c"], True)]:
            with self.subTest(retrieved=retrieved):
                self.assertEqual(sufficient(self.base, retrieved), expected)
        # A appears across groups legally, but never across roles (V8/V9).
        self.assertTrue(inspect_item(self.base, self.docs)["derived_answerable"])

    def test_v1_strict_subset_and_v2_duplicate_sets(self):
        item = copy.deepcopy(self.base)
        item["evidence_groups"][1]["items"] = [item["evidence_groups"][0]["items"][0]]
        self.assertIn("V1", self.rules(item))
        item["evidence_groups"][1] = copy.deepcopy(item["evidence_groups"][0])
        item["evidence_groups"][1]["items"].reverse()
        self.assertIn("V2", self.rules(item))

    def test_v3_unanswerable_is_derived_and_empty_group_rejected(self):
        item = copy.deepcopy(self.base)
        item["evidence_groups"] = []
        self.assertFalse(sufficient(item, ["a", "b", "c", "d", "e"]))
        self.assertFalse(inspect_item(item, self.docs)["derived_answerable"])
        self.assertNotIn("V3", self.rules(item))
        item["answerable"] = False
        self.assertIn("V3", self.rules(item))
        del item["answerable"]
        item["evidence_groups"] = [{"items": []}]
        self.assertIn("V3", self.rules(item))
        with self.assertRaises(ValueError):
            sufficient(item, [])

    def test_sufficient_rejects_items_that_did_not_pass_structural_inspection(self):
        malformed = [
            None,
            {},
            {"evidence_groups": {}},
            {"evidence_groups": [None]},
            {"evidence_groups": [{}]},
            {"evidence_groups": [{"items": "not-a-list"}]},
            {"evidence_groups": [{"items": [None]}]},
            {"evidence_groups": [{"items": [{}]}]},
        ]
        for item in malformed:
            with self.subTest(item=item), self.assertRaisesRegex(
                ValueError, "structurally valid, non-empty evidence_groups"
            ):
                sufficient(item, [])

    def test_v4_v5_v8_role_overlap(self):
        for field, document, expected in [
            ("hard_negatives", "a", {"V4", "V8"}),
            ("partial_evidence_items", "a", {"V5", "V8"}),
            ("hard_negatives", "d", {"V8"}),
        ]:
            with self.subTest(field=field, document=document):
                item = copy.deepcopy(self.base)
                item[field][0]["document_id"] = document
                self.assertTrue(expected <= self.rules(item))

    def test_v6_non_temporal_justification_and_temporal_tristate(self):
        item = copy.deepcopy(self.base)
        item["hard_negatives"][0].pop("scope_mismatch_note")
        self.assertIn("V6-B", self.rules(item))
        item["hard_negatives"][0]["temporal_conflict"] = True
        self.docs["e"]["target_academic_year"] = 2026
        checked = inspect_item(item, self.docs)
        self.assertEqual(checked["temporal_checks"][0]["V6-A"], "WARNING")
        self.assertNotIn("V6-B", self.rules(item))
        self.docs["e"] = {"title": "No temporal information in this title"}
        self.assertEqual(inspect_item(item, self.docs)["temporal_checks"][0]["V6-A"], "N/A")

    def test_v7_table_missing_quote_is_na_and_note_is_required(self):
        checked = inspect_item(self.base, self.docs)
        table = next(x for x in checked["locator_checks"] if x["document_id"] == "b")
        self.assertEqual(table["V7"], "N/A")
        item = copy.deepcopy(self.base)
        del item["evidence_groups"][0]["items"][1]["semantic_note"]
        self.assertIn("§4.4", self.rules(item))
        # Partial TABLE does not require semantic_note under §4.5.
        self.assertEqual(self.rules(self.base), set())

    def test_v9_duplicate_within_each_role_container(self):
        for container in ("group", "partial_evidence_items", "hard_negatives"):
            with self.subTest(container=container):
                item = copy.deepcopy(self.base)
                values = item["evidence_groups"][0]["items"] if container == "group" else item[container]
                values.append(copy.deepcopy(values[0]))
                self.assertIn("V9", self.rules(item))

    def test_bad_locator_and_reference_and_derived_fields(self):
        for field, value, rule in [("document_id", "missing", "§4.1"),
                                    ("page", True, "LOCATOR"), ("quote", "", "§4.4"),
                                    ("evidence_form", [], "§4.3")]:
            with self.subTest(field=field):
                item = copy.deepcopy(self.base)
                item["evidence_groups"][0]["items"][0][field] = value
                self.assertIn(rule, self.rules(item))
        item = copy.deepcopy(self.base)
        item["difficulty"] = "hard"
        item["diagnostic_tags"] = ["ANSWERABLE"]
        self.assertTrue({"STRUCTURE", "§2.4"} <= self.rules(item))

    def test_question_type_is_required_and_must_use_canonical_enum(self):
        for value in (None, 1, "OTHER", "TABLE", "TEMPORAL"):
            with self.subTest(value=value):
                item = copy.deepcopy(self.base)
                if value is None:
                    item.pop("question_type")
                    self.assertIn("STRUCTURE", self.rules(item))
                    self.assertNotIn("§2.1", self.rules(item))
                else:
                    item["question_type"] = value
                    self.assertIn("§2.1", self.rules(item))
        for value in ("ACADEMIC_SCHEDULE", "ADMISSION", "CURRICULUM",
                      "AFTERSCHOOL_PROGRAM", "STUDENT_LIFE"):
            with self.subTest(value=value):
                item = copy.deepcopy(self.base)
                item["question_type"] = value
                self.assertNotIn("§2.1", self.rules(item))

    def test_quote_check_honors_page_and_does_not_fuzzy_correct(self):
        item = copy.deepcopy(self.base)
        item["evidence_groups"][0]["items"][0]["page"] = 2
        good = inspect_item(item, self.docs, {"a": "irrelevant\fEvidence   A\f"})
        self.assertEqual(good["locator_checks"][0]["source_check"], "TEXT_MATCH")
        bad = inspect_item(item, self.docs, {"a": "Evidence A\fEvidence B\f"})
        self.assertEqual(bad["locator_checks"][0]["source_check"], "WARNING_NO_TEXT_MATCH")
        too_short = inspect_item(item, self.docs, {"a": "Evidence A\f"})
        self.assertIn("LOCATOR", {e["rule"] for e in too_short["errors"]})

        # Any number of trailing extraction separators must not create pages.
        trailing_empty_pages = inspect_item(item, self.docs, {"a": "Evidence A\f\f"})
        self.assertIn("LOCATOR", {e["rule"] for e in trailing_empty_pages["errors"]})

    def test_jsonl_rejects_duplicate_keys_nan_blank_and_nonobject(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.jsonl"
            for text in ('{"id":"a","id":"b"}\n', '{"x":NaN}\n', '\n', '[]\n', ''):
                with self.subTest(text=text):
                    path.write_text(text)
                    with self.assertRaises(ValueError):
                        load_items(path)

    def test_identity_and_canonical_gate_cannot_be_bypassed_by_question_type(self):
        item = copy.deepcopy(self.base)
        item["question_type"] = "invented-taxonomy"
        result = inspect_dataset([item], self.docs)
        self.assertEqual(result["status"], "ERROR")
        self.assertFalse(result["canonical_valid"])
        item["question_type"] = "ACADEMIC_SCHEDULE"
        result = inspect_dataset([item, copy.deepcopy(item)], self.docs)
        self.assertEqual(result["status"], "ERROR")

    def test_pilot_candidates_have_no_set_rule_errors_but_are_not_canonical(self):
        corpus = ROOT / "evaluation/corpus/pilot-v0.1"
        docs = {r["document_id"]: r for r in load_items(corpus / "manifest.jsonl")}
        candidates = load_items(ROOT / "evaluation/datasets/golden-v1.candidates.jsonl")
        report = inspect_dataset(candidates, docs)
        self.assertEqual(report["error_count"], 0, report)
        self.assertFalse(report["canonical_valid"])
        self.assertEqual(
            {item["id"]: item["question_type"] for item in candidates},
            {
                "gd-001": "ACADEMIC_SCHEDULE",
                "gd-002": "ACADEMIC_SCHEDULE",
                "gd-003": "ACADEMIC_SCHEDULE",
                "gd-004": "ACADEMIC_SCHEDULE",
                "gd-005": "ADMISSION",
                "gd-006": "ADMISSION",
                "gd-007": "CURRICULUM",
                "gd-008": "AFTERSCHOOL_PROGRAM",
                "gd-009": "AFTERSCHOOL_PROGRAM",
                "gd-010": "AFTERSCHOOL_PROGRAM",
                "gd-011": "STUDENT_LIFE",
                "gd-012": "ADMISSION",
                "gd-013": "ADMISSION",
                "gd-014": "CURRICULUM",
                "gd-015": "CURRICULUM",
            },
        )
        self.assertTrue(any(len(i["evidence_groups"]) > 1 for i in candidates))
        self.assertTrue(any(len(g["items"]) > 1 for i in candidates for g in i["evidence_groups"]))
        self.assertTrue(any(not i["evidence_groups"] and i.get("partial_evidence_items") for i in candidates))

    def test_published_golden_matches_candidates_and_is_canonical(self):
        corpus = ROOT / "evaluation/corpus/pilot-v0.1"
        docs = {r["document_id"]: r for r in load_items(corpus / "manifest.jsonl")}
        candidates = load_items(ROOT / "evaluation/datasets/golden-v1.candidates.jsonl")
        canonical = load_items(ROOT / "evaluation/datasets/golden-v1.jsonl")
        self.assertEqual(len(canonical), 15)
        self.assertEqual([item["id"] for item in canonical], sorted(item["id"] for item in canonical))
        self.assertEqual({item["id"] for item in candidates}, {item["id"] for item in canonical})
        self.assertEqual(candidates, canonical)
        candidate_bytes = (ROOT / "evaluation/datasets/golden-v1.candidates.jsonl").read_bytes()
        canonical_bytes = (ROOT / "evaluation/datasets/golden-v1.jsonl").read_bytes()
        self.assertEqual(candidate_bytes, canonical_bytes)
        self.assertEqual(
            hashlib.sha256(canonical_bytes).hexdigest(),
            "99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32",
        )
        report = inspect_dataset(canonical, docs, canonical=True)
        self.assertEqual(report["status"], "CANONICAL_VALID")
        self.assertTrue(report["canonical_valid"])

    def test_cli_missing_input_fails_without_traceback(self):
        result = subprocess.run([sys.executable, str(ROOT / "scripts/golden_tools.py"),
                                 "--dataset", "does-not-exist.jsonl", "--corpus", "does-not-exist"],
                                capture_output=True, text=True, cwd=ROOT)
        self.assertEqual(result.returncode, 1)
        self.assertIn("ERROR:", result.stderr)
        self.assertNotIn("Traceback", result.stderr)


if __name__ == "__main__":
    unittest.main()
