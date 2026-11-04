import json, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "evaluation/crawl/m7-4"
STATUSES = {"REGISTERED", "READY_TO_REGISTER", "NEEDS_REVIEW", "EXCLUDED", "MISSING"}


class StatusFileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = ROOT / "document-status.jsonl"
        if not path.is_file():
            raise unittest.SkipTest("M7-4 status file is not present")
        cls.rows = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]
        cls.proposed = {json.loads(l)["document_id"]: json.loads(l)
                        for l in (ROOT / "proposed-manifest-records.jsonl").read_text(encoding="utf-8").splitlines()}

    def test_vocabulary_and_no_automatic_registration(self):
        self.assertLessEqual({r["status"] for r in self.rows}, STATUSES)
        self.assertTrue(all(r["auto_register"] is False for r in self.rows))

    def test_ready_documents_have_no_blockers_and_a_drafted_record(self):
        ready = [r for r in self.rows if r["status"] == "READY_TO_REGISTER"]
        self.assertTrue(ready)
        for r in ready:
            self.assertEqual(r["blockers"], [])
            self.assertIn(r["key"], self.proposed)

    def test_image_only_and_unverified_documents_are_never_ready(self):
        for r in self.rows:
            if any(b.startswith(("IMAGE_ONLY", "LOGIN_REQUIRED", "BODY_NOT_READ", "BOARD_NOT_")) for b in r["blockers"]):
                self.assertNotEqual(r["status"], "READY_TO_REGISTER", r["key"])

    def test_proposed_records_follow_the_manifest_contract(self):
        for rec in self.proposed.values():
            self.assertTrue(rec["document_id"].startswith(rec["topic_slug"] + "-"))
            self.assertEqual(len(rec["sha256"]), 64)
            self.assertTrue(rec["local_path"].startswith("raw/"))
            self.assertIsNone(rec["supersedes"])

    def test_missing_rows_carry_no_substitute_document(self):
        for r in self.rows:
            if r["status"] == "MISSING":
                self.assertTrue(r["key"].startswith("MISSING:"))


if __name__ == "__main__":
    unittest.main()
