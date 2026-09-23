import hashlib, json, tempfile, unittest
from pathlib import Path
from scripts.corpus_tools import attachment_url, validate


class CorpusToolsTest(unittest.TestCase):
    def test_attachment_url_selects_exact_name(self):
        page = b"<a href='/wrong'>preview</a><a href='/file?id=1'>source.pdf</a>"
        self.assertEqual(attachment_url("https://school.example/post", page, "source.pdf"),
                         "https://school.example/file?id=1")

    def test_validate_raw_integrity(self):
        with tempfile.TemporaryDirectory() as temporary:
            corpus, payload = Path(temporary), b"canonical bytes"
            (corpus / "raw").mkdir(); (corpus / "raw/source.pdf").write_bytes(payload)
            record = {"document_id":"test-topic-2026", "topic_slug":"test-topic", "title":"Test",
                      "source_type":"PDF", "source_url":"https://school.example/post",
                      "source_attachment_name":"source.pdf", "published_at":"2026-01-01",
                      "target_academic_year":2026, "local_path":"raw/source.pdf",
                      "sha256":hashlib.sha256(payload).hexdigest(), "size_bytes":len(payload), "supersedes":None}
            (corpus / "manifest.jsonl").write_text(json.dumps(record) + "\n", encoding="utf-8")
            self.assertEqual(validate(corpus), [])
            (corpus / "raw/source.pdf").write_bytes(b"changed")
            self.assertTrue(any("SHA-256 mismatch" in error for error in validate(corpus)))

    def test_validate_finds_unregistered_sources_below_raw(self):
        # M10: every raw source is registered, at any depth; a nested
        # local_path is valid, so a nested stray file is a raw source too.
        with tempfile.TemporaryDirectory() as temporary:
            corpus, payload = Path(temporary), b"canonical bytes"
            (corpus / "raw/nested").mkdir(parents=True)
            (corpus / "raw/nested/source.pdf").write_bytes(payload)
            record = {"document_id":"test-topic-2026", "topic_slug":"test-topic", "title":"Test",
                      "source_type":"PDF", "source_url":"https://school.example/post",
                      "source_attachment_name":"source.pdf", "published_at":"2026-01-01",
                      "target_academic_year":2026, "local_path":"raw/nested/source.pdf",
                      "sha256":hashlib.sha256(payload).hexdigest(), "size_bytes":len(payload), "supersedes":None}
            (corpus / "manifest.jsonl").write_text(json.dumps(record) + "\n", encoding="utf-8")
            self.assertEqual(validate(corpus), [])
            (corpus / "raw/nested/deeper").mkdir()
            (corpus / "raw/nested/deeper/stray.pdf").write_bytes(b"stray")
            self.assertEqual(validate(corpus), ["unregistered raw source: raw/nested/deeper/stray.pdf"])


if __name__ == "__main__": unittest.main()
