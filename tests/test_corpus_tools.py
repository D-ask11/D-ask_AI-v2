import hashlib, json, tempfile, unittest
from pathlib import Path
from unittest import mock
from scripts import corpus_tools
from scripts.corpus_tools import CorpusError, attachment_url, fetch_one, is_direct_file_url, load_manifest, validate

ROOT = Path(__file__).resolve().parents[1]
DIRECT = ("https://www.schoolinfo.go.kr/servlets/EiFileDownLoad.do?SHL_IDF_CD=x&JG_YEAR=2025&FILE_SEQ=1")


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


def _record(payload: bytes, *, url: str, name: str = "source.pdf", source_type: str = "PDF") -> dict:
    return {"document_id":"test-topic-2026", "topic_slug":"test-topic", "title":"Test",
            "source_type":source_type, "source_url":url, "source_attachment_name":name,
            "published_at":"2026-01-01", "target_academic_year":2026, "local_path":f"raw/{name}",
            "sha256":hashlib.sha256(payload).hexdigest(), "size_bytes":len(payload), "supersedes":None}


class DirectFileUrlTest(unittest.TestCase):
    PDF = b"%PDF-1.7 official bytes"

    def test_only_exact_allow_listed_https_file_urls_are_direct(self):
        self.assertTrue(is_direct_file_url(DIRECT))
        for url in ("http://www.schoolinfo.go.kr/servlets/EiFileDownLoad.do?FILE_SEQ=1",   # not https
                    "https://www.schoolinfo.go.kr/servlets/Other.do?FILE_SEQ=1",           # other path
                    "https://www.schoolinfo.go.kr/servlets/EiFileDownLoad.do/../x",         # not exact
                    "https://evil.example/servlets/EiFileDownLoad.do?FILE_SEQ=1",           # other host
                    "https://www.schoolinfo.go.kr.evil.example/servlets/EiFileDownLoad.do", # look-alike host
                    "https://user:pw@www.schoolinfo.go.kr/servlets/EiFileDownLoad.do",      # credentials
                    "https://www.schoolinfo.go.kr:8443/servlets/EiFileDownLoad.do",         # other port
                    "https://www.schoolinfo.go.kr:abc/servlets/EiFileDownLoad.do",          # malformed port: refused, not a crash
                    "https://dsmhs.djsch.kr/boardCnts/view.do?boardSeq=1", None, 5):
            self.assertFalse(is_direct_file_url(url), url)

    def test_unsafe_redirects_are_refused_before_they_are_followed(self):
        from urllib.request import Request
        handler = corpus_tools._SameHostHttps()
        request = Request(DIRECT)
        for target in (
            "https://evil.example/file.pdf",
            "http://www.schoolinfo.go.kr/servlets/EiFileDownLoad.do?FILE_SEQ=1",
            "https://www.schoolinfo.go.kr:8443/x",
            "https://www.schoolinfo.go.kr:abc/x",
            "https://user:pw@www.schoolinfo.go.kr/x",
            "https://www.schoolinfo.go.kr:99999/x",                  # out-of-range port
            "https://www.schoolinfo.go.kr/x#fragment",
            "https://www.schoolinfo.go.kr@evil.example/x",           # userinfo smuggling
            "//evil.example/x",                                      # scheme-relative, other host
            "https://[::1/x",                                        # malformed host: refused, not a ValueError
            "file:///etc/passwd",
        ):
            with self.subTest(target), self.assertRaisesRegex(CorpusError, "unsafe direct file redirect"):
                handler.redirect_request(request, None, 302, "Found", {}, target)
        for location, expected in (
            ("/servlets/Other.do?x=1", "https://www.schoolinfo.go.kr/servlets/Other.do?x=1"),   # same host, https: allowed
            ("https://www.schoolinfo.go.kr:443/x", "https://www.schoolinfo.go.kr:443/x"),       # explicit default port
        ):
            with self.subTest(location):
                self.assertEqual(handler.redirect_request(request, None, 302, "Found", {}, location).full_url, expected)

    def test_the_real_opener_never_requests_an_unsafe_redirect_target(self):
        import email.message, io
        from urllib.request import HTTPSHandler, build_opener
        from urllib.response import addinfourl

        def run(location):
            requested = []

            class Fake(HTTPSHandler):
                def https_open(self, req):
                    requested.append(req.full_url)
                    headers = email.message.Message(); headers["Location"] = location
                    response = addinfourl(io.BytesIO(b""), headers, req.full_url, 302)
                    response.msg = "Found"
                    return response

            real_build_opener = build_opener  # the fake transport replaces only the network, not the redirect handler
            with mock.patch.object(corpus_tools, "build_opener", lambda *handlers: real_build_opener(Fake, *handlers)):
                with self.assertRaisesRegex(CorpusError, "unsafe direct file redirect"):
                    corpus_tools.get(DIRECT, same_host_https=True)
            return requested

        for location in ("https://evil.example/file.pdf", "http://www.schoolinfo.go.kr/x",
                         "https://www.schoolinfo.go.kr:8443/x", "https://[::1/x"):
            with self.subTest(location):
                self.assertEqual(run(location), [DIRECT])  # the target was refused before any second request

    def _corpus(self, temporary, record):
        corpus = Path(temporary); (corpus / "raw").mkdir()
        (corpus / "manifest.jsonl").write_text(json.dumps(record) + "\n", encoding="utf-8")
        return corpus

    def test_a_missing_file_is_fetched_from_the_direct_url_and_verified(self):
        with tempfile.TemporaryDirectory() as temporary:
            corpus = self._corpus(temporary, _record(self.PDF, url=DIRECT))
            record = load_manifest(corpus)[0]; record.pop("_line")
            with mock.patch.object(corpus_tools, "get", return_value=(self.PDF, DIRECT)) as get:
                self.assertEqual(fetch_one(corpus, record, False), "GET  test-topic-2026")
                get.assert_called_once_with(DIRECT, same_host_https=True)  # no post page, no attachment lookup
            self.assertEqual((corpus / "raw/source.pdf").read_bytes(), self.PDF)
            self.assertEqual(validate(corpus), [])
            with mock.patch.object(corpus_tools, "get", side_effect=AssertionError("must not download")):
                self.assertEqual(fetch_one(corpus, record, False), "OK   test-topic-2026")

    def test_a_failed_download_changes_neither_the_raw_file_nor_the_manifest(self):
        cases = {
            "integrity": (b"%PDF-1.7 other bytes", DIRECT, "integrity mismatch"),
            "redirect": (self.PDF, "https://evil.example/file.pdf", "unsafe direct file redirect"),
            "downgrade": (self.PDF, DIRECT.replace("https:", "http:"), "unsafe direct file redirect"),
            "credentials": (self.PDF, "https://user:pw@www.schoolinfo.go.kr/x", "unsafe direct file redirect"),
            "fragment": (self.PDF, "https://www.schoolinfo.go.kr/x#fragment", "unsafe direct file redirect"),
            "malformed-port": (self.PDF, "https://www.schoolinfo.go.kr:abc/x", "unsafe direct file redirect"),
            "type": (b"<html>login</html>", DIRECT, "not a PDF file"),
        }
        for label, (payload, final_url, message) in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as temporary:
                corpus = self._corpus(temporary, _record(self.PDF, url=DIRECT))
                manifest = (corpus / "manifest.jsonl").read_bytes()
                record = load_manifest(corpus)[0]; record.pop("_line")
                with mock.patch.object(corpus_tools, "get", return_value=(payload, final_url)):
                    with self.assertRaisesRegex(CorpusError, message): fetch_one(corpus, record, False)
                self.assertEqual(list((corpus / "raw").iterdir()), [])
                self.assertEqual((corpus / "manifest.jsonl").read_bytes(), manifest)

    def test_a_bad_download_does_not_replace_an_existing_file_even_with_force(self):
        with tempfile.TemporaryDirectory() as temporary:
            corpus = self._corpus(temporary, _record(self.PDF, url=DIRECT))
            (corpus / "raw/source.pdf").write_bytes(b"damaged")
            record = load_manifest(corpus)[0]; record.pop("_line")
            with mock.patch.object(corpus_tools, "get", return_value=(b"%PDF-1.7 other bytes", DIRECT)):
                with self.assertRaisesRegex(CorpusError, "integrity mismatch"): fetch_one(corpus, record, True)
            self.assertEqual((corpus / "raw/source.pdf").read_bytes(), b"damaged")

    def test_the_registered_name_and_a_supported_type_are_required(self):
        with tempfile.TemporaryDirectory() as temporary:
            record = _record(self.PDF, url=DIRECT); record["source_attachment_name"] = "other.pdf"
            with self.assertRaisesRegex(CorpusError, "registered file name"):
                fetch_one(self._corpus(temporary, record), record, False)
        with tempfile.TemporaryDirectory() as temporary:
            record = _record(self.PDF, url=DIRECT, name="source.html", source_type="HTML")
            with self.assertRaisesRegex(CorpusError, "does not support source_type HTML"):
                fetch_one(self._corpus(temporary, record), record, False)

    def test_txt_is_a_source_type_but_never_a_direct_download(self):
        # ADR-013: a TXT is a snapshot of a post body, not a file a URL serves.
        self.assertIn("TXT", corpus_tools.TYPES)
        with tempfile.TemporaryDirectory() as temporary:
            record = _record(b"text", url=DIRECT, name="source.txt", source_type="TXT")
            corpus = self._corpus(temporary, record)
            self.assertEqual(validate(corpus, require_files=False), [])
            with self.assertRaisesRegex(CorpusError, "does not support source_type TXT"):
                fetch_one(corpus, record, False)

    def test_a_board_post_is_still_fetched_by_its_attachment_link(self):
        post = "https://dsmhs.djsch.kr/boardCnts/view.do?boardSeq=1"
        page = b"<a href='/file?id=1'>source.pdf</a>"
        with tempfile.TemporaryDirectory() as temporary:
            corpus = self._corpus(temporary, _record(self.PDF, url=post))
            record = load_manifest(corpus)[0]; record.pop("_line")
            with mock.patch.object(corpus_tools, "get", side_effect=[(page, post), (self.PDF, "https://dsmhs.djsch.kr/file?id=1")]) as get:
                self.assertEqual(fetch_one(corpus, record, False), "GET  test-topic-2026")
            self.assertEqual([c.args[0] for c in get.call_args_list], [post, "https://dsmhs.djsch.kr/file?id=1"])

    def test_registered_corpora_route_the_same_way_as_before(self):
        # Regression: every pilot and school-v1 record except the schoolinfo ones keeps the
        # post-page route; a direct record is allow-listed and names its own file.
        for package in ("pilot-v0.1", "school-v1"):
            for record in load_manifest(ROOT / "evaluation/corpus" / package):
                direct = is_direct_file_url(record["source_url"])
                if "schoolinfo.go.kr" in record["source_url"]:
                    self.assertTrue(direct, record["document_id"])
                    self.assertEqual(record["source_attachment_name"], Path(record["local_path"]).name)
                else:
                    self.assertFalse(direct, record["document_id"])
                    self.assertIn("boardCnts/view.do", record["source_url"])


class CoPublishedTest(unittest.TestCase):
    """Spec §8.3: one post's body snapshot and attachments are co-published, not versions."""
    POST = "https://school.example/boardCnts/view.do?boardSeq=1"

    def package(self, *specs):
        """specs: (document_id, attachment name or None, published_at, supersedes, source_url)."""
        temporary = tempfile.TemporaryDirectory(); self.addCleanup(temporary.cleanup)
        corpus = Path(temporary.name); (corpus / "raw").mkdir()
        lines = []
        for index, (doc, name, published, previous, url) in enumerate(specs):
            payload = f"payload {index}".encode()
            (corpus / f"raw/{index}.bin").write_bytes(payload)
            lines.append(json.dumps({"document_id": doc, "topic_slug": "notice", "title": "T",
                                     "source_type": "TXT" if name is None else "PDF", "source_url": url,
                                     "source_attachment_name": name, "published_at": published,
                                     "target_academic_year": 2026, "local_path": f"raw/{index}.bin",
                                     "sha256": hashlib.sha256(payload).hexdigest(), "size_bytes": len(payload),
                                     "supersedes": previous}))
        (corpus / "manifest.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
        return validate(corpus)

    def test_a_body_and_several_attachments_of_one_post_validate_in_one_topic(self):
        self.assertEqual(self.package(("notice-body", None, "2026-12-01", None, self.POST),
                                      ("notice-form", "form.hwp", "2026-12-01", None, self.POST),
                                      ("notice-plan", "plan.pdf", "2026-12-01", None, self.POST)), [])

    def test_versions_of_one_source_are_not_exempt(self):
        for second in (("notice-body-2", None, "2026-12-01", None, self.POST),       # two body snapshots
                       ("notice-plan-2", "plan.pdf", "2026-12-01", None, self.POST)):  # one file name twice
            first = ("notice-body", None, "2026-12-01", None, self.POST) if second[1] is None else \
                    ("notice-plan", "plan.pdf", "2026-12-01", None, self.POST)
            errors = self.package(first, second)
            self.assertTrue(any("not temporally distinguishable" in e for e in errors), second)

    def test_versions_linked_by_supersedes_still_validate_next_to_co_published_files(self):
        self.assertEqual(self.package(("notice-body", None, "2026-12-01", None, self.POST),
                                      ("notice-body-r2", None, "2026-12-01", "notice-body", self.POST),
                                      ("notice-plan", "plan.pdf", "2026-12-01", None, self.POST)), [])

    def test_the_exemption_needs_the_same_post_and_a_known_date(self):
        other = "https://school.example/boardCnts/view.do?boardSeq=2"
        for specs in ((("notice-body", None, "2026-12-01", None, self.POST), ("notice-plan", "plan.pdf", "2026-12-01", None, other)),
                      (("notice-body", None, None, None, self.POST), ("notice-plan", "plan.pdf", None, None, self.POST))):
            self.assertTrue(any("not temporally distinguishable" in e for e in self.package(*specs)), specs)

    def test_co_published_is_symmetric_and_exact(self):
        body = {"source_url": self.POST, "source_attachment_name": None, "published_at": "2026-12-01"}
        file = {**body, "source_attachment_name": "plan.pdf"}
        self.assertTrue(corpus_tools.co_published(body, file) and corpus_tools.co_published(file, body))
        self.assertFalse(corpus_tools.co_published(body, {**file, "source_url": self.POST + "&s=dsmhs"}))
        self.assertFalse(corpus_tools.co_published(body, {**file, "published_at": "2026-12-02"}))
        self.assertFalse(corpus_tools.co_published(file, dict(file)))


class PostBodySnapshotTest(unittest.TestCase):
    """A post-body snapshot is not an attachment record: `source_attachment_name` is null (spec §4.1)."""

    TEXT = "공식 게시글 본문".encode("utf-8")
    POST = "https://dsmhs.djsch.kr/boardCnts/view.do?boardSeq=1"

    def _record(self, **changes):
        base = {"document_id": "test-topic-2026", "topic_slug": "test-topic", "title": "Test",
                "source_type": "TXT", "source_url": self.POST, "source_attachment_name": None,
                "published_at": "2026-01-01", "target_academic_year": 2026, "local_path": "raw/snapshot.txt",
                "sha256": hashlib.sha256(self.TEXT).hexdigest(), "size_bytes": len(self.TEXT), "supersedes": None}
        return {**base, **changes}

    def _corpus(self, temporary, record, *, present=True):
        corpus = Path(temporary); (corpus / "raw").mkdir()
        if present: (corpus / "raw/snapshot.txt").write_bytes(self.TEXT)
        (corpus / "manifest.jsonl").write_text(json.dumps(record, ensure_ascii=False) + "\n", encoding="utf-8")
        return corpus

    def test_null_is_valid_only_for_a_txt_snapshot(self):
        with tempfile.TemporaryDirectory() as temporary:
            self.assertEqual(validate(self._corpus(temporary, self._record())), [])
        for source_type in ("PDF", "HWP", "HWPX", "HTML"):
            with self.subTest(source_type), tempfile.TemporaryDirectory() as temporary:
                errors = validate(self._corpus(temporary, self._record(source_type=source_type)))
                self.assertEqual(errors, ["line 1: source_attachment_name may be null only for a TXT page-body snapshot (post or static page)"])

    def test_an_empty_or_non_string_name_is_still_invalid(self):
        for name in ("", 5, ["a.txt"]):
            with self.subTest(name), tempfile.TemporaryDirectory() as temporary:
                errors = validate(self._corpus(temporary, self._record(source_attachment_name=name)))
                self.assertEqual(errors, ["line 1: invalid source_attachment_name"])

    def test_the_field_stays_required(self):
        record = self._record(); del record["source_attachment_name"]
        with tempfile.TemporaryDirectory() as temporary:
            self.assertEqual(validate(self._corpus(temporary, record)),
                             ["line 1: missing fields: source_attachment_name"])

    def test_a_snapshot_is_never_fetched_and_its_local_copy_is_never_replaced(self):
        with tempfile.TemporaryDirectory() as temporary:
            corpus = self._corpus(temporary, self._record())
            record = load_manifest(corpus)[0]; record.pop("_line")
            with mock.patch.object(corpus_tools, "get", side_effect=AssertionError("must not download")):
                self.assertEqual(fetch_one(corpus, record, False), "OK   test-topic-2026")  # intact copy
                (corpus / "raw/snapshot.txt").write_bytes(b"damaged")
                for force in (False, True):
                    with self.subTest(force=force), self.assertRaisesRegex(CorpusError, "invalid existing file|no attachment to re-fetch"):
                        fetch_one(corpus, record, force)
                (corpus / "raw/snapshot.txt").unlink()
                with self.assertRaisesRegex(CorpusError, "no attachment to re-fetch"):
                    fetch_one(corpus, record, False)  # refused before any request
            self.assertFalse((corpus / "raw/snapshot.txt").exists())

    def test_a_direct_file_url_cannot_carry_a_null_name(self):
        record = self._record(source_type="PDF", source_url=DIRECT, local_path="raw/source.pdf")
        with mock.patch.object(corpus_tools, "get", side_effect=AssertionError("must not download")):
            with tempfile.TemporaryDirectory() as temporary:
                corpus = Path(temporary); (corpus / "raw").mkdir()
                with self.assertRaisesRegex(CorpusError, "no attachment to re-fetch"):
                    fetch_one(corpus, record, False)

    def test_only_a_txt_snapshot_is_null_in_the_registered_corpora(self):
        nulls = {}
        for package in ("pilot-v0.1", "school-v1"):
            for record in load_manifest(ROOT / "evaluation/corpus" / package):
                if record["source_attachment_name"] is None:
                    nulls[record["document_id"]] = record["source_type"]
                else:
                    self.assertIsInstance(record["source_attachment_name"], str)
                    self.assertTrue(record["source_attachment_name"])
        self.assertEqual(nulls, {"dormitory-life-2026": "TXT"})


if __name__ == "__main__": unittest.main()
