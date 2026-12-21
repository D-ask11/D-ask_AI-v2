"""M7 HTML post-body collection: parsing, normalization, SHA-256, versions, provenance, compliance.

Offline only: every request goes to a scripted `FakeServer`, and the fixtures are synthetic pages
with the live site's markup shape. The corpus-manifest check uses `scripts.corpus_tools.validate`;
the TXT parser / chunker check lives in `tests_app/test_dsmhs_posts_pipeline.py`.
"""

import fcntl, json, tempfile, unicodedata, unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from scripts import corpus_tools
from scripts import doc_crawler as dc
from scripts import dsmhs_board as db
from scripts import dsmhs_posts as dp
from tests.test_doc_crawler import PDF_V1, PDF_V2, FakeServer, ok
from tests.test_dsmhs_board import HOST, PERMISSION, SCHOOL_ROBOTS, MemoryAudit, page

KEY = "dsmhs-54793-9100004"
VIEW = db.view_url("54793", "9100004", "0201", school="dsmhs")
HWP = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1hwp-bytes"
file_url = lambda seq, s="dsmhs", m="0201": HOST + f"/boardCnts/fileDown.do?m={m}&s={s}&fileSeq={seq}"
link = lambda seq, name: f"<a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq={seq}'>{name}</a><br/>"


def body_page(body: str, *, title: str = "2026학년도 겨울방학 기숙사 운영 안내", date: str = "2026-11-20",
              attachments: str = "") -> bytes:
    box = f"<div class='fieldBox'><dl><dt>첨부파일</dt><dd>{attachments}</dd></dl></div>" if attachments else ""
    return (f"<article class='board-text'><ul class='infoBox'><li><strong>작성자</strong>김**</li>"
            f"<li><strong>작성일</strong>{date}</li><li><strong>조회수</strong>9</li></ul>"
            f"<h1 class='tit'><strong>제목</strong>{title}</h1><div class='viewBox'>{body}</div>{box}</article>").encode()


LONG_BODY = ("<p>2026학년도 겨울방학 기간 중 기숙사 운영 일정을 아래와 같이 안내드립니다.</p>"
             "<p>운영 기간은 12월 26일부터 1월 3일까지이며 신청은 담임교사에게 합니다.</p>")


def capture(body="본문 첫 줄\n본문 둘째 줄", title="제목", post="9100004", **kw):
    fields = dict(board_id="54793", menu="0201", post_id=post, title=title, body=body,
                  source_url=db.view_url("54793", post, "0201", school="dsmhs"), published_at="2026-11-20")
    fields.update(kw)
    return dp.Capture(**fields)


class ParseFailure(Exception):
    """Stands in for the application's DocumentParseError (a `code`, no text)."""
    def __init__(self, code):
        super().__init__(code); self.code = code


def fake_parse(texts=None):
    """parse(source_type, data, name): text by file bytes; an Exception value is raised."""
    texts = texts or {}
    def parse(source_type, data, name):
        result = texts.get(data, f"{name} 안내문 본문입니다. 일정과 대상, 신청 방법을 설명합니다.")
        if isinstance(result, Exception):
            raise result
        return result
    return parse


class Clock:
    def __init__(self):
        self.now = datetime(2026, 12, 9, 6, 0, tzinfo=timezone.utc)

    def __call__(self):
        self.now += timedelta(minutes=1)
        return self.now


class StoreCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(); self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        self.store = dp.PostStore(self.tmp / "store", clock=Clock())

    def post_json(self, key=KEY):
        return (self.store.post_dir(key) / "post.json").read_bytes()


# --------------------------------------------------------------------------- HTML parsing

class ParsingTest(unittest.TestCase):
    def test_title_and_body_are_extracted_without_chrome_author_or_view_count(self):
        d = db.parse_detail(page("view_body.html").decode(), VIEW)
        body = dp.normalize_text(d.body)
        self.assertEqual(dp.normalize_title(d.title), "2026학년도 겨울방학 기숙사 운영 안내")  # zero-width and double space gone
        self.assertEqual(d.published_at, "2026-11-20")
        self.assertTrue(body.startswith("학부모님께,\n2026학년도 겨울방학 기간 중"))
        for absent in ("김**", "조회수", "57", "작성자", "tracker", "color:red", "등록날짜", "만료날짜"):
            self.assertNotIn(absent, body)

    def test_paragraphs_line_breaks_and_table_rows_are_kept_as_lines(self):
        body = dp.normalize_text(db.parse_detail(page("view_body.html").decode(), VIEW).body).split("\n")
        self.assertIn("1. 운영 기간: 2026. 12. 26.(토) ~ 2027. 1. 3.(일)", body)  # <br/> inside nested divs
        self.assertIn("2. 신청 방법: 담임교사에게 신청서 제출", body)
        self.assertIn("구분 | 일시 | 비고", body)
        self.assertIn("입사 | 12. 26.(토) 14:00", body)  # <p>s inside one cell stay on the row's line
        self.assertIn("퇴사 | 1. 3.(일) 16:00 | 귀가 지도", body)
        self.assertIn("방학 중 외출은 사감 승인 후 가능합니다.", body)

    def test_an_empty_view_box_gives_an_empty_body(self):
        d = db.parse_detail(body_page("<p>&nbsp;</p><p> </p>").decode(), VIEW)
        self.assertEqual(dp.normalize_text(d.body), "")

    def test_an_unclosed_view_box_does_not_swallow_the_attachment_box(self):
        html = ("<article class='board-text'><h1 class='tit'><strong>제목</strong>T</h1><div class='viewBox'><p>본문"
                "<div class='fieldBox'><dl><dd><a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=a1'>안내.pdf</a>"
                "</dd></dl></div></article>")
        d = db.parse_detail(html, VIEW)
        self.assertEqual(dp.normalize_text(d.body), "본문")
        self.assertEqual([a.name for a in d.attachments], ["안내.pdf"])

    def test_a_truncated_page_keeps_the_text_it_has(self):
        d = db.parse_detail("<article class='board-text'><h1 class='tit'><strong>제목</strong>T</h1>"
                            "<div class='viewBox'><p>잘린 본문 끝", VIEW)
        self.assertEqual(dp.normalize_text(d.body), "잘린 본문 끝")

    def test_the_attachment_collector_still_sees_the_same_attachments(self):
        d = db.parse_detail(page("view.html").decode(), HOST + "/boardCnts/view.do?x=1")
        self.assertEqual([a.name for a in d.attachments], ["목록(확정).pdf", "서식.hwp", "포스터.png"])
        self.assertEqual(dp.normalize_text(d.body), "본문 안의 링크 placeholder body")

    def test_view_url_names_the_school_only_when_asked(self):
        self.assertTrue(VIEW.endswith("&m=0201&s=dsmhs"))
        self.assertNotIn("s=", db.view_url("54793", "9100004", "0201").split("&m=")[1])


# --------------------------------------------------------------------------- normalization and SHA-256

class HashTest(unittest.TestCase):
    def test_same_content_same_hash_and_normalization_variants_collapse(self):
        base = dp.content_sha256("제목", dp.normalize_text("가나다 라마\n바사"))
        for variant in ("가나다  라마\r\n바사", "가나다 라마\n\n\n바사  ", "​가나다 라마\r바사",
                        unicodedata.normalize("NFD", "가나다 라마\n바사"), "  가나다\t라마 \n 바사\n"):
            self.assertEqual(dp.content_sha256("제목", dp.normalize_text(variant)), base, repr(variant))
        self.assertEqual(dp.content_sha256(dp.normalize_title(" 제​목 "), dp.normalize_text("가나다 라마\n바사")), base)

    def test_body_or_title_change_changes_the_hash(self):
        base = dp.content_sha256("제목", "본문")
        self.assertNotEqual(dp.content_sha256("제목", "본문."), base)
        self.assertNotEqual(dp.content_sha256("제목2", "본문"), base)
        self.assertNotEqual(dp.content_sha256("제목", "본\n문"), dp.content_sha256("제목", "본 문"))  # lines are content
        self.assertNotEqual(dp.content_sha256("제목\n\n본문", ""), dp.content_sha256("제목", "본문"))

    def test_compatibility_characters_are_not_rewritten(self):
        self.assertEqual(dp.normalize_text("① 면적 ㎡"), "① 면적 ㎡")  # NFC, not NFKC

    def test_empty_table_cells_collapse(self):
        self.assertEqual(dp.normalize_text(" | a |  | b | "), "a | b")

    def test_collection_time_is_not_part_of_the_content_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = dp.PostStore(Path(tmp), clock=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)).save(capture())
            later = dp.PostStore(Path(tmp), clock=lambda: datetime(2027, 6, 1, tzinfo=timezone.utc)).save(capture())
            self.assertEqual((first.status, later.status, later.version), (dp.NEW, dp.UNCHANGED, 1))

    def test_file_hash_is_the_stored_bytes_and_differs_from_the_content_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = dp.PostStore(Path(tmp))
            store.save(capture())
            data, meta = store.read_version(KEY, 1)
            self.assertEqual(data, "본문 첫 줄\n본문 둘째 줄\n".encode())
            self.assertEqual(meta["file_sha256"], corpus_tools.hashlib.sha256(data).hexdigest())
            self.assertNotEqual(meta["file_sha256"], meta["content_sha256"])
            self.assertFalse(data.startswith(b"\xef\xbb\xbf"))


class PersonalDataTest(unittest.TestCase):
    def test_patterns_are_counted_and_never_returned(self):
        kinds = dp.pii_kinds("연락처 010-1234-5678, 01098765432", "메일 someone@example.com", "900101-1234567")
        self.assertEqual(kinds, {"mobile_phone": 2, "email": 1, "resident_registration_number": 1})
        self.assertNotIn("5678", json.dumps(kinds))

    def test_institution_numbers_and_dates_are_not_flagged(self):
        self.assertEqual(dp.pii_kinds("문의: 교무실 042-866-8822", "2026. 12. 26.(토) 14:00", "2026-11-20"), {})


class ReferenceOnlyTest(unittest.TestCase):
    def test_a_body_that_only_points_at_the_attachment_is_not_informative(self):
        title = "2026학년도 방과후학교 강좌 안내"
        for body in ("첨부파일을 참고하시기 바랍니다.", f"{title}\n붙임 파일 참조", "가정통신문을 첨부하오니 확인 바랍니다.\n감사합니다."):
            self.assertLess(dp.informative_chars(title, dp.normalize_text(body)), dp.MIN_INFORMATIVE_CHARS, body)

    def test_a_body_with_its_own_information_is_kept_even_with_a_reference_line(self):
        body = dp.normalize_text("수강료는 과목당 월 3만원이며 3월 15일까지 신청서를 제출합니다. 강의실은 본관 2층입니다.\n자세한 내용은 첨부파일을 참고하시기 바랍니다.")
        self.assertGreaterEqual(dp.informative_chars("방과후 안내", body), dp.MIN_INFORMATIVE_CHARS)


# --------------------------------------------------------------------------- versions

class VersionTest(StoreCase):
    def test_first_capture_is_v1_and_the_same_content_writes_nothing(self):
        self.assertEqual(self.store.save(capture()), dp.SaveResult(KEY, dp.NEW, 1))
        before = self.post_json()
        self.assertEqual(self.store.save(capture()).status, dp.UNCHANGED)
        self.assertEqual(self.post_json(), before)  # not even post.json is rewritten
        self.assertEqual(sorted(p.name for p in self.store.post_dir(KEY).iterdir()), ["post.json", "v1"])

    def test_a_change_makes_a_new_version_and_keeps_the_old_one(self):
        self.store.save(capture())
        v1 = self.store.read_version(KEY, 1)
        result = self.store.save(capture(body="본문 첫 줄\n바뀐 둘째 줄"))
        self.assertEqual((result.status, result.version), (dp.CHANGED, 2))
        self.assertEqual(self.store.read_version(KEY, 1), v1)
        post = self.store.load_post(KEY)
        self.assertEqual((post["latest_version"], [v["version"] for v in post["versions"]]), (2, [1, 2]))
        self.assertEqual(post["versions"][1]["previous_version"], 1)

    def test_a_title_change_alone_is_a_new_version(self):
        self.store.save(capture())
        self.assertEqual(self.store.save(capture(title="제목(수정)")).version, 2)

    def test_returning_to_old_content_is_recorded_as_a_new_version(self):
        self.store.save(capture())
        self.store.save(capture(body="다른 본문"))
        result = self.store.save(capture())
        self.assertEqual((result.status, result.version), (dp.CHANGED, 3))
        post = self.store.load_post(KEY)
        self.assertEqual(post["versions"][0]["content_sha256"], post["versions"][2]["content_sha256"])

    def test_collecting_new_versions_never_changes_the_approved_version(self):
        self.store.save(capture())
        self.store.approve(KEY, 1)
        self.store.save(capture(body="다른 본문"))
        post = self.store.load_post(KEY)
        self.assertEqual((post["latest_version"], post["approved_version"]), (2, 1))
        self.assertEqual([a["version"] for a in post["approvals"]], [1])

    def test_approve_requires_an_existing_verified_version(self):
        self.store.save(capture())
        with self.assertRaises(dp.StoreError):
            self.store.approve(KEY, 2)
        with self.assertRaises(dp.StoreError):
            self.store.approve("dsmhs-54793-1", 1)
        (self.store.post_dir(KEY) / "v1" / "content.txt").write_bytes("변조\n".encode())
        with self.assertRaises(dp.StoreError):
            self.store.approve(KEY, 1)
        self.assertIsNone(self.store.load_post(KEY)["approved_version"])

    def test_a_failure_while_writing_the_version_leaves_everything_as_it_was(self):
        self.store.save(capture()); self.store.approve(KEY, 1)
        before = self.post_json()
        real = dp._write_synced
        def fail_on_metadata(path, data):
            if path.name == "metadata.json":
                raise OSError("disk full")
            real(path, data)
        with mock.patch.object(dp, "_write_synced", fail_on_metadata), self.assertRaises(OSError):
            self.store.save(capture(body="다른 본문"))
        self.assertEqual(self.post_json(), before)
        self.assertEqual(sorted(p.name for p in self.store.post_dir(KEY).iterdir()), ["post.json", "v1"])  # no tmp, no v2
        self.assertEqual(self.store.save(capture(body="다른 본문")).version, 2)  # and the next run just works

    def test_a_failed_commit_leaves_an_orphan_that_is_adopted_only_for_the_same_content(self):
        self.store.save(capture()); self.store.approve(KEY, 1)
        before = self.post_json()
        real = self.store.crawl._atomic_write
        def fail_on_post_json(target, data):
            if target.name == "post.json":
                raise OSError("disk full")
            real(target, data)
        with mock.patch.object(self.store.crawl, "_atomic_write", fail_on_post_json), self.assertRaises(OSError):
            self.store.save(capture(body="다른 본문"))
        self.assertEqual(self.post_json(), before)                          # v1 and the approval untouched
        self.assertTrue((self.store.post_dir(KEY) / "v2").is_dir())          # the orphan
        with self.assertRaises(dp.StoreError) as caught:                     # other content: a clear failure
            self.store.save(capture(body="또 다른 본문"))
        self.assertIn("interrupted save with other content", str(caught.exception))
        self.assertEqual(self.post_json(), before)
        result = self.store.save(capture(body="다른 본문"))                  # same content: verified and adopted
        self.assertEqual((result.status, result.version, result.recovered), (dp.CHANGED, 2, True))
        post = self.store.load_post(KEY)
        self.assertEqual((post["latest_version"], post["approved_version"]), (2, 1))
        self.store.read_version(KEY, 2)

    def test_an_orphan_that_does_not_verify_or_skips_a_number_is_a_clear_failure(self):
        self.store.save(capture())
        (self.store.post_dir(KEY) / "v2").mkdir()
        with self.assertRaises(dp.StoreError):
            self.store.save(capture(body="다른 본문"))
        (self.store.post_dir(KEY) / "v2").rmdir()
        (self.store.post_dir(KEY) / "v5").mkdir()
        with self.assertRaises(dp.StoreError) as caught:
            self.store.save(capture(body="다른 본문"))
        self.assertIn("[5]", str(caught.exception))
        self.assertEqual(self.store.load_post(KEY)["latest_version"], 1)

    def test_an_interrupted_first_save_is_recovered(self):
        real = self.store.crawl._atomic_write
        with mock.patch.object(self.store.crawl, "_atomic_write", side_effect=OSError("disk full")), self.assertRaises(OSError):
            self.store.save(capture())
        self.assertIsNone(self.store.load_post(KEY))
        self.assertEqual(self.store.save(capture()), dp.SaveResult(KEY, dp.NEW, 1, recovered=True))
        del real

    def test_stale_temporary_directories_are_removed(self):
        self.store.save(capture())
        (self.store.post_dir(KEY) / ".tmp-v2-1").mkdir()
        self.store.save(capture(body="다른 본문"))
        self.assertFalse(any(p.name.startswith(".tmp-") for p in self.store.post_dir(KEY).iterdir()))

    def test_a_second_writer_is_refused_instead_of_racing_for_a_version_number(self):
        self.store.save(capture())
        with (self.store.root / ".lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            with self.assertRaises(dp.StoreError):
                self.store.save(capture(body="다른 본문"))
        self.assertEqual(self.store.load_post(KEY)["latest_version"], 1)

    def test_a_corrupt_post_json_is_not_overwritten(self):
        self.store.save(capture())
        (self.store.post_dir(KEY) / "post.json").write_text("{broken")
        with self.assertRaises(dp.StoreError):
            self.store.save(capture(body="다른 본문"))
        self.assertEqual((self.store.post_dir(KEY) / "post.json").read_text(), "{broken")

    def test_an_empty_body_or_a_malformed_date_is_refused(self):
        with self.assertRaises(ValueError):
            self.store.save(capture(body=""))
        with self.assertRaises(ValueError):
            self.store.save(capture(published_at="2026-02-30"))
        self.assertEqual(self.store.keys(), [])


# --------------------------------------------------------------------------- provenance and export

class SourceTest(StoreCase):
    def test_metadata_keeps_the_source_and_separates_publication_from_collection(self):
        self.store.save(capture(attachment_names=("안내.hwp",)))
        _, meta = self.store.read_version(KEY, 1)
        self.assertEqual(meta["source_url"], HOST + "/boardCnts/view.do?action=view&boardID=54793&boardSeq=9100004&lev=0&m=0201&s=dsmhs")
        self.assertEqual((meta["board_id"], meta["post_id"], meta["menu"], meta["school"]), ("54793", "9100004", "0201", "dsmhs"))
        self.assertEqual((meta["published_at"], meta["source_type"], meta["title"]), ("2026-11-20", "TXT", "제목"))
        self.assertRegex(meta["collected_at"], r"^2026-12-09T06:\d\d:00\+00:00$")
        self.assertEqual((meta["has_attachments"], meta["attachment_names"], meta["attachments_in_snapshot"]),
                         (True, ["안내.hwp"], False))

    def test_a_missing_publication_date_stays_null(self):
        self.store.save(capture(published_at=None))
        self.assertIsNone(self.store.read_version(KEY, 1)[1]["published_at"])

    def test_the_post_key_is_stable_across_versions_and_is_not_a_manifest_id(self):
        self.store.save(capture()); self.store.save(capture(body="다른 본문"))
        metas = [self.store.read_version(KEY, n)[1] for n in (1, 2)]
        self.assertEqual({m["post_key"] for m in metas}, {KEY})
        self.assertEqual(dp.post_key("54793", "9100004"), KEY)
        with self.assertRaises(ValueError):
            dp.post_key("54793", "../x")

    def test_export_emits_only_the_approved_version_as_a_proposal(self):
        self.store.save(capture()); self.store.approve(KEY, 1)
        self.store.save(capture(body="다른 본문"))  # latest v2 is not approved
        result = self.store.export(self.tmp / "out")
        [proposal] = result["proposals"]
        record = proposal["manifest_record"]
        self.assertEqual((record["local_path"], proposal["provenance"]["version"]), (f"raw/dsmhs/{KEY}-v1.txt", 1))
        self.assertEqual((self.tmp / "out" / record["local_path"]).read_bytes(), self.store.read_version(KEY, 1)[0])
        self.assertEqual((record["source_type"], record["source_attachment_name"]), ("TXT", None))
        for decided_by_a_person in ("document_id", "topic_slug", "target_academic_year", "supersedes"):
            self.assertNotIn(decided_by_a_person, record)
        lines = (self.tmp / "out" / "proposals.jsonl").read_text().splitlines()
        self.assertEqual([json.loads(line) for line in lines], [proposal])

    def test_unapproved_posts_are_not_exported(self):
        self.store.save(capture())
        self.assertEqual(self.store.export(self.tmp / "out")["proposals"], [])

    def test_the_body_of_a_post_with_attachments_is_exported_as_a_body_snapshot(self):
        self.store.save(capture(attachment_names=("안내.hwp",))); self.store.approve(KEY, 1)
        result = self.store.export(self.tmp / "out")
        [proposal] = result["proposals"]
        self.assertEqual((proposal["manifest_record"]["source_attachment_name"], proposal["provenance"]["has_attachments"],
                          proposal["provenance"]["attachments_in_snapshot"], result["held"]), (None, True, False, []))
        with mock.patch.object(dp, "EXPORT_POSTS_WITH_ATTACHMENTS", False):  # the switch still turns it off
            result = self.store.export(self.tmp / "out2")
            self.assertEqual(([p for p in result["proposals"]], [h["reason"] for h in result["held"]]),
                             ([], [dp.HELD_ATTACHMENT_POST]))

    def test_export_refuses_to_write_into_a_corpus_package(self):
        (self.tmp / "pkg").mkdir(); (self.tmp / "pkg" / "manifest.jsonl").write_text("")
        with self.assertRaises(dp.StoreError):
            self.store.export(self.tmp / "pkg")

    def test_a_filled_proposal_passes_the_corpus_manifest_validator(self):
        self.store.save(capture()); self.store.approve(KEY, 1)
        self.store.export(self.tmp / "out")
        [proposal] = [json.loads(l) for l in (self.tmp / "out" / "proposals.jsonl").read_text().splitlines()]
        package = self.tmp / "pkg"
        (package / "raw").mkdir(parents=True)
        (package / "raw" / "dsmhs").mkdir()
        local = proposal["manifest_record"]["local_path"]
        (package / local).write_bytes((self.tmp / "out" / local).read_bytes())
        record = {**proposal["manifest_record"], "document_id": "dormitory-life-2026-winter",
                  "topic_slug": "dormitory-life", "target_academic_year": 2026, "supersedes": None}
        (package / "manifest.jsonl").write_text(json.dumps(record, ensure_ascii=False) + "\n")
        self.assertEqual(corpus_tools.validate(package), [])
        unfilled = proposal["manifest_record"]  # as exported: it cannot pass by accident
        (package / "manifest.jsonl").write_text(json.dumps(unfilled, ensure_ascii=False) + "\n")
        self.assertTrue(any("missing fields" in e for e in corpus_tools.validate(package)))

    def test_a_new_approved_version_becomes_a_superseding_record_and_both_validate(self):
        self.store.save(capture()); self.store.approve(KEY, 1)
        self.store.export(self.tmp / "out1")
        self.store.save(capture(body="본문 첫 줄\n바뀐 둘째 줄")); self.store.approve(KEY, 2)
        self.store.export(self.tmp / "out2")
        package = self.tmp / "pkg"; (package / "raw" / "dsmhs").mkdir(parents=True)
        lines = []
        for out, doc, previous in (("out1", "dormitory-life-2026-winter", None), ("out2", "dormitory-life-2026-winter-r2", "dormitory-life-2026-winter")):
            [p] = [json.loads(l) for l in (self.tmp / out / "proposals.jsonl").read_text().splitlines()]
            local = p["manifest_record"]["local_path"]
            (package / local).write_bytes((self.tmp / out / local).read_bytes())
            lines.append(json.dumps({**p["manifest_record"], "document_id": doc, "topic_slug": "dormitory-life",
                                     "target_academic_year": 2026, "supersedes": previous}, ensure_ascii=False))
            self.assertEqual(p["provenance"]["earlier_approved_versions"], [] if previous is None else [1])
        (package / "manifest.jsonl").write_text("\n".join(lines) + "\n")
        self.assertEqual(corpus_tools.validate(package), [])  # same published_at: told apart by supersedes (M7)


# --------------------------------------------------------------------------- collection

class CollectTest(StoreCase):
    def routes(self, **views):
        view = lambda pid: db.view_url("54793", pid, "0201", school="dsmhs")
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], db.list_url("54793", "0201"): [ok(page("list_body.html"))],
                  view("9100004"): [ok(page("view_body.html"))], view("9100001"): [ok(page("view.html"))],
                  file_url("aaa111"): [ok(PDF_V1)], file_url("bbb222"): [ok(HWP)]}
        routes.update({view(pid): [ok(body)] for pid, body in views.items()})
        return routes

    def collect(self, routes, permission=PERMISSION, board="54793", max_posts=10):
        server = FakeServer(routes)
        fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                             permission=permission, audit=MemoryAudit() if permission else None)
        return {o.post_key: o for o in dp.collect_posts(self.store, fetcher, board_id=board, max_posts=max_posts)}, server

    def test_a_board_walk_stores_bodies_and_records_every_skip(self):
        outcomes, server = self.collect(self.routes())
        self.assertEqual({k: o.status for k, o in outcomes.items()}, {
            KEY: dp.NEW,
            "dsmhs-54793-9100003": dp.SKIPPED_TITLE,         # "명단": not even requested
            "dsmhs-99999-9100002": dp.SOURCE_MISMATCH,       # another board in this list: not requested
            "dsmhs-54793-9100001": dp.REFERENCE_ONLY})
        self.assertNotIn(db.view_url("54793", "9100003", "0201", school="dsmhs"), server.calls)
        self.assertFalse(any("99999" in url for url in server.calls))
        # 9100001's body only points at its files: no body version, but its PDF/HWP are collected (not the PNG)
        self.assertEqual([url for url in server.calls if "fileDown" in url], [file_url("aaa111"), file_url("bbb222")])
        self.assertEqual([a["result"] for a in outcomes["dsmhs-54793-9100001"].attachments],
                         [dc.UNSUPPORTED_TYPE, dp.NEW, dp.NEW])
        self.assertEqual(self.store.keys(), ["dsmhs-54793-9100001", KEY])
        self.assertIsNone(self.store.load_post("dsmhs-54793-9100001"))
        again, _ = self.collect(self.routes())
        self.assertEqual(again[KEY].status, dp.UNCHANGED)

    def test_a_changed_page_becomes_version_two(self):
        self.collect(self.routes())
        changed = page("view_body.html").replace("16:00".encode(), "17:00".encode())
        outcomes, _ = self.collect(self.routes(**{"9100004": changed}))
        self.assertEqual((outcomes[KEY].status, outcomes[KEY].version), (dp.CHANGED, 2))

    def test_an_empty_body_is_not_stored(self):
        outcomes, _ = self.collect(self.routes(**{"9100004": body_page("<p>&nbsp;</p>")}))
        self.assertEqual(outcomes[KEY].status, dp.EMPTY_BODY)
        self.assertNotIn(KEY, self.store.keys())  # no body, and no attachments to keep

    def test_personal_data_is_screened_before_anything_is_written_and_never_echoed(self):
        secret_phone, secret_mail = "010-1234-5678", "someone@example.com"
        html = body_page(LONG_BODY + f"<p>담당자 연락처 {secret_phone}, {secret_mail}</p>", title="수상 축하 안내")
        outcomes, _ = self.collect(self.routes(**{"9100004": html}))
        self.assertEqual(outcomes[KEY].status, dp.PII_REVIEW)
        self.assertNotIn(KEY, self.store.keys())
        self.assertFalse(self.store.post_dir(KEY).exists())
        reviews = (self.store.root / "reviews.jsonl").read_text()
        self.assertEqual(json.loads(reviews)["pattern_counts"], {"email": 1, "mobile_phone": 1})
        everything = "".join(p.read_text(errors="replace") for p in self.store.root.rglob("*") if p.is_file())
        everything += repr(list(outcomes.values()))
        for leaked in (secret_phone, secret_mail, "수상 축하 안내", "담당자"):
            self.assertNotIn(leaked, everything)

    def test_attachment_names_are_screened_too(self):
        html = body_page(LONG_BODY, attachments="<a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=a1'>문의 someone@example.com.hwp</a>")
        outcomes, _ = self.collect(self.routes(**{"9100004": html}))
        self.assertEqual(outcomes[KEY].status, dp.PII_REVIEW)

    def test_a_post_with_body_and_attachments_stores_each_independently(self):
        html = body_page(LONG_BODY, attachments=link("a1", "안내문.hwp"))
        routes = self.routes(**{"9100004": html}); routes[file_url("a1")] = [ok(HWP)]
        outcomes, server = self.collect(routes)
        self.assertEqual((outcomes[KEY].status, [a["result"] for a in outcomes[KEY].attachments]), (dp.NEW, [dp.NEW]))
        meta = self.store.read_version(KEY, 1)[1]
        self.assertEqual((meta["has_attachments"], meta["attachment_names"], meta["attachments_in_snapshot"]),
                         (True, ["안내문.hwp"], False))
        self.assertNotIn(HWP, self.store.read_version(KEY, 1)[0])  # the snapshot never holds file content
        self.assertIn(file_url("a1"), server.calls)

    def test_attachment_links_naming_another_site_or_menu_are_foreign(self):
        for link in ("/boardCnts/fileDown.do?m=0201&s=otherhs&fileSeq=a1", "/boardCnts/fileDown.do?m=0999&s=dsmhs&fileSeq=a1"):
            html = body_page(LONG_BODY, attachments=f"<a href='{link}'>안내.pdf</a>")
            outcomes, server = self.collect(self.routes(**{"9100004": html}))
            self.assertEqual(outcomes[KEY].status, dp.SOURCE_MISMATCH, link)
            self.assertEqual(outcomes[KEY].attachments, [])
            self.assertNotIn(HOST + link, server.calls)  # the foreign file is never requested
        self.assertNotIn(KEY, self.store.keys())

    def test_list_and_detail_dates_must_agree(self):
        outcomes, _ = self.collect(self.routes(**{"9100004": page("view_body.html").replace(b"2026-11-20", b"2026-11-21")}))
        self.assertEqual(outcomes[KEY].status, dp.DATE_MISMATCH)

    def test_a_login_page_is_recorded_not_bypassed(self):
        outcomes, _ = self.collect(self.routes(**{"9100004": page("login.html")}))
        self.assertEqual(outcomes[KEY].status, dp.DETAIL_UNPARSEABLE)

    def test_denied_or_unlisted_boards_are_refused_before_any_request(self):
        for board in ("54813", "54806", "136555"):
            server = FakeServer({})
            fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None)
            with self.assertRaises(ValueError):
                dp.collect_posts(self.store, fetcher, board_id=board, max_posts=1)
            self.assertEqual(server.calls, [], board)

    def test_without_a_usable_permission_robots_blocks_every_board_request(self):
        outcomes, server = self.collect(self.routes(), permission=None)
        self.assertEqual((outcomes, server.calls), ({}, [HOST + "/robots.txt"]))
        refused = dc.Permission(**{**vars(PERMISSION), "verified": False})
        outcomes, server = self.collect(self.routes(), permission=refused)
        self.assertEqual((outcomes, server.calls), ({}, [HOST + "/robots.txt"]))
        self.assertEqual(self.store.keys(), [])

    def test_the_permission_board_list_still_applies(self):
        only_54793 = dc.Permission(**{**vars(PERMISSION), "board_ids": ("54793",)})
        routes = self.routes()
        routes[db.list_url("54794", "0202")] = [ok(page("list_body.html"))]
        outcomes, server = self.collect(routes, permission=only_54793, board="54794")
        self.assertEqual((outcomes, server.calls), ({}, [HOST + "/robots.txt"]))

    def test_every_board_request_is_audited_before_it_is_sent(self):
        audit = MemoryAudit()
        server = FakeServer(self.routes())
        fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                             permission=PERMISSION, audit=audit)
        dp.collect_posts(self.store, fetcher, board_id="54793", max_posts=10)
        requested = {e["url"] for e in audit.events if e["event"] == "robots_override_request"}
        self.assertEqual(requested, {u for u in server.calls if "/boardCnts/" in u})


class AttachmentCase(StoreCase):
    """Helpers: one post on a fake site, its attachments.json row and CrawlStore entry."""

    def run_post(self, body="", files=None, attachments=None, permission=PERMISSION, post="9100004"):
        files = {"a1": PDF_V1} if files is None else files
        attachments = attachments if attachments is not None else link("a1", "안내.pdf")
        view = db.view_url("54793", post, "0201", school="dsmhs")
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)],
                  db.list_url("54793", "0201"): [ok(page("list_body.html").replace(b"9100004", post.encode()))],
                  view: [ok(body_page(body, attachments=attachments))]}
        routes.update({file_url(seq): [item if isinstance(item, dc.Response) else ok(item)] for seq, item in files.items()})
        server = FakeServer(routes)
        fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                             permission=permission, audit=MemoryAudit() if permission else None)
        outcomes = dp.collect_posts(self.store, fetcher, board_id="54793", max_posts=1)
        return outcomes[0], server

    def row(self, name="안내.pdf", key=KEY):
        return self.store.load_attachments(key)["attachments"][name]

    def entry(self, name="안내.pdf", post="9100004"):
        return self.store.crawl.load()["entries"][f"{post}/{name}"]

    def blobs(self):
        return sorted(p.name for p in (self.store.root / "blobs").rglob("*") if p.is_file())

class AttachmentTest(AttachmentCase):
    """Attachments go through the existing CrawlStore; attachments.json links and reviews them."""

    def test_links_are_extracted_from_the_attachment_box_only(self):
        html = body_page(LONG_BODY + "<p><a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=inbody'>본문 링크.pdf</a></p>",
                         attachments=link("a1", "안내.pdf") + "<a class='previewConvert' href='/boardFile/preview.do?previewKey=a1'>미리보기</a>"
                         + link("a2", "포스터.png"))
        d = db.parse_detail(html.decode(), VIEW)
        self.assertEqual([(a.name, a.url) for a in d.attachments], [("안내.pdf", file_url("a1")), ("포스터.png", file_url("a2"))])

    def test_a_post_without_body_keeps_its_attachments(self):
        outcome, _ = self.run_post(body="")
        self.assertEqual((outcome.status, [a["result"] for a in outcome.attachments]), (dp.EMPTY_BODY, [dp.NEW]))
        self.assertIsNone(self.store.load_post(KEY))  # no body version
        self.assertEqual(self.row()["download_status"], dp.NEW)
        self.assertEqual(self.store.crawl.root.joinpath(self.entry()["local_path"]).read_bytes(), PDF_V1)

    def test_a_reference_only_body_is_not_indexed_but_its_attachments_are_collected(self):
        outcome, _ = self.run_post(body="<p>첨부파일을 참고하시기 바랍니다.</p>")
        self.assertEqual((outcome.status, [a["result"] for a in outcome.attachments]), (dp.REFERENCE_ONLY, [dp.NEW]))
        self.assertIsNone(self.store.load_post(KEY))

    def test_unsupported_and_excluded_names_are_recorded_without_a_request(self):
        outcome, server = self.run_post(body=LONG_BODY, attachments=link("a1", "안내.pdf") + link("a2", "포스터.png")
                                        + link("a3", "합격자 발표.pdf"), files={"a1": PDF_V1})
        self.assertEqual({a["attachment"]: a["result"] for a in outcome.attachments},
                         {"안내.pdf": dp.NEW, "포스터.png": dc.UNSUPPORTED_TYPE, "합격자 발표.pdf": db.EXCLUDED_TOPIC})
        self.assertEqual([u for u in server.calls if "fileDown" in u], [file_url("a1")])
        self.assertEqual(self.row("포스터.png")["review_status"], "NOT_COLLECTED")

    def test_the_same_file_is_stored_once_and_a_recollection_adds_nothing(self):
        self.run_post(body=LONG_BODY)
        self.run_post(body=LONG_BODY, post="9100005")  # another post publishing the same bytes
        self.assertEqual(len(self.blobs()), 1)
        outcome, _ = self.run_post(body=LONG_BODY)
        self.assertEqual(outcome.attachments[0]["result"], dp.UNCHANGED)
        self.assertEqual((len(self.blobs()), len(self.entry()["history"])), (1, 1))

    def test_a_changed_file_is_a_new_file_version_and_the_old_bytes_stay(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        outcome, _ = self.run_post(body=LONG_BODY, files={"a1": PDF_V2})
        self.assertEqual(outcome.attachments[0]["result"], dp.CHANGED)
        entry = self.entry()
        self.assertEqual([h["sha256"] for h in entry["history"]],
                         [corpus_tools.hashlib.sha256(PDF_V1).hexdigest(), corpus_tools.hashlib.sha256(PDF_V2).hexdigest()])
        self.assertEqual(len(self.blobs()), 2)
        row = self.row()
        self.assertEqual((row["approved_version"], row["review_status"]), (1, "CHANGED_SINCE_APPROVAL"))
        self.assertEqual(self.store.attachment_blob(KEY, "안내.pdf", 1)[0], PDF_V1)

    def test_body_and_attachment_versions_move_independently(self):
        self.run_post(body=LONG_BODY)
        outcome, _ = self.run_post(body=LONG_BODY + "<p>장소는 본관 2층 시청각실로 변경되었습니다. 참고하여 주시기 바랍니다.</p>")
        self.assertEqual((outcome.status, outcome.version, outcome.attachments[0]["result"]), (dp.CHANGED, 2, dp.UNCHANGED))
        outcome, _ = self.run_post(body=LONG_BODY + "<p>장소는 본관 2층 시청각실로 변경되었습니다. 참고하여 주시기 바랍니다.</p>",
                                   files={"a1": PDF_V2})
        self.assertEqual((outcome.status, outcome.attachments[0]["result"]), (dp.UNCHANGED, dp.CHANGED))
        self.assertEqual((self.store.load_post(KEY)["latest_version"], len(self.entry()["history"])), (2, 2))

    def test_post_and_attachment_provenance_link_up(self):
        self.run_post(body=LONG_BODY)
        doc = self.store.load_attachments(KEY)
        self.assertEqual((doc["post_key"], doc["board_id"], doc["post_id"], doc["source_url"], doc["published_at"]),
                         (KEY, "54793", "9100004", VIEW, "2026-11-20"))
        row = self.row()
        self.assertEqual((row["attachment_url"], row["crawl_key"], row["declared_type"]), (file_url("a1"), "9100004/안내.pdf", "PDF"))
        entry = self.entry()
        self.assertEqual((entry["source_url"], entry["attachment_url"], entry["source_type"]), (VIEW, file_url("a1"), "PDF"))
        self.store.approve(KEY, 1); self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        attachment, body = sorted(self.store.export(self.tmp / "out")["proposals"], key=lambda p: p["provenance"]["kind"])
        self.assertEqual((attachment["provenance"]["kind"], body["provenance"]["kind"]), ("attachment", "html_body"))
        self.assertEqual(attachment["provenance"]["post_key"], body["provenance"]["post_key"])
        record = attachment["manifest_record"]
        self.assertEqual((record["source_type"], record["source_url"], record["source_attachment_name"], record["local_path"]),
                         ("PDF", VIEW, "안내.pdf", f"raw/dsmhs/{KEY}/안내.pdf"))
        self.assertEqual((self.tmp / "out" / record["local_path"]).read_bytes(), PDF_V1)
        self.assertIn("title", attachment["needs_human"])

    def test_a_wrong_file_type_is_not_stored(self):
        outcome, _ = self.run_post(body=LONG_BODY, files={"a1": page("login.html")})
        self.assertEqual(outcome.attachments[0]["result"], dc.TYPE_MISMATCH)
        self.assertEqual((self.row()["review_status"], self.blobs()), ("NOT_COLLECTED", []))
        with self.assertRaises(dp.StoreError):
            self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")

    def test_a_tampered_blob_is_refused_at_approval_and_export(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        (self.store.crawl.root / self.entry()["local_path"]).write_bytes(b"%PDF-1.4 tampered")
        with self.assertRaises(dp.StoreError):
            self.store.export(self.tmp / "out")
        with self.assertRaises(dp.StoreError):
            self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")

    def test_a_failed_download_keeps_the_stored_file_and_its_approval(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        state_before = (self.store.root / "state.json").read_bytes()
        outcome, _ = self.run_post(body=LONG_BODY, files={"a1": dc.Response(503, {}, b"")})
        self.assertEqual(outcome.attachments[0]["result"], dc.HTTP_ERROR)
        self.assertEqual((self.store.root / "state.json").read_bytes(), state_before)
        row = self.row()
        self.assertEqual((row["download_status"], row["approved_version"], row["review_status"]), (dc.HTTP_ERROR, 1, "APPROVED"))
        [proposal] = self.store.export(self.tmp / "out")["proposals"]
        self.assertEqual((self.tmp / "out" / proposal["manifest_record"]["local_path"]).read_bytes(), PDF_V1)

    def test_excluded_posts_never_request_their_attachments(self):
        outcome, server = self.run_post(body=LONG_BODY + "<p>담당 010-1234-5678</p>")
        self.assertEqual((outcome.status, outcome.attachments), (dp.PII_REVIEW, []))
        self.assertFalse(any("fileDown" in u for u in server.calls))
        self.assertNotIn(KEY, self.store.keys())

    def test_without_a_usable_permission_no_file_is_requested(self):
        refused = dc.Permission(**{**vars(PERMISSION), "verified": False})
        outcomes = []
        for permission in (None, refused):
            server = FakeServer({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)]})
            fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                                 permission=permission, audit=MemoryAudit() if permission else None)
            outcomes.append(dp.collect_posts(self.store, fetcher, board_id="54793", max_posts=1))
            self.assertEqual(server.calls, [HOST + "/robots.txt"])
        self.assertEqual(outcomes, [[], []])

    def test_file_requests_are_audited_like_every_board_request(self):
        audit = MemoryAudit()
        server = FakeServer({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], db.list_url("54793", "0201"): [ok(page("list_body.html"))],
                             VIEW: [ok(body_page(LONG_BODY, attachments=link("a1", "안내.pdf")))], file_url("a1"): [ok(PDF_V1)]})
        fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None, permission=PERMISSION, audit=audit)
        dp.collect_posts(self.store, fetcher, board_id="54793", max_posts=1)
        self.assertIn(file_url("a1"), {e["url"] for e in audit.events if e["event"] == "robots_override_request"})

    def test_body_and_attachment_records_of_one_post_validate_in_one_topic(self):
        """Same post → same published_at and year, but co-published (spec §8.3): valid in one topic."""
        self.run_post(body=LONG_BODY)
        self.store.approve(KEY, 1); self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        self.store.export(self.tmp / "out")
        proposals = [json.loads(l) for l in (self.tmp / "out" / "proposals.jsonl").read_text().splitlines()]
        def package(topics):
            pkg = self.tmp / f"pkg-{'-'.join(topics)}"
            lines = []
            for index, (proposal, topic) in enumerate(zip(sorted(proposals, key=lambda p: p["provenance"]["kind"]), topics)):
                local = proposal["manifest_record"]["local_path"]
                (pkg / local).parent.mkdir(parents=True, exist_ok=True)
                (pkg / local).write_bytes((self.tmp / "out" / local).read_bytes())
                lines.append(json.dumps({**proposal["manifest_record"], "document_id": f"{topic}-2026-winter-{index}",
                                         "topic_slug": topic, "target_academic_year": 2026, "supersedes": None}, ensure_ascii=False))
            (pkg / "manifest.jsonl").write_text("\n".join(lines) + "\n")
            return corpus_tools.validate(pkg)
        self.assertEqual(package(["dormitory-notice", "dormitory-life"]), [])
        self.assertEqual(package(["dormitory-life", "dormitory-life"]), [])


class ReviewTest(AttachmentCase):
    """`review`: parse each attachment version, screen the text, gate approval and export by file SHA-256."""

    def scan(self, name="안내.pdf"):
        return self.row(name)["scans"][self.entry(name)["sha256"]]

    def test_an_unreviewed_version_cannot_be_approved(self):
        self.run_post(body=LONG_BODY)
        self.assertEqual(self.store._file_facts(self.row(), self.store.crawl.load()["entries"])["scan_status"], dp.UNSCANNED)
        with self.assertRaisesRegex(dp.StoreError, "run `review` first"):
            self.store.approve_attachment(KEY, "안내.pdf")

    def test_a_clear_scan_keeps_counts_only_and_allows_a_persons_approval(self):
        self.run_post(body=LONG_BODY)
        [result] = self.store.review_attachments(fake_parse({PDF_V1: "학사일정 본문 비밀문구"}))
        self.assertEqual((result["result"], self.scan()["text_chars"]), (dp.SCAN_CLEAR, len("학사일정 본문 비밀문구")))
        self.assertEqual(self.store.approve_attachment(KEY, "안내.pdf")["approvals"][-1]["review"], dp.SCAN_CLEAR)
        stored = "".join(p.read_text(errors="replace") for p in self.store.root.rglob("*.json*"))
        self.assertNotIn("비밀문구", stored)  # the parsed text is never kept

    def test_personal_data_blocks_approval_until_a_person_records_a_reason(self):
        self.run_post(body=LONG_BODY)
        text = "문의 someone@example.com 010-1234-5678"
        self.store.review_attachments(fake_parse({PDF_V1: text}))
        self.assertEqual((self.scan()["result"], self.scan()["pattern_counts"]),
                         (dp.SCAN_PII, {"email": 1, "mobile_phone": 1}))
        with self.assertRaisesRegex(dp.StoreError, "manual-review-note"):
            self.store.approve_attachment(KEY, "안내.pdf")
        with self.assertRaises(dp.StoreError):
            self.store.approve_attachment(KEY, "안내.pdf", manual_note="   ")
        row = self.store.approve_attachment(KEY, "안내.pdf", manual_note="학교 대표 연락처로 확인")
        self.assertEqual(self.scan()["manual_review"]["note"], "학교 대표 연락처로 확인")
        self.assertEqual(row["approved_version"], 1)
        everything = "".join(p.read_text(errors="replace") for p in self.store.root.rglob("*") if p.is_file() and p.suffix != ".pdf")
        for leaked in ("someone@example.com", "010-1234-5678"):
            self.assertNotIn(leaked, everything)
        review_line = json.loads((self.store.root / "reviews.jsonl").read_text().splitlines()[-1])
        self.assertEqual((review_line["attachment"], review_line["sha256"], review_line["reason"]),
                         ("안내.pdf", self.entry()["sha256"], "ATTACHMENT_PII_PATTERN_FOUND"))

    def test_text_that_cannot_be_extracted_is_never_approvable(self):
        for failure, verdict in ((ParseFailure("EMPTY_OUTPUT"), dp.SCAN_NO_TEXT),
                                 (ParseFailure("PARSER_EXECUTION_FAILED"), dp.SCAN_FAILED), ("  \n ", dp.SCAN_NO_TEXT)):
            self.run_post(body=LONG_BODY)
            self.store.review_attachments(fake_parse({PDF_V1: failure}), force=True)
            self.assertEqual(self.scan()["result"], verdict)
            with self.assertRaisesRegex(dp.StoreError, "cannot be extracted"):
                self.store.approve_attachment(KEY, "안내.pdf", manual_note="사람이 확인함")

    def test_a_changed_file_needs_a_new_review_and_the_old_approval_still_exports(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        self.run_post(body=LONG_BODY, files={"a1": PDF_V2})
        facts = self.store._file_facts(self.row(), self.store.crawl.load()["entries"])
        self.assertEqual((facts["version"], facts["scan_status"], facts["review_status"]), (2, dp.UNSCANNED, "CHANGED_SINCE_APPROVAL"))
        with self.assertRaisesRegex(dp.StoreError, "run `review` first"):
            self.store.approve_attachment(KEY, "안내.pdf")
        [proposal] = self.store.export(self.tmp / "out")["proposals"]
        self.assertEqual((self.tmp / "out" / proposal["manifest_record"]["local_path"]).read_bytes(), PDF_V1)
        [result] = self.store.review_attachments(fake_parse())
        self.assertEqual((result["version"], result["rescanned"]), (2, True))
        self.assertEqual(self.store.approve_attachment(KEY, "안내.pdf")["approved_version"], 2)

    def test_a_forced_rescan_drops_the_manual_review_and_export_refuses_until_re_approved(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse({PDF_V1: "010-1234-5678"}))
        self.store.approve_attachment(KEY, "안내.pdf", manual_note="확인")
        self.assertEqual(len(self.store.export(self.tmp / "out")["proposals"]), 1)
        self.store.review_attachments(fake_parse({PDF_V1: "010-1234-5678"}), force=True)
        with self.assertRaisesRegex(dp.StoreError, "manual-review-note"):
            self.store.export(self.tmp / "out2")

    def test_reviewed_versions_are_not_rescanned_and_unknown_errors_record_nothing(self):
        self.run_post(body=LONG_BODY)
        self.store.review_attachments(fake_parse())
        [again] = self.store.review_attachments(fake_parse({PDF_V1: ParseFailure("PARSER_EXECUTION_FAILED")}))
        self.assertEqual((again["result"], again["rescanned"]), (dp.SCAN_CLEAR, False))
        self.run_post(body=LONG_BODY, files={"a1": PDF_V2})
        with self.assertRaises(RuntimeError):  # not a parser verdict: propagated, nothing stored
            self.store.review_attachments(fake_parse({PDF_V2: RuntimeError("bug")}))
        self.assertNotIn(self.entry()["sha256"], self.row()["scans"])


class IngestSavedTest(AttachmentCase):
    """`ingest-saved`: a person's saved page and files go through the same stores and rules, offline."""

    def setUp(self):
        super().setUp()
        import socket
        guard = mock.patch.object(socket.socket, "connect", side_effect=AssertionError("network request"))
        guard.start(); self.addCleanup(guard.stop)
        self.no_fetcher = mock.patch.object(dc, "Fetcher", side_effect=AssertionError("Fetcher built"))
        self.no_fetcher.start(); self.addCleanup(self._stop_fetcher_guard)

    def _stop_fetcher_guard(self):
        if getattr(self, "_fetcher_guard_on", True):
            self.no_fetcher.stop(); self._fetcher_guard_on = False

    def folder(self, name="9100004", *, source=None, page=None, files=None):
        folder = self.tmp / "inbox" / name
        (folder / "attachments").mkdir(parents=True, exist_ok=True)
        if source is not False:
            (folder / "source.json").write_text(json.dumps(source or {"board_id": "54793", "post_id": "9100004"}))
        if page is not None:
            (folder / "page.html").write_bytes(page)
        for file_name, data in (files or {}).items():
            (folder / "attachments" / file_name).write_bytes(data)
        return folder

    def ingest(self, **kw):
        return dp.ingest_saved(self.store, self.folder(**kw))

    def test_a_saved_page_and_its_files_are_registered_like_a_collected_post(self):
        page = body_page(LONG_BODY, attachments=link("a1", "안내.pdf") + link("a2", "서식.hwp"))
        outcome = self.ingest(page=page, files={"안내.pdf": PDF_V1, "서식.hwp": HWP})
        self.assertEqual((outcome.status, [a["result"] for a in outcome.attachments]), (dp.NEW, [dp.NEW, dp.NEW]))
        _, meta = self.store.read_version(KEY, 1)
        self.assertEqual((meta["acquisition"], meta["source_url"], meta["published_at"]), ("manual", VIEW, "2026-11-20"))
        self.assertEqual(meta["acquisition_evidence"]["saved_page_sha256"], corpus_tools.hashlib.sha256(page).hexdigest())
        row = self.row()
        self.assertEqual((row["acquisition"], row["attachment_url"], row["seen_in_latest_detail"]), ("manual", file_url("a1"), True))
        self.assertEqual(row["acquired_by"], {self.entry()["sha256"]: "manual"})
        self.assertEqual(self.store.crawl.root.joinpath(self.entry()["local_path"]).read_bytes(), PDF_V1)

    def test_registering_the_same_post_again_adds_nothing(self):
        page = body_page(LONG_BODY, attachments=link("a1", "안내.pdf"))
        self.ingest(page=page, files={"안내.pdf": PDF_V1})
        before = (self.post_json(), sorted(self.blobs()))
        outcome = self.ingest(page=page, files={"안내.pdf": PDF_V1})
        self.assertEqual((outcome.status, outcome.attachments[0]["result"]), (dp.UNCHANGED, dp.UNCHANGED))
        self.assertEqual((self.post_json(), sorted(self.blobs())), before)

    def test_collected_and_saved_copies_of_the_same_content_are_one_version(self):
        self._stop_fetcher_guard()  # collect first (fake transport; the socket guard stays on), then ingest
        self.run_post(body=LONG_BODY)  # crawler
        outcome = self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf")), files={"안내.pdf": PDF_V1})
        self.assertEqual((outcome.status, outcome.attachments[0]["result"]), (dp.UNCHANGED, dp.UNCHANGED))
        self.assertEqual(self.row()["acquired_by"], {self.entry()["sha256"]: "crawler"})  # first arrival kept
        self.assertEqual(self.store.read_version(KEY, 1)[1]["acquisition"], "crawler")

    def test_a_changed_page_or_file_is_a_new_version(self):
        self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf")), files={"안내.pdf": PDF_V1})
        outcome = self.ingest(page=body_page(LONG_BODY + "<p>장소가 본관 2층 시청각실로 바뀌었습니다. 참고 바랍니다.</p>",
                                             attachments=link("a1", "안내.pdf")), files={"안내.pdf": PDF_V2})
        self.assertEqual((outcome.status, outcome.version, outcome.attachments[0]["result"]), (dp.CHANGED, 2, dp.CHANGED))
        self.assertEqual(len(self.entry()["history"]), 2)
        self.assertEqual(self.store.attachment_blob(KEY, "안내.pdf", 1)[0], PDF_V1)

    def test_missing_or_imprecise_source_registers_nothing(self):
        cases = {"no source.json": dict(source=False, page=body_page(LONG_BODY)),
                 "free-form url": dict(source={"board_id": "54793", "post_id": "9100004", "source_url": "https://x"}),
                 "non-numeric id": dict(source={"board_id": "54793", "post_id": "abc"}),
                 "bad date": dict(source={"board_id": "54793", "post_id": "9100004", "published_at": "2026/11/20"}),
                 "login board": dict(source={"board_id": "54813", "post_id": "9100004"}, page=body_page(LONG_BODY)),
                 "unlisted board": dict(source={"board_id": "54806", "post_id": "9100004"}, page=body_page(LONG_BODY)),
                 "nothing to register": dict()}
        for case, kw in cases.items():
            outcome = dp.ingest_saved(self.store, self.folder(name=case.replace(" ", "-"), **kw))
            self.assertEqual(outcome.status, dp.SOURCE_INCOMPLETE, case)
        self.assertEqual(self.store.keys(), [])

    def test_a_file_the_saved_page_does_not_list_is_refused_with_the_whole_folder(self):
        outcome = self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf")),
                              files={"안내.pdf": PDF_V1, "다른 문서.pdf": PDF_V2})
        self.assertEqual(outcome.status, dp.NOT_ON_PAGE)
        self.assertEqual((self.store.keys(), self.blobs()), ([], []))

    def test_listed_but_missing_files_are_recorded_as_not_provided(self):
        outcome = self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf") + link("a2", "서식.hwp")),
                              files={"안내.pdf": PDF_V1})
        self.assertEqual({a["attachment"]: a["result"] for a in outcome.attachments}, {"안내.pdf": dp.NEW, "서식.hwp": dp.NOT_PROVIDED})
        self.assertEqual(self.row("서식.hwp")["review_status"], "NOT_COLLECTED")

    def test_a_wrong_file_type_is_not_stored(self):
        outcome = self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf")), files={"안내.pdf": page("login.html")})
        self.assertEqual(outcome.attachments[0]["result"], dc.TYPE_MISMATCH)
        self.assertEqual((self.blobs(), self.row()["review_status"]), ([], "NOT_COLLECTED"))

    def test_personal_data_on_the_saved_page_stores_nothing(self):
        outcome = self.ingest(page=body_page(LONG_BODY + "<p>담당 010-1234-5678</p>", attachments=link("a1", "안내.pdf")),
                              files={"안내.pdf": PDF_V1})
        self.assertEqual((outcome.status, outcome.attachments), (dp.PII_REVIEW, []))
        self.assertEqual((self.store.keys(), self.blobs()), ([], []))
        self.assertNotIn("010-1234-5678", (self.store.root / "reviews.jsonl").read_text())

    def test_page_checks_of_the_collector_apply(self):
        mismatch = b"<!-- saved from url=(0090)https://dsmhs.djsch.kr/boardCnts/view.do?boardID=54793&boardSeq=9999999&m=0201 -->" + body_page(LONG_BODY)
        self.assertEqual(self.ingest(page=mismatch).status, dp.SOURCE_MISMATCH)
        same = mismatch.replace(b"9999999", b"9100004")
        self.assertEqual(self.ingest(page=same).status, dp.NEW)
        self.assertEqual(dp.ingest_saved(self.store, self.folder(name="d", source={"board_id": "54793", "post_id": "9100005",
                         "published_at": "2026-11-21"}, page=body_page(LONG_BODY))).status, dp.DATE_MISMATCH)
        self.assertEqual(dp.ingest_saved(self.store, self.folder(name="l", source={"board_id": "54793", "post_id": "9100006"},
                         page=page("login.html"))).status, dp.DETAIL_UNPARSEABLE)
        foreign = body_page(LONG_BODY, attachments="<a href='/boardCnts/fileDown.do?m=0201&s=otherhs&fileSeq=a1'>안내.pdf</a>")
        self.assertEqual(dp.ingest_saved(self.store, self.folder(name="f", source={"board_id": "54793", "post_id": "9100007"},
                         page=foreign, files={"안내.pdf": PDF_V1})).status, dp.SOURCE_MISMATCH)

    def test_file_names_are_matched_in_nfc_and_can_be_mapped(self):
        nfd = unicodedata.normalize("NFD", "안내.pdf")
        outcome = self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf")), files={nfd: PDF_V1})
        self.assertEqual(outcome.attachments[0]["result"], dp.NEW)
        mapped = self.ingest(source={"board_id": "54793", "post_id": "9100004", "attachments": {"서식.hwp": "download (1).hwp"}},
                             page=body_page(LONG_BODY, attachments=link("a2", "서식.hwp")), files={"download (1).hwp": HWP})
        self.assertEqual(mapped.attachments[0]["result"], dp.NEW)
        escape = self.ingest(source={"board_id": "54793", "post_id": "9100004", "attachments": {"x.pdf": "../source.json"}},
                             page=body_page(LONG_BODY))
        self.assertEqual(escape.status, dp.SOURCE_INCOMPLETE)

    def test_attachments_only_keep_the_declared_post_and_need_a_person_for_the_title(self):
        outcome = self.ingest(source={"board_id": "54793", "post_id": "9100004", "published_at": "2026-11-20"},
                              files={"안내.pdf": PDF_V1, "포스터.png": b"png"})
        self.assertEqual((outcome.status, {a["attachment"]: a["result"] for a in outcome.attachments}),
                         (dp.NO_PAGE, {"안내.pdf": dp.NEW, "포스터.png": dc.UNSUPPORTED_TYPE}))
        self.assertIsNone(self.store.load_post(KEY))
        doc = self.store.load_attachments(KEY)
        self.assertEqual((doc["source_url"], doc["title"], self.row()["seen_in_latest_detail"], self.row()["attachment_url"]),
                         (VIEW, None, None, None))
        self.store.review_attachments(fake_parse()); self.store.approve_attachment(KEY, "안내.pdf")
        [proposal] = self.store.export(self.tmp / "out")["proposals"]
        self.assertNotIn("title", proposal["manifest_record"])  # never invented
        self.assertEqual((proposal["provenance"]["acquisition"], proposal["provenance"]["listed_on_saved_page"]), ("manual", None))
        package = self.tmp / "pkg"; local = proposal["manifest_record"]["local_path"]
        (package / local).parent.mkdir(parents=True); (package / local).write_bytes(PDF_V1)
        filled = {**proposal["manifest_record"], "document_id": "notice-2026-winter", "topic_slug": "notice",
                  "target_academic_year": 2026, "supersedes": None}
        (package / "manifest.jsonl").write_text(json.dumps(filled, ensure_ascii=False) + "\n")
        self.assertTrue(any("missing fields: title" in e for e in corpus_tools.validate(package)))
        (package / "manifest.jsonl").write_text(json.dumps({**filled, "title": "겨울방학 안내"}, ensure_ascii=False) + "\n")
        self.assertEqual(corpus_tools.validate(package), [])

    def test_saved_posts_flow_through_review_approval_export_and_validation(self):
        self.ingest(page=body_page(LONG_BODY, attachments=link("a1", "안내.pdf") + link("a2", "서식.hwp")),
                    files={"안내.pdf": PDF_V1, "서식.hwp": HWP})
        results = self.store.review_attachments(fake_parse({HWP: "문의 someone@example.com"}))
        self.assertEqual({r["attachment"]: r["result"] for r in results}, {"안내.pdf": dp.SCAN_CLEAR, "서식.hwp": dp.SCAN_PII})
        self.store.approve(KEY, 1)
        self.store.approve_attachment(KEY, "안내.pdf")
        self.store.approve_attachment(KEY, "서식.hwp", manual_note="학교 대표 메일로 확인")
        proposals = self.store.export(self.tmp / "out")["proposals"]
        self.assertEqual(sorted(p["provenance"]["acquisition"] for p in proposals), ["manual"] * 3)
        package = self.tmp / "pkg"
        lines = []
        for index, proposal in enumerate(proposals):
            local = proposal["manifest_record"]["local_path"]
            (package / local).parent.mkdir(parents=True, exist_ok=True)
            (package / local).write_bytes((self.tmp / "out" / local).read_bytes())
            lines.append(json.dumps({**proposal["manifest_record"], "document_id": f"notice-2026-winter-{index}",
                                     "topic_slug": "notice", "target_academic_year": 2026, "supersedes": None}, ensure_ascii=False))
        (package / "manifest.jsonl").write_text("\n".join(lines) + "\n")
        self.assertEqual(corpus_tools.validate(package), [])  # one topic: co-published (spec §8.3)

    def test_the_cli_reports_refusals_with_a_non_zero_exit(self):
        good = self.folder(name="good", page=body_page(LONG_BODY))
        self.folder(name="bad", source={"board_id": "54813", "post_id": "1"}, page=body_page(LONG_BODY))
        self.assertEqual(dp.main(["ingest-saved", "--store", str(self.store.root), "--inbox", str(good)]), 0)
        self.assertEqual(dp.main(["ingest-saved", "--store", str(self.store.root), "--inbox", str(self.tmp / "inbox")]), 1)


class CliTest(unittest.TestCase):
    REPO_PERMISSION = Path(__file__).resolve().parents[1] / "evaluation/crawl/permission-dsmhs.json"

    def test_the_repository_grant_is_refused_before_any_fetcher_exists(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(dc, "Fetcher") as fetcher_class:
            code = dp.main(["collect", "--store", tmp, "--board", "54793", "--max-posts", "1",
                            "--permission", str(self.REPO_PERMISSION)])
            self.assertEqual(code, 1)
            fetcher_class.assert_not_called()
            self.assertFalse((Path(tmp) / "override-audit.jsonl").exists())

    def test_a_denied_board_is_refused_before_any_fetcher_exists(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(dc, "Fetcher") as fetcher_class:
            self.assertEqual(dp.main(["collect", "--store", tmp, "--board", "54813", "--max-posts", "1"]), 1)
            fetcher_class.assert_not_called()

    def test_the_repository_permission_file_is_unchanged_and_unverified(self):
        raw = json.loads(self.REPO_PERMISSION.read_text())
        self.assertEqual((raw["verified"], raw["granted_by"], raw["board_ids"]), (False, None, ["54793"]))


if __name__ == "__main__":
    unittest.main()
