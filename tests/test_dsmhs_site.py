"""M7 static-page collection (`scripts/dsmhs_site.py`): discovery, extraction, versions, compliance.

Offline only: every request goes to a scripted `FakeServer`; pages are synthetic and have the live
site's markup shape (header menu, line map with `li.on`, `div.subContent_body`, footer). No real
page text is stored in the repository.
"""

import json, tempfile, unittest
from pathlib import Path
from unittest import mock

from scripts import doc_crawler as dc
from scripts import dsmhs_posts as dp
from scripts import dsmhs_site as ds
from tests.test_doc_crawler import PDF_V1, FakeServer, ok
from tests.test_dsmhs_board import HOST, SCHOOL_ROBOTS


def url(path, m, extra=""):
    return f"{HOST}{path}?m={m}{extra}&s=dsmhs"


def static_page(title="학교현황", body=None, *, menu="0102", on=True, location=None, extra_chrome="", parent=None) -> bytes:
    body = body if body is not None else (
        "<h3>교직원 현황</h3><table><caption>교장, 교감의 정보를 포함한 표입니다.</caption>"
        "<tr>\n <th>구분</th>\n <th>인원</th>\n</tr><tr>\n <td><p>교장</p></td>\n <td><p>1</p></td>\n</tr></table>"
        "<p>대덕소프트웨어마이스터고등학교는 소프트웨어 분야 전문 인재를 기르는 학교이며 학과별 교육과정을 운영합니다.</p>")
    active = f"<li class='on'><a href=\"/sub/info.do?m={menu}&s=dsmhs\">{title}</a></li>" if on else ""
    if on and parent:  # three-level menu: the parent is marked current as well, and comes first
        active = f"<li class='on'><a href=\"/sub/info.do?m={parent}&s=dsmhs\">상위 메뉴</a></li>" + active
    where = location if location is not None else title
    return (f"<html><body><nav id='gnb'><ul><li><a href='/sub/info.do?m=9999&s=dsmhs'>메뉴 전체 항목</a></li></ul></nav>"
            f"<header><h1>학교 홈페이지 머리말</h1></header>"
            f"<section id='subContent'><h1 class='hid'>{title}</h1><p id='location'><span>학교소개</span>{"<span>상위 메뉴</span>" if parent else ""}<strong>{where}</strong></p>"
            f"<div class='box_line_map'><ul class='ul_snb_2'><li class=''><a href='/sub/info.do?m=0000&s=dsmhs'>다른 메뉴</a></li>{active}</ul></div>"
            f"<div class=\"subContent_body\"><div class=\"snsBox\"><button>인쇄</button><div class='sns_more'><button>공유</button></div></div>"
            f"<h2 id=\"pageTitle\">{title}</h2><div class=\"ff_NG\">{body}</div>{extra_chrome}</div></section>"
            f"<footer><p>개인정보처리방침 저작권보호정책 Copyright 학교 푸터</p></footer></body></html>").encode()


SITEMAP = """<html><body>
<a href="/sub/info.do?m=0102&s=dsmhs">학교현황</a>
<a href="https://dsmhs.djsch.kr/sub/info.do?m=0102&amp;s=dsmhs">학교현황 (다시)</a>
<a href="/sub/info.do?s=dsmhs&m=0103">교육목표</a>
<a href="/greeting/view.do?m=0109&s=dsmhs">인사말</a>
<a href="/boardCnts/list.do?boardID=54793&m=0201&s=dsmhs">공지사항</a>
<a href="/boardCnts/list.do?boardID=54803&m=0208&lev=0&s=dsmhs">포토앨범</a>
<a href="/boardCnts/list.do?boardID=54803&m=0208&s=dsmhs">포토앨범</a>
<a href="/sFoodList.do?m=020502&s=dsmhs">학교급식</a>
<a href="/scheduleH/list.do?m=0203&s=dsmhs">학사일정</a>
<a href="/copyright.do">저작권보호정책</a>
<a href="/login.do?s=dsmhs">로그인</a>
<a href="https://www.dje.go.kr/sub/info.do?m=011014&s=dje">교육청</a>
<a href="javascript:alert('메뉴접근권한이 없습니다.');">교직원소개</a>
<a href="javascript:void(0)">닫기</a>
<a href="#container">본문</a>
<a href="/unknown/page.do?m=0505&s=dsmhs">알 수 없는 경로</a>
</body></html>""".encode()
MAIN = "<html><body><a href='/sub/info.do?m=0102&s=dsmhs'>학교현황</a><a href='/main.do?s=dsmhs'>홈</a></body></html>".encode()


def routes(**pages):
    table = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], HOST + "/sitemap.do?s=dsmhs": [ok(SITEMAP)],
             HOST + "/main.do?s=dsmhs": [ok(MAIN)]}
    table.update({u: [p if isinstance(p, dc.Response) else ok(p)] for u, p in pages.items()})
    return table


def fetcher_for(table):
    server = FakeServer(table)
    return dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None), server


def entry(menu="0102", path="/sub/info.do", labels=("학교현황",)):
    link = url(path, menu)
    return {"url": ds.canonical_url(link), "labels": list(labels), "sources": [], "page_key": ds.page_key(menu),
            "status": ds.ALLOWED, "reason": ""}


class FetcherAllowsTest(unittest.TestCase):
    def test_board_path_is_refused_and_static_path_allowed_without_requesting_either(self):
        fetcher, server = fetcher_for({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)]})
        self.assertFalse(fetcher.allows(HOST + "/boardCnts/fileDown.do?fileSeq=1"))
        self.assertTrue(fetcher.allows(url("/sub/info.do", "0102")))
        self.assertEqual(server.calls, [HOST + "/robots.txt"])

    def test_unreadable_robots_fails_closed_and_non_https_is_unsafe(self):
        fetcher, _ = fetcher_for({HOST + "/robots.txt": [ok(b"", 503)]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.allows(url("/sub/info.do", "0102"))
        self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
        with self.assertRaises(dc.CollectError) as caught:
            fetcher_for({})[0].allows("http://dsmhs.djsch.kr/sub/info.do?m=0102")
        self.assertEqual(caught.exception.kind, dc.UNSAFE_URL)


class CanonicalUrlTest(unittest.TestCase):
    def test_school_urls_get_s_and_sorted_query_others_are_left_alone(self):
        self.assertEqual(ds.canonical_url("https://dsmhs.djsch.kr/sub/info.do?s=dsmhs&m=0102#x"), url("/sub/info.do", "0102"))
        self.assertEqual(ds.canonical_url("https://dsmhs.djsch.kr/sub/info.do?m=0102"), url("/sub/info.do", "0102"))
        self.assertEqual(ds.canonical_url("https://www.youtube.com/@dsm_youtube"), "https://www.youtube.com/@dsm_youtube")
        self.assertEqual(ds.canonical_url("https://www.dje.go.kr/fac/main.do?b=2&a=1"), "https://www.dje.go.kr/fac/main.do?a=1&b=2")


class DiscoveryTest(unittest.TestCase):
    def setUp(self):
        fetcher, self.server = fetcher_for(routes())
        self.record = ds.discover(fetcher, "2026-12-14T00:00:00+00:00")
        self.by_url = {e["url"]: e for e in self.record["entries"]}

    def status(self, link):
        return self.by_url[ds.canonical_url(link)]["status"]

    def test_only_robots_sitemap_and_main_are_requested(self):
        self.assertEqual(sorted(set(self.server.calls)),
                         sorted([HOST + "/robots.txt", HOST + "/sitemap.do?s=dsmhs", HOST + "/main.do?s=dsmhs"]))

    def test_every_link_gets_a_verdict_with_a_reason(self):
        self.assertEqual(self.status(url("/sub/info.do", "0102")), ds.ALLOWED)
        self.assertEqual(self.status(url("/sub/info.do", "0103")), ds.ALLOWED)
        self.assertEqual(self.status(url("/greeting/view.do", "0109")), ds.ALLOWED)
        self.assertEqual(self.status(HOST + "/boardCnts/list.do?boardID=54793&m=0201&s=dsmhs"), ds.ROBOTS_DISALLOWED)
        self.assertEqual(self.status(url("/sFoodList.do", "020502")), ds.OUT_OF_CORPUS_SCOPE)
        self.assertEqual(self.status(url("/scheduleH/list.do", "0203")), ds.OUT_OF_CORPUS_SCOPE)
        self.assertEqual(self.status(HOST + "/copyright.do?s=dsmhs"), ds.SITE_POLICY_PAGE)
        self.assertEqual(self.status(HOST + "/login.do?s=dsmhs"), ds.ACCOUNT_OR_NAVIGATION)
        self.assertEqual(self.status("https://www.dje.go.kr/sub/info.do?m=011014&s=dje"), ds.EXTERNAL_HOST)
        self.assertEqual(self.status(url("/unknown/page.do", "0505")), ds.UNKNOWN_PATH)
        self.assertTrue(all(e["reason"] for e in self.record["entries"]))

    def test_menu_that_denies_access_is_recorded_without_a_url(self):
        denied = [e for e in self.record["entries"] if e["status"] == ds.MENU_ACCESS_DENIED]
        self.assertEqual([(e["url"], e["labels"]) for e in denied], [(None, ["교직원소개"])])

    def test_same_page_in_different_spellings_is_one_entry(self):
        same = [e for e in self.record["entries"] if "/sub/info.do" in (e["url"] or "") and "m=0102" in e["url"]]
        self.assertEqual(len(same), 1)
        self.assertEqual(same[0]["labels"], ["학교현황", "학교현황 (다시)"])
        self.assertEqual(len([e for e in self.record["entries"] if "boardID=54803" in (e["url"] or "")]), 1)  # lev=0 dropped

    def test_noise_links_are_not_counted_and_counts_add_up(self):
        self.assertFalse(any((e["url"] or "").startswith("#") for e in self.record["entries"]))
        self.assertEqual(sum(self.record["counts"].values()), self.record["total"])
        self.assertEqual(self.record["counts"][ds.ALLOWED], 3)
        self.assertEqual(self.record["robots_txt"]["text"], SCHOOL_ROBOTS.decode())


class ParseTest(unittest.TestCase):
    def parsed(self, **kw):
        return ds.parse_page(static_page(**kw).decode())

    def test_body_has_no_menu_header_footer_share_buttons_or_line_map(self):
        body = dp.normalize_text(self.parsed().body)
        for noise in ("메뉴 전체 항목", "머리말", "푸터", "인쇄", "공유", "다른 메뉴", "학교소개"):
            self.assertNotIn(noise, body)
        self.assertIn("대덕소프트웨어마이스터고등학교는 소프트웨어", body)

    def test_title_identity_and_table_rows(self):
        page = self.parsed()
        self.assertEqual((page.title, page.active_menus, page.location_path), ("학교현황", ("0102",), ("학교소개", "학교현황")))
        body = dp.normalize_text(page.body)
        self.assertIn("구분 | 인원\n교장 | 1", body)  # source line breaks between cells are spaces; one row, one line
        self.assertNotIn("정보를 포함한 표입니다", body)  # <caption> is screen-reader text
        self.assertNotIn("학교현황", body.split("\n")[0])  # the title is metadata, not body text

    def test_unrecognized_layout_is_none(self):
        self.assertIsNone(ds.parse_page("<html><body><form><input type='password'></form></body></html>"))

    def test_file_links_are_reported_but_chrome_links_are_not(self):
        page = self.parsed(body="<p>자료는 <a href='/data/guide.pdf'>안내.pdf</a> 입니다 충분히 긴 본문 문장을 넣어 둡니다.</p>",
                           extra_chrome="")
        self.assertEqual(page.links, (("/data/guide.pdf", "안내.pdf"),))


class CollectTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.store = ds.PageStore(Path(self.tmp.name) / "store")

    def run_collect(self, table, *entries):
        fetcher, server = fetcher_for({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], **table})
        return ds.collect_pages(self.store, fetcher, list(entries or [entry()])), server

    def test_new_then_unchanged_then_changed_keeps_versions_and_raw_bytes(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        (first,), _ = self.run_collect({page_url: [ok(static_page())]})
        (again,), _ = self.run_collect({page_url: [ok(static_page())]})
        edited = static_page(body="<p>대덕소프트웨어마이스터고등학교는 정원을 조정하여 학과별 교육과정을 새로 운영합니다 안내.</p>")
        (changed,), _ = self.run_collect({page_url: [ok(edited)]})
        self.assertEqual([first.status, again.status, changed.status], [ds.NEW, ds.UNCHANGED, ds.CHANGED])
        self.assertEqual([first.version, again.version, changed.version], [1, 1, 2])
        post = self.store.load_post("dsmhs-page-0102")
        self.assertEqual([v["version"] for v in post["versions"]], [1, 2])
        self.assertIsNone(post["approved_version"])  # collecting never approves
        data, meta = self.store.read_version("dsmhs-page-0102", 1)
        self.assertEqual(meta["raw_sha256"], dp.hashlib.sha256(static_page()).hexdigest())
        self.assertEqual(self.store.raw_path(meta["raw_sha256"]).read_bytes(), static_page())  # official bytes kept
        self.assertIsNone(meta["published_at"])  # a page has no publication date and none is made up
        self.assertEqual((meta["source_check"]["verified"], meta["source_url"]), (True, page_url))
        self.assertEqual(meta["terms"]["status"], "NO_KOGL_MARKER_CONSULTATION_REQUIRED")
        self.assertNotIn(b"\xed\x91\xb8\xec\x9e\x85", data[:0])  # no title line inside content.txt (title is metadata)

    def test_kogl_marker_is_recorded_but_not_trusted(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        marked = static_page(extra_chrome="<div class='kogl'><img alt='공공누리 제1유형'></div>")
        self.run_collect({page_url: [ok(marked)]})
        _, meta = self.store.read_version("dsmhs-page-0102", 1)
        self.assertEqual(meta["terms"]["status"], "KOGL_MARKER_FOUND_TYPE_UNVERIFIED")

    def test_personal_data_page_stores_no_text_and_no_raw_bytes(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        secret = "문의는 010-1234-5678 로 해 주세요."
        (out,), _ = self.run_collect({page_url: [ok(static_page(body=f"<p>{secret} 학과별 교육과정 안내 문장을 충분히 길게 씁니다.</p>"))]})
        self.assertEqual(out.status, ds.PII_REVIEW)
        self.assertEqual(self.store.keys(), [])
        stored = b"".join(p.read_bytes() for p in Path(self.tmp.name).rglob("*") if p.is_file())
        self.assertNotIn("1234-5678".encode(), stored)
        review = json.loads((self.store.root / "reviews.jsonl").read_text(encoding="utf-8"))
        self.assertEqual((review["page_key"], review["pattern_counts"]), ("dsmhs-page-0102", {"mobile_phone": 1}))

    def test_login_wall_wrong_page_and_empty_page_are_refused_with_a_reason(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        login = b"<html><body><form><input type='password' name='pw'></form></body></html>"
        (a,), _ = self.run_collect({page_url: [ok(login)]})
        (b,), _ = self.run_collect({page_url: [ok(static_page(menu="0999"))]})  # page says it is another menu
        (c,), _ = self.run_collect({page_url: [ok(static_page(body="<img src='x.png'>"))]})
        (d,), _ = self.run_collect({page_url: [ok(b"<html>unknown layout</html>")]})
        self.assertEqual([a.status, b.status, c.status, d.status],
                         [ds.LOGIN_REQUIRED, ds.SOURCE_MISMATCH, ds.EMPTY_BODY, ds.LAYOUT_UNRECOGNIZED])
        self.assertEqual(self.store.keys(), [])

    def test_three_level_menu_is_verified_by_the_deepest_current_item_not_the_first(self):
        page_url = ds.canonical_url(url("/sub/info.do", "030203"))
        child = static_page(title="교육과정", menu="030203", parent="030201")
        (good,), _ = self.run_collect({page_url: [ok(child)]}, entry("030203", labels=("교육과정",)))
        _, meta = self.store.read_version("dsmhs-page-030203", 1)
        self.assertEqual((good.status, meta["source_check"]["page_active_menus"]), (ds.NEW, ["030201", "030203"]))
        self.assertEqual(meta["source_check"]["breadcrumb_path"], ["학교소개", "상위 메뉴", "교육과정"])  # tells apart pages that share a title
        # the parent's page served for the child's URL is a mismatch
        parent_page = static_page(title="교육과정", menu="030201")
        (bad,), _ = self.run_collect({page_url: [ok(parent_page)]}, entry("030203", labels=("교육과정",)))
        self.assertEqual(bad.status, ds.SOURCE_MISMATCH)

    def test_page_without_menu_list_is_verified_by_breadcrumb_and_label_only(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        (ok_,), _ = self.run_collect({page_url: [ok(static_page(on=False))]})
        (bad,), _ = self.run_collect({page_url: [ok(static_page(on=False, location="다른 제목"))]})
        self.assertEqual([ok_.status, bad.status], [ds.NEW, ds.SOURCE_MISMATCH])

    def test_http_failures_are_outcomes_not_crashes(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        (denied,), _ = self.run_collect({page_url: [ok(b"", 403)]})
        (gone,), _ = self.run_collect({page_url: [ok(b"", 404)]})
        self.assertEqual([denied.status, gone.status], [dc.ACCESS_DENIED, dc.NOT_FOUND])
        kinds = [json.loads(l)["kind"] for l in (self.store.root / "errors.jsonl").read_text().splitlines()]
        self.assertEqual(kinds, [dc.ACCESS_DENIED, dc.NOT_FOUND])

    def test_identical_text_under_another_menu_is_not_stored_twice(self):
        one, two = entry("0102"), entry("0103", labels=("교육목표",))
        table = {one["url"]: [ok(static_page())], two["url"]: [ok(static_page(title="교육목표", menu="0103"))]}
        first, second = self.run_collect(table, one, two)[0]
        self.assertEqual((first.status, second.status), (ds.NEW, ds.DUPLICATE_CONTENT))
        self.assertEqual(self.store.keys(), ["dsmhs-page-0102"])

    def test_entry_disallowed_by_robots_now_is_not_requested(self):
        board = {"url": HOST + "/boardCnts/list.do?boardID=1&m=0201&s=dsmhs", "labels": [], "sources": [],
                 "page_key": "dsmhs-page-0201", "status": ds.ALLOWED, "reason": ""}
        (out,), server = self.run_collect({}, board)
        self.assertEqual(out.status, ds.ROBOTS_DISALLOWED)
        self.assertEqual(server.calls, [HOST + "/robots.txt"])

    def test_attachments_follow_robots_and_type(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        body = ("<p>전형요강과 서식은 아래 파일을 확인하시기 바랍니다 충분히 긴 본문 문장입니다.</p>"
                "<a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=1'>요강.pdf</a>"
                "<a href='/upload/guide.pdf'>안내.pdf</a><a href='/upload/sheet.xlsx'>서식.xlsx</a>"
                "<a href='https://other.example/x.pdf'>외부.pdf</a>")
        table = {page_url: [ok(static_page(body=body))], HOST + "/upload/guide.pdf": [ok(PDF_V1)]}
        (out,), server = self.run_collect(table)
        self.assertEqual({a["name"]: a["result"] for a in out.attachments},
                         {"요강.pdf": ds.ROBOTS_DISALLOWED, "안내.pdf": ds.NEW, "외부.pdf": ds.EXTERNAL_HOST})  # .xlsx: not a collected format, not listed
        self.assertNotIn(HOST + "/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=1", server.calls)
        self.assertNotIn("https://other.example/x.pdf", server.calls)
        self.assertIn("dsmhs-page-0102/안내.pdf", self.store.crawl.load()["entries"])
        _, meta = self.store.read_version("dsmhs-page-0102", 1)
        self.assertEqual(len(meta["attachment_links"]), 3)

    def test_page_store_does_not_accept_post_keys_or_path_tricks(self):
        for bad in ("dsmhs-54793-9100004", "dsmhs-page-../x", "dsmhs-page-12"):
            with self.assertRaises(dp.StoreError):
                self.store.post_dir(bad)


CLEARANCE = {"granted_by": "fixture-granter", "granted_on": "2026-12-14", "reference": "fixture reference"}


class ApprovalExportTest(unittest.TestCase):
    """approve / export of synthetic pages. No real page, no network: the store is built from scripted responses."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.store = ds.PageStore(self.root / "store")

    def collect(self, menu="030203", title="교육과정", dept="소프트웨어개발과", body=None):
        link = ds.canonical_url(url("/sub/info.do", menu))
        body = body or f"<p>{dept} 교육과정은 웹프로그래밍과 데이터베이스 과목으로 구성되며 학기별 단위가 정해져 있습니다.</p>"
        page = static_page(title=title, menu=menu, parent=menu[:-2] + "01", body=body, location=title)
        (out,), _ = CollectTest.run_collect(self, {link: [ok(page)]}, entry(menu, labels=(title,)))
        return out

    def test_approval_needs_every_part_of_a_clearance_and_records_nothing_without_it(self):
        self.collect()
        for clearance in ({}, {**CLEARANCE, "reference": " "}, {**CLEARANCE, "granted_by": None},
                          {"granted_by": "x", "reference": "y", "granted_on": "not-a-date"},
                          {k: v for k, v in CLEARANCE.items() if k != "granted_on"}):
            with self.assertRaises(dp.StoreError):
                self.store.approve_page("dsmhs-page-030203", 1, clearance)
        self.assertIsNone(self.store.load_post("dsmhs-page-030203")["approved_version"])
        self.assertEqual(self.store.export(self.root / "out")["proposals"], [])  # nothing approved, nothing exported

    def test_export_writes_txt_original_html_and_traceable_provenance(self):
        self.collect()
        self.store.approve_page("dsmhs-page-030203", 1, CLEARANCE)
        [proposal] = self.store.export(self.root / "out")["proposals"]
        record, prov = proposal["manifest_record"], proposal["provenance"]
        self.assertEqual((record["source_type"], record["source_attachment_name"], record["published_at"]), ("TXT", None, None))
        self.assertEqual(record["source_url"], ds.canonical_url(url("/sub/info.do", "030203")))
        self.assertEqual(record["title"], "교육과정")  # the page's own title; breadcrumb is not merged into it
        self.assertFalse({"document_id", "topic_slug", "target_academic_year", "supersedes"} & record.keys())
        self.assertEqual(proposal["needs_human"], ["document_id", "topic_slug", "target_academic_year", "supersedes"])
        txt = (self.root / "out" / record["local_path"]).read_bytes()
        html = (self.root / "out" / prov["source_html"]["path"]).read_bytes()
        self.assertEqual((dp.hashlib.sha256(txt).hexdigest(), len(txt)), (record["sha256"], record["size_bytes"]))
        self.assertEqual((dp.hashlib.sha256(html).hexdigest(), len(html)), (prov["source_html"]["sha256"], prov["source_html"]["size_bytes"]))
        self.assertIn("<html>".encode(), html)  # the original, not a rewrite
        self.assertEqual(prov["text_sha256"], record["sha256"])
        self.assertEqual(prov["breadcrumb_path"], ["학교소개", "상위 메뉴", "교육과정"])
        self.assertTrue(prov["collected_at"] and prov["content_sha256"] and prov["page_key"] == "dsmhs-page-030203")
        self.assertEqual((prov["terms_clearance"], prov["terms_at_collection"]), (CLEARANCE, "NO_KOGL_MARKER_CONSULTATION_REQUIRED"))
        self.assertFalse((self.root / "out" / "manifest.jsonl").exists())  # a proposal, not a corpus package

    def test_pages_with_the_same_title_stay_distinguishable_in_provenance(self):
        self.collect("030203", dept="소프트웨어개발과")
        self.collect("030303", dept="임베디드소프트웨어과", body="<p>임베디드소프트웨어과 교육과정은 마이크로컨트롤러와 운영체제 과목으로 구성되며 학기별로 운영합니다.</p>")
        for key in ("dsmhs-page-030203", "dsmhs-page-030303"):
            self.store.approve_page(key, 1, CLEARANCE)
        proposals = self.store.export(self.root / "out")["proposals"]
        self.assertEqual({p["manifest_record"]["title"] for p in proposals}, {"교육과정"})
        self.assertEqual(len({p["manifest_record"]["source_url"] for p in proposals}), 2)
        self.assertEqual(len({p["provenance"]["page_key"] for p in proposals}), 2)

    def test_export_fails_closed_when_clearance_or_original_html_is_gone(self):
        self.collect()
        self.store.approve_page("dsmhs-page-030203", 1, CLEARANCE)
        post_path = self.store.post_dir("dsmhs-page-030203") / "post.json"
        original = post_path.read_text(encoding="utf-8")
        stripped = json.loads(original)
        del stripped["approvals"][0]["terms_clearance"]
        post_path.write_text(json.dumps(stripped), encoding="utf-8")
        with self.assertRaises(dp.StoreError):
            self.store.export(self.root / "out")
        post_path.write_text(original, encoding="utf-8")
        _, meta = self.store.read_version("dsmhs-page-030203", 1)
        self.store.raw_path(meta["raw_sha256"]).write_bytes(b"<html>tampered</html>")
        with self.assertRaises(dp.StoreError):
            self.store.export(self.root / "out")
        self.assertFalse((self.root / "out" / "proposals.jsonl").exists())

    def test_a_changed_page_exports_only_the_approved_version_and_needs_its_own_approval(self):
        self.collect()
        self.store.approve_page("dsmhs-page-030203", 1, CLEARANCE)
        self.collect(body="<p>소프트웨어개발과 교육과정이 개정되어 인공지능 과목이 추가되고 학기별 단위가 달라졌습니다.</p>")
        self.assertEqual(self.store.load_post("dsmhs-page-030203")["latest_version"], 2)
        [first] = self.store.export(self.root / "out1")["proposals"]
        self.assertEqual(first["provenance"]["version"], 1)  # collecting v2 did not approve it
        self.store.approve_page("dsmhs-page-030203", 2, {**CLEARANCE, "reference": "second reference"})
        [second] = self.store.export(self.root / "out2")["proposals"]
        self.assertEqual((second["provenance"]["version"], second["provenance"]["earlier_approved_versions"]), (2, [1]))
        self.assertEqual(second["provenance"]["terms_clearance"]["reference"], "second reference")
        self.assertNotEqual(first["manifest_record"]["sha256"], second["manifest_record"]["sha256"])

    def test_export_refuses_a_corpus_package_directory(self):
        (self.root / "pkg").mkdir()
        (self.root / "pkg" / "manifest.jsonl").write_text("")
        with self.assertRaises(dp.StoreError):
            self.store.export(self.root / "pkg")

    def test_cli_approve_and_export_are_offline_and_the_gate_is_enforced(self):
        self.collect()
        store = str(self.root / "store")
        with mock.patch.object(ds, "_fetcher") as fetcher:
            self.assertEqual(ds.main(["approve", "--store", store, "--page-key", "dsmhs-page-030203", "--version", "1"]), 1)
            self.assertEqual(ds.main(["approve", "--store", store, "--page-key", "dsmhs-page-030203", "--version", "1",
                                      "--terms-granted-by", "g", "--terms-granted-on", "2026-12-14"]), 1)  # no reference
            self.assertEqual(ds.main(["export", "--store", store, "--out", str(self.root / "o")]), 0)
            self.assertEqual((self.root / "o" / "proposals.jsonl").read_text(), "")
            self.assertEqual(ds.main(["approve", "--store", store, "--page-key", "dsmhs-page-030203", "--version", "1",
                                      "--terms-granted-by", "g", "--terms-granted-on", "2026-12-14",
                                      "--terms-reference", "r"]), 0)
            self.assertEqual(ds.main(["export", "--store", store, "--out", str(self.root / "o2")]), 0)
            fetcher.assert_not_called()  # neither command can reach the network
        self.assertEqual(len((self.root / "o2" / "proposals.jsonl").read_text().splitlines()), 1)

    def test_approval_of_an_unknown_page_or_version_is_refused(self):
        self.collect()
        with self.assertRaises(dp.StoreError):
            self.store.approve_page("dsmhs-page-030203", 2, CLEARANCE)
        with self.assertRaises(dp.StoreError):
            self.store.approve_page("dsmhs-page-999999", 1, CLEARANCE)


class CommandLineTest(unittest.TestCase):
    def test_discover_collect_report_end_to_end_and_no_permission_is_used(self):
        page_url = ds.canonical_url(url("/sub/info.do", "0102"))
        table = routes(**{page_url: static_page(), ds.canonical_url(url("/sub/info.do", "0103")): static_page(title="교육목표", menu="0103", body="<p>교육목표는 소프트웨어 분야의 전문 인재를 기르고 창의적 문제 해결 능력을 갖추게 하는 것입니다.</p>"),
                          ds.canonical_url(url("/greeting/view.do", "0109")): static_page(title="인사말", menu="0109", body="<p>학교장 인사말 본문이며 학생과 학부모에게 드리는 안내 문장을 충분히 길게 적어 둡니다.</p>")})
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "s"
            server = FakeServer(table)
            made = []

            def fake(store_obj):
                fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None)
                made.append(fetcher)
                return fetcher, [0]

            with mock.patch.object(ds, "_fetcher", fake):
                self.assertEqual(ds.main(["discover", "--store", str(store)]), 0)
                self.assertEqual(ds.main(["collect", "--store", str(store), "--limit", "2", "--menus", "0103,0102"]), 0)
                self.assertEqual(ds.main(["collect", "--store", str(store), "--limit", "2", "--menus", "0103"]), 0)  # rerun
                self.assertEqual(ds.main(["collect", "--store", str(store), "--limit", "1", "--menus", "0201"]), 1)  # board: refused
                self.assertEqual(ds.main(["report", "--store", str(store)]), 0)
            runs = [json.loads(l) for l in (store / "runs.jsonl").read_text().splitlines()]
            self.assertEqual([[p["status"] for p in r["pages"]] for r in runs], [[ds.NEW, ds.NEW], [ds.UNCHANGED]])
            self.assertTrue(all(f.permission is None and f.audit is None for f in made))  # robots.txt is absolute
            self.assertFalse((store / "override-audit.jsonl").exists())

    def test_collect_without_discovery_fails_before_any_request(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(ds, "_fetcher") as fetcher:
            self.assertEqual(ds.main(["collect", "--store", str(Path(tmp) / "s"), "--limit", "1"]), 1)
            fetcher.assert_not_called()

    def test_throttle_spaces_separate_processes_through_the_store(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, now, sleeps = Path(tmp) / "s" / ".last-request", [100.0], []
            new = lambda: ds.PersistentThrottle(path, 3.0, wall=lambda: now[0], clock=lambda: now[0], sleep=sleeps.append)
            new().wait()                      # first request ever: no wait
            now[0] = 100.4; new().wait()      # a second process 0.4 s later waits out the rest
            now[0] = 110.0; new().wait()      # long after: no wait
            self.assertEqual([round(s, 1) for s in sleeps], [2.6])
            self.assertEqual(float(path.read_text()), 110.0)

    def test_request_log_records_status_without_bodies(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log.jsonl"
            logged = ds.LoggedTransport(FakeServer({"https://x/ok": [ok(b"abc", content_type="text/html")]}), path)
            logged("https://x/ok", {})
            with self.assertRaises(Exception):
                ds.LoggedTransport(mock.Mock(side_effect=ConnectionError("down")), path)("https://x/bad", {})
            lines = [json.loads(l) for l in path.read_text().splitlines()]
            self.assertEqual([(l["url"], l.get("status"), l.get("bytes")) for l in lines], [("https://x/ok", 200, 3), ("https://x/bad", None, None)])
            self.assertTrue(all("started_at" in l for l in lines))
            self.assertNotIn("abc", path.read_text())


if __name__ == "__main__":
    unittest.main()
