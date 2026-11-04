import json, tempfile, unittest
from pathlib import Path
from scripts import doc_crawler as dc
from scripts import dsmhs_board as db
from tests.test_doc_crawler import PDF_V1, FakeServer, ok

FIX = Path(__file__).parent / "fixtures" / "dsmhs"
HOST = "https://dsmhs.djsch.kr"
SCHOOL_ROBOTS = b"User-agent: *\nDisallow: /Search/\nDisallow: /boardCnts/"


def grant(**changes):
    """A complete, verified grant (a test fixture, not a real one); `changes` break one part of it."""
    fields = dict(hosts=("dsmhs.djsch.kr",), path_prefixes=("/boardCnts/",), granted_by="fixture-granter",
                  granted_on="2026-11-03", reference="fixture reference", verified=True)
    fields.update(changes)
    return dc.Permission(**fields)


PERMISSION = grant()


class MemoryAudit:
    """An audit sink that keeps events in order and can be told to fail. `trace` is shared with the transport."""

    def __init__(self, trace=None, fail_on=None):
        self.events, self.trace, self.fail_on = [], trace if trace is not None else [], fail_on

    def record(self, event):
        if self.fail_on and self.fail_on(event):
            raise OSError("disk full")
        self.events.append(event)
        self.trace.append(("audit", event["event"], event["url"]))


def page(name):
    return (FIX / name).read_bytes()


class ParserTest(unittest.TestCase):
    def test_list_posts_pages_and_no_personal_fields(self):
        posts, pages = db.parse_list(page("list.html").decode())
        self.assertEqual([(p.post_id, p.published_at) for p in posts],
                         [("9000003", "2026-10-30"), ("9000002", "2026-10-02"), ("9000001", "2026-10-20")])
        self.assertEqual(posts[0].title, "2027학년도 교원 선발 재공고 (전체 제목)")  # full title from the title attribute
        self.assertEqual(pages, [2, 3])
        self.assertNotIn("홍", repr(posts))

    def test_detail_title_date_and_only_real_attachments(self):
        d = db.parse_detail(page("view.html").decode(), HOST + "/boardCnts/view.do?x=1")
        self.assertEqual((d.title, d.published_at), ("교과서 목록 게시", "2026-10-20"))
        self.assertEqual([a.name for a in d.attachments], ["목록(확정).pdf", "서식.hwp", "포스터.png"])
        self.assertEqual(d.attachments[0].url, HOST + "/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=aaa111")
        self.assertNotIn("홍", repr(d))
        self.assertNotIn("preview", repr(d))  # the preview service is outside the permitted scope

    def test_login_page_is_an_explicit_parse_failure(self):
        with self.assertRaises(db.BoardParseError):
            db.parse_detail(page("login.html").decode(), HOST + "/x")


class PermissionTest(unittest.TestCase):
    def fetcher(self, routes, permission, audit=None):
        server = FakeServer(routes)
        if audit is None and permission is not None:
            audit = MemoryAudit()
        return dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                          permission=permission, audit=audit), server

    def test_without_permission_robots_still_wins(self):
        f, server = self.fetcher({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)]}, None)
        with self.assertRaises(dc.CollectError):
            f.fetch(db.list_url("54793", "0201"))
        self.assertEqual(server.calls, [HOST + "/robots.txt"])

    def test_permission_covers_only_its_scope_and_records_overrides(self):
        url = db.list_url("54793", "0201")
        f, _ = self.fetcher({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], url: [ok(b"<html>")]}, PERMISSION)
        f.fetch(url)
        self.assertEqual(f.overrides, [url])
        with self.assertRaises(dc.CollectError) as caught:  # /Search/ is disallowed and NOT permitted
            f.fetch(HOST + "/Search/front/Search.jsp")
        self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)

    def test_board_allow_list_keeps_other_boards_under_robots(self):
        only = grant(board_ids=("54793",))
        f, server = self.fetcher({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], db.list_url("54793", "0201"): [ok(b"x")]}, only)
        f.fetch(db.list_url("54793", "0201"))
        for url in (db.list_url("54794", "0202"), db.view_url("54806", "1", "0211")):
            with self.assertRaises(dc.CollectError) as caught:
                f.fetch(url)
            self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
            self.assertNotIn(url, server.calls)

    def test_repository_permission_is_limited_to_board_54793(self):
        p = dc.Permission.load(Path(__file__).resolve().parents[1] / "evaluation/crawl/permission-dsmhs.json")
        self.assertEqual(p.board_ids, ("54793",))
        self.assertFalse(p.covers(db.list_url("54794", "0202")))
        self.assertTrue(p.covers(db.list_url("54793", "0201")))

    def test_unreadable_robots_is_not_overridden(self):
        f, _ = self.fetcher({HOST + "/robots.txt": [ok(b"", 503)]}, PERMISSION)
        with self.assertRaises(dc.CollectError):
            f.fetch(db.list_url("54793", "0201"))

    def test_permission_file_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            good = Path(tmp) / "p.json"
            good.write_text(json.dumps({"hosts": ["a.example"], "path_prefixes": ["/b/"], "verified": False}))
            self.assertFalse(dc.Permission.load(good).verified)
            for bad in ({"hosts": [], "path_prefixes": ["/b/"]}, {"hosts": ["a"], "path_prefixes": ["b/"]},
                        {"hosts": ["a"], "path_prefixes": ["/b/"], "min_interval_seconds": 1}):
                good.write_text(json.dumps(bad))
                with self.assertRaises(dc.CorpusError):
                    dc.Permission.load(good)

    def test_repository_permission_file_loads_and_keeps_the_3s_floor(self):
        p = dc.Permission.load(Path(__file__).resolve().parents[1] / "evaluation/crawl/permission-dsmhs.json")
        self.assertGreaterEqual(p.min_interval_seconds, 3)
        self.assertFalse(p.verified)  # still relayed, not seen


class CollectBoardTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(); self.addCleanup(self._tmp.cleanup)
        self.store = dc.CrawlStore(Path(self._tmp.name))

    def routes(self):
        files = lambda seq: HOST + f"/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq={seq}"
        view = lambda pid: db.view_url("54793", pid, "0201")
        list_html = page("list.html")
        return {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], db.list_url("54793", "0201"): [ok(list_html)],
                view("9000003"): [ok(page("login.html"))],
                view("9000002"): [ok(page("view.html").replace(b"2026-10-20", b"2026-10-02"))],  # date agrees with the list
                view("9000001"): [ok(page("view.html"))],
                files("aaa111"): [ok(PDF_V1)], files("bbb222"): [ok(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1hwp")]}

    def run_collect(self, max_posts):
        server = FakeServer(self.routes())
        f = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                       permission=PERMISSION, audit=MemoryAudit())
        return db.collect_board(self.store, f, board_id="54793", menu="0201", max_posts=max_posts), server

    def test_walks_the_board_collects_supported_files_and_records_the_rest(self):
        results, server = self.run_collect(max_posts=1)
        by_id = {r.post_id: r for r in results}
        self.assertIn("detail unparseable", by_id["9000003"].skipped)       # login/permission page: recorded, not bypassed
        self.assertEqual(by_id["9000002"].skipped, None)
        self.assertEqual(sorted(o["result"] for o in by_id["9000002"].outcomes), ["NEW", "NEW", dc.UNSUPPORTED_TYPE])
        self.assertNotIn("9000001", by_id)                                   # stopped after max_posts files-bearing posts
        self.assertEqual(len(self.store.load()["entries"]), 2)
        again, _ = self.run_collect(max_posts=1)
        self.assertEqual(sorted(o["result"] for r in again for o in r.outcomes if r.post_id == "9000002"),
                         ["UNCHANGED", "UNCHANGED", dc.UNSUPPORTED_TYPE])

    def test_attachment_names_naming_people_are_not_downloaded(self):
        routes = self.routes()
        for pid, day in (("9000002", b"2026-10-02"), ("9000001", b"2026-10-20")):
            routes[db.view_url("54793", pid, "0201")] = [ok(page("view.html").replace(b"2026-10-20", day).replace(
                "목록(확정).pdf".encode(), "수상자 명단.pdf".encode()))]
        server = FakeServer(routes)
        f = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                       permission=PERMISSION, audit=MemoryAudit())
        results = db.collect_board(self.store, f, board_id="54793", menu="0201", max_posts=1)
        self.assertNotIn(HOST + "/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=aaa111", server.calls)
        self.assertIn("EXCLUDED_TOPIC", [o["result"] for r in results for o in r.outcomes])
        self.assertEqual(len([e for e in self.store.load()["entries"] if e.endswith(".pdf")]), 0)

    def test_title_keywords_skip_the_post_before_any_detail_request(self):
        routes = self.routes()
        routes[db.list_url("54793", "0201")] = [ok(page("list.html").replace("최종 결과 발표".encode(), "합격자 발표".encode()))]
        server = FakeServer(routes)
        f = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                       permission=PERMISSION, audit=MemoryAudit())
        db.collect_board(self.store, f, board_id="54793", menu="0201", max_posts=1)
        self.assertNotIn(db.view_url("54793", "9000002", "0201"), server.calls)

    def test_purge_removes_state_and_unshared_bytes_and_logs(self):
        self.run_collect(max_posts=1)
        key = next(k for k in self.store.load()["entries"] if k.endswith(".pdf"))
        path = self.store.root / self.store.load()["entries"][key]["local_path"]
        self.assertTrue(path.is_file())
        self.assertTrue(self.store.purge(key, "test"))
        self.assertFalse(path.exists())
        self.assertNotIn(key, self.store.load()["entries"])
        self.assertIn("PURGED", self.store.error_path.read_text(encoding="utf-8"))
        self.assertFalse(self.store.purge(key, "again"))


URL = db.list_url("54793", "0201")
ROUTES = lambda: {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], URL: [ok(b"<html>list</html>")]}


def build(routes, permission, audit):
    trace = getattr(audit, "trace", [])
    server = FakeServer(routes)
    inner = server.__call__

    def transport(url, headers):
        trace.append(("transport", "get", url))
        return inner(url, headers)

    fetcher = dc.Fetcher(transport, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None,
                         permission=permission, audit=audit)
    return fetcher, server, trace


class PermissionGateTest(unittest.TestCase):
    """The grant must be verified and complete before it may override robots.txt."""

    def refused(self, permission, kind=dc.PERMISSION_REFUSED):
        audit = MemoryAudit()
        fetcher, server, _ = build(ROUTES(), permission, audit)
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(URL)
        self.assertEqual(caught.exception.kind, kind)
        self.assertNotIn(URL, server.calls)  # nothing was sent to the school
        self.assertEqual((audit.events, fetcher.overrides), ([], []))  # and nothing was recorded as an override
        return str(caught.exception)

    def test_an_unverified_grant_is_refused_even_when_everything_else_is_filled(self):
        self.assertIn("verified", self.refused(grant(verified=False)))

    def test_a_grant_with_missing_evidence_is_refused(self):
        for field in ("granted_by", "granted_on", "reference"):
            for empty in (None, "", "   "):
                with self.subTest(field=field, value=empty):
                    self.assertIn(field, self.refused(grant(**{field: empty})))

    def test_a_grant_with_a_malformed_date_or_no_scope_or_a_short_interval_is_refused(self):
        self.assertIn("ISO date", self.refused(grant(granted_on="yesterday")))
        self.assertIn("min_interval_seconds", self.refused(grant(min_interval_seconds=1)))
        # An empty scope covers nothing, so robots.txt simply stands (still no request); the grant is also reported unusable.
        for field, word in (("hosts", "hosts"), ("path_prefixes", "path_prefixes")):
            self.refused(grant(**{field: ()}), kind=dc.ROBOTS_DISALLOWED)
            self.assertIn(word, grant(**{field: ()}).refusal())

    def test_only_the_boolean_true_verifies(self):
        for value in ("true", 1, "yes", None):
            with self.subTest(value=value):
                self.assertIn("verified", self.refused(grant(verified=value)))

    def test_refusal_text_lists_every_problem_at_once(self):
        text = grant(verified=False, granted_by=None, reference="").refusal()
        for word in ("verified", "granted_by", "reference"):
            self.assertIn(word, text)
        self.assertIsNone(grant().refusal())

    def test_a_refused_grant_does_not_block_paths_robots_allows(self):
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], HOST + "/sub/info.do": [ok(b"ok")]}
        fetcher, _, _ = build(routes, grant(verified=False), MemoryAudit())
        self.assertEqual(fetcher.fetch(HOST + "/sub/info.do"), b"ok")  # not an override, so no grant is needed

    def test_out_of_scope_requests_stay_under_robots_and_are_not_audited(self):
        audit = MemoryAudit()
        fetcher, server, _ = build(ROUTES(), grant(board_ids=("54793",)), audit)
        for url in (db.list_url("54794", "0202"), HOST + "/Search/front/Search.jsp"):
            with self.assertRaises(dc.CollectError) as caught:
                fetcher.fetch(url)
            self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
            self.assertNotIn(url, server.calls)
        self.assertEqual(audit.events, [])

    def test_the_repository_grant_stays_unverified_and_is_therefore_refused(self):
        path = Path(__file__).resolve().parents[1] / "evaluation/crawl/permission-dsmhs.json"
        permission = dc.Permission.load(path)
        self.assertIs(permission.verified, False)
        self.assertIn("verified", permission.refusal())
        self.refused(permission)

    def test_a_permission_without_an_audit_log_cannot_be_used(self):
        with self.assertRaises(ValueError):
            dc.Fetcher(FakeServer({}), permission=grant())


class AuditTest(unittest.TestCase):
    """Every override request is recorded before it is sent; no record means no request."""

    def test_a_normal_override_is_audited_before_the_request_and_again_with_the_outcome(self):
        audit = MemoryAudit()
        fetcher, _, trace = build(ROUTES(), grant(), audit)
        self.assertEqual(fetcher.fetch(URL), b"<html>list</html>")
        self.assertEqual([t for t in trace if t[2] == URL], [("audit", "robots_override_request", URL),
                                                              ("transport", "get", URL),
                                                              ("audit", "robots_override_response", URL)])
        request, response = audit.events
        self.assertEqual((request["host"], request["path"], request["attempt"]), ("dsmhs.djsch.kr", "/boardCnts/list.do", 1))
        self.assertEqual((response["status"], fetcher.overrides), (200, [URL]))
        self.assertEqual(request["permission"]["verified"], True)

    def test_every_retry_attempt_is_audited(self):
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], URL: [ok(b"", 503), ConnectionError("reset"), ok(b"fine")]}
        audit = MemoryAudit()
        fetcher, server, _ = build(routes, grant(), audit)
        self.assertEqual(fetcher.fetch(URL), b"fine")
        self.assertEqual(server.calls.count(URL), 3)
        self.assertEqual([(e["event"], e["attempt"]) for e in audit.events],
                         [("robots_override_request", 1), ("robots_override_response", 1),
                          ("robots_override_request", 2), ("robots_override_failed", 2),
                          ("robots_override_request", 3), ("robots_override_response", 3)])
        self.assertEqual(len(fetcher.overrides), 3)

    def test_a_same_host_redirect_between_covered_urls_is_audited_per_hop(self):
        second = HOST + "/boardCnts/list.do?type=default&page=2&boardID=54793&m=0201&s=dsmhs"
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)],
                  URL: [dc.Response(302, {"location": second}, b"")], second: [ok(b"two")]}
        audit = MemoryAudit()
        fetcher, _, _ = build(routes, grant(), audit)
        self.assertEqual(fetcher.fetch(URL), b"two")
        self.assertEqual([e["url"] for e in audit.events if e["event"] == "robots_override_request"], [URL, second])

    def test_when_the_request_line_cannot_be_written_nothing_is_sent(self):
        audit = MemoryAudit(fail_on=lambda e: True)
        fetcher, server, _ = build(ROUTES(), grant(), audit)
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(URL)
        self.assertEqual(caught.exception.kind, dc.AUDIT_FAILED)
        self.assertNotIn(URL, server.calls)
        self.assertEqual(fetcher.overrides, [])

    def test_when_only_the_outcome_line_fails_the_response_is_discarded_and_not_cached(self):
        audit = MemoryAudit(fail_on=lambda e: e["event"] == "robots_override_response")
        fetcher, server, _ = build(ROUTES(), grant(), audit)
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(URL)
        self.assertEqual(caught.exception.kind, dc.AUDIT_FAILED)
        self.assertEqual(server.calls.count(URL), 1)
        with self.assertRaises(dc.CollectError):  # nothing was cached, so a second fetch tries (and audits) again
            fetcher.fetch(URL)
        self.assertEqual(server.calls.count(URL), 2)

    def test_collect_attachment_does_not_store_a_file_when_the_audit_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = dc.CrawlStore(Path(tmp))
            file_url = HOST + "/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=aaa111"
            routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], file_url: [ok(PDF_V1)]}
            fetcher, server, _ = build(routes, grant(), MemoryAudit(fail_on=lambda e: True))
            with self.assertRaises(dc.CollectError):
                dc.collect_attachment(store, fetcher, post_id="1", source_url=HOST, attachment_url=file_url,
                                      attachment_name="a.pdf", published_at="2026-01-01")
            self.assertNotIn(file_url, server.calls)
            self.assertEqual(store.load()["entries"], {})
            self.assertIn("AUDIT_FAILED", store.error_path.read_text(encoding="utf-8"))

    def test_the_real_audit_log_appends_fsynced_json_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = dc.CrawlStore(Path(tmp))
            fetcher, _, _ = build(ROUTES(), grant(), store.audit_log())
            fetcher.fetch(URL)
            lines = [json.loads(l) for l in store.audit_path.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([l["event"] for l in lines], ["robots_override_request", "robots_override_response"])
            self.assertTrue(all(l["at"].endswith("+00:00") and l["url"] == URL for l in lines))
            before = store.audit_path.read_bytes()
            fetcher2, _, _ = build(ROUTES(), grant(), store.audit_log())
            fetcher2.fetch(URL)
            self.assertTrue(store.audit_path.read_bytes().startswith(before))  # appended, never rewritten

    def test_an_unwritable_audit_path_is_audit_failed(self):
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "file"
            blocker.write_text("not a directory")
            fetcher, server, _ = build(ROUTES(), grant(), dc.AuditLog(blocker / "override-audit.jsonl"))
            with self.assertRaises(dc.CollectError) as caught:
                fetcher.fetch(URL)
            self.assertEqual(caught.exception.kind, dc.AUDIT_FAILED)
            self.assertNotIn(URL, server.calls)

    def test_requests_without_an_override_are_not_audited(self):
        routes = {HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], HOST + "/sub/info.do": [ok(b"ok")]}
        audit = MemoryAudit()
        fetcher, _, _ = build(routes, grant(), audit)
        fetcher.fetch(HOST + "/sub/info.do")
        self.assertEqual((audit.events, fetcher.overrides), ([], []))


class CliTest(unittest.TestCase):
    def test_the_cli_refuses_the_unverified_repository_grant_before_any_request(self):
        from unittest import mock
        path = Path(__file__).resolve().parents[1] / "evaluation/crawl/permission-dsmhs.json"
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(dc, "Fetcher") as fetcher_class:
            code = db.main(["--store", tmp, "--permission", str(path), "--board", "54793", "--menu", "0201", "--max-posts", "1"])
            self.assertEqual(code, 1)
            fetcher_class.assert_not_called()  # no Fetcher was even built, so no request could be sent
            self.assertFalse((Path(tmp) / "override-audit.jsonl").exists())

    def test_the_cli_without_a_permission_never_gets_an_override(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(dc, "Fetcher") as fetcher_class, \
                mock.patch.object(db, "collect_board", return_value=[]):
            fetcher_class.return_value.permission = None
            fetcher_class.return_value.overrides = []
            db.main(["--store", tmp, "--board", "54793", "--menu", "0201", "--max-posts", "1"])
            fetcher_class.assert_called_once_with(permission=None, audit=None)


if __name__ == "__main__":
    unittest.main()
