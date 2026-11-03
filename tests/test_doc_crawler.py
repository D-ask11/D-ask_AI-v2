import json, tempfile, unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from scripts import doc_crawler as dc
from scripts.corpus_tools import CorpusError

# The robots.txt the school served on 2026-11-03, verbatim.
SCHOOL_ROBOTS = (b"User-agent: Googlebot\nDisallow: /Search/front/Search.jsp\n\n"
                 b"User-agent: *\nDisallow: /Search/\nDisallow: /boardCnts/")
OPEN_ROBOTS = b"User-agent: *\nDisallow: /private/\n"
HOST = "https://school.example"
FILE_URL = HOST + "/files/notice.pdf"
PDF_V1, PDF_V2 = b"%PDF-1.4 version one", b"%PDF-1.4 version two"


class FakeServer:
    """Scripted transport: per-URL list of responses (the last one repeats)."""

    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def __call__(self, url, headers):
        self.calls.append(url)
        script = self.routes.get(url)
        if script is None:
            return dc.Response(404, {}, b"")
        item = script.pop(0) if len(script) > 1 else script[0]
        if isinstance(item, Exception):
            raise item
        return item


def ok(body, status=200, **headers):
    return dc.Response(status, headers, body)


def fetcher_for(routes, sleeps=None):
    server = FakeServer(routes)
    sleeps = [] if sleeps is None else sleeps
    return dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=sleeps.append), server, sleeps


class RobotsAndAccessTest(unittest.TestCase):
    def test_school_robots_blocks_board_paths_before_any_request_to_them(self):
        fetcher, server, _ = fetcher_for({"https://dsmhs.djsch.kr/robots.txt": [ok(SCHOOL_ROBOTS)]})
        url = "https://dsmhs.djsch.kr/boardCnts/fileDown.do?x=1"
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(url)
        self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
        self.assertEqual(server.calls, ["https://dsmhs.djsch.kr/robots.txt"])

    def test_unreadable_robots_fails_closed(self):
        for reply in (ok(b"", 503), ConnectionError("down")):
            fetcher, server, _ = fetcher_for({HOST + "/robots.txt": [reply]})
            with self.assertRaises(dc.CollectError) as caught:
                fetcher.fetch(FILE_URL)
            self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
            self.assertNotIn(FILE_URL, server.calls)

    def test_missing_robots_means_no_restriction(self):
        fetcher, _, _ = fetcher_for({FILE_URL: [ok(PDF_V1)]})  # robots.txt -> 404
        self.assertEqual(fetcher.fetch(FILE_URL), PDF_V1)

    def test_non_https_is_refused_without_a_request(self):
        fetcher, server, _ = fetcher_for({})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch("http://school.example/files/notice.pdf")
        self.assertEqual(caught.exception.kind, dc.UNSAFE_URL)
        self.assertEqual(server.calls, [])

    def test_login_wall_is_recorded_not_retried(self):
        fetcher, server, _ = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)], FILE_URL: [ok(b"", 401)]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(FILE_URL)
        self.assertEqual(caught.exception.kind, dc.ACCESS_DENIED)
        self.assertEqual(server.calls.count(FILE_URL), 1)


class RedirectTest(unittest.TestCase):
    ROBOTS = {HOST + "/robots.txt": [ok(b"User-agent: *\nDisallow: /boardCnts/\n")]}

    def moved(self, location, status=302):
        return dc.Response(status, {"location": location}, b"")

    def test_redirect_into_a_disallowed_path_is_not_requested(self):
        target = HOST + "/boardCnts/fileDown.do?id=1"
        fetcher, server, _ = fetcher_for({**self.ROBOTS, FILE_URL: [self.moved(target)], target: [ok(PDF_V1)]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(FILE_URL)
        self.assertEqual(caught.exception.kind, dc.ROBOTS_DISALLOWED)
        self.assertNotIn(target, server.calls)

    def test_redirect_to_another_host_or_http_is_refused_without_a_request(self):
        for target in ("https://other.example/f.pdf", "http://school.example/f.pdf"):
            fetcher, server, _ = fetcher_for({**self.ROBOTS, FILE_URL: [self.moved(target)]})
            with self.assertRaises(dc.CollectError) as caught:
                fetcher.fetch(FILE_URL)
            self.assertEqual(caught.exception.kind, dc.UNSAFE_REDIRECT)
            self.assertNotIn(target, server.calls)

    def test_allowed_same_host_redirect_is_followed_and_cached_under_the_requested_url(self):
        moved_to = HOST + "/files/v2/notice.pdf"
        fetcher, server, _ = fetcher_for({**self.ROBOTS, FILE_URL: [self.moved("/files/v2/notice.pdf", 301)],
                                          moved_to: [ok(PDF_V1)]})
        self.assertEqual(fetcher.fetch(FILE_URL), PDF_V1)
        fetcher.fetch(FILE_URL)
        self.assertEqual(server.calls.count(moved_to), 1)

    def test_redirect_loop_and_missing_location_are_bounded(self):
        fetcher, server, _ = fetcher_for({**self.ROBOTS, FILE_URL: [self.moved(FILE_URL)]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(FILE_URL)
        self.assertEqual(caught.exception.kind, dc.UNSAFE_REDIRECT)
        self.assertEqual(server.calls.count(FILE_URL), dc.MAX_REDIRECTS + 1)
        fetcher, _, _ = fetcher_for({**self.ROBOTS, FILE_URL: [dc.Response(302, {}, b"")]})
        with self.assertRaises(dc.CollectError):
            fetcher.fetch(FILE_URL)

    def test_the_default_transport_never_follows_a_redirect(self):
        from urllib.request import Request
        handler = dc._NoRedirect()
        self.assertIsNone(handler.redirect_request(Request(FILE_URL), None, 302, "Found", {}, HOST + "/boardCnts/x"))


class RetryAndThrottleTest(unittest.TestCase):
    def test_server_errors_are_retried_with_backoff_then_succeed(self):
        fetcher, server, sleeps = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)],
                                               FILE_URL: [ok(b"", 503), ConnectionError("reset"), ok(PDF_V1)]})
        self.assertEqual(fetcher.fetch(FILE_URL), PDF_V1)
        self.assertEqual(server.calls.count(FILE_URL), 3)
        self.assertEqual(sleeps, [2.0, 4.0])

    def test_exhausted_retries_raise_the_last_error(self):
        fetcher, server, _ = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)], FILE_URL: [ConnectionError("down")]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(FILE_URL)
        self.assertEqual((caught.exception.kind, caught.exception.attempts), (dc.NETWORK_ERROR, dc.MAX_ATTEMPTS))
        self.assertEqual(server.calls.count(FILE_URL), dc.MAX_ATTEMPTS)

    def test_not_found_is_not_retried(self):
        fetcher, server, _ = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)], FILE_URL: [ok(b"", 404)]})
        with self.assertRaises(dc.CollectError) as caught:
            fetcher.fetch(FILE_URL)
        self.assertEqual(caught.exception.kind, dc.NOT_FOUND)
        self.assertEqual(server.calls.count(FILE_URL), 1)

    def test_retry_after_is_honoured_and_capped(self):
        fetcher, _, sleeps = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)],
                                          FILE_URL: [ok(b"", 429, **{"retry-after": "7"}), ok(b"", 429, **{"retry-after": "9999"}), ok(PDF_V1)]})
        fetcher.fetch(FILE_URL)
        self.assertEqual(sleeps, [7.0, dc.MAX_RETRY_AFTER_SECONDS])

    def test_requests_are_spaced_by_the_minimum_interval(self):
        now, slept = [0.0], []
        throttle = dc.Throttle(3.0, clock=lambda: now[0], sleep=lambda s: (slept.append(s), now.__setitem__(0, now[0] + s)))
        throttle.wait(); now[0] += 1.0; throttle.wait(); throttle.wait()
        self.assertEqual(slept, [2.0, 3.0])

    def test_a_url_is_downloaded_once_per_run(self):
        fetcher, server, _ = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)], FILE_URL: [ok(PDF_V1)]})
        fetcher.fetch(FILE_URL); fetcher.fetch(FILE_URL)
        self.assertEqual(server.calls.count(FILE_URL), 1)


class ChangeDetectionTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(); self.addCleanup(self._tmp.cleanup)
        self.tick = [datetime(2026, 11, 3, tzinfo=timezone.utc)]
        self.store = dc.CrawlStore(Path(self._tmp.name), clock=lambda: self.tick[0])

    def record(self, data, post="9001", name="notice.pdf", **kw):
        return self.store.record(post_id=post, source_url=HOST + "/post/" + post, attachment_name=name,
                                 published_at="2026-10-01", data=data, **kw)

    def test_new_then_unchanged_then_changed(self):
        first = self.record(PDF_V1)
        self.tick[0] += timedelta(days=1)
        again = self.record(PDF_V1)
        self.tick[0] += timedelta(days=1)
        edited = self.record(PDF_V2)
        self.assertEqual((first.status, again.status, edited.status), (dc.NEW, dc.UNCHANGED, dc.CHANGED))
        self.assertEqual(edited.previous_sha256, first.sha256)
        entry = self.store.load()["entries"]["9001/notice.pdf"]
        self.assertEqual([v["sha256"] for v in entry["history"]], [first.sha256, edited.sha256])
        self.assertEqual(entry["first_collected_at"], "2026-11-03T00:00:00+00:00")
        self.assertEqual(entry["last_changed_at"], "2026-11-05T00:00:00+00:00")
        self.assertEqual(entry["last_checked_at"], "2026-11-05T00:00:00+00:00")

    def test_unchanged_recheck_keeps_last_changed_and_history(self):
        self.record(PDF_V1); self.tick[0] += timedelta(days=3); self.record(PDF_V1)
        entry = self.store.load()["entries"]["9001/notice.pdf"]
        self.assertEqual((entry["last_changed_at"], len(entry["history"])), ("2026-11-03T00:00:00+00:00", 1))
        self.assertEqual(entry["last_checked_at"], "2026-11-06T00:00:00+00:00")

    def test_changed_file_keeps_the_previous_bytes(self):
        first, edited = self.record(PDF_V1), self.record(PDF_V2)
        root = self.store.root
        self.assertEqual((root / first.local_path).read_bytes(), PDF_V1)
        self.assertEqual((root / edited.local_path).read_bytes(), PDF_V2)

    def test_identical_bytes_are_stored_once(self):
        a, b = self.record(PDF_V1, post="1"), self.record(PDF_V1, post="2")
        self.assertEqual(a.local_path, b.local_path)
        self.assertEqual(len(list((self.store.root / "blobs").rglob("*.pdf"))), 1)

    def test_state_has_the_required_fields(self):
        self.record(PDF_V1, attachment_url=FILE_URL)
        entry = self.store.load()["entries"]["9001/notice.pdf"]
        for name in ("post_id", "source_url", "published_at", "first_collected_at", "last_checked_at",
                     "sha256", "size_bytes", "local_path", "attachment_url", "source_type", "status"):
            self.assertIn(name, entry)
        self.assertEqual(entry["size_bytes"], len(PDF_V1))

    def test_html_in_place_of_a_file_is_refused_and_not_stored(self):
        with self.assertRaises(dc.CollectError) as caught:
            self.record(b"<html>login</html>")
        self.assertEqual(caught.exception.kind, dc.TYPE_MISMATCH)
        self.assertFalse(self.store.state_path.exists())

    def test_malformed_inputs_are_rejected_not_coerced(self):
        with self.assertRaises(ValueError):
            self.store.record(post_id="1", source_url=HOST, attachment_name="a.pdf", published_at="2026-13-45", data=PDF_V1)
        with self.assertRaises(CorpusError):
            self.record(PDF_V1, name="../evil.pdf")
        for bad_id in ("", " ", "a/b", "../x", "게시물"):
            with self.assertRaises(CorpusError):
                self.record(PDF_V1, post=bad_id)
        with self.assertRaises(dc.CollectError):
            self.record(b"x", name="sheet.xlsx")

    def test_collect_attachment_end_to_end_and_error_log(self):
        fetcher, _, _ = fetcher_for({HOST + "/robots.txt": [ok(OPEN_ROBOTS)], FILE_URL: [ok(PDF_V1)]})
        args = dict(post_id="9001", source_url=HOST + "/post/9001", attachment_url=FILE_URL,
                    attachment_name="notice.pdf", published_at="2026-10-01")
        self.assertEqual(dc.collect_attachment(self.store, fetcher, **args).status, dc.NEW)
        blocked, server, _ = fetcher_for({HOST + "/robots.txt": [ok(b"User-agent: *\nDisallow: /files/")]})
        with self.assertRaises(dc.CollectError):
            dc.collect_attachment(self.store, blocked, **args)
        sheet = dict(args, attachment_name="sheet.xlsx", attachment_url=HOST + "/files/sheet.xlsx")
        with self.assertRaises(dc.CollectError):
            dc.collect_attachment(self.store, blocked, **sheet)
        self.assertEqual(server.calls, [HOST + "/robots.txt"])  # unsupported type made no request
        kinds = [json.loads(l)["kind"] for l in self.store.error_path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(kinds, [dc.ROBOTS_DISALLOWED, dc.UNSUPPORTED_TYPE])
        self.assertEqual(self.store.load()["entries"]["9001/notice.pdf"]["status"], dc.NEW)  # failure left state alone

    def test_cli_ingest_local_and_report(self):
        source = Path(self._tmp.name) / "in" / "notice.pdf"
        source.parent.mkdir(); source.write_bytes(PDF_V1)
        store = str(Path(self._tmp.name) / "store")
        base = ["ingest-local", "--store", store, "--post-id", "9", "--source-url", HOST, "--published-at", "2026-10-01", "--file", str(source)]
        self.assertEqual(dc.main(base), 0)
        source.write_bytes(PDF_V2)
        self.assertEqual(dc.main(base), 0)
        self.assertEqual(dc.main(["report", "--store", store]), 0)
        self.assertEqual(dc.CrawlStore(Path(store)).load()["entries"]["9/notice.pdf"]["status"], dc.CHANGED)


if __name__ == "__main__":
    unittest.main()
