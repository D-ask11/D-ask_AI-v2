"""Public static pages of dsmhs.djsch.kr (M7 site pages): discover, collect, version.

    robots.txt  →  sitemap + main page links  →  classify (ALLOWED / refused, with the reason)
    →  throttled GET  →  page identity check  →  body text (menus, header, footer, share buttons removed)
    →  NFC normalization  →  personal-data screen (before anything is written)
    →  content SHA-256  →  NEW / CHANGED / UNCHANGED  →  versioned local store

This is the *static-page* counterpart of `dsmhs_posts` (board posts). Board paths (`/boardCnts/`)
are disallowed by the school's robots.txt and stay out: nothing here can override robots.txt (no
`Permission`, no flag), and `permission-dsmhs.json` is neither read nor changed.

Reused, not re-implemented:
    - every request: `doc_crawler.Fetcher` (robots.txt, 3 s interval, timeout, retry, same-host
      https redirects, size cap). `Fetcher.allows` only asks robots.txt, so links are classified
      before any request is made;
    - attachments: `doc_crawler.collect_attachment` → `CrawlStore` (signature check, SHA-256
      NEW/CHANGED/UNCHANGED, content-addressed blobs), and only when robots.txt allows that file URL;
    - the version store: `dsmhs_posts.PostStore` (flock, temp dir → rename → read-back verification,
      `post.json` as the commit point, unreferenced-version recovery), through a subclass that only
      changes the key and the directory;
    - normalization, title cleaning, personal-data patterns and hashing: `dsmhs_posts`;
    - the body-text walker (block/cell handling): `dsmhs_board._DetailParser`, started at the page
      content `div` instead of a post `viewBox`.

Approval and export (corpus-manifest-spec §4.1 "정적 웹페이지 snapshot", ADR-013 Updated 2026-12-15):
    - the snapshot is a `TXT` with `source_attachment_name: null`; `export` writes a *proposal*
      (`proposals.jsonl`), the normalized TXT under `raw/dsmhs-pages/`, and the original HTML bytes under
      `source-html/` (outside `raw/`, so M10 never sees an unregistered file). It never writes a corpus
      package. The fields a person decides (`document_id`, `topic_slug`, `target_academic_year`,
      `supersedes`) are left out of `manifest_record`;
    - `approve` refuses without a **terms clearance** that a person supplies on the command line
      (who granted use, when, where it is recorded). Nothing here fills those values in, and the school's
      copyright policy (no KOGL mark → prior consultation) is the reason the gate exists. `export` checks the
      clearance again and fails closed;
    - raw HTML and the TXT are both kept: the TXT is the corpus file, the HTML stays in the crawl store
      (content-addressed, SHA-256 in the version metadata) and in the export's `source-html/`.

What is deliberately **not** done here:
    - no HTML parser for indexing: the corpus file is the extracted text, as for post bodies;
    - no publication date is ever created: pages have none, `published_at` is `null`, and the
      academic year is left to the person;
    - terms of use are recorded per page and not decided (see `terms`): the school's copyright policy
      frees only works that carry a KOGL mark and asks for prior consultation otherwise.

Two hashes, as in `dsmhs_posts`: `content_sha256` (normalized title + body, change detection) and
`file_sha256` (the stored `content.txt` bytes). `raw_sha256` is the bytes the server sent.
"""

from __future__ import annotations

import argparse, hashlib, json, os, re, sys, time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse

from scripts import corpus_tools
from scripts import doc_crawler as dc
from scripts import dsmhs_board as db
from scripts import dsmhs_posts as dp

BASE = "https://dsmhs.djsch.kr"
HOST = "dsmhs.djsch.kr"
SCHOOL = "dsmhs"
SITEMAP_URL = f"{BASE}/sitemap.do?s={SCHOOL}"
MAIN_URL = f"{BASE}/main.do?s={SCHOOL}"
COPYRIGHT_POLICY_URL = f"{BASE}/copyright.do"
DISCOVERY_SCHEMA = 1
MIN_BODY_CHARS = 40  # letters/digits; less is a page without text (images, a widget), not stored

# Discovery verdicts. Only ALLOWED is ever requested.
ALLOWED = "ALLOWED"
ROBOTS_DISALLOWED = dc.ROBOTS_DISALLOWED
MENU_ACCESS_DENIED = "MENU_ACCESS_DENIED"        # the menu itself says "no access" (login / permission)
ACCOUNT_OR_NAVIGATION = "ACCOUNT_OR_NAVIGATION"  # login, join, home, sitemap: not content
OUT_OF_CORPUS_SCOPE = "OUT_OF_CORPUS_SCOPE"      # meals, schedule: AGENTS.md §3
SITE_POLICY_PAGE = "SITE_POLICY_PAGE"            # privacy / terms / accessibility boilerplate
EXTERNAL_HOST = "EXTERNAL_HOST"
UNKNOWN_PATH = "UNKNOWN_PATH_NOT_COLLECTED"      # fail closed: only the known static layouts are collected

# Collection verdicts (besides NEW / CHANGED / UNCHANGED).
LOGIN_REQUIRED = "LOGIN_REQUIRED"
LAYOUT_UNRECOGNIZED = "LAYOUT_UNRECOGNIZED"
SOURCE_MISMATCH = "SOURCE_MISMATCH"
EMPTY_BODY = "EMPTY_BODY"
PII_REVIEW = dp.PII_REVIEW
DUPLICATE_CONTENT = "DUPLICATE_CONTENT"
STORE_FAILED = dp.STORE_FAILED

NEW, CHANGED, UNCHANGED = dc.NEW, dc.CHANGED, dc.UNCHANGED

# The static page layouts of this site (`div.subContent_body` after `h2#pageTitle`).
STATIC_PATHS = frozenset({"/sub/info.do", "/greeting/view.do", "/openMap/view.do", "/schlHistNew/form.do",
                          "/minwon/info/tab.do", "/open/info/tab.do"})
OUT_OF_SCOPE_PATHS = {"/sFoodList.do": "meals are not corpus material (AGENTS.md §3)",
                      "/scheduleH/list.do": "school schedule is structured-lookup data, not corpus (AGENTS.md §3)",
                      "/schedule/list.do": "school schedule is structured-lookup data, not corpus (AGENTS.md §3)"}
SITE_POLICY_PATHS = frozenset({"/privacy.do", "/copyright.do", "/policy.do", "/web/acc/info.do", "/videoInfo.do"})
ACCOUNT_PATHS = frozenset({"/login.do", "/join.do", "/main.do", "/sitemap.do"})
# Page chrome inside the content div: print/share buttons.
CHROME_CLASSES = frozenset({"snsBox", "sns_more", "box_line_map"})

_PAGE_KEY = re.compile(r"dsmhs-page-[0-9]{4,8}")
_MENU = re.compile(r"[0-9]{4,8}")
_WHITESPACE = re.compile(r"\s+")
_KOGL = re.compile(r"kogl|공공누리", re.I)
_FILE_EXTENSIONS = tuple(dc.EXTENSION_TYPES)


# --------------------------------------------------------------------------- URLs and discovery

def canonical_url(url: str) -> str:
    """One spelling per page: no fragment, `s=dsmhs` present on this school's URLs, query sorted, `lev=0` (default) dropped."""
    parsed = urlparse(url)
    query = {k: v for k, v in parse_qsl(parsed.query, keep_blank_values=False) if not (k == "lev" and v == "0")}
    if parsed.hostname == HOST:
        query.setdefault("s", SCHOOL)  # another site's URL is recorded as it is
    suffix = f"?{urlencode(sorted(query.items()))}" if query else ""
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path or '/'}{suffix}"


def page_key(menu: str) -> str:
    if not _MENU.fullmatch(menu):
        raise ValueError(f"a menu id is 4-8 digits: {menu!r}")
    return f"{SCHOOL}-page-{menu}"


def menu_of(url: str) -> str | None:
    values = [v for k, v in parse_qsl(urlparse(url).query) if k == "m"]
    return values[0] if len(values) == 1 and _MENU.fullmatch(values[0]) else None


def classify(url: str, fetcher: dc.Fetcher) -> tuple[str, str]:
    """(verdict, reason) for one absolute URL, decided without requesting it."""
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != HOST:
        return EXTERNAL_HOST, f"{parsed.hostname or parsed.scheme}: only {HOST} is collected"
    if not fetcher.allows(url):
        return ROBOTS_DISALLOWED, f"robots.txt disallows {parsed.path}"
    if parsed.path in ACCOUNT_PATHS:
        return ACCOUNT_OR_NAVIGATION, "login / join / home / sitemap are not content"
    if parsed.path in OUT_OF_SCOPE_PATHS:
        return OUT_OF_CORPUS_SCOPE, OUT_OF_SCOPE_PATHS[parsed.path]
    if parsed.path in SITE_POLICY_PATHS:
        return SITE_POLICY_PAGE, "site policy boilerplate, not school information"
    if parsed.path in STATIC_PATHS:
        if menu_of(url) is None:
            return UNKNOWN_PATH, "no menu id (m): the page cannot be identified"
        return ALLOWED, "static page, allowed by robots.txt, no login in the link"
    return UNKNOWN_PATH, f"{parsed.path} is not a known static page layout"


def discover(fetcher: dc.Fetcher, now: str) -> dict[str, Any]:
    """Read the sitemap and the main page, classify every distinct link, and return the discovery record."""
    robots = fetcher.fetch(f"{BASE}/robots.txt")  # cached by the fetcher: this is the copy it obeys
    entries: dict[str, dict[str, Any]] = {}
    denied: dict[str, dict[str, Any]] = {}
    for source in (SITEMAP_URL, MAIN_URL):
        parser = corpus_tools.LinkParser()
        parser.feed(fetcher.fetch(source).decode("utf-8", errors="replace"))
        parser.close()
        for href, label in parser.links:
            href = href.strip()
            if not href or href.startswith(("#", "mailto:", "tel:")):
                continue
            if href.lower().startswith("javascript:"):
                if "접근권한" in href and label:  # "메뉴접근권한이 없습니다": a menu that needs a login
                    row = denied.setdefault(label, {"url": None, "labels": [label], "sources": [], "page_key": None,
                                                    "status": MENU_ACCESS_DENIED,
                                                    "reason": "the menu link itself reports no access (login or permission)"})
                    row["sources"] = sorted({*row["sources"], source})
                continue
            url = canonical_url(urljoin(source, href))
            row = entries.setdefault(url, {"url": url, "labels": [], "sources": [], "page_key": None})
            if label and label not in row["labels"]:
                row["labels"].append(label)
            row["sources"] = sorted({*row["sources"], source})
    for url, row in entries.items():
        row["status"], row["reason"] = classify(url, fetcher)
        if row["status"] == ALLOWED:
            row["page_key"] = page_key(menu_of(url))
    rows = [*entries.values(), *denied.values()]
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    return {"schema": DISCOVERY_SCHEMA, "discovered_at": now, "school": SCHOOL,
            "robots_txt": {"url": f"{BASE}/robots.txt", "sha256": hashlib.sha256(robots).hexdigest(),
                           "text": robots.decode("utf-8", errors="replace")},
            "sources": [SITEMAP_URL, MAIN_URL], "total": len(rows), "counts": dict(sorted(counts.items())),
            "entries": rows}


# --------------------------------------------------------------------------- page parsing

class _PageParser(db._DetailParser):
    """Body text of `div.subContent_body`, without the title, the print/share buttons or the line map.

    Everything before that div (menus, header) and after it (footer) is never read as body: the
    parent walker only collects text while its `div` depth is open.
    """

    def __init__(self) -> None:
        super().__init__()
        self.found_body = False
        self.page_title: str | None = None
        self.active_hrefs: list[str] = []         # the on-page navigation's current items (`li.on`), outermost first
        self.location_path: list[str] = []        # the breadcrumb: parent menus, then this page
        self.body_links: list[tuple[str, str]] = []
        self._title_buf: list[str] | None = None
        self._skip_at: int | None = None
        self._on = False
        self._loc = False
        self._seg: list[str] | None = None
        self._link_href: str | None = None
        self._link_buf: list[str] = []
        self._caption = False  # <caption> is screen-reader text ("…의 정보를 포함한 표입니다"), not page content

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        classes = set((a.get("class") or "").split())
        if not self._body_depth:
            if tag == "li":
                self._on = "on" in classes
            elif tag == "a" and self._on and a.get("href"):
                self.active_hrefs.append(a["href"])
                self._on = False  # one item per `li.on`; a nested `li.on` sets it again
            elif tag == "p" and a.get("id") == "location":
                self._loc = True
            elif tag in ("span", "strong") and self._loc:
                self._seg = []
            if tag == "div" and "subContent_body" in classes and not self.found_body:
                self.found_body = True
                self._body_depth = 1
            return
        if tag == "caption":
            self._caption = True
        if tag == "h2" and a.get("id") == "pageTitle" and self.page_title is None:
            self._title_buf = []
        if tag == "div" and self._skip_at is None and classes & CHROME_CLASSES:
            self._skip_at = self._body_depth + 1
        if tag == "a" and self._skip_at is None and a.get("href"):
            self._link_href, self._link_buf = a["href"], []
        super().handle_starttag(tag, attrs)

    def handle_data(self, data):
        if self._body_depth:
            data = _WHITESPACE.sub(" ", data)  # HTML: a source line break is a space, not a line break
            if self._caption:
                return
            if self._title_buf is not None:
                self._title_buf.append(data)
                return
            if self._skip_at is not None:
                return
            if self._link_href is not None:
                self._link_buf.append(data)
        elif self._seg is not None:
            self._seg.append(data)
        super().handle_data(data)

    def handle_endtag(self, tag):
        if not self._body_depth:
            if tag in ("span", "strong") and self._seg is not None:
                text = " ".join("".join(self._seg).split())
                self._seg = None
                if text:
                    self.location_path.append(text)
            elif tag == "p":
                self._loc = False
            elif tag == "li":
                self._on = False
            return
        if tag == "caption":
            self._caption = False
        if tag == "h2" and self._title_buf is not None:
            self.page_title, self._title_buf = " ".join("".join(self._title_buf).split()), None
        elif tag == "a" and self._link_href is not None:
            self.body_links.append((self._link_href, " ".join("".join(self._link_buf).split())))
            self._link_href = None
        super().handle_endtag(tag)
        if tag == "div" and self._skip_at is not None and self._body_depth < self._skip_at:
            self._skip_at = None


@dataclass(frozen=True)
class ParsedPage:
    title: str | None
    body: str
    active_menus: tuple[str, ...]      # menu ids marked current in the page's own navigation, outermost first
    location_path: tuple[str, ...]     # breadcrumb: parent menus, then this page's name
    links: tuple[tuple[str, str], ...]


def parse_page(html_text: str) -> ParsedPage | None:
    """The page's content, or None when it does not have the static-page layout."""
    parser = _PageParser()
    parser.feed(html_text)
    parser.close()
    if not parser.found_body or not parser.page_title:
        return None
    menus = tuple(m for href in parser.active_hrefs if (m := menu_of(urljoin(BASE, href))))
    return ParsedPage(parser.page_title, "".join(parser.body_parts), menus, tuple(parser.location_path), tuple(parser.body_links))


def kogl_marker(html_text: str) -> bool:
    return bool(_KOGL.search(html_text))


def alnum_chars(text: str) -> int:
    return sum(1 for ch in text if ch.isalnum())


# --------------------------------------------------------------------------- store

@dataclass(frozen=True)
class PageCapture:
    menu: str
    title: str
    body: str
    source_url: str
    raw: bytes
    acquired_at: str
    terms: dict[str, Any]
    source_check: dict[str, Any]
    attachment_links: tuple[dict[str, Any], ...] = ()


class PageStore(dp.PostStore):
    """`pages/{page_key}/post.json` + `v{n}/{content.txt,metadata.json}` + `raw/{sha[:2]}/{sha}.html`.

    The version machinery is `PostStore`'s; this class only changes which keys and directory it uses
    and what a version records. `approve` is inherited but not exposed: see the module docstring.
    """

    def post_dir(self, key: str) -> Path:
        if not _PAGE_KEY.fullmatch(key):
            raise dp.StoreError(f"not a page key: {key!r}")
        return self.root / "pages" / key

    def keys(self) -> list[str]:
        directory = self.root / "pages"
        return sorted(p.name for p in directory.iterdir() if _PAGE_KEY.fullmatch(p.name)) if directory.is_dir() else []

    def raw_path(self, sha256: str) -> Path:
        return self.root / "raw" / sha256[:2] / f"{sha256}.html"

    def _store_raw(self, raw: bytes) -> str:
        sha256 = hashlib.sha256(raw).hexdigest()
        target = self.raw_path(sha256)
        if not (target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == sha256):
            self.crawl._atomic_write(target, raw)  # content-addressed: never overwrites another version's bytes
        return sha256

    def latest_file_hashes(self) -> dict[str, str]:
        """page_key → file_sha256 of its latest version (for cross-page duplicate detection)."""
        out = {}
        for key in self.keys():
            post = self.load_post(key)
            if post and post["versions"]:
                out[key] = post["versions"][-1]["file_sha256"]
        return out

    def save_page(self, capture: PageCapture) -> dp.SaveResult:
        key = page_key(capture.menu)
        digest = dp.content_sha256(capture.title, capture.body)
        data = dp.snapshot_bytes(capture.body)
        with self._lock():
            post = self.load_post(key)
            versions = post["versions"] if post else []
            latest = versions[-1] if versions else None
            if latest is not None and latest["content_sha256"] == digest:
                return dp.SaveResult(key, UNCHANGED, latest["version"])
            number = latest["version"] + 1 if latest else 1
            directory = self.post_dir(key)
            adopted = self._resolve_unreferenced(key, directory, {v["version"] for v in versions}, number, digest)
            if adopted is None:
                raw_sha256 = self._store_raw(capture.raw)  # before the version: an orphan blob is harmless
                meta = {"schema": dp.STORE_SCHEMA, "post_key": key, "version": number, "school": SCHOOL,
                        "menu": capture.menu, "title": capture.title, "source_url": capture.source_url,
                        "published_at": None, "collected_at": capture.acquired_at,
                        "content_sha256": digest, "file_sha256": hashlib.sha256(data).hexdigest(),
                        "size_bytes": len(data), "raw_sha256": raw_sha256, "raw_size_bytes": len(capture.raw),
                        "raw_media_type": "text/html", "text_format": "plain-text extracted body",
                        "previous_version": latest["version"] if latest else None, "acquisition": "crawler",
                        "terms": capture.terms, "source_check": capture.source_check,
                        "attachment_links": list(capture.attachment_links)}
                self._write_version(directory, number, data, meta)
            else:
                meta = adopted
            summary = {k: meta.get(k) for k in ("version", "content_sha256", "file_sha256", "size_bytes", "collected_at",
                                                "title", "published_at", "previous_version", "raw_sha256")}
            updated = {**(post or {"schema": dp.STORE_SCHEMA, "post_key": key, "menu": capture.menu,
                                   "approved_version": None, "approvals": [], "versions": []}),
                       "source_url": capture.source_url, "latest_version": number, "versions": [*versions, summary]}
            self.crawl._atomic_write(directory / "post.json", dp._dumps(updated))  # the commit point
            return dp.SaveResult(key, CHANGED if latest else NEW, number, recovered=adopted is not None)

    def record_page_review(self, *, menu: str, source_url: str, reason: str, kinds: dict[str, int]) -> None:
        """Identity, reason and pattern kinds/counts only: never the title, the text or a matched value."""
        line = json.dumps({"at": self.crawl._now(), "page_key": page_key(menu), "source_url": source_url,
                           "reason": reason, "pattern_counts": kinds}, ensure_ascii=False, sort_keys=True)
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / "reviews.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(line + "\n"); stream.flush(); os.fsync(stream.fileno())

    def approve_page(self, key: str, version: int, clearance: dict[str, str]) -> dict[str, Any]:
        """A person approves one verified version, with the terms clearance they obtained for it.

        `clearance` is required and is never defaulted: `granted_by`, `granted_on` (ISO date) and
        `reference` must all be given. Collecting never calls this, and a new version needs a new approval.
        """
        problems = _clearance_problems(clearance)
        if problems:
            raise dp.StoreError(f"{key}: terms clearance is required before approval: {problems}")
        with self._lock():
            post = self.load_post(key)
            if post is None:
                raise dp.StoreError(f"unknown page: {key}")
            self.read_version(key, version)  # must exist and verify
            if post.get("approved_version") != version:
                entry = {"version": version, "at": self.crawl._now(), "terms_clearance": dict(clearance)}
                post = {**post, "approved_version": version, "approvals": [*post.get("approvals", []), entry]}
                self.crawl._atomic_write(self.post_dir(key) / "post.json", dp._dumps(post))
            return post

    def export(self, out: Path) -> dict[str, list]:
        """Write the approved versions as manifest proposals: TXT, original HTML, provenance. Not a corpus package."""
        out = Path(out)
        if (out / "manifest.jsonl").exists() or (out / "corpus-scope.yaml").exists():
            raise dp.StoreError(f"{out} looks like a corpus package; export writes proposals only")
        human = ["document_id", "topic_slug", "target_academic_year", "supersedes"]
        proposals = []
        for key in self.keys():
            post = self.load_post(key)
            version = post and post.get("approved_version")
            if not version:
                continue
            approval = next((a for a in reversed(post["approvals"]) if a["version"] == version), None)
            clearance = (approval or {}).get("terms_clearance")
            if problems := _clearance_problems(clearance):  # fail closed: an approval without clearance never exports
                raise dp.StoreError(f"{key} v{version}: no valid terms clearance on the approval: {problems}")
            data, meta = self.read_version(key, version)
            raw = self.raw_path(meta["raw_sha256"]).read_bytes() if self.raw_path(meta["raw_sha256"]).is_file() else None
            if raw is None or hashlib.sha256(raw).hexdigest() != meta["raw_sha256"]:
                raise dp.StoreError(f"{key} v{version}: the original HTML is missing or does not match raw_sha256")
            text_path, html_path = f"raw/dsmhs-pages/{key}-v{version}.txt", f"source-html/{key}-v{version}.html"
            self._write_export_file(out, text_path, data)
            self._write_export_file(out, html_path, raw)
            check = meta["source_check"]
            proposals.append({
                "manifest_record": {"title": meta["title"], "source_type": "TXT", "source_url": meta["source_url"],
                                    "source_attachment_name": None, "published_at": meta["published_at"],
                                    "local_path": text_path, "sha256": meta["file_sha256"], "size_bytes": meta["size_bytes"]},
                "needs_human": human,
                "provenance": {"kind": "static_page", "page_key": key, "version": version, "menu": meta["menu"],
                               "breadcrumb_path": check["breadcrumb_path"], "collected_at": meta["collected_at"],
                               "source_html": {"path": html_path, "sha256": meta["raw_sha256"],
                                               "size_bytes": meta["raw_size_bytes"], "media_type": meta["raw_media_type"]},
                               "text_sha256": meta["file_sha256"], "content_sha256": meta["content_sha256"],
                               "source_check": check, "acquisition": meta.get("acquisition", "crawler"),
                               "terms_at_collection": meta["terms"]["status"], "terms_clearance": clearance,
                               "attachment_links": meta["attachment_links"],
                               "earlier_approved_versions": sorted({a["version"] for a in post["approvals"]} - {version})},
            })
        lines = "".join(json.dumps(p, ensure_ascii=False, sort_keys=True) + "\n" for p in proposals)
        self.crawl._atomic_write(out / "proposals.jsonl", lines.encode("utf-8"))
        return {"proposals": proposals}

    @property
    def discovery_path(self) -> Path:
        return self.root / "discovery.json"

    def write_discovery(self, record: dict[str, Any]) -> None:
        self.crawl._atomic_write(self.discovery_path, dp._dumps(record))

    def load_discovery(self) -> dict[str, Any]:
        if not self.discovery_path.is_file():
            raise dp.StoreError("no discovery.json: run `discover` first")
        record = json.loads(self.discovery_path.read_text(encoding="utf-8"))
        if record.get("schema") != DISCOVERY_SCHEMA:
            raise dp.StoreError(f"unsupported discovery schema: {record.get('schema')!r}")
        return record


class PersistentThrottle(dc.Throttle):
    """`Throttle` that also spaces separate processes: the wall-clock time of the last request is kept in a
    file next to the store, so two commands run back to back still leave `interval` seconds between requests.
    """

    def __init__(self, path: Path, interval: float = dc.MIN_INTERVAL_SECONDS, *,
                 wall: Callable[[], float] = time.time, **kwargs: Any) -> None:
        super().__init__(interval, **kwargs)
        self.path, self._wall = Path(path), wall

    def wait(self) -> None:
        try:
            last = float(self.path.read_text())
        except (OSError, ValueError):
            last = None
        if last is not None and (remaining := self.interval - (self._wall() - last)) > 0:
            self._sleep(remaining)
        super().wait()  # spacing inside this process
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(repr(self._wall()))


def _clearance_problems(clearance: Any) -> str | None:
    """Why a terms clearance is unusable, or None. Every part is evidence: none is optional or defaulted."""
    if not isinstance(clearance, dict):
        return "missing"
    problems = [f"{name} is missing" for name in ("granted_by", "granted_on", "reference")
                if not (isinstance(clearance.get(name), str) and clearance[name].strip())]
    if isinstance(clearance.get("granted_on"), str) and clearance["granted_on"].strip():
        try:
            datetime.fromisoformat(clearance["granted_on"])
        except ValueError:
            problems.append("granted_on is not an ISO date")
    return "; ".join(problems) or None


class LoggedTransport:
    """Wraps a transport and appends one fsynced line per HTTP request: start and response time, URL, status,
    size. No body. The interval rule is about request *starts* (`started_at`); `at` is when the reply arrived."""

    def __init__(self, inner: dc.Transport, path: Path,
                 clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self.inner, self.path, self.clock = inner, Path(path), clock

    def _log(self, **fields: Any) -> None:
        line = json.dumps({"at": self.clock().astimezone(timezone.utc).isoformat(timespec="milliseconds"), **fields},
                          ensure_ascii=False, sort_keys=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(line + "\n"); stream.flush(); os.fsync(stream.fileno())

    def __call__(self, url: str, headers: dict[str, str]) -> dc.Response:
        started = self.clock().astimezone(timezone.utc).isoformat(timespec="milliseconds")
        try:
            reply = self.inner(url, headers)
        except ConnectionError as exc:
            self._log(url=url, started_at=started, error=str(exc))
            raise
        self._log(url=url, started_at=started, status=reply.status, bytes=len(reply.body),
                  content_type=reply.headers.get("content-type"))
        return reply


# --------------------------------------------------------------------------- collection

@dataclass
class PageOutcome:
    page_key: str
    url: str
    status: str
    version: int | None = None
    detail: str | None = None
    title: str | None = None
    chars: int | None = None
    attachments: list[dict[str, Any]] = field(default_factory=list)


def _terms(html_text: str) -> dict[str, Any]:
    found = kogl_marker(html_text)
    return {"policy_url": COPYRIGHT_POLICY_URL, "kogl_marker_found": found,
            "status": "KOGL_MARKER_FOUND_TYPE_UNVERIFIED" if found else "NO_KOGL_MARKER_CONSULTATION_REQUIRED",
            "note": "copyright policy: free use only for works carrying a KOGL mark; otherwise prior consultation with "
                    "the school. Not decided here: a person records the outcome before any use."}


def _source_check(parsed: ParsedPage, menu: str, labels: list[str]) -> dict[str, Any]:
    """The page must say it is the page that was asked for: the deepest current item of its own navigation
    is the requested `m`; or, when it has no navigation, its breadcrumb ends with its title and the title is a
    sitemap label. (A three-level menu marks the parent *and* the current item as current, so the deepest one,
    not the first, is the page.)"""
    by_menu = parsed.active_menus[-1] == menu if parsed.active_menus else None
    by_label = parsed.location_path[-1] == parsed.title and parsed.title in labels if parsed.location_path else None
    verified = by_menu is True or (by_menu is None and by_label is True)
    return {"requested_menu": menu, "page_active_menus": list(parsed.active_menus),
            "breadcrumb_path": list(parsed.location_path), "title_in_sitemap_labels": parsed.title in labels,
            "verified": verified}


def _attachments(store: PageStore, fetcher: dc.Fetcher, key: str, url: str, parsed: ParsedPage) -> list[dict[str, Any]]:
    """Files linked from the page. Requested only when robots.txt allows that file URL and its type is supported."""
    rows, seen = [], set()
    for href, text in parsed.links:
        target = urljoin(url, href)
        path = urlparse(target).path
        if not (path.lower().endswith(_FILE_EXTENSIONS) or path == "/boardCnts/fileDown.do"):
            continue
        if target in seen:
            continue
        seen.add(target)
        name = text if text.lower().endswith(_FILE_EXTENSIONS) else Path(path).name
        row: dict[str, Any] = {"name": name, "url": target}
        if urlparse(target).hostname != HOST:
            row["result"] = EXTERNAL_HOST
        elif not fetcher.allows(target):
            row["result"] = ROBOTS_DISALLOWED  # e.g. /boardCnts/fileDown.do: never requested
        elif not name.lower().endswith(_FILE_EXTENSIONS):
            row["result"] = dc.UNSUPPORTED_TYPE
        else:
            try:
                outcome = dc.collect_attachment(store.crawl, fetcher, post_id=key, source_url=url, attachment_url=target,
                                                attachment_name=name, published_at=None)
                row.update(result=outcome.status, sha256=outcome.sha256)
            except dc.CollectError as error:
                if error.kind == dc.AUDIT_FAILED:
                    raise
                row["result"] = error.kind
        rows.append(row)
    return rows


def collect_page(store: PageStore, fetcher: dc.Fetcher, entry: dict[str, Any], *, seen_hashes: dict[str, str]) -> PageOutcome:
    url, key, menu = entry["url"], entry["page_key"], menu_of(entry["url"])
    try:
        raw = fetcher.fetch(url)
    except dc.CollectError as error:
        store.crawl.log_error(post_id=key, url=url, error=error)
        if error.kind == dc.AUDIT_FAILED:
            raise
        return PageOutcome(key, url, error.kind, detail=error.detail)
    text = raw.decode("utf-8", errors="replace")
    parsed = parse_page(text)
    if parsed is None:
        kind = LOGIN_REQUIRED if re.search(r"type\s*=\s*[\"']?password", text, re.I) else LAYOUT_UNRECOGNIZED
        store.crawl.log_error(post_id=key, url=url, error=dc.CollectError(kind, "no static page content found"))
        return PageOutcome(key, url, kind, detail="no `subContent_body` / `pageTitle` in the response")
    title, body = dp.normalize_title(parsed.title), dp.normalize_text(parsed.body)
    check = _source_check(parsed, menu, entry["labels"])
    if not check["verified"]:
        store.crawl.log_error(post_id=key, url=url, error=dc.CollectError(SOURCE_MISMATCH, json.dumps(check, ensure_ascii=False)))
        return PageOutcome(key, url, SOURCE_MISMATCH, title=title, detail="the page does not identify itself as the requested menu")
    kinds = dp.pii_kinds(title, body)  # before anything is written
    if kinds:
        store.record_page_review(menu=menu, source_url=url, reason=PII_REVIEW, kinds=kinds)
        return PageOutcome(key, url, PII_REVIEW, detail=", ".join(f"{k}={n}" for k, n in sorted(kinds.items())))
    chars = alnum_chars(body)
    if chars < MIN_BODY_CHARS:
        return PageOutcome(key, url, EMPTY_BODY, title=title, chars=chars,
                           detail="the page has no text body (images, a script-built widget, or an empty page)")
    file_hash = hashlib.sha256(dp.snapshot_bytes(body)).hexdigest()
    twin = next((k for k, h in seen_hashes.items() if h == file_hash and k != key), None)
    if twin:
        return PageOutcome(key, url, DUPLICATE_CONTENT, title=title, chars=chars, detail=f"same text as {twin}; not stored again")
    links = _attachments(store, fetcher, key, url, parsed)
    try:
        result = store.save_page(PageCapture(menu, title, body, url, raw, store.crawl._now(), _terms(text), check, tuple(links)))
    except (dp.StoreError, OSError) as exc:
        store.crawl.log_error(post_id=key, url=url, error=dc.CollectError(STORE_FAILED, str(exc)))
        return PageOutcome(key, url, STORE_FAILED, title=title, detail=str(exc))
    seen_hashes[key] = file_hash
    return PageOutcome(key, url, result.status, result.version, "recovered an interrupted save" if result.recovered else None,
                       title, chars, links)


def select(discovery: dict[str, Any], *, limit: int, menus: list[str] | None) -> list[dict[str, Any]]:
    allowed = [e for e in discovery["entries"] if e["status"] == ALLOWED]
    if menus:
        by_menu = {menu_of(e["url"]): e for e in allowed}
        unknown = [m for m in menus if m not in by_menu]
        if unknown:
            raise ValueError(f"not an ALLOWED page in discovery.json: {', '.join(unknown)}")
        allowed = [by_menu[m] for m in menus]
    return allowed[:limit]


def collect_pages(store: PageStore, fetcher: dc.Fetcher, entries: list[dict[str, Any]]) -> list[PageOutcome]:
    seen = store.latest_file_hashes()
    outcomes = []
    for entry in entries:
        # robots.txt is asked again for this run: discovery.json is a record, not a permission.
        if not fetcher.allows(entry["url"]):
            outcomes.append(PageOutcome(entry["page_key"], entry["url"], ROBOTS_DISALLOWED, detail="robots.txt changed since discovery"))
            continue
        outcomes.append(collect_page(store, fetcher, entry, seen_hashes=seen))
    return outcomes


def write_run(store: PageStore, outcomes: list[PageOutcome], requests: int) -> None:
    line = {"at": store.crawl._now(), "requests": requests, "pages": [vars(o) for o in outcomes]}
    store.root.mkdir(parents=True, exist_ok=True)
    with (store.root / "runs.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(line, ensure_ascii=False) + "\n"); stream.flush(); os.fsync(stream.fileno())


def report(store: PageStore) -> list[str]:
    lines = []
    for key in store.keys():
        post = store.load_post(key)
        if post is None:
            lines.append(f"{key}  no post.json (interrupted first save)")
            continue
        latest = post["versions"][-1]
        _, meta = store.read_version(key, latest["version"])
        lines.append(f"{key}  v{latest['version']}  chars={latest['size_bytes']}B  sha256={latest['file_sha256'][:12]}"
                     f"  terms={meta['terms']['status']}  {latest['title']}")
    return lines


# --------------------------------------------------------------------------- command line

def _fetcher(store: PageStore) -> tuple[dc.Fetcher, list[int]]:
    count = [0]
    logged = LoggedTransport(dc.urllib_transport, store.root / "http-log.jsonl", store.crawl.clock)

    def transport(url: str, headers: dict[str, str]) -> dc.Response:
        count[0] += 1
        return logged(url, headers)

    # no permission, no audit log: robots.txt is absolute here
    return dc.Fetcher(transport, PersistentThrottle(store.root / ".last-request")), count


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Discover and collect public static pages of dsmhs.djsch.kr (robots.txt enforced).")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("discover", help="read robots.txt, the sitemap and the main page; classify every link")
    collect = sub.add_parser("collect", help="collect ALLOWED pages from discovery.json")
    collect.add_argument("--limit", required=True, type=int, help="most pages to request in this run")
    collect.add_argument("--menus", help="comma-separated menu ids (m=...) to collect, in this order")
    approve = sub.add_parser("approve", help="approve one verified version (needs a terms clearance; no network)")
    approve.add_argument("--page-key", required=True)
    approve.add_argument("--version", required=True, type=int)
    approve.add_argument("--terms-granted-by", help="who allowed use of this page (school contact or role)")
    approve.add_argument("--terms-granted-on", help="date of that permission (YYYY-MM-DD)")
    approve.add_argument("--terms-reference", help="where the permission is recorded (document, mail, ticket)")
    export = sub.add_parser("export", help="write manifest proposals for approved versions (no network, never a corpus package)")
    export.add_argument("--out", required=True, type=Path)
    sub.add_parser("report", help="list stored pages")
    for command in sub.choices.values():
        command.add_argument("--store", required=True, type=Path)
    args = parser.parse_args(argv)
    store = PageStore(args.store)
    try:
        if args.command == "report":
            print("\n".join(report(store)) or "(empty)"); return 0
        if args.command == "approve":  # offline: decided before any fetcher exists
            clearance = {"granted_by": args.terms_granted_by, "granted_on": args.terms_granted_on,
                         "reference": args.terms_reference}
            post = store.approve_page(args.page_key, args.version, clearance)
            print(f"{args.page_key}  approved=v{post['approved_version']}"); return 0
        if args.command == "export":
            result = store.export(args.out)
            print(f"proposals: {len(result['proposals'])}  (written to {args.out}; no network request was made)"); return 0
        if args.command == "collect" and args.limit < 1:
            raise ValueError("--limit must be at least 1")
        discovery = store.load_discovery() if args.command == "collect" else None
        entries = select(discovery, limit=args.limit, menus=args.menus.split(",") if args.menus else None) if discovery else []
        fetcher, count = _fetcher(store)
        if args.command == "discover":
            record = discover(fetcher, store.crawl._now())
            store.write_discovery(record)
            print(f"discovered: {record['total']}  " + "  ".join(f"{k}={v}" for k, v in record["counts"].items()))
            print(f"requests: {count[0]}  written: {store.discovery_path}")
            return 0
        outcomes = collect_pages(store, fetcher, entries)
        write_run(store, outcomes, count[0])
    except (dp.StoreError, dc.CollectError, dc.CorpusError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr); return 1
    for o in outcomes:
        print(f"{o.status:<24} {o.page_key}" + (f"  v{o.version}" if o.version else "") + (f"  chars={o.chars}" if o.chars else "")
              + (f"  {o.title}" if o.title else "") + (f"  ({o.detail})" if o.detail else ""))
        for a in o.attachments:
            print(f"    {a['result']:<22} {a['name']}")
    print(f"requests: {count[0]}")
    return 0


if __name__ == "__main__": raise SystemExit(main())
