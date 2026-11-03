"""Board list / detail parsers and the collection loop for dsmhs.djsch.kr (M7-2).

The HTML shapes below were read from the live site on 2026-11-03 and are pinned by
sanitized fixtures in `tests/fixtures/dsmhs/`:

    list  /boardCnts/list.do?type=default&page=N&boardID=B&m=M&s=dsmhs
          one `<tr>` per post; the anchor's `onclick="goView('B','SEQ', ...)"` carries the
          board and post id, its `title` attribute the full title, the last `<td>` the date;
          pagination links are `<a href="/boardCnts/list.do?...page=N...">`.
    view  /boardCnts/view.do?action=view&boardID=B&boardSeq=SEQ&lev=0&m=M
          `<li><strong>작성일</strong>DATE</li>`, `<h1 class='tit'><strong>제목</strong>TITLE</h1>`,
          attachments `<div class='fieldBox'> ... <a href='/boardCnts/fileDown.do?...'>NAME</a>`.

Privacy: only post id, title, date and attachment name/URL are read. The author, view
count and post body are never parsed, stored or logged (the author is a masked name and
the body can contain anything). Attachment bytes are stored as published.

Not parsed on purpose: the `/boardFile/preview.do` links (a conversion service outside
the `/boardCnts/` scope the school permitted).
"""

from __future__ import annotations

import json, re
from dataclasses import dataclass, field
from datetime import date
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qs, urljoin, urlparse

from scripts import doc_crawler as dc

BASE = "https://dsmhs.djsch.kr"
GO_VIEW = re.compile(r"goView\('(\d+)'\s*,\s*'(\d+)'")
ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
# Out of the RAG corpus (AGENTS.md §3) or likely to name individuals: not collected.
SKIP_TITLE_KEYWORDS = ("급식", "식단", "시간표", "명단", "합격자")


class BoardParseError(Exception):
    """The page does not have the expected shape (login wall, layout change, ...)."""


@dataclass(frozen=True)
class PostRef:
    board_id: str
    post_id: str
    title: str
    published_at: str | None


@dataclass(frozen=True)
class Attachment:
    name: str
    url: str


@dataclass(frozen=True)
class PostDetail:
    title: str
    published_at: str | None
    attachments: tuple[Attachment, ...]


class _ListParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.posts: list[PostRef] = []
        self.pages: set[int] = set()
        self._board: str | None = None
        self._row: dict[str, str] | None = None
        self._cell: list[str] | None = None
        self._cells: list[str] = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "tr":
            self._row, self._cells = {}, []
        elif tag == "td" and self._row is not None:
            self._cell = []
        elif tag == "a":
            match = GO_VIEW.search(a.get("onclick") or "")
            if match and self._row is not None:
                self._row.update(board=match.group(1), post=match.group(2), title=" ".join((a.get("title") or "").split()))
            href = a.get("href") or ""
            if "/boardCnts/list.do" in href:
                page = parse_qs(urlparse(href).query).get("page", [""])[0]
                if page.isdigit():
                    self.pages.add(int(page))

    def handle_data(self, data):
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag):
        if tag == "td" and self._cell is not None and self._row is not None:
            self._cells.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            if "post" in self._row:
                stamp = next((c for c in reversed(self._cells) if ISO_DATE.fullmatch(c)), None)
                self.posts.append(PostRef(self._row["board"], self._row["post"], self._row.get("title", ""), stamp))
            self._row = None


def parse_list(html: str) -> tuple[list[PostRef], list[int]]:
    """Posts of one list page (page order) and the page numbers its pager links to."""
    parser = _ListParser()
    parser.feed(html)
    return parser.posts, sorted(parser.pages)


class _DetailParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.found_article = False
        self.published_at: str | None = None
        self.title: str | None = None
        self.links: list[tuple[str, str]] = []
        self._article = False
        self._label: list[str] = []
        self._value: list[str] = []
        self._in_li = self._in_h1 = self._in_label = False
        self._href: str | None = None
        self._link_text: list[str] = []
        self._box = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "article" and "board-text" in (a.get("class") or ""):
            self.found_article = self._article = True
        elif not self._article:
            return
        elif tag == "li":
            self._in_li, self._label, self._value = True, [], []
        elif tag == "h1" and "tit" in (a.get("class") or ""):
            self._in_h1, self._label, self._value = True, [], []
        elif tag == "strong" and (self._in_li or self._in_h1):
            self._in_label = True
        elif tag == "div" and "fieldBox" in (a.get("class") or ""):
            self._box = True
        elif tag == "a" and self._box:
            self._href, self._link_text = a.get("href") or "", []

    def handle_data(self, data):
        if self._in_label:
            self._label.append(data)
        elif self._in_li or self._in_h1:
            self._value.append(data)
        elif self._href is not None:
            self._link_text.append(data)

    def handle_endtag(self, tag):
        if tag == "strong":
            self._in_label = False
        elif tag in ("li", "h1") and self._article:
            label, value = "".join(self._label).strip(), " ".join("".join(self._value).split())
            if tag == "li" and label == "작성일" and ISO_DATE.fullmatch(value):
                self.published_at = value
            elif tag == "h1" and label == "제목":
                self.title = value
            self._in_li = self._in_h1 = False
        elif tag == "a" and self._href is not None:
            self.links.append((self._href, " ".join("".join(self._link_text).split())))
            self._href = None
        elif tag == "article":
            self._article = self._box = False


def parse_detail(html: str, page_url: str) -> PostDetail:
    """Title, date and attachments of a post. Raises BoardParseError if the article is absent."""
    parser = _DetailParser()
    parser.feed(html)
    if not parser.found_article or not parser.title:
        raise BoardParseError("no post article found (login or permission page, or the layout changed)")
    attachments = []
    for href, text in parser.links:
        url = urljoin(page_url, href)
        if urlparse(url).path == "/boardCnts/fileDown.do" and text:
            attachments.append(Attachment(text, url))
    return PostDetail(parser.title, parser.published_at, tuple(attachments))


def list_url(board_id: str, menu: str, page: int = 1) -> str:
    return f"{BASE}/boardCnts/list.do?type=default&page={page}&boardID={board_id}&m={menu}&s=dsmhs"


def view_url(board_id: str, post_id: str, menu: str) -> str:
    return f"{BASE}/boardCnts/view.do?action=view&boardID={board_id}&boardSeq={post_id}&lev=0&m={menu}"


@dataclass
class PostResult:
    board_id: str
    post_id: str
    title: str
    published_at: str | None
    source_url: str
    outcomes: list[dict] = field(default_factory=list)  # one per attachment
    skipped: str | None = None


def collect_board(store: dc.CrawlStore, fetcher: dc.Fetcher, *, board_id: str, menu: str,
                  max_posts: int, max_pages: int = 3) -> list[PostResult]:
    """Walk a board newest-first and collect the attachments of the first `max_posts` posts
    that have any PDF/HWP/HWPX. Page, detail and file requests all go through `fetcher`
    (robots.txt / permission / throttle / retry); a failure is logged and the walk goes on.
    """
    results: list[PostResult] = []
    with_files = 0
    for page in range(1, max_pages + 1):
        listing = list_url(board_id, menu, page)
        try:
            posts, _ = parse_list(fetcher.fetch(listing).decode("utf-8", errors="replace"))
        except dc.CollectError as error:
            store.log_error(post_id=f"list-{board_id}-p{page}", url=listing, error=error)
            break
        if not posts:
            break
        for ref in posts:
            if with_files >= max_posts:
                return results
            source = view_url(ref.board_id, ref.post_id, menu)
            result = PostResult(ref.board_id, ref.post_id, ref.title, ref.published_at, source)
            if any(word in ref.title for word in SKIP_TITLE_KEYWORDS):
                result.skipped = "title matches an excluded or personal-data topic"
                results.append(result)
                continue
            try:
                detail = parse_detail(fetcher.fetch(source).decode("utf-8", errors="replace"), source)
            except dc.CollectError as error:
                store.log_error(post_id=ref.post_id, url=source, error=error)
                result.skipped = f"detail not collected: {error.kind}"
                results.append(result)
                continue
            except BoardParseError as exc:
                error = dc.CollectError("DETAIL_UNPARSEABLE", str(exc))
                store.log_error(post_id=ref.post_id, url=source, error=error)
                result.skipped = "detail unparseable (not public or layout changed)"
                results.append(result)
                continue
            if detail.published_at and ref.published_at and detail.published_at != ref.published_at:
                result.skipped = f"list date {ref.published_at} != detail date {detail.published_at}: not collected"
                results.append(result)
                continue
            result.published_at = detail.published_at or ref.published_at
            supported = [a for a in detail.attachments if Path(a.name).suffix.lower() in dc.EXTENSION_TYPES
                         and not any(word in a.name for word in SKIP_TITLE_KEYWORDS)]
            for attachment in detail.attachments:
                if attachment not in supported:
                    kind, why = ((dc.UNSUPPORTED_TYPE, "not a collected format")
                                 if Path(attachment.name).suffix.lower() not in dc.EXTENSION_TYPES
                                 else ("EXCLUDED_TOPIC", "file name matches an excluded or personal-data topic"))
                    store.log_error(post_id=ref.post_id, url=attachment.url,
                                    error=dc.CollectError(kind, f"{why}: {attachment.name!r}"))
                    result.outcomes.append({"attachment": attachment.name, "result": kind})
            for attachment in supported:
                try:
                    outcome = dc.collect_attachment(
                        store, fetcher, post_id=ref.post_id, source_url=source, attachment_url=attachment.url,
                        attachment_name=attachment.name, published_at=result.published_at)
                    result.outcomes.append({"attachment": attachment.name, "result": outcome.status,
                                            "sha256": outcome.sha256, "local_path": outcome.local_path})
                except dc.CollectError as error:  # already logged by collect_attachment
                    result.outcomes.append({"attachment": attachment.name, "result": error.kind})
            if supported:
                with_files += 1
            results.append(result)
    return results


def write_run(store: dc.CrawlStore, results: list[PostResult], fetcher: dc.Fetcher) -> None:
    """Append one line per run: what was visited, and every URL fetched under the permission."""
    line = {"at": store._now(), "overrides": len(fetcher.overrides),
            "permission": fetcher.permission.describe() if fetcher.permission else None,
            "posts": [vars(r) for r in results]}
    store.root.mkdir(parents=True, exist_ok=True)
    with (store.root / "runs.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(line, ensure_ascii=False) + "\n")


def main(argv: list[str] | None = None) -> int:
    import argparse, sys
    parser = argparse.ArgumentParser(description="Collect PDF/HWP/HWPX attachments from one dsmhs.djsch.kr board.")
    parser.add_argument("--store", required=True, type=Path)
    parser.add_argument("--permission", type=Path, help="permission JSON; without it robots.txt is absolute")
    parser.add_argument("--board", required=True, help="boardID, e.g. 54793")
    parser.add_argument("--menu", required=True, help="m parameter, e.g. 0201")
    parser.add_argument("--max-posts", required=True, type=int, help="posts with a collectable attachment to take")
    parser.add_argument("--max-pages", type=int, default=3)
    args = parser.parse_args(argv)
    try:
        permission = dc.Permission.load(args.permission) if args.permission else None
    except (OSError, ValueError, dc.CorpusError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr); return 1
    if permission is not None:
        why = permission.refusal()
        if why:  # refuse before any request: an unconfirmed or incomplete grant is not a grant
            print(f"ERROR: the permission cannot override robots.txt: {why}", file=sys.stderr)
            return 1
    store = dc.CrawlStore(args.store)
    fetcher = dc.Fetcher(permission=permission, audit=store.audit_log() if permission else None)
    results = collect_board(store, fetcher, board_id=args.board, menu=args.menu,
                            max_posts=args.max_posts, max_pages=args.max_pages)
    write_run(store, results, fetcher)
    for r in results:
        print(f"{r.post_id}  {r.published_at}  {r.title}" + (f"  [SKIP: {r.skipped}]" if r.skipped else ""))
        for o in r.outcomes:
            print(f"    {o['result']:<16} {o['attachment']}" + (f"  sha256={o['sha256'][:12]}" if "sha256" in o else ""))
    print(f"requests under permission override: {len(fetcher.overrides)}")
    return 0


if __name__ == "__main__": raise SystemExit(main())
