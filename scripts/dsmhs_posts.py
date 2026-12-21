"""HTML post-body collector for dsmhs.djsch.kr (M7 HTML): body text, SHA-256, versions, provenance.

    list page → detail page → title/body (viewBox) → NFC normalization → personal-data screen
    → content SHA-256 → NEW / CHANGED / UNCHANGED → versioned TXT snapshot + metadata
    → (person) approve → export: manifest *proposal* + raw file, never the corpus package itself

Scope. The HTML body and the PDF/HWP/HWPX attachments of a post are collected **independently**:

    body only                    → body versions
    body + attachments           → body versions and attachment versions, each on its own
    body only refers to the file → no body version (ATTACHMENT_REFERENCE_ONLY); attachments collected
    no body, attachments         → no body version (EMPTY_BODY); attachments collected
    excluded post                → nothing: personal data, foreign source, date mismatch, title
                                   keyword or unreadable detail never lead to an attachment request

Offline registration (`ingest-saved`, no network): a person's saved post page (`page.html`) and/or
downloaded files (`attachments/`) plus `source.json` (board id, post id, optional date) go through
the same parsing, screening, stores, review, approval and export. The acquisition (`crawler` /
`manual`) is recorded per body version and per file SHA-256; it is not part of any hash, so the
same content arriving both ways is one version.

Attachments are downloaded by the existing `dsmhs_board.collect_post_attachments` →
`doc_crawler.collect_attachment` → `CrawlStore` (signature check, SHA-256 NEW/CHANGED/UNCHANGED,
content-addressed blobs, per-file history, error log), in the same store directory. This module
only adds `posts/{post_key}/attachments.json`, which links each attachment to its post and holds
the review state (who approved which file version); the file facts (SHA-256, size, history) stay
in `state.json` and are not copied. A body snapshot never contains attachment content
(`attachments_in_snapshot: false`).

Reused, not re-implemented: every request goes through `scripts.doc_crawler.Fetcher`
(robots.txt, the permission file and its override audit log, the 3 s interval, timeout, retry,
redirect checks); list/detail parsing is `scripts.dsmhs_board`; atomic writes, the error log and
the audit log path are `doc_crawler.CrawlStore`'s. Nothing here relaxes them: with the repository
permission (`verified=false`) a board request is refused before it is sent.

Two hashes:
    content_sha256  sha256("dsmhs-post-content/1\\n" + title + "\\n\\n" + body), both normalized.
                    Change detection only. Collection time, view count and author are not in it.
    file_sha256     sha256 of the stored `content.txt` bytes (body + "\\n", UTF-8, no BOM). This is
                    the value a manifest record's `sha256` carries.

Versions (per post, `post_key = dsmhs-{board}-{post}`, a store key and never a manifest
`document_id`, which a person assigns: corpus-manifest-spec §5, M9):
    - first capture is v1; the same content again creates nothing (UNCHANGED);
    - different content from the *latest* version creates v(n+1), also when it equals an older
      version (a return to old content is a change in the history);
    - `post.json` is the single source of truth. A version is written to a temporary directory,
      fsynced, renamed to `v{n}`, read back and verified, and only then referenced from
      `post.json` (atomic replace). A failure at any point leaves the previous `post.json`, and
      so every earlier version and the approval, untouched;
    - a `v{n}` directory that `post.json` does not reference (a crash between the rename and the
      `post.json` write) is adopted on the next run only if it verifies and holds exactly the
      content being saved; any other unreferenced version directory is a clear `StoreError`;
    - one writer at a time (an exclusive `flock` on `.lock`), so version numbers cannot collide;
    - `approved_version` changes only through `approve` (a person). Collecting a new version never
      changes it, and `export` only ever emits the approved version. The corpus stays the owner of
      what is served: an exported record enters `manifest.jsonl` only by a reviewed edit that
      passes `corpus_tools validate`, and a replacement is expressed with `supersedes`, so the
      previous record is served until the new one is in place (ADR-009 active selection).

Personal data: title, body and attachment names are screened by regular expression **before
anything is written**. A hit writes no text at all: only the post's identity, the URL, the kinds
of pattern and their counts go to `reviews.jsonl`; the matched text is never stored, logged or
printed. A regex screen does not find every kind of personal data (names, addresses, images,
free-form identifiers); it is a first filter, not a review.

Known limits (recorded, not solved here):
    - `content.txt` holds the body only (the spec's "post body snapshot"); the title is in the
      metadata, the manifest `title` and the citation, but not in the indexed text. Title-only
      queries may therefore miss a post whose body does not repeat the title: measure this in a
      retrieval evaluation before relying on it.
    - "only refers to the attachment" is a heuristic (reference sentences and the title removed,
      fewer than `MIN_INFORMATIVE_CHARS` letters/digits left). It can drop a short real notice
      or keep a long greeting.
    - The body TXT and the attachments of one post become separate manifest records and can say
      the same thing, so retrieval may return near-duplicates (retrieval and reranker unchanged).
    - Attachment contents are screened by `review` (production parser + the same regex), stored
      per file SHA-256. A version must be reviewed before approval; NO_TEXT / PARSE_FAILED cannot be
      approved; a pattern hit needs a person's `--manual-review-note`. The regex limits above apply.
"""

from __future__ import annotations

import argparse, contextlib, fcntl, hashlib, json, os, re, shutil, sys, unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator
from urllib.parse import parse_qs, urlparse

from scripts import doc_crawler as dc
from scripts import dsmhs_board as db

SCHOOL = "dsmhs"
# Boards whose post bodies may be collected, with their menu (`m`). Enabling one here is not a
# permission: the permission file's `board_ids` still decides what robots.txt lets through.
BOARDS = {"54793": "0201", "54794": "0202"}
# Never collected, whatever the permission says: login-only or not the school's own.
DENIED_BOARDS = {"54813": "dormitory board: every post requires login"}
STORE_SCHEMA = 1
CONTENT_HASH_PREFIX = "dsmhs-post-content/1\n"
MIN_INFORMATIVE_CHARS = 40
# corpus-manifest-spec §4.1 / M10 and ADR-013 (Updated 2026-12-09): a TXT body snapshot has
# `source_attachment_name: null` whether or not its post has attachments. Kept as a switch so the
# rule can be turned off again in one place.
EXPORT_POSTS_WITH_ATTACHMENTS = True

NEW, CHANGED, UNCHANGED = dc.NEW, dc.CHANGED, dc.UNCHANGED
SKIPPED_TITLE = "SKIPPED_TITLE_KEYWORD"
EMPTY_BODY = "EMPTY_BODY"
REFERENCE_ONLY = "ATTACHMENT_REFERENCE_ONLY"
PII_REVIEW = "PII_REVIEW"
SOURCE_MISMATCH = "SOURCE_MISMATCH"
DATE_MISMATCH = "DATE_MISMATCH"
DETAIL_UNPARSEABLE = "DETAIL_UNPARSEABLE"
STORE_FAILED = "STORE_FAILED"
HELD_ATTACHMENT_POST = "HELD_POST_HAS_ATTACHMENTS"
# Attachment review verdicts, stored per file SHA-256 (see PostStore.review_attachments).
SCAN_CLEAR = "NO_PATTERN_FOUND"      # the regex found nothing; NOT "contains no personal data"
SCAN_PII = "PII_PATTERN_FOUND"       # approvable only with a person's manual review note
SCAN_NO_TEXT = "NO_TEXT"             # parsed to nothing (e.g. a scanned image PDF): not approvable
SCAN_FAILED = "PARSE_FAILED"         # the production parser refused the file: not approvable
UNSCANNED = "UNSCANNED"

_ZERO_WIDTH = re.compile("[​‌‍⁠﻿­]")
_SPACES = re.compile(r"[^\S\n]+")  # every Unicode space (NBSP, ideographic, tab) except the line break
_CELLS = re.compile(r"\s*\|(?:\s*\|)*\s*")  # empty table cells collapse into one separator
_POST_KEY = re.compile(r"dsmhs-\d+-\d+")
_VERSION_DIR = re.compile(r"v([1-9]\d*)")
_TMP_PREFIX = ".tmp-"

PII_PATTERNS = {
    "resident_registration_number": re.compile(r"(?<!\d)\d{6}\s*-\s*[1-8]\d{6}(?!\d)"),
    "mobile_phone": re.compile(r"(?<!\d)01[016789][-.\s]?\d{3,4}[-.\s]?\d{4}(?!\d)"),
    "email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}"),
}
# A line that only points at the attachment ("첨부파일을 참고하시기 바랍니다", "붙임 참조").
_REFERENCE_LINE = re.compile(r"(첨부|붙임|다운로드)")
_REFERENCE_VERB = re.compile(r"(참고|참조|확인|드립니다|합니다|하오니|바랍니다|주시기|하세요|입니다)")


class StoreError(Exception):
    """The post store is in a state it will not guess about (orphan version, corrupt file, lock held)."""


# --------------------------------------------------------------------------- normalization, hashes

def normalize_text(text: str) -> str:
    """NFC; no zero-width characters; LF line ends; spaces collapsed; empty cells and lines dropped.

    Line structure is kept: one block (paragraph, list item, table row) per line, table cells
    separated by " | ". Deterministic: the same visible text always gives the same string.
    NFKC is not used, because it rewrites characters with meaning (① → 1, ㎡ → m2).
    """
    text = unicodedata.normalize("NFC", text).replace("\r\n", "\n").replace("\r", "\n")
    text = _ZERO_WIDTH.sub("", text)
    lines = []
    for line in text.split("\n"):
        line = _CELLS.sub(" | ", _SPACES.sub(" ", line)).strip()
        line = line.strip("|").strip()
        if line:
            lines.append(line)
    return "\n".join(lines)


def normalize_title(title: str) -> str:
    return " ".join(normalize_text(title).split())


def content_sha256(title: str, body: str) -> str:
    return hashlib.sha256((CONTENT_HASH_PREFIX + title + "\n\n" + body).encode("utf-8")).hexdigest()


def snapshot_bytes(body: str) -> bytes:
    """The stored `content.txt`: the normalized body, UTF-8 without BOM, one trailing newline."""
    return (body + "\n").encode("utf-8")


def pii_kinds(*texts: str) -> dict[str, int]:
    """Kinds of personal-data pattern found and how often. Never returns the matched text."""
    found: dict[str, int] = {}
    for kind, pattern in PII_PATTERNS.items():
        count = sum(len(pattern.findall(text)) for text in texts)
        if count:
            found[kind] = count
    return found


def informative_chars(title: str, body: str) -> int:
    """Letters/digits left after dropping lines that only refer to the attachment or repeat the title."""
    squash = lambda s: re.sub(r"\W", "", s)
    kept = [line for line in body.split("\n")
            if not (len(line) <= 120 and _REFERENCE_LINE.search(line) and _REFERENCE_VERB.search(line))
            and squash(line) != squash(title)]
    return sum(1 for ch in "".join(kept) if ch.isalnum())


def _scan_text(parse: Callable[[str, bytes, str], str], source_type: str, data: bytes, name: str) -> dict[str, Any]:
    """One review verdict: pattern kinds/counts and the text length, never the text."""
    try:
        text = parse(source_type, data, name)
    except Exception as exc:  # the parser's own failure (DocumentParseError carries a `code`)
        code = getattr(exc, "code", None)
        if code is None:
            raise
        result = SCAN_NO_TEXT if str(code) == "EMPTY_OUTPUT" else SCAN_FAILED
        return {"result": result, "error_code": str(code), "pattern_counts": {}, "text_chars": 0}
    if not text.strip():
        return {"result": SCAN_NO_TEXT, "error_code": None, "pattern_counts": {}, "text_chars": 0}
    kinds = pii_kinds(text)
    return {"result": SCAN_PII if kinds else SCAN_CLEAR, "error_code": None, "pattern_counts": kinds,
            "text_chars": len(text)}


def post_key(board_id: str, post_id: str) -> str:
    key = f"{SCHOOL}-{board_id}-{post_id}"
    if not _POST_KEY.fullmatch(key):
        raise ValueError(f"board and post ids must be numeric: {board_id!r}, {post_id!r}")
    return key


# --------------------------------------------------------------------------- store

@dataclass(frozen=True)
class Capture:
    """One observed post, already normalized and screened."""

    board_id: str
    menu: str
    post_id: str
    title: str
    body: str
    source_url: str
    published_at: str | None
    attachment_names: tuple[str, ...] = ()
    acquisition: str = "crawler"  # ACQ_CRAWLER | ACQ_MANUAL; not part of the content hash
    evidence: dict[str, Any] | None = None  # manual: hash of the saved page, never its content


@dataclass(frozen=True)
class SaveResult:
    post_key: str
    status: str  # NEW | CHANGED | UNCHANGED
    version: int
    recovered: bool = False  # an unreferenced, verified version directory was adopted


def _write_synced(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data); stream.flush(); os.fsync(stream.fileno())


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _dumps(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=1, sort_keys=True) + "\n").encode("utf-8")


@dataclass
class PostStore:
    """`posts/{post_key}/post.json` + `v{n}/content.txt` + `v{n}/metadata.json`, single writer."""

    root: Path
    clock: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))

    def __post_init__(self) -> None:
        self.root = Path(self.root)
        self.crawl = dc.CrawlStore(self.root, clock=self.clock)  # atomic write, error log, audit log

    # -- paths and locking
    def post_dir(self, key: str) -> Path:
        if not _POST_KEY.fullmatch(key):
            raise StoreError(f"not a post key: {key!r}")
        return self.root / "posts" / key

    @contextlib.contextmanager
    def _lock(self) -> Iterator[None]:
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / ".lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise StoreError("another process is writing this store (.lock is held)") from None
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    # -- reading
    def load_post(self, key: str) -> dict[str, Any] | None:
        path = self.post_dir(key) / "post.json"
        if not path.is_file():
            return None
        try:
            post = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise StoreError(f"{key}: post.json is unreadable: {exc}") from None
        if post.get("schema") != STORE_SCHEMA or post.get("post_key") != key:
            raise StoreError(f"{key}: post.json has an unexpected schema or key")
        return post

    def keys(self) -> list[str]:
        directory = self.root / "posts"
        return sorted(p.name for p in directory.iterdir() if _POST_KEY.fullmatch(p.name)) if directory.is_dir() else []

    def read_version(self, key: str, version: int) -> tuple[bytes, dict[str, Any]]:
        """The content bytes and metadata of one version, verified against each other and post.json."""
        post = self.load_post(key)
        entry = next((v for v in (post or {}).get("versions", []) if v["version"] == version), None)
        if entry is None:
            raise StoreError(f"{key}: no version {version}")
        data, meta = self._verified_dir(key, self.post_dir(key) / f"v{version}", version)
        if (meta["file_sha256"], meta["content_sha256"]) != (entry["file_sha256"], entry["content_sha256"]):
            raise StoreError(f"{key} v{version}: files do not match post.json")
        return data, meta

    def _verified_dir(self, key: str, directory: Path, version: int) -> tuple[bytes, dict[str, Any]]:
        try:
            data = (directory / "content.txt").read_bytes()
            meta = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise StoreError(f"{key} v{version}: version files are unreadable: {exc}") from None
        if meta.get("post_key") != key or meta.get("version") != version:
            raise StoreError(f"{key} v{version}: metadata names another post or version")
        if hashlib.sha256(data).hexdigest() != meta.get("file_sha256") or len(data) != meta.get("size_bytes"):
            raise StoreError(f"{key} v{version}: content.txt does not match its file_sha256/size")
        body = data.decode("utf-8")[:-1] if data.endswith(b"\n") else None
        if body is None or content_sha256(meta.get("title", ""), body) != meta.get("content_sha256"):
            raise StoreError(f"{key} v{version}: content_sha256 does not match title and body")
        return data, meta

    # -- writing
    def save(self, capture: Capture) -> SaveResult:
        """Register one capture: UNCHANGED (nothing written) or a new verified version."""
        key = post_key(capture.board_id, capture.post_id)
        if not capture.body:
            raise ValueError("an empty body is never stored")
        if capture.published_at is not None:
            datetime.strptime(capture.published_at, "%Y-%m-%d")  # ValueError: never coerced
        digest = content_sha256(capture.title, capture.body)
        with self._lock():
            post = self.load_post(key)
            versions = post["versions"] if post else []
            latest = versions[-1] if versions else None
            if latest is not None and latest["content_sha256"] == digest:
                return SaveResult(key, UNCHANGED, latest["version"])
            number = latest["version"] + 1 if latest else 1
            directory = self.post_dir(key)
            adopted = self._resolve_unreferenced(key, directory, {v["version"] for v in versions}, number, digest)
            if adopted is None:
                meta = self._metadata(key, number, capture, digest, latest)
                self._write_version(directory, number, snapshot_bytes(capture.body), meta)
            else:
                meta = adopted
            summary = {k: meta.get(k) for k in ("version", "content_sha256", "file_sha256", "size_bytes", "collected_at",
                                                "title", "published_at", "has_attachments", "previous_version",
                                                "acquisition")}
            updated = post or {"schema": STORE_SCHEMA, "post_key": key, "board_id": capture.board_id,
                               "menu": capture.menu, "post_id": capture.post_id,
                               "approved_version": None, "approvals": [], "versions": []}
            updated = {**updated, "source_url": capture.source_url, "latest_version": number,
                       "versions": [*versions, summary]}
            self.crawl._atomic_write(directory / "post.json", _dumps(updated))  # the commit point
            return SaveResult(key, CHANGED if latest else NEW, number, recovered=adopted is not None)

    def _metadata(self, key: str, number: int, capture: Capture, digest: str, latest: dict | None) -> dict[str, Any]:
        data = snapshot_bytes(capture.body)
        return {"schema": STORE_SCHEMA, "post_key": key, "version": number, "school": SCHOOL,
                "board_id": capture.board_id, "menu": capture.menu, "post_id": capture.post_id,
                "title": capture.title, "source_url": capture.source_url, "source_type": "TXT",
                "published_at": capture.published_at, "collected_at": self.crawl._now(),
                "content_sha256": digest, "file_sha256": hashlib.sha256(data).hexdigest(), "size_bytes": len(data),
                "has_attachments": bool(capture.attachment_names),
                "attachment_names": list(capture.attachment_names), "attachments_in_snapshot": False,
                "previous_version": latest["version"] if latest else None,
                "acquisition": capture.acquisition, **({"acquisition_evidence": capture.evidence} if capture.evidence else {})}

    def _write_version(self, directory: Path, number: int, data: bytes, meta: dict[str, Any]) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"v{number}"
        temporary = directory / f"{_TMP_PREFIX}v{number}-{os.getpid()}"
        if temporary.exists():
            shutil.rmtree(temporary)
        temporary.mkdir()
        try:
            _write_synced(temporary / "content.txt", data)
            _write_synced(temporary / "metadata.json", _dumps(meta))
            _fsync_dir(temporary)
            os.rename(temporary, target)  # `target` was checked absent under the lock
            _fsync_dir(directory)
        except BaseException:
            shutil.rmtree(temporary, ignore_errors=True)
            raise
        try:
            self._verified_dir(meta["post_key"], target, number)
        except StoreError:
            shutil.rmtree(target, ignore_errors=True)  # never referenced: removing it loses nothing
            raise

    def _resolve_unreferenced(self, key: str, directory: Path, referenced: set[int], number: int,
                              digest: str) -> dict[str, Any] | None:
        """Clean up after an interrupted save. Returns the metadata of a version to adopt, or None.

        `.tmp-*` directories were never renamed, so they are incomplete and are removed. A `v{n}`
        that post.json does not reference is adopted only if it is the next number, verifies, and
        holds this content; anything else stops with a StoreError naming it.
        """
        if not directory.is_dir():
            return None
        unreferenced = []
        for child in directory.iterdir():
            if child.name.startswith(_TMP_PREFIX) and child.is_dir():
                shutil.rmtree(child)
                continue
            match = _VERSION_DIR.fullmatch(child.name)
            if match and int(match.group(1)) not in referenced:
                unreferenced.append(int(match.group(1)))
        if not unreferenced:
            return None
        if unreferenced != [number]:
            raise StoreError(f"{key}: unreferenced version directories {sorted(unreferenced)} (next is v{number}); "
                             "inspect and move them away before collecting this post again")
        try:
            _, meta = self._verified_dir(key, directory / f"v{number}", number)
        except StoreError as exc:
            raise StoreError(f"{key}: v{number} is left from an interrupted save and does not verify ({exc}); "
                             "inspect and move it away") from None
        if meta["content_sha256"] != digest:
            raise StoreError(f"{key}: v{number} is left from an interrupted save with other content; "
                             "inspect and move it away")
        return meta

    def approve(self, key: str, version: int) -> dict[str, Any]:
        """A person marks one verified version as approved. Collection never calls this."""
        with self._lock():
            post = self.load_post(key)
            if post is None:
                raise StoreError(f"unknown post: {key}")
            self.read_version(key, version)  # must exist and verify
            if post.get("approved_version") != version:
                post = {**post, "approved_version": version,
                        "approvals": [*post.get("approvals", []), {"version": version, "at": self.crawl._now()}]}
                self.crawl._atomic_write(self.post_dir(key) / "post.json", _dumps(post))
            return post

    def record_review(self, *, board_id: str, post_id: str, source_url: str, reason: str, kinds: dict[str, int],
                      **identity: str) -> None:
        """Identity and reason only: no title, no text, no matched value (`identity`: attachment, sha256)."""
        line = json.dumps({"at": self.crawl._now(), "post_key": post_key(board_id, post_id), "board_id": board_id,
                           "post_id": post_id, "source_url": source_url, "reason": reason, "pattern_counts": kinds,
                           **identity}, ensure_ascii=False, sort_keys=True)
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / "reviews.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(line + "\n"); stream.flush(); os.fsync(stream.fileno())

    # -- attachments: a link and review table over CrawlStore's file records
    def load_attachments(self, key: str) -> dict[str, Any] | None:
        path = self.post_dir(key) / "attachments.json"
        if not path.is_file():
            return None
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise StoreError(f"{key}: attachments.json is unreadable: {exc}") from None
        if doc.get("schema") != STORE_SCHEMA or doc.get("post_key") != key:
            raise StoreError(f"{key}: attachments.json has an unexpected schema or key")
        return doc

    @staticmethod
    def _file_facts(row: dict[str, Any], entries: dict[str, Any]) -> dict[str, Any]:
        """The stored file behind a row (from CrawlStore's state, not copied) and its review status."""
        entry = entries.get(row["crawl_key"])
        if entry is None:
            return {"source_type": None, "sha256": None, "size_bytes": None, "version": None, "history": [],
                    "review_status": "NOT_COLLECTED", "scan_status": UNSCANNED}
        approved = row.get("approved_sha256")
        status = ("APPROVED" if approved == entry["sha256"] else
                  "CHANGED_SINCE_APPROVAL" if approved else "PENDING")
        scan = row.get("scans", {}).get(entry["sha256"])  # a verdict for other bytes does not count
        return {"source_type": entry["source_type"], "sha256": entry["sha256"], "size_bytes": entry["size_bytes"],
                "version": len(entry["history"]), "history": entry["history"], "review_status": status,
                "scan_status": scan["result"] if scan else UNSCANNED}

    def _record_attachments(self, *, key: str, board_id: str, menu: str, post_id: str, source_url: str, title: str,
                            published_at: str | None, outcomes: list[dict], acquisition: str = "crawler",
                            page_seen: bool = True) -> None:
        """Merge one detail page's attachment outcomes into attachments.json. Caller holds the lock.

        A failed download changes only `download_status`/`last_attempt_at`: the file record, its
        blobs and any approval are those of the last successful download. `acquired_by` maps each
        file SHA-256 to how it first arrived (crawler / manual). `page_seen=False` (files registered
        without the post page) leaves the other rows' `seen_in_latest_detail` as it was.
        """
        doc = self.load_attachments(key) or {"schema": STORE_SCHEMA, "post_key": key, "board_id": board_id,
                                             "menu": menu, "post_id": post_id, "attachments": {}}
        now, entries = self.crawl._now(), self.crawl.load()["entries"]
        rows: dict[str, Any] = doc["attachments"]
        seen = set()
        for outcome in outcomes:
            name = outcome["attachment"]
            seen.add(name)
            row = rows.get(name) or {"attachment_name": name, "approved_sha256": None, "approved_version": None,
                                     "approvals": []}
            row.update({"attachment_url": outcome["url"] or row.get("attachment_url"), "crawl_key": f"{post_id}/{name}",
                        "declared_type": dc.EXTENSION_TYPES.get(Path(name).suffix.lower()),
                        "download_status": outcome["result"], "last_attempt_at": now, "acquisition": acquisition})
            if page_seen:
                row["seen_in_latest_detail"] = True
            elif "seen_in_latest_detail" not in row:
                row["seen_in_latest_detail"] = None  # never compared with the post page
            if outcome.get("sha256"):
                row.setdefault("acquired_by", {}).setdefault(outcome["sha256"], acquisition)
            rows[name] = row
        for name, row in rows.items():
            if page_seen:
                row["seen_in_latest_detail"] = name in seen
            row["review_status"] = self._file_facts(row, entries)["review_status"]
        doc.update({"source_url": source_url, "published_at": published_at, "updated_at": now,
                    **({"title": title} if title is not None else {})})
        doc.setdefault("title", None)
        self.crawl._atomic_write(self.post_dir(key) / "attachments.json", _dumps(doc))

    def collect_attachments(self, fetcher: dc.Fetcher, *, key: str, board_id: str, menu: str, post_id: str,
                            source_url: str, title: str, published_at: str | None,
                            attachments: tuple[db.Attachment, ...]) -> list[dict]:
        """Download a post's attachments with the existing collector and link them to the post."""
        with self._lock():
            outcomes = db.collect_post_attachments(self.crawl, fetcher, post_id=post_id, source_url=source_url,
                                                   published_at=published_at, attachments=attachments)
            self._record_attachments(key=key, board_id=board_id, menu=menu, post_id=post_id, source_url=source_url,
                                     title=title, published_at=published_at, outcomes=outcomes)
            return outcomes

    def register_local_attachments(self, *, key: str, board_id: str, menu: str, post_id: str, source_url: str,
                                   title: str | None, published_at: str | None, listed: tuple[db.Attachment, ...],
                                   files: dict[str, Path], page_seen: bool) -> list[dict]:
        """Register files a person supplied, through the same CrawlStore as downloads (no request).

        Same filters as `dsmhs_board.collect_post_attachments`: unsupported formats and excluded-topic
        names are recorded and not stored. Outcomes have the same shape, so attachments.json, review,
        approval and export treat both acquisitions alike.
        """
        outcomes: list[dict] = []
        with self._lock():
            for attachment in listed:
                name, path = attachment.name, files.get(attachment.name)
                result: dict[str, Any] = {"attachment": name, "url": attachment.url}
                if path is None:
                    outcomes.append({**result, "result": NOT_PROVIDED})
                    continue
                if Path(name).suffix.lower() not in dc.EXTENSION_TYPES:
                    kind = dc.UNSUPPORTED_TYPE
                elif any(word in name for word in db.SKIP_TITLE_KEYWORDS):
                    kind = db.EXCLUDED_TOPIC
                else:
                    try:
                        stored = self.crawl.record(post_id=post_id, source_url=source_url, attachment_name=name,
                                                   published_at=published_at, data=path.read_bytes(),
                                                   attachment_url=attachment.url)
                        outcomes.append({**result, "result": stored.status, "key": stored.key,
                                         "sha256": stored.sha256, "local_path": stored.local_path})
                        continue
                    except dc.CollectError as error:
                        kind = error.kind
                    except (dc.CorpusError, ValueError, OSError):
                        kind = INVALID_INPUT
                self.crawl.log_error(post_id=post_id, url=source_url,
                                     error=dc.CollectError(kind, f"local file not registered: {name!r}"))
                outcomes.append({**result, "result": kind})
            self._record_attachments(key=key, board_id=board_id, menu=menu, post_id=post_id, source_url=source_url,
                                     title=title, published_at=published_at, outcomes=outcomes,
                                     acquisition=ACQ_MANUAL, page_seen=page_seen)
        return outcomes

    def attachment_blob(self, key: str, name: str, version: int) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
        """Bytes of one stored attachment version, verified (SHA-256 and file signature)."""
        doc = self.load_attachments(key)
        row = (doc or {}).get("attachments", {}).get(name)
        if row is None:
            raise StoreError(f"{key}: no attachment named {name!r}")
        entry = self.crawl.load()["entries"].get(row["crawl_key"])
        if entry is None:
            raise StoreError(f"{key}: {name!r} has not been downloaded")
        if not 1 <= version <= len(entry["history"]):
            raise StoreError(f"{key}: {name!r} has no version {version}")
        item = entry["history"][version - 1]
        try:
            data = (self.crawl.root / item["local_path"]).read_bytes()
            if hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise StoreError(f"{key}: {name!r} v{version} does not match its SHA-256")
            dc.verify_signature(data, entry["source_type"])
        except OSError as exc:
            raise StoreError(f"{key}: {name!r} v{version} is unreadable: {exc}") from None
        except dc.CollectError as exc:
            raise StoreError(f"{key}: {name!r} v{version}: {exc}") from None
        return data, row, {**entry, "version_sha256": item["sha256"], "version_size": item["size_bytes"]}

    def review_attachments(self, parse: Callable[[str, bytes, str], str], *, key: str | None = None,
                           force: bool = False) -> list[dict]:
        """Parse each downloaded attachment's current version and screen the text for personal data.

        `parse(source_type, data, name)` returns the extracted text or raises an exception with a
        `code` (the application's `DocumentParseError`); the CLI passes the production parser. The
        verdict is stored under the file's SHA-256, so a changed file has no verdict until it is
        reviewed again. Only pattern kinds and counts are kept; the text is never stored or logged.
        `NO_PATTERN_FOUND` means the regex found nothing, not that the file holds no personal data.
        """
        results: list[dict] = []
        with self._lock():
            entries = self.crawl.load()["entries"]
            for post in [key] if key else self.keys():
                doc = self.load_attachments(post)
                if doc is None:
                    continue
                changed = False
                for name, row in sorted(doc["attachments"].items()):
                    entry = entries.get(row["crawl_key"])
                    if entry is None:
                        continue  # never downloaded: nothing to review
                    version, sha = len(entry["history"]), entry["sha256"]
                    scans = row.setdefault("scans", {})
                    if sha in scans and not force:
                        results.append({"post_key": post, "attachment": name, "version": version,
                                        "result": scans[sha]["result"], "rescanned": False})
                        continue
                    data, _, file = self.attachment_blob(post, name, version)  # SHA-256 and signature verified
                    scan = _scan_text(parse, file["source_type"], data, name)
                    scans[sha] = {**scan, "version": version, "source_type": file["source_type"],
                                  "scanned_at": self.crawl._now()}  # a rescan also drops any manual review
                    changed = True
                    if scan["result"] == SCAN_PII:
                        self.record_review(board_id=doc["board_id"], post_id=doc["post_id"], source_url=doc["source_url"],
                                           reason=f"ATTACHMENT_{SCAN_PII}", kinds=scan["pattern_counts"],
                                           attachment=name, sha256=sha)
                    results.append({"post_key": post, "attachment": name, "version": version,
                                    "result": scan["result"], "pattern_counts": scan["pattern_counts"],
                                    "error_code": scan["error_code"], "rescanned": True})
                if changed:
                    for row in doc["attachments"].values():
                        row["review_status"] = self._file_facts(row, entries)["review_status"]
                    self.crawl._atomic_write(self.post_dir(post) / "attachments.json", _dumps(doc))
        return results

    @staticmethod
    def _approvable(row: dict[str, Any], sha256: str, manual_note: str | None = None) -> str | None:
        """Why this file version may not be approved, or None. See `review_attachments`."""
        scan = row.get("scans", {}).get(sha256)
        if scan is None:
            return "not reviewed for this file version: run `review` first"
        if scan["result"] in (SCAN_NO_TEXT, SCAN_FAILED):
            return (f"review result {scan['result']}: the text cannot be extracted, so it can be neither "
                    "screened nor indexed (OCR or a transcription is a separate decision)")
        if scan["result"] == SCAN_PII and not (manual_note or scan.get("manual_review")):
            return (f"review found personal-data patterns {scan['pattern_counts']}: a person must check the "
                    "file and approve with --manual-review-note")
        return None

    def approve_attachment(self, key: str, name: str, version: int | None = None,
                           manual_note: str | None = None) -> dict[str, Any]:
        """A person approves one verified, reviewed file version (default: the latest) of one attachment.

        A version without a review verdict, or whose text could not be extracted, is refused. A
        version with personal-data patterns needs `manual_note`: the person's recorded reason (for
        example, "the address is the school's public contact"), never the matched text.
        """
        if manual_note is not None and not manual_note.strip():
            raise StoreError("a manual review note must not be empty")
        with self._lock():
            doc = self.load_attachments(key)
            if doc is None or name not in doc["attachments"]:
                raise StoreError(f"{key}: no attachment named {name!r}")
            entry = self.crawl.load()["entries"].get(doc["attachments"][name]["crawl_key"])
            chosen = version or (len(entry["history"]) if entry else 0)
            _, row, file = self.attachment_blob(key, name, chosen)
            why = self._approvable(row, file["version_sha256"], manual_note)
            if why:
                raise StoreError(f"{key}: {name!r} v{chosen}: {why}")
            scan = row["scans"][file["version_sha256"]]
            if manual_note and scan["result"] == SCAN_PII:
                scan["manual_review"] = {"note": manual_note.strip(), "at": self.crawl._now()}
            if (row.get("approved_sha256"), row.get("approved_version")) != (file["version_sha256"], chosen):
                row.update({"approved_sha256": file["version_sha256"], "approved_version": chosen,
                            "approvals": [*row["approvals"], {"version": chosen, "sha256": file["version_sha256"],
                                                              "review": scan["result"], "at": self.crawl._now()}]})
            row["review_status"] = self._file_facts(row, self.crawl.load()["entries"])["review_status"]
            doc["attachments"][name] = row
            self.crawl._atomic_write(self.post_dir(key) / "attachments.json", _dumps(doc))
            return row

    # -- export (proposal only)
    def _write_export_file(self, out: Path, relative: str, data: bytes) -> None:
        target = out / relative
        if target.exists() and target.read_bytes() != data:
            raise StoreError(f"{target} exists with other bytes")
        if not target.exists():
            self.crawl._atomic_write(target, data)

    def export(self, out: Path) -> dict[str, list]:
        """Write raw files and `proposals.jsonl` for every approved body version and attachment version.

        The body and each attachment are separate proposals (separate manifest records), linked by
        `provenance.post_key`. Not a corpus package: a directory holding `manifest.jsonl` or
        `corpus-scope.yaml` is refused. The fields a person must decide (document_id, topic_slug,
        target_academic_year, supersedes) are left out of `manifest_record`, so it cannot pass
        validation unfilled.
        """
        out = Path(out)
        if (out / "manifest.jsonl").exists() or (out / "corpus-scope.yaml").exists():
            raise StoreError(f"{out} looks like a corpus package; export writes proposals only")
        human = ["document_id", "topic_slug", "target_academic_year", "supersedes"]
        proposals, held = [], []
        for key in self.keys():
            post = self.load_post(key)
            version = post and post.get("approved_version")
            if version:
                data, meta = self.read_version(key, version)
                if meta["has_attachments"] and not EXPORT_POSTS_WITH_ATTACHMENTS:
                    held.append({"post_key": key, "version": version, "reason": HELD_ATTACHMENT_POST})
                else:
                    relative = f"raw/dsmhs/{key}-v{version}.txt"
                    self._write_export_file(out, relative, data)
                    proposals.append({
                        "manifest_record": {"title": meta["title"], "source_type": "TXT", "source_url": meta["source_url"],
                                            "source_attachment_name": None, "published_at": meta["published_at"],
                                            "local_path": relative, "sha256": meta["file_sha256"],
                                            "size_bytes": meta["size_bytes"]},
                        "needs_human": human,
                        "provenance": {"kind": "html_body", "post_key": key, "version": version,
                                       "board_id": meta["board_id"], "post_id": meta["post_id"],
                                       "content_sha256": meta["content_sha256"], "collected_at": meta["collected_at"],
                                       "has_attachments": meta["has_attachments"], "attachments_in_snapshot": False,
                                       "acquisition": meta.get("acquisition", "crawler"),
                                       "earlier_approved_versions": sorted({a["version"] for a in post["approvals"]} - {version})},
                    })
            doc = self.load_attachments(key)
            for name, row in sorted((doc or {}).get("attachments", {}).items()):
                if not row.get("approved_version"):
                    continue
                data, row, file = self.attachment_blob(key, name, row["approved_version"])
                if file["version_sha256"] != row["approved_sha256"]:
                    raise StoreError(f"{key}: {name!r} approved SHA-256 does not match the stored version")
                why = self._approvable(row, row["approved_sha256"])  # the approval's review must still hold
                if why:
                    raise StoreError(f"{key}: {name!r} v{row['approved_version']}: {why}")
                relative = f"raw/dsmhs/{key}/{name}"
                self._write_export_file(out, relative, data)
                record = {"title": doc.get("title"), "source_type": file["source_type"],
                          "source_url": doc["source_url"], "source_attachment_name": name,
                          "published_at": doc["published_at"], "local_path": relative,
                          "sha256": row["approved_sha256"], "size_bytes": file["version_size"]}
                if record["title"] is None:  # registered without the post page: no verified title to draft from
                    del record["title"]
                proposals.append({
                    "manifest_record": record,
                    "needs_human": [*human, "title"],  # the draft title, when present, is the post's title
                    "provenance": {"kind": "attachment", "post_key": key, "board_id": doc["board_id"],
                                   "post_id": doc["post_id"], "attachment_url": row.get("attachment_url"),
                                   "acquisition": row.get("acquired_by", {}).get(row["approved_sha256"], row.get("acquisition", "crawler")),
                                   "listed_on_saved_page": row.get("seen_in_latest_detail"),
                                   "crawl_key": row["crawl_key"], "version": row["approved_version"],
                                   "earlier_approved_versions": sorted({a["version"] for a in row["approvals"]} - {row["approved_version"]})},
                })
        lines = "".join(json.dumps(p, ensure_ascii=False, sort_keys=True) + "\n" for p in proposals)
        self.crawl._atomic_write(out / "proposals.jsonl", lines.encode("utf-8"))
        return {"proposals": proposals, "held": held}


# --------------------------------------------------------------------------- collection

@dataclass
class PostOutcome:
    post_key: str
    status: str  # the post's exclusion reason, or the body's NEW/CHANGED/UNCHANGED/EMPTY_BODY/...
    version: int | None = None
    detail: str | None = None  # never contains post text
    attachments: list[dict] = field(default_factory=list)  # one outcome per attachment (name, url, result)


def _attachment_source_ok(detail: db.PostDetail, menu: str) -> bool:
    """Attachment links name their site and menu (`s`, `m`); a link naming another one is foreign."""
    for attachment in detail.attachments:
        query = parse_qs(urlparse(attachment.url).query)
        if query.get("s", [SCHOOL])[0] != SCHOOL or query.get("m", [menu])[0] != menu:
            return False
    return True


def check_board(board_id: str) -> str:
    """The menu of an enabled board, or ValueError before any request."""
    if board_id in DENIED_BOARDS:
        raise ValueError(f"board {board_id} is never collected: {DENIED_BOARDS[board_id]}")
    if board_id not in BOARDS:
        raise ValueError(f"board {board_id} is not enabled for body collection (enabled: {', '.join(sorted(BOARDS))})")
    return BOARDS[board_id]


def collect_posts(store: PostStore, fetcher: dc.Fetcher, *, board_id: str, max_posts: int,
                  max_pages: int = 1) -> list[PostOutcome]:
    """Visit up to `max_posts` posts of one enabled board, newest first, and store their bodies."""
    menu = check_board(board_id)
    outcomes: list[PostOutcome] = []
    visited = 0
    for page in range(1, max_pages + 1):
        listing = db.list_url(board_id, menu, page)
        try:
            posts, _ = db.parse_list(fetcher.fetch(listing).decode("utf-8", errors="replace"))
        except dc.CollectError as error:
            store.crawl.log_error(post_id=f"list-{board_id}-p{page}", url=listing, error=error)
            if error.kind == dc.AUDIT_FAILED:
                raise
            break
        if not posts:
            break
        for ref in posts:
            if visited >= max_posts:
                return outcomes
            visited += 1
            if ref.board_id != board_id:  # a list page carrying another board's posts
                outcomes.append(PostOutcome(f"{SCHOOL}-{ref.board_id}-{ref.post_id}", SOURCE_MISMATCH,
                                            detail=f"listed under board {ref.board_id}"))
                continue
            key = post_key(board_id, ref.post_id)
            if any(word in ref.title for word in db.SKIP_TITLE_KEYWORDS):
                outcomes.append(PostOutcome(key, SKIPPED_TITLE))
                continue
            outcomes.append(_collect_one(store, fetcher, ref, board_id, menu, key))
    return outcomes


def _collect_one(store: PostStore, fetcher: dc.Fetcher, ref: db.PostRef, board_id: str, menu: str,
                 key: str) -> PostOutcome:
    source = db.view_url(board_id, ref.post_id, menu, school=SCHOOL)
    try:
        detail = db.parse_detail(fetcher.fetch(source).decode("utf-8", errors="replace"), source)
    except dc.CollectError as error:
        store.crawl.log_error(post_id=ref.post_id, url=source, error=error)
        if error.kind == dc.AUDIT_FAILED:
            raise
        return PostOutcome(key, error.kind)
    except db.BoardParseError as exc:
        store.crawl.log_error(post_id=ref.post_id, url=source, error=dc.CollectError(DETAIL_UNPARSEABLE, str(exc)))
        return PostOutcome(key, DETAIL_UNPARSEABLE)
    if not _attachment_source_ok(detail, menu):
        return PostOutcome(key, SOURCE_MISMATCH, detail="attachment links name another site or menu")
    if detail.published_at and ref.published_at and detail.published_at != ref.published_at:
        return PostOutcome(key, DATE_MISMATCH, detail=f"list {ref.published_at} != detail {detail.published_at}")
    title, body = normalize_title(detail.title), normalize_text(detail.body)
    names = tuple(normalize_title(a.name) for a in detail.attachments)
    kinds = pii_kinds(title, body, *names)  # before anything is written
    if kinds:  # the whole post is excluded: no body, and no attachment is requested
        store.record_review(board_id=board_id, post_id=ref.post_id, source_url=source, reason=PII_REVIEW, kinds=kinds)
        return PostOutcome(key, PII_REVIEW, detail=", ".join(f"{k}={n}" for k, n in sorted(kinds.items())))
    published_at = detail.published_at or ref.published_at
    outcome = _store_body(store, Capture(board_id, menu, ref.post_id, title, body, source, published_at, names), key)
    if detail.attachments:  # decided on its own: an empty or reference-only body does not drop the files
        try:
            outcome.attachments = store.collect_attachments(
                fetcher, key=key, board_id=board_id, menu=menu, post_id=ref.post_id, source_url=source,
                title=title, published_at=published_at, attachments=detail.attachments)
        except (StoreError, OSError) as exc:
            store.crawl.log_error(post_id=ref.post_id, url=source, error=dc.CollectError(STORE_FAILED, str(exc)))
            outcome.attachments = [{"attachment": a.name, "url": a.url, "result": STORE_FAILED} for a in detail.attachments]
    return outcome


def _store_body(store: PostStore, capture: Capture, key: str) -> PostOutcome:
    if not capture.body:
        return PostOutcome(key, EMPTY_BODY)
    if informative_chars(capture.title, capture.body) < MIN_INFORMATIVE_CHARS:
        return PostOutcome(key, REFERENCE_ONLY)
    try:
        result = store.save(capture)
    except (StoreError, OSError) as exc:
        store.crawl.log_error(post_id=capture.post_id, url=capture.source_url, error=dc.CollectError(STORE_FAILED, str(exc)))
        return PostOutcome(key, STORE_FAILED, detail=str(exc))
    return PostOutcome(key, result.status, result.version, "recovered an interrupted save" if result.recovered else None)


# --------------------------------------------------------------------------- offline registration

ACQ_CRAWLER, ACQ_MANUAL = "crawler", "manual"
SOURCE_FILE, PAGE_FILE, ATTACHMENT_DIR = "source.json", "page.html", "attachments"
SOURCE_INCOMPLETE = "SOURCE_INCOMPLETE"   # source.json missing/invalid, or nothing to register
NOT_ON_PAGE = "NOT_ON_SAVED_PAGE"         # a provided file is not an attachment of the saved page
NOT_PROVIDED = "NOT_PROVIDED"             # listed on the saved page, file not supplied
NO_PAGE = "NO_PAGE"                       # files only: no body to register
INVALID_INPUT = "INVALID_INPUT"
_SOURCE_KEYS = {"board_id", "post_id", "published_at", "attachments", "note"}
_SAVED_FROM = re.compile(r"saved from url=\(\d+\)(\S+?)\s*-->")


class IngestError(Exception):
    """The folder does not identify an official post precisely enough to register anything."""


def _read_source(folder: Path) -> dict[str, Any]:
    """source.json, strictly: the post is named by board and post id, never by a free-form URL."""
    try:
        source = json.loads((folder / SOURCE_FILE).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise IngestError(f"{SOURCE_FILE} is missing") from None
    except (ValueError, UnicodeDecodeError) as exc:
        raise IngestError(f"{SOURCE_FILE} is not valid JSON: {exc}") from None
    if not isinstance(source, dict) or set(source) - _SOURCE_KEYS:
        raise IngestError(f"{SOURCE_FILE} must be an object with only {sorted(_SOURCE_KEYS)}")
    for field_name in ("board_id", "post_id"):
        if not (isinstance(source.get(field_name), str) and source[field_name].isdigit()):
            raise IngestError(f"{SOURCE_FILE}: {field_name} must be the numeric id as a string")
    published = source.get("published_at")
    if published is not None:
        try:
            datetime.strptime(published, "%Y-%m-%d")
        except (TypeError, ValueError):
            raise IngestError(f"{SOURCE_FILE}: published_at must be YYYY-MM-DD or null") from None
    mapping = source.get("attachments", {})
    if not (isinstance(mapping, dict) and all(isinstance(k, str) and isinstance(v, str) for k, v in mapping.items())):
        raise IngestError(f"{SOURCE_FILE}: attachments maps an attachment name to a file under {ATTACHMENT_DIR}/")
    return source


def _local_files(folder: Path, source: dict[str, Any]) -> dict[str, Path]:
    """Attachment name → file. Default: every file in attachments/, named by its file name (NFC)."""
    directory = folder / ATTACHMENT_DIR
    mapping = source.get("attachments") or {}
    if mapping:
        files = {}
        for name, relative in mapping.items():
            path = (directory / relative).resolve()
            if directory.resolve() not in path.parents or not path.is_file():
                raise IngestError(f"attachment file for {name!r} is not a file under {ATTACHMENT_DIR}/: {relative}")
            files[unicodedata.normalize("NFC", " ".join(name.split()))] = path
        return files
    if not directory.is_dir():
        return {}
    return {unicodedata.normalize("NFC", " ".join(p.name.split())): p for p in sorted(directory.iterdir()) if p.is_file()}


def ingest_saved(store: PostStore, folder: Path) -> PostOutcome:
    """Register a post a person saved: `source.json` + optional `page.html` + optional `attachments/`.

    No network request is made. The same steps as `collect_posts` apply: the saved page goes
    through `parse_detail` (site/menu check, date check, title keywords, personal-data screen
    before anything is written, `normalize_text`, versioned body); files go through
    `CrawlStore.record` (type and signature check, SHA-256, history, content-addressed blob). With
    a saved page every file must be one of its listed attachments. Without one, files are
    registered under the declared post with `seen_in_latest_detail: null` (never compared with the
    page) and no title. A document that is not on the school site cannot be registered here.
    """
    folder = Path(folder)
    try:
        source = _read_source(folder)
        menu = check_board(source["board_id"])
        files = _local_files(folder, source)
    except (IngestError, ValueError) as exc:
        return PostOutcome(f"{SCHOOL}-?-{folder.name}", SOURCE_INCOMPLETE, detail=str(exc))
    board_id, post_id = source["board_id"], source["post_id"]
    key, url, declared = post_key(board_id, post_id), db.view_url(board_id, post_id, menu, school=SCHOOL), source.get("published_at")
    page = folder / PAGE_FILE
    if not page.is_file() and not files:
        return PostOutcome(key, SOURCE_INCOMPLETE, detail=f"nothing to register: no {PAGE_FILE} and no attachment files")
    if not page.is_file():  # files only
        kinds = pii_kinds(*files)
        if kinds:
            store.record_review(board_id=board_id, post_id=post_id, source_url=url, reason=PII_REVIEW, kinds=kinds)
            return PostOutcome(key, PII_REVIEW, detail=", ".join(f"{k}={n}" for k, n in sorted(kinds.items())))
        outcome = PostOutcome(key, NO_PAGE)
        listed = tuple(db.Attachment(name, None) for name in files)
        outcome.attachments = store.register_local_attachments(
            key=key, board_id=board_id, menu=menu, post_id=post_id, source_url=url, title=None,
            published_at=declared, listed=listed, files=files, page_seen=False)
        return outcome
    raw = page.read_bytes()
    html = raw.decode("utf-8", errors="replace")
    saved_from = _SAVED_FROM.search(html)  # the browser's own record of the page address, if any
    if saved_from:
        query = parse_qs(urlparse(saved_from.group(1)).query)
        if (query.get("boardID", [board_id])[0], query.get("boardSeq", [post_id])[0]) != (board_id, post_id):
            return PostOutcome(key, SOURCE_MISMATCH, detail="the saved page records another post's address")
    try:
        detail = db.parse_detail(html, url)
    except db.BoardParseError:
        return PostOutcome(key, DETAIL_UNPARSEABLE, detail="page.html is not a post page (login page or other layout)")
    if not _attachment_source_ok(detail, menu):
        return PostOutcome(key, SOURCE_MISMATCH, detail="attachment links name another site or menu")
    if declared and detail.published_at and declared != detail.published_at:
        return PostOutcome(key, DATE_MISMATCH, detail=f"source.json {declared} != page {detail.published_at}")
    if any(word in detail.title for word in db.SKIP_TITLE_KEYWORDS):
        return PostOutcome(key, SKIPPED_TITLE)
    listed = tuple(db.Attachment(unicodedata.normalize("NFC", a.name), a.url) for a in detail.attachments)
    unknown = sorted(set(files) - {a.name for a in listed})
    if unknown:  # fail closed: a file the page does not list has no provenance from this page
        return PostOutcome(key, NOT_ON_PAGE, detail=f"not listed on the saved page: {unknown}")
    title, body = normalize_title(detail.title), normalize_text(detail.body)
    names = tuple(normalize_title(a.name) for a in listed)
    kinds = pii_kinds(title, body, *names)  # before anything is written
    if kinds:
        store.record_review(board_id=board_id, post_id=post_id, source_url=url, reason=PII_REVIEW, kinds=kinds)
        return PostOutcome(key, PII_REVIEW, detail=", ".join(f"{k}={n}" for k, n in sorted(kinds.items())))
    published_at = detail.published_at or declared
    outcome = _store_body(store, Capture(board_id, menu, post_id, title, body, url, published_at, names,
                                         acquisition=ACQ_MANUAL,
                                         evidence={"saved_page_sha256": hashlib.sha256(raw).hexdigest()}), key)
    if listed:
        outcome.attachments = store.register_local_attachments(
            key=key, board_id=board_id, menu=menu, post_id=post_id, source_url=url, title=title,
            published_at=published_at, listed=listed, files=files, page_seen=True)
    return outcome


def write_run(store: PostStore, board_id: str, outcomes: list[PostOutcome], fetcher: dc.Fetcher) -> None:
    line = {"at": store.crawl._now(), "board_id": board_id, "overrides": len(fetcher.overrides),
            "permission": fetcher.permission.describe() if fetcher.permission else None,
            "posts": [vars(o) for o in outcomes]}
    store.root.mkdir(parents=True, exist_ok=True)
    with (store.root / "runs.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(line, ensure_ascii=False) + "\n")


def report(store: PostStore) -> list[str]:
    lines, entries = [], store.crawl.load()["entries"]
    for key in store.keys():
        post, doc = store.load_post(key), store.load_attachments(key)
        if post is not None:
            latest = post["versions"][-1]
            lines.append(f"{key}  body latest=v{post['latest_version']}  approved={post['approved_version'] and 'v%d' % post['approved_version']}"
                         f"  {latest['title']}")
        else:
            lines.append(f"{key}  body: none stored" + ("" if doc else "  (no post.json: interrupted first save)"))
        for name, row in sorted((doc or {}).get("attachments", {}).items()):
            facts = store._file_facts(row, entries)
            lines.append(f"    {name}  {facts['source_type'] or row['declared_type'] or '-'}  last={row['download_status']}"
                         f"  v{facts['version'] or '-'}  sha256={(facts['sha256'] or '-')[:12]}"
                         f"  scan={facts['scan_status']}  review={facts['review_status']}")
    return lines


def production_parse(pdftotext: str, hwp_python: str | None) -> Callable[[str, bytes, str], str]:
    """The application's own parser (`wiring.build_parser`) as a `parse(source_type, data, name)` callable.

    Only the two parser paths are given to `load_settings`; the process environment and `.env`
    are not read. Imported lazily: the rest of this module stays standard-library only.
    """
    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import build_parser
    from dask.knowledge.document import SourceDocument

    settings = {"DASK_PDFTOTEXT_PATH": pdftotext, **({"DASK_HWP_PYTHON_PATH": hwp_python} if hwp_python else {})}
    parser = build_parser(load_settings(settings))

    def parse(source_type: str, data: bytes, name: str) -> str:
        return parser.parse(SourceDocument(document_id="review", source_type=source_type, title=name,
                                           source_name=name, content=data)).text
    return parse


def check_parser_tools(source_types: set[str], pdftotext: str, hwp_python: str | None) -> str | None:
    """Why the pinned PDF/HWP tools are unusable, or None. A missing tool is an environment problem,
    so `review` stops instead of recording it as a verdict about a document."""
    import subprocess
    from dask.infrastructure.parsing.p0_compatible import P0_PDFTOTEXT_VERSION, P0_PYHWP_VERSION

    def run(command: list[str]) -> str:
        try:
            done = subprocess.run(command, capture_output=True, timeout=60, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return f"<{exc}>"
        return (done.stdout + done.stderr).decode("utf-8", errors="replace")
    if "PDF" in source_types:
        found = re.search(r"pdftotext version (\S+)", run([pdftotext, "-v"]))
        if not found or found.group(1) != P0_PDFTOTEXT_VERSION:
            return f"pdftotext {P0_PDFTOTEXT_VERSION} is required at {pdftotext}, found {found.group(1) if found else 'none'}"
    if "HWP" in source_types:
        found = run([hwp_python or sys.executable, "-c", "import importlib.metadata as m; print(m.version('pyhwp'))"]).strip()
        if found != P0_PYHWP_VERSION:
            return f"pyhwp {P0_PYHWP_VERSION} is required in {hwp_python or sys.executable}, found {found[:80] or 'none'}"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect, version and export dsmhs.djsch.kr post bodies (TXT).")
    sub = parser.add_subparsers(dest="command", required=True)
    collect = sub.add_parser("collect", help="collect post bodies of one enabled board")
    collect.add_argument("--board", required=True)
    collect.add_argument("--max-posts", required=True, type=int)
    collect.add_argument("--max-pages", type=int, default=1)
    collect.add_argument("--permission", type=Path, help="permission JSON; without it robots.txt is absolute")
    approve = sub.add_parser("approve", help="approve one verified version of a post body")
    approve.add_argument("--post-key", required=True)
    approve.add_argument("--version", required=True, type=int)
    approve_file = sub.add_parser("approve-attachment", help="approve one verified version of an attachment")
    approve_file.add_argument("--post-key", required=True)
    approve_file.add_argument("--name", required=True, help="attachment name as shown on the post")
    approve_file.add_argument("--version", type=int, help="file version (default: the latest)")
    approve_file.add_argument("--manual-review-note",
                              help="required when review found personal-data patterns: why the file may be used")
    review = sub.add_parser("review", help="parse downloaded attachments with the production parser and screen them")
    review.add_argument("--post-key")
    review.add_argument("--force", action="store_true", help="re-review versions that already have a verdict")
    review.add_argument("--pdftotext", default="pdftotext", help="pdftotext 22.02.0 (e.g. scripts/pdftotext-22.02/pdftotext)")
    review.add_argument("--hwp-python", help="interpreter with pyhwp 0.1b15 (default: this one)")
    ingest = sub.add_parser("ingest-saved", help="register saved post pages / downloaded attachments (no network)")
    ingest.add_argument("--inbox", required=True, type=Path,
                        help=f"a post folder ({SOURCE_FILE} [+ {PAGE_FILE}] [+ {ATTACHMENT_DIR}/]) or a folder of them")
    export = sub.add_parser("export", help="write manifest proposals for approved versions (never a corpus package)")
    export.add_argument("--out", required=True, type=Path)
    sub.add_parser("report", help="list posts, latest and approved versions")
    for command in (collect, approve, approve_file, review, ingest, export, sub.choices["report"]):
        command.add_argument("--store", required=True, type=Path)
    args = parser.parse_args(argv)
    store = PostStore(args.store)
    try:
        if args.command == "report":
            print("\n".join(report(store)) or "(empty)"); return 0
        if args.command == "approve":
            post = store.approve(args.post_key, args.version)
            print(f"{args.post_key}  approved=v{post['approved_version']}"); return 0
        if args.command == "approve-attachment":
            row = store.approve_attachment(args.post_key, args.name, args.version, args.manual_review_note)
            print(f"{args.post_key}  {args.name}  approved=v{row['approved_version']}  sha256={row['approved_sha256'][:12]}")
            return 0
        if args.command == "ingest-saved":
            inbox = args.inbox
            if not inbox.is_dir():
                raise ValueError(f"not a folder: {inbox}")
            folders = [inbox] if (inbox / SOURCE_FILE).exists() else sorted(p for p in inbox.iterdir() if p.is_dir())
            refused = {SOURCE_INCOMPLETE, NOT_ON_PAGE, SOURCE_MISMATCH, DATE_MISMATCH, DETAIL_UNPARSEABLE, STORE_FAILED}
            outcomes = [ingest_saved(store, folder) for folder in folders]
            for folder, o in zip(folders, outcomes):
                print(f"{o.status:<26} {o.post_key}  [{folder.name}]" + (f"  v{o.version}" if o.version else "")
                      + (f"  ({o.detail})" if o.detail else ""))
                for a in o.attachments:
                    print(f"    {a['result']:<22} {a['attachment']}" + (f"  sha256={a['sha256'][:12]}" if "sha256" in a else ""))
            print(f"folders: {len(outcomes)}  refused: {sum(o.status in refused for o in outcomes)}  (no network request was made)")
            return 1 if any(o.status in refused for o in outcomes) else 0
        if args.command == "review":
            entries = store.crawl.load()["entries"]
            pending = {e["source_type"] for k in ([args.post_key] if args.post_key else store.keys())
                       for row in (store.load_attachments(k) or {}).get("attachments", {}).values()
                       if (e := entries.get(row["crawl_key"]))}
            pdftotext = str(Path(args.pdftotext).resolve()) if Path(args.pdftotext).exists() else args.pdftotext
            if why := check_parser_tools(pending, pdftotext, args.hwp_python):
                print(f"ERROR: {why}; nothing was reviewed", file=sys.stderr); return 1
            results = store.review_attachments(production_parse(pdftotext, args.hwp_python),
                                               key=args.post_key, force=args.force)
            for r in results:
                counts = ", ".join(f"{k}={n}" for k, n in sorted((r.get("pattern_counts") or {}).items()))
                print(f"{r['result']:<18} {r['post_key']}  {r['attachment']}  v{r['version']}"
                      + (f"  ({counts})" if counts else "") + (f"  [{r['error_code']}]" if r.get("error_code") else "")
                      + ("" if r["rescanned"] else "  (already reviewed)"))
            print("NO_PATTERN_FOUND means the regex found nothing; it does not prove the file holds no personal data.")
            return 0
        if args.command == "export":
            result = store.export(args.out)
            kinds = [p["provenance"]["kind"] for p in result["proposals"]]
            print(f"proposals: {kinds.count('html_body')} body, {kinds.count('attachment')} attachment"
                  f"  held: {len(result['held'])}")
            return 0
        check_board(args.board)  # before any request, also robots.txt
        permission = dc.Permission.load(args.permission) if args.permission else None
        if permission is not None and (why := permission.refusal()):
            print(f"ERROR: the permission cannot override robots.txt: {why}", file=sys.stderr); return 1
    except (StoreError, ValueError, OSError, dc.CorpusError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr); return 1
    fetcher = dc.Fetcher(permission=permission, audit=store.crawl.audit_log() if permission else None)
    outcomes = collect_posts(store, fetcher, board_id=args.board, max_posts=args.max_posts, max_pages=args.max_pages)
    write_run(store, args.board, outcomes, fetcher)
    for o in outcomes:
        print(f"{o.status:<26} {o.post_key}" + (f"  v{o.version}" if o.version else "") + (f"  ({o.detail})" if o.detail else ""))
        for a in o.attachments:
            print(f"    {a['result']:<22} {a['attachment']}" + (f"  sha256={a['sha256'][:12]}" if "sha256" in a else ""))
    print(f"requests under permission override: {len(fetcher.overrides)}")
    return 0


if __name__ == "__main__": raise SystemExit(main())
