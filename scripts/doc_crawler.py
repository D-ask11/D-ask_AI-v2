"""Minimal public-document collector for the school site (M7-1): fetch, hash, detect change.

    robots.txt gate  →  throttled, retried GET  →  SHA-256  →  NEW / CHANGED / UNCHANGED
    →  content-addressed blob + crawl state + error log

This is a *collection* tool, not a corpus tool. Its state lives in a store directory
of its own and never touches a corpus package: corpus membership, `document_id`,
`supersedes` and every other manifest field stay owned by `corpus-manifest-spec.md`
and are decided by a person from verified official evidence (AGENTS.md §4, §8). A
collected file becomes corpus material only through that separate, reviewed step.

Compliance is part of the design, not an option:

  - robots.txt is fetched first and obeyed. If it forbids the URL, cannot be read
    (5xx / network), or the URL is not https, nothing is requested: the outcome is
    recorded as `ROBOTS_DISALLOWED`.
  - The one exception is a `Permission`: a file in which the site owner's explicit grant
    is written down with its host and path prefixes. A robots-disallowed URL is requested
    only if (a) it is inside that scope, (b) the grant is *usable* (`Permission.refusal()`:
    `verified` is true and `granted_by`, `granted_on`, `reference`, hosts and path prefixes
    are all present), and (c) the request was written to the override audit log first.
    A grant that was only relayed (`verified=false`) is refused, not merely labelled.
    Outside the scope robots.txt still wins. There is no command-line "ignore robots"
    switch; robots.txt is not rewritten or hidden, and the conflict stays visible for the
    site owner to resolve.
  - Every override HTTP request passes one choke point (`Fetcher._get_once`), which writes
    an audit line *before* the request is sent and another with the outcome. If the line
    cannot be written the request is not sent (`AUDIT_FAILED`). A `Fetcher` cannot be
    built with a permission and no audit log, so a script cannot bypass the log.
  - 401 / 403 is `ACCESS_DENIED` (login or permission needed). It is recorded and
    never retried, never worked around.
  - Requests are spaced by a minimum interval and capped in size. Redirects are
    followed by the crawler, not urllib: each hop must stay on the same https host
    (`corpus_tools` guard) and pass robots.txt, so a redirect cannot reach a path the
    crawler could not request directly.
  - A downloaded body must carry the file signature of its declared type, so a login
    page served in place of a file is refused rather than hashed as a document.

Only PDF / HWP / HWPX attachments are collected (the formats the production parser
reads). Other formats are recorded as `UNSUPPORTED_TYPE` without a request.

Standard library only, like `corpus_tools`, whose digest, signatures, link parser
and redirect guard are reused here.
"""

from __future__ import annotations

import argparse, hashlib, json, os, re, sys, tempfile, time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urljoin, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener
from urllib.robotparser import RobotFileParser

from scripts import corpus_tools
from scripts.corpus_tools import MAGIC, CorpusError

USER_AGENT = "D-ask-doc-crawler/0.1"
MIN_INTERVAL_SECONDS = 3.0
MAX_ATTEMPTS = 3
BACKOFF_BASE_SECONDS = 2.0
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_REDIRECTS = 3
TIMEOUT_SECONDS = 30
MAX_BYTES = corpus_tools.MAX_BYTES
STATE_SCHEMA = 1

# The only attachment formats collected: those a production parser reads.
EXTENSION_TYPES = {".pdf": "PDF", ".hwp": "HWP", ".hwpx": "HWPX"}

NEW, CHANGED, UNCHANGED = "NEW", "CHANGED", "UNCHANGED"

ROBOTS_DISALLOWED = "ROBOTS_DISALLOWED"
ACCESS_DENIED = "ACCESS_DENIED"
NOT_FOUND = "NOT_FOUND"
HTTP_ERROR = "HTTP_ERROR"
NETWORK_ERROR = "NETWORK_ERROR"
TOO_LARGE = "TOO_LARGE"
TYPE_MISMATCH = "TYPE_MISMATCH"
UNSUPPORTED_TYPE = "UNSUPPORTED_TYPE"
UNSAFE_REDIRECT = "UNSAFE_REDIRECT"
UNSAFE_URL = "UNSAFE_URL"
PERMISSION_REFUSED = "PERMISSION_REFUSED"
AUDIT_FAILED = "AUDIT_FAILED"

_SAFE_NAME = re.compile(r"[\\/\x00-\x1f]")
_POST_ID = re.compile(r"[A-Za-z0-9_-]+")  # board post ids (boardSeq) are numeric


class CollectError(Exception):
    """A collection attempt that must be recorded, with a stable `kind`."""

    def __init__(self, kind: str, detail: str, attempts: int = 0) -> None:
        super().__init__(f"{kind}: {detail}")
        self.kind, self.detail, self.attempts = kind, detail, attempts


@dataclass(frozen=True)
class Permission:
    """A site owner's written grant that overrides robots.txt for a bounded scope.

    `hosts` and `path_prefixes` are the whole scope. `granted_by` / `granted_on` /
    `reference` say who allowed it and where that is recorded; `verified` is False when
    the grant was relayed rather than seen, and is carried into every record.
    """

    hosts: tuple[str, ...]
    path_prefixes: tuple[str, ...]
    granted_by: str | None
    granted_on: str | None
    reference: str | None
    verified: bool
    min_interval_seconds: float = MIN_INTERVAL_SECONDS
    board_ids: tuple[str, ...] | None = None  # when set, a URL naming another boardID is outside the grant

    @classmethod
    def load(cls, path: Path) -> "Permission":
        raw = json.loads(path.read_text(encoding="utf-8"))
        hosts, prefixes = raw.get("hosts"), raw.get("path_prefixes")
        if not (isinstance(hosts, list) and hosts and all(isinstance(h, str) and h for h in hosts)):
            raise CorpusError("permission: hosts must be a non-empty list of host names")
        if not (isinstance(prefixes, list) and prefixes and all(isinstance(p, str) and p.startswith("/") for p in prefixes)):
            raise CorpusError("permission: path_prefixes must be a non-empty list of absolute path prefixes")
        if raw.get("granted_on") is not None:
            date.fromisoformat(raw["granted_on"])
        interval = raw.get("min_interval_seconds", MIN_INTERVAL_SECONDS)
        if not isinstance(interval, (int, float)) or isinstance(interval, bool) or interval < MIN_INTERVAL_SECONDS:
            raise CorpusError(f"permission: min_interval_seconds must be a number >= {MIN_INTERVAL_SECONDS}")
        boards = raw.get("board_ids")
        if boards is not None and not (isinstance(boards, list) and boards and all(isinstance(b, str) and b.isdigit() for b in boards)):
            raise CorpusError("permission: board_ids must be a non-empty list of numeric board ids")
        return cls(tuple(hosts), tuple(prefixes), raw.get("granted_by"), raw.get("granted_on"),
                   raw.get("reference"), bool(raw.get("verified", False)), float(interval),
                   tuple(boards) if boards else None)

    def covers(self, url: str) -> bool:
        parsed = urlparse(url)
        if parsed.hostname not in self.hosts or not any(parsed.path.startswith(p) for p in self.path_prefixes):
            return False
        board = parse_qs(parsed.query).get("boardID", [None])[0]
        # list/view URLs name their board; a file URL (fileDown.do) does not and is reached only from a permitted post.
        return self.board_ids is None or board is None or board in self.board_ids

    def refusal(self) -> str | None:
        """Why this grant may not override robots.txt, or None when it may.

        The grant is evidence, so every part of it must be present and confirmed: an unverified
        or half-filled grant is refused. The board allow-list stays optional, as before; the
        interval floor and the host/path scope are re-checked here because a `Permission` can be
        built directly as well as loaded.
        """
        problems = []
        if self.verified is not True:
            problems.append("verified is not true (the grant has not been confirmed with the site owner)")
        for name in ("granted_by", "granted_on", "reference"):
            value = getattr(self, name)
            if not (isinstance(value, str) and value.strip()):
                problems.append(f"{name} is missing")
        if isinstance(self.granted_on, str) and self.granted_on.strip():
            try:
                date.fromisoformat(self.granted_on)
            except ValueError:
                problems.append("granted_on is not an ISO date")
        if not self.hosts or not all(isinstance(h, str) and h for h in self.hosts):
            problems.append("hosts scope is missing")
        if not self.path_prefixes or not all(isinstance(p, str) and p.startswith("/") for p in self.path_prefixes):
            problems.append("path_prefixes scope is missing")
        if not isinstance(self.min_interval_seconds, (int, float)) or self.min_interval_seconds < MIN_INTERVAL_SECONDS:
            problems.append(f"min_interval_seconds is below {MIN_INTERVAL_SECONDS}")
        return "; ".join(problems) or None

    def describe(self) -> dict[str, Any]:
        return {"granted_by": self.granted_by, "granted_on": self.granted_on,
                "reference": self.reference, "verified": self.verified}


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict[str, str]
    body: bytes


Transport = Callable[[str, dict[str, str]], Response]


class _NoRedirect(HTTPRedirectHandler):
    """Never follow a redirect inside urllib: `Fetcher` follows it, checking robots.txt per hop."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def urllib_transport(url: str, headers: dict[str, str]) -> Response:
    """One GET, redirects not followed. HTTP statuses (incl. 3xx) come back as a Response; network failures raise."""
    opener = build_opener(_NoRedirect)
    try:
        with opener.open(Request(url, headers=headers), timeout=TIMEOUT_SECONDS) as reply:
            body = reply.read(MAX_BYTES + 1)
            return Response(reply.status, {k.lower(): v for k, v in reply.headers.items()}, body)
    except HTTPError as exc:
        with exc:
            return Response(exc.code, {k.lower(): v for k, v in exc.headers.items()}, b"")
    except (URLError, TimeoutError, OSError, ValueError) as exc:
        raise ConnectionError(str(exc)) from exc


class Throttle:
    """Keep at least `interval` seconds between requests. Clock and sleep are injectable."""

    def __init__(self, interval: float = MIN_INTERVAL_SECONDS, *,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.interval, self._clock, self._sleep, self._last = interval, clock, sleep, None

    def wait(self) -> None:
        if self._last is not None:
            remaining = self.interval - (self._clock() - self._last)
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()


class AuditLog:
    """Append-only JSON-lines log of robots.txt override requests, fsynced line by line.

    `record` raises `CollectError(AUDIT_FAILED)` when a line cannot be made durable; the caller
    treats that as "do not send". Nothing here reads or rewrites an existing line.
    """

    def __init__(self, path: Path, clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self.path, self._clock = Path(path), clock

    def record(self, event: dict[str, Any]) -> None:
        line = json.dumps({"at": self._clock().astimezone(timezone.utc).isoformat(timespec="seconds"), **event},
                          ensure_ascii=False, sort_keys=True)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as stream:
                stream.write(line + "\n"); stream.flush(); os.fsync(stream.fileno())
        except OSError as exc:
            raise CollectError(AUDIT_FAILED, f"override audit log {self.path.name} could not be written: {exc}") from exc


class Fetcher:
    """GET with robots.txt gate, throttle, bounded retry, and a per-run URL cache."""

    def __init__(self, transport: Transport = urllib_transport, throttle: Throttle | None = None,
                 sleep: Callable[[float], None] = time.sleep, permission: Permission | None = None,
                 audit: AuditLog | None = None) -> None:
        if permission is not None and audit is None:
            raise ValueError("a permission needs an audit log: every robots.txt override is recorded before it is sent")
        self._transport = transport
        self.permission = permission
        self.audit = audit
        self.overrides: list[str] = []  # URLs requested only because the permission covers them
        self._throttle = throttle or Throttle(permission.min_interval_seconds if permission else MIN_INTERVAL_SECONDS)
        self._sleep = sleep
        self._robots: dict[str, RobotFileParser | CollectError] = {}
        self._fetched: dict[str, bytes] = {}

    def _robots_for(self, origin: str) -> RobotFileParser:
        if origin not in self._robots:
            parser = RobotFileParser()
            try:
                reply = self._get_once(origin + "/robots.txt")
            except (ConnectionError, CollectError) as exc:
                self._robots[origin] = CollectError(ROBOTS_DISALLOWED, f"robots.txt unreadable: {exc}")
            else:
                if 200 <= reply.status < 300:
                    parser.parse(reply.body.decode("utf-8", errors="replace").splitlines())
                    self._robots[origin] = parser
                elif 400 <= reply.status < 500:  # RFC 9309: no robots.txt means no restriction
                    parser.parse([])
                    self._robots[origin] = parser
                else:  # 5xx: unknown, so assume disallowed
                    self._robots[origin] = CollectError(
                        ROBOTS_DISALLOWED, f"robots.txt returned HTTP {reply.status}")
        entry = self._robots[origin]
        if isinstance(entry, CollectError):
            raise entry
        return entry

    def _get_once(self, url: str, *, override: bool = False, attempt: int = 1) -> Response:
        """The only place a request leaves this process. An override is audited before it is sent."""
        self._throttle.wait()
        if override:
            self._audit("robots_override_request", url, attempt=attempt)  # AUDIT_FAILED here: nothing is sent
            self.overrides.append(url)
        try:
            reply = self._transport(url, {"User-Agent": USER_AGENT})
        except ConnectionError as exc:
            if override:
                self._audit("robots_override_failed", url, attempt=attempt, error=str(exc))
            raise
        if override:
            # The request is already out; if its outcome cannot be recorded the response is discarded
            # (not cached, not stored) and the run stops on AUDIT_FAILED.
            self._audit("robots_override_response", url, attempt=attempt, status=reply.status)
        return reply

    def _audit(self, event: str, url: str, **detail: Any) -> None:
        assert self.audit is not None and self.permission is not None
        parsed = urlparse(url)
        try:
            self.audit.record({"event": event, "url": url, "host": parsed.hostname, "path": parsed.path,
                               "robots": "disallowed", "permission": self.permission.describe(), **detail})
        except CollectError:
            raise
        except Exception as exc:  # a sink that is not an AuditLog must fail closed too
            raise CollectError(AUDIT_FAILED, f"override audit log could not be written: {exc}") from exc

    def _check_allowed(self, url: str) -> bool:
        """True when robots.txt disallows `url` but a usable permission covers it (an override)."""
        try:
            parsed = corpus_tools._validated_https_url(url)  # https, default port, no credentials/fragment
        except CorpusError as exc:
            raise CollectError(UNSAFE_URL, f"{exc}: {url}") from exc
        if self._robots_for(f"https://{parsed.netloc}").can_fetch(USER_AGENT, url):
            return False
        if self.permission is None or not self.permission.covers(url):
            raise CollectError(ROBOTS_DISALLOWED, f"robots.txt disallows {parsed.path or '/'}")
        why = self.permission.refusal()
        if why:
            raise CollectError(PERMISSION_REFUSED, f"robots.txt disallows {parsed.path or '/'} and the permission cannot override it: {why}")
        return True

    def allows(self, url: str) -> bool:
        """True when robots.txt lets this crawler request `url`. No permission is consulted and no
        override is possible here: it is a read-only question, used to classify links before any request.
        An unreadable robots.txt raises `CollectError(ROBOTS_DISALLOWED)` (fail closed), as in `fetch`."""
        try:
            parsed = corpus_tools._validated_https_url(url)
        except CorpusError as exc:
            raise CollectError(UNSAFE_URL, f"{exc}: {url}") from exc
        return self._robots_for(f"https://{parsed.netloc}").can_fetch(USER_AGENT, url)

    def fetch(self, url: str) -> bytes:
        """Return the body of `url`, or raise CollectError with the recorded kind.

        A redirect is followed here, not by urllib, and every hop must be a same-host https URL
        that robots.txt allows: a redirect never reaches a path the crawler could not request.
        """
        if url in self._fetched:
            return self._fetched[url]  # no duplicate download within one run
        requested, current = url, url
        for _ in range(MAX_REDIRECTS + 1):
            override = self._check_allowed(current)
            body, target = self._fetch_one(current, override)
            if body is not None:
                self._fetched[requested] = body
                return body
            try:
                corpus_tools._validated_direct_redirect(current, target)
            except CorpusError as exc:
                raise CollectError(UNSAFE_REDIRECT, f"{current} -> {target}: {exc}") from exc
            current = target
        raise CollectError(UNSAFE_REDIRECT, f"more than {MAX_REDIRECTS} redirects from {url}")

    def _fetch_one(self, url: str, override: bool = False) -> tuple[bytes | None, str]:
        """GET `url` with retry. Returns (body, "") or (None, absolute redirect target)."""
        last: CollectError | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                reply = self._get_once(url, override=override, attempt=attempt)
            except ConnectionError as exc:
                last, delay = CollectError(NETWORK_ERROR, str(exc), attempt), None
            else:
                if reply.status in (401, 403):
                    raise CollectError(ACCESS_DENIED, f"HTTP {reply.status}: login or permission required", attempt)
                if reply.status == 404 or reply.status == 410:
                    raise CollectError(NOT_FOUND, f"HTTP {reply.status}", attempt)
                if 200 <= reply.status < 300:
                    if len(reply.body) > MAX_BYTES:
                        raise CollectError(TOO_LARGE, f"body exceeds {MAX_BYTES} bytes", attempt)
                    return reply.body, ""
                if reply.status in (301, 302, 303, 307, 308):
                    location = reply.headers.get("location", "")
                    if not location:
                        raise CollectError(UNSAFE_REDIRECT, f"HTTP {reply.status} without Location", attempt)
                    return None, urljoin(url, location)
                if reply.status == 429 or reply.status >= 500:
                    last, delay = CollectError(HTTP_ERROR, f"HTTP {reply.status}", attempt), _retry_after(reply)
                else:  # other 3xx / 4xx: retrying will not change the answer
                    raise CollectError(HTTP_ERROR, f"HTTP {reply.status}", attempt)
            if attempt < MAX_ATTEMPTS:
                self._sleep(delay if delay is not None else BACKOFF_BASE_SECONDS * 2 ** (attempt - 1))
        assert last is not None
        raise last


def _retry_after(reply: Response) -> float | None:
    value = reply.headers.get("retry-after", "")
    return min(float(value), MAX_RETRY_AFTER_SECONDS) if value.isdigit() else None


def declared_type(attachment_name: str) -> str:
    """PDF / HWP / HWPX from the file name, or raise UNSUPPORTED_TYPE (no request is made)."""
    source_type = EXTENSION_TYPES.get(Path(attachment_name).suffix.lower())
    if source_type is None:
        raise CollectError(UNSUPPORTED_TYPE, f"not a collected format: {attachment_name!r}")
    return source_type


def verify_signature(data: bytes, source_type: str) -> None:
    if not data.startswith(MAGIC[source_type]):
        raise CollectError(TYPE_MISMATCH, f"downloaded bytes are not a {source_type} file")


@dataclass
class Outcome:
    key: str
    status: str  # NEW | CHANGED | UNCHANGED
    sha256: str
    local_path: str
    previous_sha256: str | None = None


@dataclass
class CrawlStore:
    """`state.json` + `blobs/` + `errors.jsonl` under one directory. Single-writer."""

    root: Path
    clock: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))

    @property
    def state_path(self) -> Path: return self.root / "state.json"
    @property
    def error_path(self) -> Path: return self.root / "errors.jsonl"
    @property
    def audit_path(self) -> Path: return self.root / "override-audit.jsonl"

    def audit_log(self) -> "AuditLog":
        return AuditLog(self.audit_path, clock=self.clock)

    def load(self) -> dict[str, Any]:
        if not self.state_path.is_file():
            return {"schema": STATE_SCHEMA, "entries": {}}
        state = json.loads(self.state_path.read_text(encoding="utf-8"))
        if state.get("schema") != STATE_SCHEMA:
            raise CorpusError(f"unsupported crawl state schema: {state.get('schema')!r}")
        return state

    def _now(self) -> str:
        return self.clock().astimezone(timezone.utc).isoformat(timespec="seconds")

    def _atomic_write(self, target: Path, data: bytes) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".tmp-", delete=False) as stream:
                stream.write(data); stream.flush(); os.fsync(stream.fileno()); temporary = stream.name
            os.replace(temporary, target)
        finally:
            if temporary and os.path.exists(temporary): os.unlink(temporary)

    def _blob(self, sha256: str, source_type: str, data: bytes) -> str:
        relative = f"blobs/{sha256[:2]}/{sha256}.{source_type.lower()}"
        target = self.root / relative
        # Content-addressed: identical bytes are stored once, and a changed file never
        # overwrites the previous version.
        if not (target.is_file() and target.stat().st_size == len(data)
                and hashlib.sha256(target.read_bytes()).hexdigest() == sha256):
            self._atomic_write(target, data)
        return relative

    def record(self, *, post_id: str, source_url: str, attachment_name: str, published_at: str | None,
               data: bytes, attachment_url: str | None = None) -> Outcome:
        """Register downloaded bytes and classify them against the stored state."""
        source_type = declared_type(attachment_name)
        verify_signature(data, source_type)
        if not _POST_ID.fullmatch(post_id) or _SAFE_NAME.search(attachment_name) or not attachment_name.strip():
            raise CorpusError("post_id must match [A-Za-z0-9_-]+ and attachment_name must be a file-name-safe string")
        if published_at is not None:
            date.fromisoformat(published_at)  # ValueError on a malformed date: never coerced
        sha256, now = hashlib.sha256(data).hexdigest(), self._now()
        state, key = self.load(), f"{post_id}/{attachment_name}"
        entry = state["entries"].get(key)
        path = self._blob(sha256, source_type, data)
        version = {"sha256": sha256, "size_bytes": len(data), "local_path": path, "collected_at": now}
        if entry is None:
            status, previous = NEW, None
            entry = {"post_id": post_id, "attachment_name": attachment_name, "first_collected_at": now,
                     "last_changed_at": now, "history": [version]}
        elif entry["sha256"] == sha256:
            status, previous = UNCHANGED, None
        else:
            status, previous = CHANGED, entry["sha256"]
            entry["last_changed_at"] = now
            entry["history"].append(version)
        entry.update({"source_url": source_url, "attachment_url": attachment_url, "source_type": source_type,
                      "published_at": published_at, "last_checked_at": now, "status": status,
                      "sha256": sha256, "size_bytes": len(data), "local_path": path})
        state["entries"][key] = entry
        self._atomic_write(self.state_path, (json.dumps(state, ensure_ascii=False, indent=1, sort_keys=True) + "\n").encode())
        return Outcome(key, status, sha256, path, previous)

    def purge(self, key: str, reason: str) -> bool:
        """Remove one collected attachment (state entry and its bytes) and log why.

        For files that should not have been kept (personal data, out of scope). The bytes are
        deleted only when no other entry or version still refers to them. Returns False if
        `key` is unknown.
        """
        state = self.load()
        entry = state["entries"].pop(key, None)
        if entry is None:
            return False
        still_used = {v["local_path"] for e in state["entries"].values() for v in e["history"]}
        for version in entry["history"]:
            if version["local_path"] not in still_used:
                (self.root / version["local_path"]).unlink(missing_ok=True)
        self._atomic_write(self.state_path, (json.dumps(state, ensure_ascii=False, indent=1, sort_keys=True) + "\n").encode())
        self.log_error(post_id=entry["post_id"], url=entry.get("attachment_url") or entry["source_url"],
                       error=CollectError("PURGED", f"{entry['attachment_name']!r} removed: {reason}"))
        return True

    def log_error(self, *, post_id: str, url: str, error: CollectError) -> None:
        line = json.dumps({"at": self._now(), "post_id": post_id, "url": url, "kind": error.kind,
                           "detail": error.detail, "attempts": error.attempts}, ensure_ascii=False)
        self.root.mkdir(parents=True, exist_ok=True)
        with self.error_path.open("a", encoding="utf-8") as stream:
            stream.write(line + "\n"); stream.flush(); os.fsync(stream.fileno())


def collect_attachment(store: CrawlStore, fetcher: Fetcher, *, post_id: str, source_url: str,
                       attachment_url: str, attachment_name: str, published_at: str | None) -> Outcome:
    """Download one attachment and register it. Every failure is logged, then re-raised."""
    try:
        declared_type(attachment_name)  # an unsupported format is refused before any request
        data = fetcher.fetch(attachment_url)
        return store.record(post_id=post_id, source_url=source_url, attachment_name=attachment_name,
                            published_at=published_at, data=data, attachment_url=attachment_url)
    except CollectError as error:
        store.log_error(post_id=post_id, url=attachment_url, error=error)
        raise


def report(store: CrawlStore) -> list[str]:
    entries = store.load()["entries"]
    lines = [f"{e['status']:<9} {key}  {e['source_type']}  sha256={e['sha256'][:12]}  {e['local_path']}"
             for key, e in sorted(entries.items())]
    if store.error_path.is_file():
        lines += [f"ERROR     {line}" for line in store.error_path.read_text(encoding="utf-8").splitlines()]
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name, helptext in (("ingest-local", "register a file you already have (no network)"),
                           ("fetch", "download one attachment (robots.txt enforced)")):
        command = sub.add_parser(name, help=helptext)
        command.add_argument("--store", required=True, type=Path)
        command.add_argument("--post-id", required=True)
        command.add_argument("--source-url", required=True)
        command.add_argument("--published-at")
        if name == "ingest-local":
            command.add_argument("--file", required=True, type=Path)
            command.add_argument("--attachment-name")
        else:
            command.add_argument("--attachment-url", required=True)
            command.add_argument("--attachment-name", required=True)
    sub.add_parser("report", help="print state and logged errors").add_argument("--store", required=True, type=Path)
    args = parser.parse_args(argv)
    store = CrawlStore(args.store)
    try:
        if args.command == "report":
            print("\n".join(report(store)) or "(empty)"); return 0
        if args.command == "ingest-local":
            outcome = store.record(post_id=args.post_id, source_url=args.source_url,
                                   attachment_name=args.attachment_name or args.file.name,
                                   published_at=args.published_at, data=args.file.read_bytes())
        else:
            outcome = collect_attachment(store, Fetcher(), post_id=args.post_id, source_url=args.source_url,
                                         attachment_url=args.attachment_url, attachment_name=args.attachment_name,
                                         published_at=args.published_at)
    except (CollectError, CorpusError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr); return 1
    print(f"{outcome.status}  {outcome.key}  sha256={outcome.sha256}  {outcome.local_path}")
    return 0


if __name__ == "__main__": raise SystemExit(main())
