"""Fetch and validate a D-ask corpus package using only Python's stdlib."""

from __future__ import annotations

import argparse, hashlib, json, os, re, sys, tempfile
from collections import defaultdict
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

FIELDS = {"document_id", "topic_slug", "title", "source_type", "source_url",
          "source_attachment_name", "published_at", "target_academic_year",
          "local_path", "sha256", "size_bytes", "supersedes"}
FORBIDDEN = {"is_superseded", "parse_status", "benchmark_eligible", "corpus_version"}
TYPES = {"PDF", "HTML", "HWP", "HWPX", "TXT"}
KEBAB = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")
MAX_BYTES = 100 * 1024 * 1024
UNSAFE_REDIRECT = ("unsafe direct file redirect: require https, the same host, the default port, "
                   "no credentials, and no fragment")
# Official hosts whose *file* URLs are fetched directly, with no post page and no
# attachment link to select (corpus-manifest-spec §4.1). Exact host and exact path:
# a new source is a reviewed edit here, never inferred from a manifest record.
DIRECT_FILE_SOURCES = {"www.schoolinfo.go.kr": "/servlets/EiFileDownLoad.do"}
# First bytes a downloaded file must have for its declared source_type.
MAGIC = {"PDF": b"%PDF-", "HWP": b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "HWPX": b"PK\x03\x04"}


class CorpusError(Exception):
    pass


class LinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self.href: str | None = None
        self.text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            self.href, self.text = dict(attrs).get("href"), []

    def handle_data(self, data: str) -> None:
        if self.href is not None:
            self.text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self.href is not None:
            self.links.append((self.href, " ".join("".join(self.text).split())))
            self.href, self.text = None, []


def load_manifest(corpus: Path) -> list[dict[str, Any]]:
    path = corpus / "manifest.jsonl"
    if not path.is_file():
        raise CorpusError(f"missing manifest: {path}")
    records = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            raise CorpusError(f"manifest line {number}: blank line")
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise CorpusError(f"manifest line {number}: invalid JSON: {exc.msg}") from exc
        if not isinstance(record, dict):
            raise CorpusError(f"manifest line {number}: record must be an object")
        record["_line"] = number
        records.append(record)
    if not records:
        raise CorpusError("manifest contains no records")
    return records


def digest(path: Path) -> tuple[int, str]:
    checksum, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            size += len(chunk)
            checksum.update(chunk)
    return size, checksum.hexdigest()


def source_path(corpus: Path, value: Any) -> Path:
    if not isinstance(value, str) or not value:
        raise CorpusError("local_path must be a non-empty string")
    relative, root = Path(value), corpus.resolve()
    if relative.is_absolute() or relative.parts[:1] != ("raw",):
        raise CorpusError(f"local_path must be relative and inside raw/: {value}")
    target = (root / relative).resolve()
    try:
        target.relative_to(root)
    except ValueError as exc:
        raise CorpusError(f"local_path escapes corpus package: {value}") from exc
    return target


def connected(left: str, right: str, records: dict[str, dict[str, Any]]) -> bool:
    for start, goal in ((left, right), (right, left)):
        current, seen = start, set()
        while current in records and current not in seen:
            if current == goal:
                return True
            seen.add(current)
            current = records[current].get("supersedes")
    return False


def co_published(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """Spec §8.3 co-published pair: the body snapshot and attachments of one official post.

    Same `source_url`, different `source_attachment_name` (null, the body, is a value of its own)
    and the same known `published_at`. Two records of one source (two body snapshots, or one
    attachment name twice) are versions, not co-published, and keep the temporal rule.
    """
    url = left.get("source_url")
    return (isinstance(url, str) and url == right.get("source_url")
            and left.get("source_attachment_name") != right.get("source_attachment_name")
            and left.get("published_at") is not None and left.get("published_at") == right.get("published_at"))


def validate(corpus: Path, require_files: bool = True) -> list[str]:
    errors, by_id, paths = [], {}, {}
    topics: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in load_manifest(corpus):
        line = record.pop("_line")
        label = f"line {line}"
        missing, forbidden = FIELDS - record.keys(), FORBIDDEN & record.keys()
        if missing: errors.append(f"{label}: missing fields: {', '.join(sorted(missing))}")
        if forbidden: errors.append(f"{label}: forbidden fields: {', '.join(sorted(forbidden))}")
        doc, topic = record.get("document_id"), record.get("topic_slug")
        if not isinstance(doc, str) or not KEBAB.fullmatch(doc): errors.append(f"{label}: invalid document_id")
        elif doc in by_id: errors.append(f"{label}: duplicate document_id: {doc}")
        else: by_id[doc] = record
        if not isinstance(topic, str) or not KEBAB.fullmatch(topic): errors.append(f"{label}: invalid topic_slug")
        elif isinstance(doc, str) and not doc.startswith(topic + "-"): errors.append(f"{label}: document_id lacks topic_slug prefix")
        else: topics[topic].append(record)
        if record.get("source_type") not in TYPES: errors.append(f"{label}: invalid source_type")
        if not isinstance(record.get("source_url"), str) or urlparse(record.get("source_url", "")).scheme not in {"http", "https"}: errors.append(f"{label}: source_url must be HTTP(S)")
        name = record.get("source_attachment_name")
        if name is None:  # only a page-body snapshot (a TXT: post or static page) has no attachment as its source (spec §4.1)
            if record.get("source_type") != "TXT": errors.append(f"{label}: source_attachment_name may be null only for a TXT page-body snapshot (post or static page)")
        elif not isinstance(name, str) or not name: errors.append(f"{label}: invalid source_attachment_name")
        if not isinstance(record.get("sha256"), str) or not SHA256.fullmatch(record.get("sha256", "")): errors.append(f"{label}: invalid sha256")
        if not isinstance(record.get("size_bytes"), int) or isinstance(record.get("size_bytes"), bool) or record.get("size_bytes", 0) <= 0: errors.append(f"{label}: invalid size_bytes")
        try: path = source_path(corpus, record.get("local_path"))
        except CorpusError as exc:
            errors.append(f"{label}: {exc}")
            continue
        if path in paths: errors.append(f"{label}: local_path also used by {paths[path]}")
        else: paths[path] = doc
        if require_files:
            if not path.is_file(): errors.append(f"{label}: missing raw source: {record.get('local_path')}")
            elif isinstance(record.get("size_bytes"), int) and isinstance(record.get("sha256"), str):
                size, checksum = digest(path)
                if size != record["size_bytes"]: errors.append(f"{label}: size mismatch: {record.get('local_path')}")
                if checksum != record["sha256"]: errors.append(f"{label}: SHA-256 mismatch: {record.get('local_path')}")
    for doc, record in by_id.items():
        previous = record.get("supersedes")
        if previous == doc: errors.append(f"{doc}: cannot supersede itself")
        elif previous is not None and previous not in by_id: errors.append(f"{doc}: unresolved supersedes: {previous}")
        current, seen = doc, set()
        while current in by_id:
            if current in seen:
                errors.append(f"{doc}: supersedes cycle")
                break
            seen.add(current)
            current = by_id[current].get("supersedes")
    for topic, family in topics.items():
        for index, left in enumerate(family):
            for right in family[index + 1:]:
                distinct = ((left.get("target_academic_year") is not None and right.get("target_academic_year") is not None and left["target_academic_year"] != right["target_academic_year"]) or
                            (left.get("published_at") is not None and right.get("published_at") is not None and left["published_at"] != right["published_at"]) or
                            connected(left["document_id"], right["document_id"], by_id) or co_published(left, right))
                if not distinct: errors.append(f"topic {topic}: {left['document_id']} and {right['document_id']} are not temporally distinguishable")
    if require_files and (corpus / "raw").is_dir():
        # Recursive: local_path may point below raw/, so a raw source can too (M10).
        for path in sorted((corpus / "raw").rglob("*")):
            if path.is_file() and path.name != ".gitkeep" and path.resolve() not in paths:
                errors.append(f"unregistered raw source: raw/{path.relative_to(corpus / 'raw').as_posix()}")
    return errors

class _SameHostHttps(HTTPRedirectHandler):
    """Refuse an unsafe direct-file redirect before urllib follows it."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            target_url = urljoin(req.full_url, newurl)
        except ValueError as exc:  # a malformed Location (e.g. an unclosed IPv6 host) is refused, not a crash
            raise CorpusError(UNSAFE_REDIRECT) from exc
        _validated_direct_redirect(req.full_url, target_url)
        return super().redirect_request(req, fp, code, msg, headers, target_url)


def get(url: str, *, same_host_https: bool = False) -> tuple[bytes, str]:
    request = Request(url, headers={"User-Agent": "D-ask-corpus-fetch/1.0"})
    opener = build_opener(_SameHostHttps).open if same_host_https else urlopen
    try:
        with opener(request, timeout=30) as response:
            data, final_url = response.read(MAX_BYTES + 1), response.geturl()
    except ValueError as exc:
        if not same_host_https: raise
        # urllib parses the redirect Location before redirect_request runs; a malformed one is refused here.
        raise CorpusError(UNSAFE_REDIRECT) from exc
    if len(data) > MAX_BYTES: raise CorpusError(f"download exceeds {MAX_BYTES} bytes: {url}")
    return data, final_url


def attachment_url(page_url: str, page: bytes, name: str) -> str:
    parser = LinkParser()
    parser.feed(page.decode("utf-8", errors="replace"))
    matches = list(dict.fromkeys(urljoin(page_url, href) for href, text in parser.links if text == name))
    if len(matches) != 1: raise CorpusError(f"expected one attachment named {name!r}, found {len(matches)}")
    result = matches[0]
    if urlparse(result).scheme not in {"http", "https"} or urlparse(result).hostname != urlparse(page_url).hostname:
        raise CorpusError(f"unsafe attachment URL: {result}")
    return result


def _validated_https_url(url: Any, *, expected_host: str | None = None):
    """Return a parsed safe HTTPS URL or fail closed with the corpus error contract."""
    if not isinstance(url, str):
        raise CorpusError("URL must be a string")
    try:
        parsed = urlparse(url)
        host, port = parsed.hostname, parsed.port
    except ValueError as exc:  # malformed host/IPv6 or a non-numeric port
        raise CorpusError("URL has an invalid host or port") from exc
    if parsed.scheme != "https":
        raise CorpusError("URL must use https")
    if not host or (expected_host is not None and host != expected_host):
        raise CorpusError("URL host is not allowed")
    if port not in (None, 443):
        raise CorpusError("URL port is not allowed")
    if parsed.username is not None or parsed.password is not None:
        raise CorpusError("URL credentials are not allowed")
    if parsed.fragment:
        raise CorpusError("URL fragment is not allowed")
    return parsed


def _validated_direct_redirect(origin_url: str, target_url: str):
    """Apply the direct-file URL security boundary to a resolved redirect target."""
    try:
        origin = _validated_https_url(origin_url)
        return _validated_https_url(target_url, expected_host=origin.hostname)
    except CorpusError as exc:
        raise CorpusError(UNSAFE_REDIRECT) from exc


def is_direct_file_url(url: Any) -> bool:
    """True only for an exact, allow-listed official file URL."""
    try:
        parsed = _validated_https_url(url)
    except CorpusError:
        return False
    return DIRECT_FILE_SOURCES.get(parsed.hostname or "") == parsed.path


def fetch_direct(record: dict[str, Any]) -> bytes:
    """Download one allow-listed file URL; refuse a redirect off the host, an unsupported or
    mismatching file type, and a name that is not the file the record registers."""
    doc, url = record["document_id"], record["source_url"]
    if record["source_type"] not in MAGIC: raise CorpusError(f"{doc}: direct file URL does not support source_type {record['source_type']}")
    if record["source_attachment_name"] != Path(record["local_path"]).name:
        raise CorpusError(f"{doc}: source_attachment_name must be the registered file name for a direct file URL")
    payload, final_url = get(url, same_host_https=True)  # a bad redirect is refused before it is followed
    try:
        _validated_direct_redirect(url, final_url)  # retain a final-URL check as defense in depth
    except CorpusError as exc:
        raise CorpusError(f"{doc}: {exc}") from exc
    if not payload.startswith(MAGIC[record["source_type"]]): raise CorpusError(f"{doc}: downloaded bytes are not a {record['source_type']} file")
    return payload


def fetch_one(corpus: Path, record: dict[str, Any], force: bool) -> str:
    target = source_path(corpus, record["local_path"])
    if target.is_file():
        size, checksum = digest(target)
        if (size, checksum) == (record["size_bytes"], record["sha256"]): return f"OK   {record['document_id']}"
        if not force: raise CorpusError(f"{record['document_id']}: invalid existing file; use --force")
    if record["source_attachment_name"] is None:  # refused before any request: there is no file to select
        raise CorpusError(f"{record['document_id']}: a page-body snapshot (post or static page) has no attachment to re-fetch; the retained local copy is the only copy")
    if is_direct_file_url(record["source_url"]):
        payload = fetch_direct(record)
    else:
        page, page_url = get(record["source_url"])
        payload, _ = get(attachment_url(page_url, page, record["source_attachment_name"]))
    checksum = hashlib.sha256(payload).hexdigest()
    if (len(payload), checksum) != (record["size_bytes"], record["sha256"]):
        raise CorpusError(f"{record['document_id']}: integrity mismatch (size={len(payload)}, sha256={checksum})")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".fetch-", delete=False) as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno()); temporary = stream.name
        os.replace(temporary, target)
    finally:
        if temporary and os.path.exists(temporary): os.unlink(temporary)
    return f"GET  {record['document_id']}"


def report(errors: list[str]) -> int:
    for error in errors: print(f"ERROR: {error}", file=sys.stderr)
    return 1 if errors else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("fetch", "validate"))
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    if args.force and args.command != "fetch": parser.error("--force is only valid with fetch")
    if args.command == "validate":
        errors = validate(args.corpus)
        if errors: return report(errors)
        print(f"PASS: {len(load_manifest(args.corpus))} manifest records and raw sources verified")
        return 0
    errors = validate(args.corpus, require_files=False)
    if errors: return report(errors)
    try:
        for record in load_manifest(args.corpus):
            record.pop("_line", None)
            print(fetch_one(args.corpus, record, args.force))
    except (CorpusError, OSError) as exc:
        return report([str(exc)])
    errors = validate(args.corpus)
    if errors: return report(errors)
    print("PASS: fetched corpus matches manifest")
    return 0


if __name__ == "__main__": raise SystemExit(main())
