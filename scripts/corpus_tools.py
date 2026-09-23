"""Fetch and validate a D-ask corpus package using only Python's stdlib."""

from __future__ import annotations

import argparse, hashlib, json, os, re, sys, tempfile
from collections import defaultdict
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
from urllib.request import Request, urlopen

FIELDS = {"document_id", "topic_slug", "title", "source_type", "source_url",
          "source_attachment_name", "published_at", "target_academic_year",
          "local_path", "sha256", "size_bytes", "supersedes"}
FORBIDDEN = {"is_superseded", "parse_status", "benchmark_eligible", "corpus_version"}
TYPES = {"PDF", "HTML", "HWP", "HWPX"}
KEBAB = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")
MAX_BYTES = 100 * 1024 * 1024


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
        if not isinstance(record.get("source_attachment_name"), str) or not record.get("source_attachment_name"): errors.append(f"{label}: invalid source_attachment_name")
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
                            connected(left["document_id"], right["document_id"], by_id))
                if not distinct: errors.append(f"topic {topic}: {left['document_id']} and {right['document_id']} are not temporally distinguishable")
    if require_files and (corpus / "raw").is_dir():
        # Recursive: local_path may point below raw/, so a raw source can too (M10).
        for path in sorted((corpus / "raw").rglob("*")):
            if path.is_file() and path.name != ".gitkeep" and path.resolve() not in paths:
                errors.append(f"unregistered raw source: raw/{path.relative_to(corpus / 'raw').as_posix()}")
    return errors

def get(url: str) -> tuple[bytes, str]:
    with urlopen(Request(url, headers={"User-Agent": "D-ask-corpus-fetch/1.0"}), timeout=30) as response:
        data, final_url = response.read(MAX_BYTES + 1), response.geturl()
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


def fetch_one(corpus: Path, record: dict[str, Any], force: bool) -> str:
    target = source_path(corpus, record["local_path"])
    if target.is_file():
        size, checksum = digest(target)
        if (size, checksum) == (record["size_bytes"], record["sha256"]): return f"OK   {record['document_id']}"
        if not force: raise CorpusError(f"{record['document_id']}: invalid existing file; use --force")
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
