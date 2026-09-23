"""Corpus package validation for the runtime bootstrap — corpus-manifest-spec §9.

A service that indexes a corpus package must refuse every package the canonical
validator refuses; otherwise the same bytes are "invalid" to the evaluation
tooling and "loaded, ready" to the service. `validate_corpus_package` applies
the M-series rules exactly as `scripts/corpus_tools.py validate` does:

    fields present, derived-state fields absent               §4.1, M8
    document_id kebab-case, unique, prefixed by topic_slug    M1, M9
    source_type in the manifest enum                          M3
    source_url HTTP(S), source_attachment_name, sha256,
      size_bytes well-formed                                  M10
    local_path relative, under raw/, inside the package,
      used by one record only                                 M10
    raw file present, size and SHA-256 match                  M10
    no unregistered file anywhere below raw/                  M10
    supersedes resolves, is not self, has no cycle            M5, M6
    same-topic documents pairwise temporally distinguishable  M7

It is a second implementation rather than an import, deliberately:
`scripts/` is M1 evaluation tooling with its own pinned environments, and
`src/dask` must not import it (`test_module_boundaries.py`). The canonical
validator stays the contract's executable owner — a rule changes there first —
and `tests_app/test_corpus_package.py` holds the two together: it runs both
over the same packages and requires the same verdict and the expected one. The canonical owner of every rule is
`corpus-manifest-spec.md`; this module restates none of their meaning.

Read once, validate what was read. `read_manifest` reads `manifest.jsonl`
exactly once and returns the parsed records; `validate_records` judges those
records, not the file. A loader that validates and then loads the *same*
records cannot be handed a different manifest in between (the bootstrap does
exactly that).

Pure standard library: no framework, no adapter, nothing read beyond the
package directory.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

__all__ = [
    "MANIFEST_NAME",
    "ManifestRecords",
    "read_manifest",
    "source_path",
    "validate_corpus_package",
    "validate_records",
]

MANIFEST_NAME = "manifest.jsonl"

_FIELDS = frozenset({
    "document_id", "topic_slug", "title", "source_type", "source_url",
    "source_attachment_name", "published_at", "target_academic_year",
    "local_path", "sha256", "size_bytes", "supersedes",
})
_FORBIDDEN = frozenset({"is_superseded", "parse_status", "benchmark_eligible", "corpus_version"})
_TYPES = frozenset({"PDF", "HTML", "HWP", "HWPX"})
_KEBAB = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


# (line number, record) pairs, in manifest order.
ManifestRecords = list[tuple[int, dict[str, Any]]]


def read_manifest(package: str | Path) -> tuple[ManifestRecords, list[str]]:
    """Read and parse `<package>/manifest.jsonl` once: (records, errors)."""
    path = Path(package) / MANIFEST_NAME
    if not path.is_file():
        return [], [f"missing manifest: {path}"]
    records = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            return [], [f"manifest line {number}: blank line"]
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            return [], [f"manifest line {number}: invalid JSON: {exc.msg}"]
        if not isinstance(record, dict):
            return [], [f"manifest line {number}: record must be an object"]
        records.append((number, record))
    if not records:
        return [], ["manifest contains no records"]
    return records, []


def source_path(package: str | Path, value: Any) -> Path | str:
    """The resolved raw path, or the reason `value` is not an acceptable one."""
    if not isinstance(value, str) or not value:
        return "local_path must be a non-empty string"
    relative, root = Path(value), Path(package).resolve()
    if relative.is_absolute() or relative.parts[:1] != ("raw",):
        return f"local_path must be relative and inside raw/: {value}"
    target = (root / relative).resolve()
    if not target.is_relative_to(root):
        return f"local_path escapes corpus package: {value}"
    return target


def _digest(path: Path) -> tuple[int, str]:
    checksum, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            size += len(chunk)
            checksum.update(chunk)
    return size, checksum.hexdigest()


def _connected(left: str, right: str, by_id: dict[str, dict[str, Any]]) -> bool:
    for start, goal in ((left, right), (right, left)):
        current, seen = start, set()
        while current in by_id and current not in seen:
            if current == goal:
                return True
            seen.add(current)
            current = by_id[current].get("supersedes")
    return False


def validate_corpus_package(package: str | Path) -> list[str]:
    """Every M-series violation in `package`; an empty list means valid."""
    numbered, errors = read_manifest(package)
    return errors or validate_records(package, numbered)


def validate_records(package: str | Path, numbered: ManifestRecords) -> list[str]:
    """Every M-series violation of already-read `numbered` against `package`.

    Does not read the manifest and does not modify `numbered`.
    """
    package = Path(package)
    errors: list[str] = []
    by_id: dict[str, dict[str, Any]] = {}
    paths: dict[Path, Any] = {}
    topics: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for line, record in numbered:
        label = f"line {line}"
        missing, forbidden = _FIELDS - record.keys(), _FORBIDDEN & record.keys()
        if missing:
            errors.append(f"{label}: missing fields: {', '.join(sorted(missing))}")
        if forbidden:
            errors.append(f"{label}: forbidden fields: {', '.join(sorted(forbidden))}")
        doc, topic = record.get("document_id"), record.get("topic_slug")
        if not isinstance(doc, str) or not _KEBAB.fullmatch(doc):
            errors.append(f"{label}: invalid document_id")
        elif doc in by_id:
            errors.append(f"{label}: duplicate document_id: {doc}")
        else:
            by_id[doc] = record
        if not isinstance(topic, str) or not _KEBAB.fullmatch(topic):
            errors.append(f"{label}: invalid topic_slug")
        elif isinstance(doc, str) and not doc.startswith(topic + "-"):
            errors.append(f"{label}: document_id lacks topic_slug prefix")
        else:
            topics[topic].append(record)
        if record.get("source_type") not in _TYPES:
            errors.append(f"{label}: invalid source_type")
        url = record.get("source_url")
        if not isinstance(url, str) or urlparse(url).scheme not in {"http", "https"}:
            errors.append(f"{label}: source_url must be HTTP(S)")
        name = record.get("source_attachment_name")
        if not isinstance(name, str) or not name:
            errors.append(f"{label}: invalid source_attachment_name")
        sha256, size = record.get("sha256"), record.get("size_bytes")
        if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
            errors.append(f"{label}: invalid sha256")
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            errors.append(f"{label}: invalid size_bytes")
        path = source_path(package, record.get("local_path"))
        if isinstance(path, str):
            errors.append(f"{label}: {path}")
            continue
        if path in paths:
            errors.append(f"{label}: local_path also used by {paths[path]}")
        else:
            paths[path] = doc
        if not path.is_file():
            errors.append(f"{label}: missing raw source: {record.get('local_path')}")
        elif isinstance(size, int) and isinstance(sha256, str):
            actual_size, actual_sha256 = _digest(path)
            if actual_size != size:
                errors.append(f"{label}: size mismatch: {record.get('local_path')}")
            if actual_sha256 != sha256:
                errors.append(f"{label}: SHA-256 mismatch: {record.get('local_path')}")
    for doc, record in by_id.items():
        previous = record.get("supersedes")
        if previous == doc:
            errors.append(f"{doc}: cannot supersede itself")
        elif previous is not None and previous not in by_id:
            errors.append(f"{doc}: unresolved supersedes: {previous}")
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
                distinct = (
                    _differ(left, right, "target_academic_year")
                    or _differ(left, right, "published_at")
                    or _connected(left["document_id"], right["document_id"], by_id)
                )
                if not distinct:
                    errors.append(
                        f"topic {topic}: {left['document_id']} and {right['document_id']} "
                        "are not temporally distinguishable"
                    )
    raw = package / "raw"
    if raw.is_dir():
        # Recursive: `local_path` may point below raw/, so a raw source can too.
        for path in sorted(raw.rglob("*")):
            if path.is_file() and path.name != ".gitkeep" and path.resolve() not in paths:
                errors.append(f"unregistered raw source: raw/{path.relative_to(raw).as_posix()}")
    return errors


def _differ(left: dict[str, Any], right: dict[str, Any], field: str) -> bool:
    return (
        left.get(field) is not None
        and right.get(field) is not None
        and left[field] != right[field]
    )
