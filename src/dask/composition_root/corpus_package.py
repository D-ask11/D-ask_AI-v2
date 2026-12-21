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

Active selection (`select_active`) is **not** an M-series rule and is not part of
`validate_records`: the M-series contract, and its agreement with the canonical
validator, are unchanged. It is a serving policy that *consumes* the validated
`supersedes` relation (corpus-manifest-spec §6.1, ADR-009) and refuses, rather
than guesses, any shape the M-series accepts but that names no single latest
document.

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
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from types import MappingProxyType
from typing import Any
from urllib.parse import urlparse

__all__ = [
    "MANIFEST_NAME",
    "ActiveSelection",
    "ActiveSelectionError",
    "ManifestRecords",
    "read_manifest",
    "select_active",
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
_TYPES = frozenset({"PDF", "HTML", "HWP", "HWPX", "TXT"})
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
        if name is None:  # only a page-body snapshot (a TXT: post or static page) has no attachment as its source (spec §4.1)
            if record.get("source_type") != "TXT":
                errors.append(
                    f"{label}: source_attachment_name may be null only for a TXT page-body snapshot (post or static page)"
                )
        elif not isinstance(name, str) or not name:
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
                    or _co_published(left, right)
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


def _co_published(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """Spec §8.3 co-published pair: the body snapshot and attachments of one official post.

    Same `source_url`, different `source_attachment_name` (null, the body, is a value of its own)
    and the same known `published_at`. Two records of one source (two body snapshots, or one
    attachment name twice) are versions, not co-published, and keep the temporal rule.
    """
    url = left.get("source_url")
    return (
        isinstance(url, str)
        and url == right.get("source_url")
        and left.get("source_attachment_name") != right.get("source_attachment_name")
        and left.get("published_at") is not None
        and left.get("published_at") == right.get("published_at")
    )


def _differ(left: dict[str, Any], right: dict[str, Any], field: str) -> bool:
    return (
        left.get(field) is not None
        and right.get(field) is not None
        and left[field] != right[field]
    )


# ------------------------------------------------------------ active selection


class ActiveSelectionError(ValueError):
    """The records are M-series valid but do not identify one active document set.

    `errors` lists every refusal, each naming the document ids and the relation
    involved, in an order that does not depend on manifest order.
    """

    def __init__(self, errors: list[str]) -> None:
        self.errors = tuple(errors)
        super().__init__(
            f"corpus active selection is refused ({len(errors)} error(s)): " + "; ".join(errors)
        )


@dataclass(frozen=True, slots=True)
class ActiveSelection:
    """Which documents of a package a serving index holds.

    `active_ids` is in manifest order (so the load order is the manifest's), but
    which ids it holds does not depend on that order. `superseded_by` maps every
    superseded document to the one document that directly supersedes it.
    """

    active_ids: tuple[str, ...]
    superseded_by: Mapping[str, str]


_ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _iso_date(value: Any) -> date | None:
    """`value` as a calendar date iff it is exactly `YYYY-MM-DD` and a real day."""
    if not isinstance(value, str) or not _ISO_DATE.fullmatch(value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def select_active(numbered: ManifestRecords) -> ActiveSelection:
    """The documents no other document supersedes, or `ActiveSelectionError`.

        superseded(d) = exists record x with x.supersedes == d     (spec §6.1)
        active        = every document that is not superseded

    Only the direct relation decides what is superseded; a chain A <- B <- C
    leaves C active because A and B each have a direct successor. A document
    without any relation is active.

    Expects records `validate_records` accepted. It does not re-judge M5/M6/M7;
    it refuses what those rules allow and what a serving index must not guess:

      - a `published_at` that is not a real `YYYY-MM-DD` date, on **any** record,
        related or not (the M-series does not check the format, and the policy
        compares dates)
      - two documents both supersede one document (two heads: which is latest?)
      - a document supersedes one of another `topic_slug` (a lineage is one
        topic; a stray edge would silently drop an unrelated document)
      - dates that run backwards along a lineage: for every document with a known
        date, the nearest ancestor with a known date must not be later. A `null`
        date is skipped for the comparison and bridged, so `A(05-01) <- B(null)
        <- C(01-01)` is refused although no single edge shows two known dates.
        Equal dates are allowed.
    """
    by_id: dict[str, dict[str, Any]] = {}
    for _, record in numbered:
        by_id.setdefault(record["document_id"], record)
    errors: list[str] = []

    dates: dict[str, date] = {}
    for doc, record in by_id.items():
        published = record.get("published_at")
        if published is None:
            continue
        parsed = _iso_date(published)
        if parsed is None:
            errors.append(f"{doc}: published_at {published!r} is not a valid YYYY-MM-DD date")
        else:
            dates[doc] = parsed

    successors: dict[str, list[str]] = defaultdict(list)
    for doc, record in by_id.items():
        target = record.get("supersedes")
        if target is None:
            continue
        if target == doc or target not in by_id:
            # `validate_records` rejects both (M5); refuse rather than select on
            # records that never passed it.
            errors.append(f"{doc}: supersedes {target}, which is not another package document")
            continue
        successors[target].append(doc)
        if record.get("topic_slug") != by_id[target].get("topic_slug"):
            errors.append(
                f"{doc} supersedes {target} across topics "
                f"({record.get('topic_slug')!r} -> {by_id[target].get('topic_slug')!r})"
            )

    for doc in dates:
        # Walk up the lineage to the nearest ancestor whose date is known.
        via: list[str] = []
        seen = {doc}
        ancestor = by_id[doc].get("supersedes")
        while ancestor in by_id and ancestor not in seen and ancestor not in dates:
            seen.add(ancestor)
            via.append(ancestor)
            ancestor = by_id[ancestor].get("supersedes")
        if ancestor not in dates or ancestor in seen:
            continue  # no dated ancestor (or a cycle, which M6 rejects): nothing to compare
        if dates[doc] < dates[ancestor]:
            path = f" (through {' -> '.join(via)})" if via else ""
            errors.append(
                f"{doc} supersedes {ancestor}{path}, but published_at "
                f"{by_id[doc]['published_at']} is earlier than {ancestor}'s "
                f"{by_id[ancestor]['published_at']}"
            )

    for target, docs in successors.items():
        if len(docs) > 1:
            errors.append(
                f"{target} is superseded by more than one document "
                f"({', '.join(sorted(docs))}); the latest is ambiguous"
            )
    if errors:
        raise ActiveSelectionError(sorted(errors))
    superseded_by = {target: docs[0] for target, docs in successors.items()}
    active = tuple(doc for doc in by_id if doc not in superseded_by)
    if not active:
        raise ActiveSelectionError(["no document is left active"])
    return ActiveSelection(active_ids=active, superseded_by=MappingProxyType(superseded_by))
