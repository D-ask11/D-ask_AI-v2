"""Runtime corpus validation agrees with the canonical validator.

`dask.composition_root.corpus_package` is a second implementation of the
M-series rules that `scripts/corpus_tools.py validate` applies: the service
cannot import frozen M1 tooling (`test_module_boundaries.py`). Two
implementations of one contract are only safe if they cannot disagree, so every
package below is judged by both — the canonical one run exactly as CI runs it,
as a separate `python scripts/corpus_tools.py validate --corpus …` process — and
the verdicts, and where the canonical tool reports them the error lists, must be
identical.

The canonical tool is only read and executed here, never imported or modified.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from dask.composition_root.corpus_package import validate_corpus_package
from tests_app import m1_baseline

CANONICAL = m1_baseline.ROOT / "scripts/corpus_tools.py"


def canonical(package: Path) -> tuple[bool, list[str] | None]:
    """(valid, errors) from the canonical CLI; errors is None when it crashed."""
    completed = subprocess.run(
        [sys.executable, str(CANONICAL), "validate", "--corpus", str(package)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = completed.stderr.splitlines()
    errors = [line.removeprefix("ERROR: ") for line in lines if line.startswith("ERROR: ")]
    crashed = completed.returncode != 0 and not errors
    return completed.returncode == 0, None if crashed else errors


def record(document_id: str, name: str, content: bytes, **overrides) -> dict:
    base = {
        "document_id": document_id,
        "topic_slug": document_id.rsplit("-", 1)[0],
        "title": f"{document_id} 제목",
        "source_type": "PDF",
        "source_url": f"https://example.test/{document_id}",
        "source_attachment_name": name,
        "published_at": "2026-01-01",
        "target_academic_year": 2026,
        "local_path": f"raw/{name}",
        "sha256": hashlib.sha256(content).hexdigest(),
        "size_bytes": len(content),
        "supersedes": None,
    }
    return {**base, **overrides}


A, B = b"first revision", b"second revision"


def base() -> tuple[list[dict], dict[str, bytes]]:
    """A valid package: a two-revision family linked by `supersedes`."""
    return (
        [
            record("notice-2026-a", "a.pdf", A),
            record(
                "notice-2026-b", "b.pdf", B,
                published_at="2026-03-01", supersedes="notice-2026-a",
            ),
        ],
        {"a.pdf": A, "b.pdf": B, ".gitkeep": b""},
    )


def mutate(**changes) -> Callable[[list[dict], dict[str, bytes]], None]:
    def apply(records: list[dict], files: dict[str, bytes]) -> None:
        records[1].update(changes)
    return apply


def drop(field: str) -> Callable[[list[dict], dict[str, bytes]], None]:
    def apply(records: list[dict], files: dict[str, bytes]) -> None:
        del records[1][field]
    return apply


def files(**changes: bytes | None) -> Callable[[list[dict], dict[str, bytes]], None]:
    def apply(records: list[dict], raw: dict[str, bytes]) -> None:
        for name, content in changes.items():
            name = name.replace("__", ".")
            if content is None:
                raw.pop(name, None)
            else:
                raw[name] = content
    return apply


CASES: dict[str, Callable[[list[dict], dict[str, bytes]], None]] = {
    "valid": lambda records, raw: None,
    "unregistered raw source": files(stray__pdf=b"stray"),
    "duplicate local_path": mutate(
        local_path="raw/a.pdf", sha256=hashlib.sha256(A).hexdigest(), size_bytes=len(A)
    ),
    "duplicate document_id": mutate(document_id="notice-2026-a"),
    "missing raw source": files(b__pdf=None),
    "size mismatch": files(b__pdf=B + b"!"),
    "sha256 mismatch": files(b__pdf=b"second revisioN"),
    "local_path escapes": mutate(local_path="raw/../../outside.pdf"),
    "local_path outside raw/": mutate(local_path="other/b.pdf"),
    "absolute local_path": mutate(local_path="/tmp/b.pdf"),
    "unresolved supersedes": mutate(supersedes="notice-2026-z"),
    "self supersedes": mutate(supersedes="notice-2026-b"),
    "temporally indistinguishable": mutate(published_at="2026-01-01", supersedes=None),
    "forbidden derived field": mutate(parse_status="OK"),
    "missing field": drop("published_at"),
    "invalid source_type": mutate(source_type="DOCX"),
    "TXT is in the manifest enum": mutate(source_type="TXT"),
    # source_attachment_name is null only for a post-body snapshot, which is a TXT (spec §4.1).
    "null attachment name on a TXT snapshot": mutate(source_type="TXT", source_attachment_name=None),
    "null attachment name on a PDF": mutate(source_attachment_name=None),
    "null attachment name on an HWP": mutate(source_type="HWP", source_attachment_name=None),
    "null attachment name on an HWPX": mutate(source_type="HWPX", source_attachment_name=None),
    "null attachment name on an HTML": mutate(source_type="HTML", source_attachment_name=None),
    "empty attachment name on a TXT": mutate(source_type="TXT", source_attachment_name=""),
    "non-string attachment name": mutate(source_attachment_name=5),
    "null source_url": mutate(source_url=None),
    "malformed sha256": mutate(sha256="ABC"),
    "boolean size_bytes": mutate(size_bytes=True),
    "non-kebab document_id": mutate(document_id="Notice_B"),
    "id without topic prefix": mutate(document_id="other-2026-b"),
    # M10 at depth: a nested local_path is valid, so a nested file is a raw
    # source and must be registered like any other; a directory itself is not.
    "nested unregistered raw source": files(**{"nested/stray.pdf": b"stray"}),
    "deeply nested unregistered raw source": files(**{"a/b/c/stray.pdf": b"stray"}),
    "nested registered local_path": lambda records, raw: (
        records[1].update(local_path="raw/nested/b.pdf"),
        raw.update({"nested/b.pdf": raw.pop("b.pdf")}),
    ),
    "empty nested directory": files(**{"nested/.gitkeep": b""}),
    # §8.3 co-published records: one post's body snapshot and attachments are not versions.
    "co-published body and attachment": mutate(
        published_at="2026-01-01", supersedes=None, source_url="https://example.test/notice-2026-a",
        source_type="TXT", source_attachment_name=None,
    ),
    "co-published attachments of one post": mutate(
        published_at="2026-01-01", supersedes=None, source_url="https://example.test/notice-2026-a",
    ),
    "one post, same attachment name twice is a version": mutate(
        published_at="2026-01-01", supersedes=None, source_url="https://example.test/notice-2026-a",
        source_attachment_name="a.pdf",
    ),
    "one post, two body snapshots are versions": lambda records, raw: [
        item.update(source_type="TXT", source_attachment_name=None, published_at="2026-01-01",
                    supersedes=None, source_url="https://example.test/notice-2026-a")
        for item in records
    ],
    "one post, body versions linked by supersedes": lambda records, raw: [
        item.update(source_type="TXT", source_attachment_name=None, published_at="2026-01-01",
                    source_url="https://example.test/notice-2026-a")
        for item in records
    ],
    "one post without a known date is not co-published": lambda records, raw: [
        item.update(published_at=None, supersedes=None, source_url="https://example.test/notice-2026-a")
        for item in records
    ],
    "same date and names, different posts": mutate(published_at="2026-01-01", supersedes=None,
                                                   source_attachment_name="a.pdf"),
}

# The canonical corpus invariant, stated independently of either validator:
# parity alone would pass if both were wrong in the same way (as they were for
# nested raw sources).
EXPECTED_VALID = {
    "valid", "nested registered local_path", "empty nested directory",
    "TXT is in the manifest enum", "null attachment name on a TXT snapshot",
    "co-published body and attachment", "co-published attachments of one post",
    "one post, body versions linked by supersedes",
}


def write(root: Path, records: list[dict], raw: dict[str, bytes], text: str | None = None) -> Path:
    (root / "raw").mkdir(parents=True)
    for name, content in raw.items():
        (root / "raw" / name).parent.mkdir(parents=True, exist_ok=True)
        (root / "raw" / name).write_bytes(content)
    body = text if text is not None else "".join(
        json.dumps(item, ensure_ascii=False) + "\n" for item in records
    )
    (root / "manifest.jsonl").write_text(body, encoding="utf-8")
    return root


@pytest.mark.parametrize("case", CASES, ids=list(CASES))
def test_the_runtime_validator_reaches_the_canonical_verdict(case: str, tmp_path: Path) -> None:
    records, raw = base()
    CASES[case](records, raw)
    package = write(tmp_path / "package", records, raw)

    expected_valid, expected_errors = canonical(package)
    errors = validate_corpus_package(package)

    assert (errors == []) is expected_valid
    assert expected_errors is not None
    assert errors == expected_errors
    assert expected_valid is (case in EXPECTED_VALID)


@pytest.mark.parametrize(
    "stray", ["nested/stray.pdf", "a/b/c/stray.pdf"], ids=["nested", "deep"]
)
def test_a_nested_stray_is_named_by_both(stray: str, tmp_path: Path) -> None:
    records, raw = base()
    raw[stray] = b"stray"
    package = write(tmp_path / "package", records, raw)
    expected = [f"unregistered raw source: raw/{stray}"]
    assert canonical(package) == (False, expected)
    assert validate_corpus_package(package) == expected


def test_a_supersedes_cycle_gets_the_same_verdict(tmp_path: Path) -> None:
    records, raw = base()
    records[0]["supersedes"] = "notice-2026-b"
    package = write(tmp_path / "package", records, raw)
    expected_valid, expected_errors = canonical(package)
    assert expected_valid is False
    assert validate_corpus_package(package) == expected_errors


@pytest.mark.parametrize(
    "text",
    ["", "{}\n\n{}\n", "not json\n", "[1]\n"],
    ids=["empty", "blank line", "invalid json", "non-object"],
)
def test_malformed_manifests_are_invalid_to_both(text: str, tmp_path: Path) -> None:
    # The canonical tool refuses these by raising rather than listing errors,
    # so only the verdict is compared.
    package = write(tmp_path / "package", [], {}, text=text)
    expected_valid, _ = canonical(package)
    assert expected_valid is False
    assert validate_corpus_package(package) != []


def test_the_pilot_corpus_is_valid_to_both() -> None:
    package = m1_baseline.CORPUS_DIR
    if not all(
        (package / r.local_path).is_file() for r in m1_baseline.load_manifest().values()
    ):
        pytest.skip("the pilot raw sources are not present")
    assert canonical(package) == (True, [])
    assert validate_corpus_package(package) == []
