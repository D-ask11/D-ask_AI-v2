"""`scripts/serving_policy_declare.py`: D (`serving-policy.json`) generated from F.

The tool builds D from F's bytes and lets `resolve_serving_policy` judge the
result. These tests pin what the tool adds on top of the resolver: the exact
declaration, determinism, never overwriting by accident, an all-or-nothing write,
and that its verdict is the resolver's. Packages and builders come from
`test_serving_policy_loading.py`.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from dask.composition_root.bootstrap import load_corpus
from dask.composition_root.corpus_package import read_manifest
from dask.composition_root.serving_policy import (
    DECLARATION_NAME,
    EXCLUSIONS_NAME,
    PolicyOutcome,
    _line_count,
    resolve_serving_policy,
)
from tests_app import m1_baseline
from tests_app.test_serving_policy_loading import A, B, C, HOLD, jl, package, sha

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "serving_policy_declare.py"
SPEC = importlib.util.spec_from_file_location("dask_serving_policy_declare", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
tool = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = tool
SPEC.loader.exec_module(tool)

STALE = "STALE_ACADEMIC_YEAR"
needs_permissions = pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")


def entry(document_id: str, reason: str = HOLD, **extra) -> dict:
    return {"document_id": document_id, "reason_code": reason, **extra}


def make(tmp_path: Path, *entries: dict, raw: bytes | None = None) -> Path:
    """A valid package with F; returns the package directory (no D yet)."""
    package(tmp_path)
    (tmp_path / EXCLUSIONS_NAME).write_bytes(raw if raw is not None else jl(*entries))
    return tmp_path


def run(root: Path, *flags: str) -> tuple[int, str, str]:
    import io

    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = tool.main([str(root), *flags])
    return code, out.getvalue(), err.getvalue()


def snapshot(root: Path) -> dict[str, tuple[bytes, int]]:
    """Every file under `root` with its bytes and mtime, symlinks left as links."""
    return {
        str(path.relative_to(root)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def verdict(root: Path, **settings):
    records, _ = read_manifest(root)
    return resolve_serving_policy(root, records, required=True, pin=None, **settings)


def leftovers(root: Path) -> list[str]:
    """Names this tool makes and must not leave behind: temp, backup and rollback files."""
    return sorted(
        p.name
        for p in root.iterdir()
        if p.name.endswith(".tmp") or ".bak-" in p.name or ".rollback-" in p.name
    )


def expected_declaration(f_bytes: bytes) -> bytes:
    """D for F from the test's own oracle: hashlib and the resolver's own line counter."""
    return (EXPECTED % (sha(f_bytes), _line_count(f_bytes))).encode()


def inode(path: Path) -> tuple[int, int]:
    info = path.lstat()
    return info.st_dev, info.st_ino


def wrap(monkeypatch, name: str, *, before=None, after=None) -> None:
    """Run `before`/`after` (with the call's arguments) around the tool's own `name`."""
    real = getattr(tool, name)

    def wrapper(*args, **kwargs):
        if before:
            before(*args, **kwargs)
        result = real(*args, **kwargs)
        if after:
            after(*args, **kwargs)
        return result

    monkeypatch.setattr(tool, name, wrapper)


def replace_file(path: Path, data: bytes) -> None:
    """Another process replacing `path` by a new file (new inode), as an editor or rsync does."""
    other = path.with_name(path.name + ".other")
    other.write_bytes(data)
    os.replace(other, path)


EXPECTED = (
    "{\n"
    '  "schema": 1,\n'
    '  "index_exclusions": {\n'
    '    "file": "index-exclusions.jsonl",\n'
    '    "sha256": "%s",\n'
    '    "entries": %d\n'
    "  }\n"
    "}\n"
)


# ------------------------------------------------------------------- normal generation


def test_a_valid_policy_gets_exactly_the_declaration_of_the_adr(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C), entry(A, STALE, note="old year"))
    f_before = (root / EXCLUSIONS_NAME).read_bytes()

    code, out, err = run(root)

    assert (code, err) == (0, "")
    d_bytes = (root / DECLARATION_NAME).read_bytes()
    assert d_bytes.decode() == EXPECTED % (sha(f_before), 2)
    assert json.loads(d_bytes) == {
        "schema": 1,
        "index_exclusions": {"file": EXCLUSIONS_NAME, "sha256": sha(f_before), "entries": 2},
    }
    assert f"declaration_sha256={sha(d_bytes)}" in out and f"exclusions_sha256={sha(f_before)}" in out
    assert leftovers(root) == []
    assert (root / DECLARATION_NAME).stat().st_mode & 0o777 == 0o644


def test_the_generated_declaration_is_accepted_by_the_service_loader(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    d_sha = sha((root / DECLARATION_NAME).read_bytes())
    for pin in (None, d_sha):
        loaded = load_corpus(
            root / "manifest.jsonl", active_only=False, exclusions_required=True, serving_policy_sha256=pin
        )
        assert loaded.serving_policy.outcome is PolicyOutcome.APPLY
        assert [d.document_id for d in loaded.served] == [A, B]
        assert [e.document_id for e in loaded.policy_excluded] == [C]
        assert loaded.serving_policy.pinned is (pin is not None)


@pytest.mark.parametrize(
    "f_bytes",
    [
        jl(entry(C)),
        jl(entry(C))[:-1],  # no final newline
        jl(entry(C), entry(A, STALE, note="日本語와 한글 note")),  # non-ASCII is hashed as stored
        b"\xef\xbb\xbf" + jl(entry(C)),  # a BOM is not stripped: the resolver refuses it, so does the tool
    ],
)
def test_the_hash_and_count_are_over_the_stored_bytes(tmp_path: Path, f_bytes: bytes) -> None:
    root = make(tmp_path, raw=f_bytes)
    code, _, _ = run(root)
    if code == 0:
        d = json.loads((root / DECLARATION_NAME).read_bytes())["index_exclusions"]
        assert d["sha256"] == sha(f_bytes) and d["entries"] == _line_count(f_bytes)
    else:
        assert not (root / DECLARATION_NAME).exists()
        assert f_bytes.startswith(b"\xef\xbb\xbf")


@pytest.mark.parametrize(
    "data",
    [b"", b"\n", b"a", b"a\n", b"a\nb", b"a\nb\n", b"a\n\nb\n", b"\n\n", b"a\r\nb\r\n", "a b\n".encode()],
)
def test_the_tool_takes_hash_and_count_from_the_resolver(tmp_path: Path, data: bytes) -> None:
    records, _ = read_manifest(package(tmp_path))
    assert tool.measure(data, records) == (sha(data), _line_count(data))


# ------------------------------------------------------------- F the resolver refuses


def f_cases() -> dict[str, tuple[bytes, str]]:
    good = json.dumps(entry(C))
    return {
        "bad-jsonl": (b"{not json}\n", "X2"),
        "not-an-object": (b"[1, 2]\n", "X2"),
        "blank-line": (good.encode() + b"\n\n", "X2"),
        "duplicate-document-id": (jl(entry(C), entry(C)), "X6"),
        "unknown-document-id": (jl(entry("nope-x")), "X5"),
        "invalid-reason-code": (jl(entry(C, "LOOKS_OLD")), "X4"),
        "duplicate-json-key": (
            b'{"document_id": "notice-c", "reason_code": "POLICY_HOLD", "reason_code": "STALE_ACADEMIC_YEAR"}\n',
            "X3",
        ),
        "unknown-key": (jl({**entry(C), "why": "x"}), "X3"),
        "missing-key": (jl({"document_id": C}), "X3"),
        "empty-file": (b"", "D4"),
        "only-blank-lines": (b"\n\n", "X2"),
        "not-utf8": (b"\xff\xfe\n", "X1"),
        "nan": (b'{"document_id": "notice-c", "reason_code": "POLICY_HOLD", "note": NaN}\n', "X2"),
    }


@pytest.mark.parametrize("case", list(f_cases()))
def test_a_policy_file_the_resolver_refuses_writes_no_declaration(tmp_path: Path, case: str) -> None:
    f_bytes, rule = f_cases()[case]
    root = make(tmp_path, raw=f_bytes)
    before = snapshot(root)

    code, out, err = run(root)

    assert code == 1 and out == ""
    assert rule in err and "nothing was written" in err
    assert not (root / DECLARATION_NAME).exists() and leftovers(root) == []
    assert snapshot(root) == before


def test_an_empty_policy_file_is_explained(tmp_path: Path) -> None:
    root = make(tmp_path, raw=b"")
    code, _, err = run(root)
    assert code == 1 and "BAD_ENTRIES" in err and "is empty" in err and "X7" in err
    assert not (root / DECLARATION_NAME).exists()


def test_every_violation_is_listed_not_only_the_first(tmp_path: Path) -> None:
    root = make(tmp_path, entry("nope-x"), entry(C, "LOOKS_OLD"), entry(C, HOLD))
    code, _, err = run(root)
    assert code == 1
    for rule in ("X4", "X5", "X6"):
        assert rule in err


def test_a_missing_policy_file_is_a_refusal(tmp_path: Path) -> None:
    package(tmp_path)
    code, _, err = run(tmp_path)
    assert code == 1 and EXCLUSIONS_NAME in err and not (tmp_path / DECLARATION_NAME).exists()


def test_a_policy_that_excludes_every_document_is_declared_but_the_loader_still_refuses_it(tmp_path: Path) -> None:
    root = make(tmp_path, entry(A), entry(B), entry(C))  # X8 is judged by the loader, not by D
    code, _, _ = run(root)
    # D is valid for this F (X8 needs the active selection, which D does not carry) ...
    assert code == 0
    # ... and the service still refuses to serve nothing:
    with pytest.raises(ValueError, match="X8"):
        load_corpus(root / "manifest.jsonl", active_only=False, exclusions_required=True)


# --------------------------------------------------- the package and F as files


def test_an_invalid_package_is_refused_before_anything_is_written(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / "raw" / f"{C}.pdf").write_bytes(b"tampered")
    code, _, err = run(root)
    assert code == 1 and "corpus package is invalid" in err
    assert not (root / DECLARATION_NAME).exists()


def test_a_package_without_a_manifest_is_refused(tmp_path: Path) -> None:
    (tmp_path / EXCLUSIONS_NAME).write_bytes(jl(entry(C)))
    code, _, err = run(tmp_path)
    assert code == 1 and "manifest" in err and not (tmp_path / DECLARATION_NAME).exists()


def test_a_path_that_is_not_a_directory_is_refused(tmp_path: Path) -> None:
    code, _, err = run(tmp_path / "missing")
    assert code == 4 and "not a directory" in err
    link = tmp_path / "link"
    link.symlink_to(make(tmp_path / "real", entry(C)))
    assert run(link)[0] == 4


def test_a_policy_file_that_is_a_symlink_out_of_the_package_is_refused(tmp_path: Path) -> None:
    outside = tmp_path / "outside.jsonl"
    outside.write_bytes(jl(entry(C)))
    root = tmp_path / "pkg"
    package(root)
    (root / EXCLUSIONS_NAME).symlink_to(outside)
    code, _, err = run(root)
    assert code == 1 and "outside the package" in err and not (root / DECLARATION_NAME).exists()


def test_a_dangling_or_directory_policy_file_is_refused(tmp_path: Path) -> None:
    root = tmp_path / "pkg"
    package(root)
    (root / EXCLUSIONS_NAME).symlink_to(root / "gone.jsonl")
    assert run(root)[0] == 1
    (root / EXCLUSIONS_NAME).unlink()
    (root / EXCLUSIONS_NAME).mkdir()
    assert run(root)[0] == 1 and not (root / DECLARATION_NAME).exists()


def test_a_policy_file_that_is_a_symlink_inside_the_package_gets_the_resolvers_verdict(
    tmp_path: Path,
) -> None:
    root = tmp_path / "pkg"
    package(root)
    (root / "real.jsonl").write_bytes(jl(entry(C)))
    (root / EXCLUSIONS_NAME).symlink_to(root / "real.jsonl")
    code, _, _ = run(root)
    assert code == 0 and verdict(root).outcome is PolicyOutcome.APPLY


@needs_permissions
def test_an_unreadable_policy_file_is_an_io_failure(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / EXCLUSIONS_NAME).chmod(0)
    try:
        code, _, err = run(root)
    finally:
        (root / EXCLUSIONS_NAME).chmod(0o644)
    assert code == 4 and "cannot be read" in err and not (root / DECLARATION_NAME).exists()


@needs_permissions
def test_a_package_that_cannot_be_written_is_refused_up_front(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    root.chmod(0o555)
    try:
        code, _, err = run(root)
    finally:
        root.chmod(0o755)
    assert code == 4 and "not writable" in err and not (root / DECLARATION_NAME).exists()


# ------------------------------------------------------- the inputs are only read


def test_nothing_but_the_declaration_is_touched(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C), entry(A, STALE))
    before = snapshot(root)
    assert run(root)[0] == 0
    after = snapshot(root)
    assert after.pop(DECLARATION_NAME)
    assert after == before  # F, manifest, raw/ and corpus-scope.yaml: same bytes, same mtime


def test_f_is_not_sorted_or_normalised(tmp_path: Path) -> None:
    unsorted = jl(entry(C), entry(A, STALE), entry(B, HOLD, note="z"))
    root = make(tmp_path, raw=unsorted)
    assert run(root)[0] == 0
    assert (root / EXCLUSIONS_NAME).read_bytes() == unsorted


# ----------------------------------------------------------------- determinism


def test_the_same_policy_gives_the_same_bytes_every_time(tmp_path: Path) -> None:
    f_bytes = jl(entry(C), entry(A, STALE, note="x"))
    produced = []
    for name in ("one", "two"):
        root = make(tmp_path / name, raw=f_bytes)
        assert run(root)[0] == 0
        produced.append((root / DECLARATION_NAME).read_bytes())
    assert produced[0] == produced[1]
    again = tmp_path / "one"
    assert run(again, "--overwrite")[0] == 0
    assert (again / DECLARATION_NAME).read_bytes() == produced[0]


def test_the_declaration_depends_on_nothing_but_f(tmp_path: Path) -> None:
    f_bytes = jl(entry(C))
    root = make(tmp_path / "a", raw=f_bytes)
    assert run(root)[0] == 0
    assert (root / DECLARATION_NAME).read_bytes() == expected_declaration(f_bytes)


def test_a_different_policy_gives_a_different_declaration(tmp_path: Path) -> None:
    first = expected_declaration(jl(entry(C)))
    assert expected_declaration(jl(entry(C, STALE))) != first
    assert expected_declaration(jl(entry(C)) + jl(entry(A))) != first


# ------------------------------------------------------------ the existing D is protected


def test_an_existing_declaration_is_not_replaced(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / DECLARATION_NAME).write_bytes(b"hand written, keep me")
    before = snapshot(root)

    code, out, err = run(root)

    assert code == 3 and out == "" and "already exists" in err and "--overwrite" in err
    assert snapshot(root) == before and leftovers(root) == []


def test_an_identical_existing_declaration_is_not_rewritten_either(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    before = snapshot(root)
    assert run(root)[0] == 3
    assert snapshot(root) == before  # not even its mtime changed


def test_overwrite_replaces_it_and_says_so(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / DECLARATION_NAME).write_bytes(b"stale")
    code, out, _ = run(root, "--overwrite")
    assert code == 0 and "(replaced)" in out
    assert (root / DECLARATION_NAME).read_bytes() == expected_declaration((root / EXCLUSIONS_NAME).read_bytes())


def test_overwrite_is_not_a_way_to_publish_an_invalid_policy(tmp_path: Path) -> None:
    root = make(tmp_path, entry("nope-x"))
    (root / DECLARATION_NAME).write_bytes(b"previous")
    code, _, err = run(root, "--overwrite")
    assert code == 1 and "X5" in err
    assert (root / DECLARATION_NAME).read_bytes() == b"previous"


@pytest.mark.parametrize("overwrite", [False, True])
def test_a_declaration_that_is_a_symlink_is_never_replaced(tmp_path: Path, overwrite: bool) -> None:
    root = make(tmp_path / "pkg", entry(C))
    target = tmp_path / "elsewhere.json"
    target.write_bytes(b"not yours")
    (root / DECLARATION_NAME).symlink_to(target)
    code, _, err = run(root, *(["--overwrite"] if overwrite else []))
    assert code == 3 and (root / DECLARATION_NAME).is_symlink()
    assert target.read_bytes() == b"not yours"
    assert "not a regular file" in err or "already exists" in err


def test_a_declaration_that_is_a_directory_is_never_replaced(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / DECLARATION_NAME).mkdir()
    assert run(root, "--overwrite")[0] == 3 and (root / DECLARATION_NAME).is_dir()


# ------------------------------------------------- fault injection: nothing is published


def old_declaration(tmp_path: Path) -> Path:
    """A package whose D describes an older F; F has since changed, so D is to be replaced."""
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    (root / EXCLUSIONS_NAME).write_bytes(jl(entry(C), entry(A, STALE)))
    return root


def boom(errno_: int = 5):
    def raiser(*_a, **_k):
        raise OSError(errno_, os.strerror(errno_))

    return raiser


@pytest.mark.parametrize("failing", ["fsync", "chmod"])
def test_a_failed_first_write_leaves_no_file_at_all(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    root = make(tmp_path, entry(C))
    before = snapshot(root)
    monkeypatch.setattr(tool.os, failing, boom(28))
    code, _, err = run(root)
    assert code == 4 and "could not be written" in err and "nothing was published" in err
    assert not (root / DECLARATION_NAME).exists() and leftovers(root) == []
    assert snapshot(root) == before


def test_a_failed_exclusive_publish_creates_nothing(tmp_path: Path, monkeypatch) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool.os, "link", boom(1))
    code, _, err = run(root)
    assert code == 4 and "could not be published" in err and "none was created" in err
    assert not (root / DECLARATION_NAME).exists() and leftovers(root) == []


@pytest.mark.parametrize("failing", ["fsync", "replace", "chmod"])
def test_a_failed_overwrite_leaves_the_previous_declaration_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    before, where = destination.read_bytes(), inode(destination)
    monkeypatch.setattr(tool.os, failing, boom())
    code, _, _ = run(root, "--overwrite")
    assert code == 4
    assert destination.read_bytes() == before and inode(destination) == where
    assert leftovers(root) == []


def test_without_a_backup_the_existing_declaration_is_not_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    before, where = destination.read_bytes(), inode(destination)
    monkeypatch.setattr(tool.os, "link", boom(1))  # e.g. no hard links on this file system
    code, _, err = run(root, "--overwrite")
    assert code == 4 and "no backup" in err and "was not replaced" in err
    assert destination.read_bytes() == before and inode(destination) == where
    assert leftovers(root) == []


def test_a_scratch_directory_that_cannot_be_made_is_an_io_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool.tempfile, "TemporaryDirectory", boom(28))
    code, _, err = run(root)
    assert code == 4 and "scratch" in err and not (root / DECLARATION_NAME).exists()


# ----------------------------------------- fault injection: another process changes a file


@pytest.mark.parametrize("who", ["replaced", "edited-in-place", "same-bytes-new-inode"])
def test_overwrite_stops_when_the_declaration_changes_before_the_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, who: str
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    original = destination.read_bytes()

    def change(*_a, **_k):
        if who == "edited-in-place":
            destination.write_bytes(original + b" ")
        else:
            replace_file(destination, original if who == "same-bytes-new-inode" else b"theirs")

    wrap(monkeypatch, "_make_backup", before=change)
    code, _, err = run(root, "--overwrite")

    assert code == 7 and "changed after it was read" in err
    assert destination.read_bytes() != expected_declaration((root / EXCLUSIONS_NAME).read_bytes())
    assert leftovers(root) == []  # our backup link is gone, and so is the temp file


@pytest.mark.parametrize("who", ["replaced", "edited-in-place", "same-bytes-new-inode"])
def test_overwrite_stops_when_the_declaration_changes_before_publishing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, who: str
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    original = destination.read_bytes()
    changed = {"edited-in-place": original + b" ", "replaced": b"theirs"}.get(who, original)

    def change(*_a, **_k):
        if who == "edited-in-place":
            destination.write_bytes(changed)
        else:
            replace_file(destination, changed)

    wrap(monkeypatch, "_write_temp", after=change)
    code, _, err = run(root, "--overwrite")

    assert code == 7 and "before publishing" in err and "nothing was published" in err
    assert destination.read_bytes() == changed  # their file is what is there
    assert leftovers(root) == []


def test_overwrite_stops_when_a_declaration_appears_before_a_first_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    wrap(monkeypatch, "_write_temp", after=lambda *_: (root / DECLARATION_NAME).write_bytes(b"theirs"))
    code, _, _ = run(root)
    assert code == 7 and (root / DECLARATION_NAME).read_bytes() == b"theirs" and leftovers(root) == []


@pytest.mark.parametrize("overwrite", [False, True])
def test_the_policy_file_changing_before_publishing_stops_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overwrite: bool
) -> None:
    root = old_declaration(tmp_path) if overwrite else make(tmp_path, entry(C))
    destination = root / DECLARATION_NAME
    before = destination.read_bytes() if overwrite else None
    wrap(monkeypatch, "_write_temp", after=lambda *_: (root / EXCLUSIONS_NAME).write_bytes(jl(entry(B))))
    code, _, err = run(root, *(["--overwrite"] if overwrite else []))
    assert code == 7 and "nothing was published" in err
    assert (destination.read_bytes() if overwrite else None) == before
    assert destination.exists() is overwrite and leftovers(root) == []


def test_a_declaration_that_appears_during_the_write_is_not_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    real_link = os.link

    def racing_link(src, dst, *a, **k):
        Path(dst).write_bytes(b"someone else was faster")
        return real_link(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "link", racing_link)
    code, _, err = run(root)
    assert code == 3 and "appeared while writing" in err
    assert (root / DECLARATION_NAME).read_bytes() == b"someone else was faster"
    assert leftovers(root) == []


def after_real_judge(monkeypatch: pytest.MonkeyPatch, root: Path, action) -> None:
    """Run `action` right after the resolver judged the real package (not the scratch copy)."""
    real = tool.judge

    def judge(package, records):
        result = real(package, records)
        if Path(package) == root:
            action()
        return result

    monkeypatch.setattr(tool, "judge", judge)


@pytest.mark.parametrize("overwrite", [False, True])
def test_a_declaration_replaced_right_after_the_final_verdict_is_left_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overwrite: bool
) -> None:
    root = old_declaration(tmp_path) if overwrite else make(tmp_path, entry(C))
    destination = root / DECLARATION_NAME
    original = destination.read_bytes() if overwrite else None
    after_real_judge(monkeypatch, root, lambda: replace_file(destination, b"theirs"))

    code, out, err = run(root, *(["--overwrite"] if overwrite else []))

    assert code == 7 and out == "" and "left as found" in err
    assert "not the file this run wrote" in err
    assert destination.read_bytes() == b"theirs"
    backups = [p for p in root.iterdir() if ".bak-" in p.name]
    if overwrite:  # the original is kept, and the message says where
        assert [p.read_bytes() for p in backups] == [original] and str(backups[0]) in err
    else:
        assert backups == []


def test_the_policy_file_changed_right_after_the_final_verdict_is_reported_not_hidden(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    changed = jl(entry(C), entry(A, STALE))
    after_real_judge(monkeypatch, root, lambda: (root / EXCLUSIONS_NAME).write_bytes(changed))

    code, out, err = run(root)

    assert code == 7 and out == "" and EXCLUSIONS_NAME in err and "left as found" in err
    assert (root / EXCLUSIONS_NAME).read_bytes() == changed
    assert verdict(root).refused  # the package really is inconsistent now: the report was true


def test_the_declaration_changed_just_before_the_final_verdict_is_not_verified_as_ours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    destination = root / DECLARATION_NAME
    # A valid declaration written otherwise: the resolver would say APPLY for it.
    theirs = json.dumps(json.loads(expected_declaration((root / EXCLUSIONS_NAME).read_bytes()))).encode()
    wrap(monkeypatch, "_sync_directory", after=lambda *_: replace_file(destination, theirs))
    code, out, err = run(root)
    assert code == 7 and out == "" and "before the final verification" in err
    assert destination.read_bytes() == theirs and verdict(root).outcome is PolicyOutcome.APPLY


# --------------------------------------------- fault injection: taken back, and not taken back


def make_final_verdict_fail(monkeypatch: pytest.MonkeyPatch, root: Path) -> None:
    """After publishing, F changes, so the resolver refuses D (P7) and the run must take it back."""
    wrap(
        monkeypatch,
        "_publish",
        after=lambda *_a, **_k: (root / EXCLUSIONS_NAME).write_bytes(jl(entry(B))),
    )


def test_a_created_declaration_that_does_not_verify_is_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    make_final_verdict_fail(monkeypatch, root)
    code, out, err = run(root)
    assert code == 5 and out == "" and "P7" in err and "taken back" in err
    assert "declaration it created was removed" in err
    assert not (root / DECLARATION_NAME).exists() and leftovers(root) == []
    assert (root / EXCLUSIONS_NAME).read_bytes() == jl(entry(B))  # F is theirs: not touched


def test_a_replaced_declaration_that_does_not_verify_is_the_original_file_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    destination.chmod(0o640)
    os.utime(destination, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    extra_name = root / "elsewhere-link"
    os.link(destination, extra_name)  # a second name for the same inode
    xattr = False
    if hasattr(os, "setxattr"):
        try:
            os.setxattr(destination, "user.dask-test", b"kept")
            xattr = True
        except OSError:
            pass  # this file system has no user xattrs: the rest is still checked
    before = (destination.read_bytes(), inode(destination), destination.stat().st_mtime_ns)
    make_final_verdict_fail(monkeypatch, root)

    code, _, err = run(root, "--overwrite")

    assert code == 5 and "same inode" in err
    after = destination.stat()
    assert (destination.read_bytes(), inode(destination), after.st_mtime_ns) == before
    assert after.st_mode & 0o777 == 0o640 and after.st_uid == os.getuid()
    assert after.st_nlink == 2 and inode(extra_name) == inode(destination)
    if xattr:
        assert os.getxattr(destination, "user.dask-test") == b"kept"
    assert leftovers(root) == []


def test_a_successful_overwrite_is_a_new_file_and_the_backup_is_gone(tmp_path: Path) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    destination.chmod(0o600)
    before = inode(destination)
    assert run(root, "--overwrite")[0] == 0
    # Documented: the replacement is a new file with the tool's own mode; nothing is carried over.
    assert inode(destination) != before and destination.stat().st_mode & 0o777 == 0o644
    assert leftovers(root) == []


def test_a_rollback_never_removes_a_file_another_process_wrote_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The ownership was true when the verdict came; the file is replaced just before the
    # rollback moves it. Their file must come back under D, untouched.
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    original = destination.read_bytes()
    make_final_verdict_fail(monkeypatch, root)
    real_rename = os.rename

    def racing_rename(src, dst, *a, **k):
        if Path(src) == destination and ".rollback-" in str(dst):
            replace_file(destination, b"theirs")
        return real_rename(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "rename", racing_rename)
    code, out, err = run(root, "--overwrite")

    assert code == 7 and out == "" and "left as found" in err
    assert destination.read_bytes() == b"theirs"
    assert not [p for p in root.iterdir() if ".rollback-" in p.name]
    backups = [p for p in root.iterdir() if ".bak-" in p.name]
    assert [p.read_bytes() for p in backups] == [original]  # the original is kept, not lost
    assert str(backups[0]) in err


def test_a_third_file_at_the_declaration_while_theirs_is_put_back_destroys_neither(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    make_final_verdict_fail(monkeypatch, root)
    real_rename = os.rename

    def two_writers(src, dst, *a, **k):
        if Path(src) == destination and ".rollback-" in str(dst):
            replace_file(destination, b"theirs")  # the file the rollback will find
            real_rename(src, dst, *a, **k)
            destination.write_bytes(b"a third writer")  # and one that arrives before it is put back
            return None
        return real_rename(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "rename", two_writers)
    code, _, err = run(root, "--overwrite")

    assert code == 7 and destination.read_bytes() == b"a third writer"
    aside = [p for p in root.iterdir() if ".rollback-" in p.name]
    assert [p.read_bytes() for p in aside] == [b"theirs"] and str(aside[0]) in err


def test_a_file_that_appears_while_the_original_is_restored_is_not_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    original = destination.read_bytes()
    make_final_verdict_fail(monkeypatch, root)
    real_link = os.link

    def racing_link(src, dst, *a, **k):
        if Path(dst) == destination and ".bak-" in str(src):
            Path(dst).write_bytes(b"theirs")
        return real_link(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "link", racing_link)
    code, _, err = run(root, "--overwrite")

    assert code == 7 and destination.read_bytes() == b"theirs"
    aside = [p for p in root.iterdir() if ".rollback-" in p.name]
    backups = [p for p in root.iterdir() if ".bak-" in p.name]
    assert len(aside) == 1 and aside[0].read_bytes() != original  # this run's unverified file
    assert [p.read_bytes() for p in backups] == [original]
    assert str(aside[0]) in err and str(backups[0]) in err


def test_a_declaration_that_vanished_before_the_rollback_is_reported_as_changed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    make_final_verdict_fail(monkeypatch, root)
    real_rename = os.rename

    def vanishing_rename(src, dst, *a, **k):
        if ".rollback-" in str(dst):
            Path(src).unlink()
        return real_rename(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "rename", vanishing_rename)
    code, _, err = run(root, "--overwrite")
    assert code == 7 and "changed by another process" in err and "absent" in err
    assert not (root / DECLARATION_NAME).exists() and not [p for p in root.iterdir() if ".rollback-" in p.name]


def test_a_failed_restore_says_where_everything_is(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    destination = root / DECLARATION_NAME
    original = destination.read_bytes()
    make_final_verdict_fail(monkeypatch, root)
    real_link = os.link

    def failing_link(src, dst, *a, **k):
        if Path(dst) == destination and ".bak-" in str(src):
            raise OSError(5, "Input/output error")
        return real_link(src, dst, *a, **k)

    monkeypatch.setattr(tool.os, "link", failing_link)
    code, out, err = run(root, "--overwrite")

    assert code == 8 and out == ""
    assert "did not verify and could not be taken back" in err and "restore it by hand" in err
    assert "was taken back" not in err and "same inode" not in err  # no false claim
    assert not destination.exists()
    aside = [p for p in root.iterdir() if ".rollback-" in p.name]
    backups = [p for p in root.iterdir() if ".bak-" in p.name]
    assert len(aside) == 1 and aside[0].read_bytes() == expected_declaration(jl(entry(C), entry(A, STALE)))
    assert [p.read_bytes() for p in backups] == [original]  # the backup is never deleted
    assert str(aside[0]) in err and str(backups[0]) in err


def test_a_rollback_that_cannot_move_the_declaration_aside_leaves_it_and_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    make_final_verdict_fail(monkeypatch, root)
    monkeypatch.setattr(tool.os, "rename", boom(30))
    code, _, err = run(root)
    assert code == 8 and "still holds the declaration this run wrote, unverified" in err
    assert (root / DECLARATION_NAME).exists()


def test_exit_5_7_and_8_are_told_apart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert len({tool.EXIT_ROLLED_BACK, tool.EXIT_CHANGED, tool.EXIT_RESTORE_FAILED}) == 3
    assert (tool.EXIT_ROLLED_BACK, tool.EXIT_BUSY, tool.EXIT_CHANGED, tool.EXIT_RESTORE_FAILED) == (5, 6, 7, 8)


def test_an_interrupt_keeps_the_original_and_removes_only_the_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    original = (root / DECLARATION_NAME).read_bytes()
    monkeypatch.setattr(tool, "_publish", boom_interrupt)
    with pytest.raises(KeyboardInterrupt):
        run(root, "--overwrite")
    assert (root / DECLARATION_NAME).read_bytes() == original
    names = [p.name for p in root.iterdir()]
    assert not [n for n in names if n.endswith(".tmp")] and any(".bak-" in n for n in names)


def boom_interrupt(*_a, **_k):
    raise KeyboardInterrupt


# --------------------------------------------- durability, and clean-up after success


def test_a_failed_directory_fsync_keeps_the_file_and_says_durability_is_unconfirmed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool, "_sync_directory", boom(5))
    code, out, err = run(root)
    assert code == 0 and "durability=unconfirmed" in out and "durability=unconfirmed" in err
    assert verdict(root).outcome is PolicyOutcome.APPLY and leftovers(root) == []


def test_a_synced_directory_is_reported_as_such(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    code, out, err = run(root)
    assert code == 0 and "durability=fsynced" in out and err == ""


def refuse_removing(monkeypatch: pytest.MonkeyPatch, marker: str) -> None:
    real = tool._unlink

    def unlink(path):
        if marker in path.name:
            return "PermissionError: [Errno 1] Operation not permitted"
        return real(path)

    monkeypatch.setattr(tool, "_unlink", unlink)


def test_a_temp_file_that_cannot_be_removed_after_publishing_is_a_warning_with_the_true_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    refuse_removing(monkeypatch, ".tmp")
    code, out, err = run(root)
    assert code == 0 and "[OK] wrote" in out
    temp = [p for p in root.iterdir() if p.name.endswith(".tmp")]
    assert len(temp) == 1 and f"{temp[0]}" in err and "was published" in err
    assert inode(temp[0]) == inode(root / DECLARATION_NAME)  # a second name for the same file
    assert "nothing" not in err and "as it was" not in err  # no claim that nothing changed
    assert verdict(root).outcome is PolicyOutcome.APPLY


def test_a_backup_that_cannot_be_removed_after_success_is_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    original = (root / DECLARATION_NAME).read_bytes()
    refuse_removing(monkeypatch, ".bak-")
    code, out, err = run(root, "--overwrite")
    assert code == 0 and "(replaced)" in out
    backups = [p for p in root.iterdir() if ".bak-" in p.name]
    assert [p.read_bytes() for p in backups] == [original] and str(backups[0]) in err


def test_a_failed_cleanup_after_a_refused_publish_is_reported_not_hidden(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = old_declaration(tmp_path)
    refuse_removing(monkeypatch, ".tmp")
    monkeypatch.setattr(tool.os, "replace", boom())
    code, _, err = run(root, "--overwrite")
    assert code == 4 and "[WARN]" in err and ".tmp" in err


# ------------------------------------------------------------------ errors, not tracebacks


def test_an_io_error_while_reading_the_manifest_is_exit_4(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool, "read_manifest", boom(5))
    for flags in ([], ["--check"]):
        code, _, err = run(root, *flags)
        assert code == 4 and "could not be read" in err and "Traceback" not in err
    assert not (root / DECLARATION_NAME).exists()


def test_an_io_error_while_validating_raw_files_is_exit_4(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool, "validate_records", boom(5))
    assert run(root)[0] == 4 and not (root / DECLARATION_NAME).exists()


@needs_permissions
def test_an_unreadable_raw_file_is_exit_4(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    raw = root / "raw" / f"{C}.pdf"
    raw.chmod(0)
    try:
        code, _, err = run(root)
    finally:
        raw.chmod(0o644)
    assert code == 4 and "Traceback" not in err and not (root / DECLARATION_NAME).exists()


def test_a_manifest_that_is_not_utf8_is_a_refusal(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    (root / "manifest.jsonl").write_bytes(b"\xff\xfe{}\n")
    code, _, err = run(root)
    assert code == 1 and "not UTF-8" in err and not (root / DECLARATION_NAME).exists()


def test_a_decoding_error_from_the_manifest_reader_is_a_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))

    def bad(*_a, **_k):
        raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")

    monkeypatch.setattr(tool, "read_manifest", bad)
    assert run(root, "--check")[0] == 1


def test_an_io_error_while_check_reads_the_files_again_is_exit_4(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    monkeypatch.setattr(tool, "_read_regular", boom(5))
    code, _, err = run(root, "--check")
    assert code == 4 and "read again" in err and "Traceback" not in err


def test_a_file_system_error_nothing_expected_is_still_exit_4(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make(tmp_path, entry(C))
    monkeypatch.setattr(tool._Generation, "run", boom(5))
    code, _, err = run(root)
    assert code == 4 and "unexpected file-system error" in err and "inspect it" in err


# ------------------------------------------------------- the lock: real processes

DRIVER = """
import importlib.util, os, sys, time
spec = importlib.util.spec_from_file_location("declare_tool", {script!r})
tool = importlib.util.module_from_spec(spec)
sys.modules["declare_tool"] = tool
spec.loader.exec_module(tool)
log = {log!r}

def note(message):
    fd = os.open(log, os.O_WRONLY | os.O_APPEND | os.O_CREAT)
    os.write(fd, (message + "\\n").encode())
    os.close(fd)

real = tool._publish

def slow_publish(*args, **kwargs):
    note("enter %d" % os.getpid())
    time.sleep(0.4)  # long enough for an unserialised second run to overlap
    result = real(*args, **kwargs)
    note("exit %d" % os.getpid())
    return result

tool._publish = slow_publish
sys.exit(tool.main(sys.argv[1:]))
"""

HOLDER = """
import importlib.util, sys
spec = importlib.util.spec_from_file_location("declare_tool", {script!r})
tool = importlib.util.module_from_spec(spec)
sys.modules["declare_tool"] = tool
spec.loader.exec_module(tool)
from pathlib import Path
with tool._locked(Path(sys.argv[1]), 5):
    print("locked", flush=True)
    sys.stdin.readline()
"""


def subprocess_env() -> dict[str, str]:
    return {**os.environ, "PYTHONPATH": str(ROOT / "src") + os.pathsep + os.environ.get("PYTHONPATH", "")}


def start(code: str, *args: str, stdin=None) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-c", code, *args],
        stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=subprocess_env(),
    )


def hold_lock(root: Path) -> subprocess.Popen:
    holder = start(HOLDER.format(script=str(SCRIPT)), str(root), stdin=subprocess.PIPE)
    assert holder.stdout.readline().strip() == "locked"
    return holder


def release(holder: subprocess.Popen) -> None:
    holder.stdin.write("\n")
    holder.stdin.close()
    holder.wait(timeout=10)


def test_two_overwrites_at_the_same_time_are_serialised(tmp_path: Path) -> None:
    root = old_declaration(tmp_path / "pkg")
    log = tmp_path / "log.txt"
    driver = DRIVER.format(script=str(SCRIPT), log=str(log))
    runs = [start(driver, str(root), "--overwrite") for _ in range(2)]
    results = [(r.wait(timeout=60), r.stdout.read(), r.stderr.read()) for r in runs]

    assert [code for code, _, _ in results] == [0, 0], results
    events = log.read_text().split("\n")[:-1]
    assert [e.split()[0] for e in events] == ["enter", "exit", "enter", "exit"], events
    assert events[0].split()[1] == events[1].split()[1] and events[2].split()[1] == events[3].split()[1]
    assert (root / DECLARATION_NAME).read_bytes() == expected_declaration((root / EXCLUSIONS_NAME).read_bytes())
    assert leftovers(root) == [] and verdict(root).outcome is PolicyOutcome.APPLY


def test_several_creates_at_the_same_time_create_exactly_once(tmp_path: Path) -> None:
    root = make(tmp_path / "pkg", entry(C))
    log = tmp_path / "log.txt"
    driver = DRIVER.format(script=str(SCRIPT), log=str(log))
    runs = [start(driver, str(root)) for _ in range(4)]
    codes = sorted(r.wait(timeout=60) for r in runs)
    assert codes == [0, 3, 3, 3]
    assert (root / DECLARATION_NAME).read_bytes() == expected_declaration((root / EXCLUSIONS_NAME).read_bytes())
    assert leftovers(root) == [] and log.read_text().count("enter") == 1  # the others never got to write


def test_a_run_does_not_wait_when_told_not_to_and_changes_nothing(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    holder = hold_lock(root)
    try:
        before = snapshot(root)
        for flags in ([], ["--overwrite"], ["--check"]):
            code, out, err = run(root, "--lock-timeout", "0", *flags)
            assert code == 6 and out == "" and "another run holds the lock" in err
        assert snapshot(root) == before and leftovers(root) == []
    finally:
        release(holder)


def test_a_run_waits_for_the_lock_and_then_proceeds(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    holder = hold_lock(root)
    waiting = start(
        "import sys; sys.argv[0]='x'; exec(open(%r).read())" % str(SCRIPT),
        str(root), "--lock-timeout", "20",
    )
    time.sleep(0.5)
    assert waiting.poll() is None and not (root / DECLARATION_NAME).exists()  # blocked, nothing written
    release(holder)
    assert waiting.wait(timeout=30) == 0
    assert verdict(root).outcome is PolicyOutcome.APPLY


def test_the_lock_is_released_when_the_holder_dies(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    holder = hold_lock(root)
    assert run(root, "--lock-timeout", "0")[0] == 6
    holder.kill()
    holder.wait(timeout=10)
    assert run(root, "--lock-timeout", "0")[0] == 0


def test_the_lock_leaves_no_file_behind_and_works_on_a_read_only_package(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    names = sorted(p.name for p in root.iterdir())
    assert run(root, "--check")[0] == 0 and sorted(p.name for p in root.iterdir()) == names
    if os.geteuid() != 0:
        root.chmod(0o555)
        try:
            assert run(root, "--check")[0] == 0  # check only needs to read
        finally:
            root.chmod(0o755)


def test_a_negative_lock_timeout_is_a_usage_error(tmp_path: Path) -> None:
    assert command(str(tmp_path), "--lock-timeout", "-1").returncode == 2


# ----------------------------------------------------------------- tamper detection


def test_check_accepts_what_the_tool_wrote(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    before = snapshot(root)
    code, out, err = run(root, "--check")
    assert (code, err) == (0, "") and "as this tool writes them" in out
    assert snapshot(root) == before


@pytest.mark.parametrize(
    ("tamper", "rules"),
    [
        (lambda f: f + jl(entry(A, STALE)), {"P7", "P8"}),  # a line added
        (lambda f: f.replace(b"POLICY_HOLD", b"STALE_ACADEMIC_YEAR"), {"P7"}),  # same length, other bytes
        (lambda f: f.replace(b"\n", b"\r\n"), {"P7"}),  # line endings
        (lambda f: b"\xef\xbb\xbf" + f, {"P7", "X2"}),  # a BOM
        (lambda f: f + b"\n", {"P7", "P8", "X2"}),  # a trailing blank line
        (lambda f: f.rstrip(b"\n"), {"P7"}),  # the final newline removed: same count, other bytes
    ],
)
def test_check_detects_a_policy_file_changed_after_generation(tmp_path: Path, tamper, rules) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    f_path = root / EXCLUSIONS_NAME
    f_path.write_bytes(tamper(f_path.read_bytes()))

    code, _, err = run(root, "--check")

    assert code == 1
    assert all(rule in err for rule in rules), err
    assert verdict(root).refused  # the service refuses it too


def test_check_detects_an_edited_declaration(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    assert run(root)[0] == 0
    d_path = root / DECLARATION_NAME
    d_path.write_bytes(d_path.read_bytes().replace(b'"entries": 1', b'"entries": 2'))
    code, _, err = run(root, "--check")
    assert code == 1 and "P8" in err


def test_check_without_a_declaration_is_a_failure_with_the_resolvers_code(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    code, _, err = run(root, "--check")
    assert code == 1 and "P3" in err and "DECLARATION_MISSING" in err
    assert not (root / DECLARATION_NAME).exists()


def test_check_says_when_a_valid_declaration_was_written_otherwise(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    f_bytes = (root / EXCLUSIONS_NAME).read_bytes()
    compact = json.dumps(
        {"schema": 1, "index_exclusions": {"file": EXCLUSIONS_NAME, "sha256": sha(f_bytes), "entries": 1}}
    )
    (root / DECLARATION_NAME).write_text(compact, encoding="utf-8")
    code, out, _ = run(root, "--check")
    assert code == 0 and "valid, written otherwise" in out


# ------------------------------------------------------- parity with the resolver


@pytest.mark.parametrize("case", list(f_cases()) + ["valid", "valid-no-final-newline", "valid-two"])
def test_the_tool_agrees_with_the_resolver_on_every_policy_file(tmp_path: Path, case: str) -> None:
    extra = {
        "valid": jl(entry(C)),
        "valid-no-final-newline": jl(entry(C)).rstrip(b"\n"),
        "valid-two": jl(entry(C), entry(A, STALE)),
    }
    f_bytes = extra[case] if case in extra else f_cases()[case][0]
    root = make(tmp_path, raw=f_bytes)
    # The resolver's own verdict for a hand-made D that matches F (the tool's D is exactly that).
    (root / DECLARATION_NAME).write_bytes(expected_declaration(f_bytes))
    expected = verdict(root)
    (root / DECLARATION_NAME).unlink()

    code, _, err = run(root)

    assert (code == 0) is (expected.outcome is PolicyOutcome.APPLY)
    if code != 0:
        assert code == 1  # a refused file
        for violation in expected.violations:
            assert str(violation) in err  # the very same messages, none dropped
    else:
        loaded = load_corpus(root / "manifest.jsonl", active_only=False, exclusions_required=True)
        assert loaded.serving_policy.excluded == expected.excluded


def test_the_declaration_verdict_matches_the_service_for_a_generated_package(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C), entry(A, STALE))
    run(root)
    resolution = verdict(root)
    assert resolution.outcome is PolicyOutcome.APPLY and resolution.entries == 2
    assert resolution.declaration_sha256 == sha((root / DECLARATION_NAME).read_bytes())
    assert resolution.exclusions_sha256 == sha((root / EXCLUSIONS_NAME).read_bytes())


# ------------------------------------------------------------------------- the Pilot


def test_the_pilot_package_is_not_given_a_declaration_and_stays_legacy() -> None:
    pilot = m1_baseline.MANIFEST_PATH.parent
    for pilot_record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(pilot_record)  # skips when raw/ was not fetched
    names_before = sorted(p.name for p in pilot.iterdir())

    code, _, err = run(pilot, "--check")  # read-only

    assert code == 1 and "P3" in err and "DECLARATION_MISSING" in err
    assert sorted(p.name for p in pilot.iterdir()) == names_before
    assert DECLARATION_NAME not in names_before and EXCLUSIONS_NAME not in names_before
    loaded = load_corpus(m1_baseline.MANIFEST_PATH, active_only=False)
    assert loaded.serving_policy.outcome is PolicyOutcome.LEGACY and len(loaded.documents) == 7


# ------------------------------------------------------------------- the command line


def command(*args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src") + os.pathsep + os.environ.get("PYTHONPATH", "")}
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args], capture_output=True, text=True, env=env, check=False
    )


def test_the_command_line_end_to_end(tmp_path: Path) -> None:
    root = make(tmp_path, entry(C))
    first = command(str(root))
    assert first.returncode == 0 and first.stderr == "" and "[OK] wrote" in first.stdout
    assert command(str(root)).returncode == 3
    assert command(str(root), "--check").returncode == 0
    assert command(str(root), "--overwrite").returncode == 0


def test_usage_errors_exit_2(tmp_path: Path) -> None:
    assert command().returncode == 2
    assert command(str(tmp_path), "--overwrite", "--check").returncode == 2
    assert command(str(tmp_path), "--unknown").returncode == 2


def test_the_tool_declares_no_way_to_choose_another_file_name() -> None:
    help_text = command("--help").stdout
    for forbidden in ("--file", "--output", "--sha", "--entries", "--force"):
        assert forbidden not in help_text
