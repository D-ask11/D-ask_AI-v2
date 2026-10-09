"""ADR-011 serving-policy resolution: the truth table, every rule, tampering.

`dask.composition_root.serving_policy` is a pure function over (S, P, the package
directory, the manifest records). These tests judge it directly. What they do
not and cannot judge yet — because nothing calls it — is its place in the loader:
`Settings`, `bootstrap.load_corpus`, preflight, `corpus_check`, the log fields and
the real exclusion from the index.

Two things are pinned permanently (ADR-011 §3.9, §3.12): the M-series validators
and the evaluation loader `load_corpus_package` never see the policy files. How
`bootstrap.load_corpus` treats them is deliberately NOT pinned: connecting it is
the next step, and a test that froze today's "ignores them" would only have to be
deleted then.

The truth table is checked two ways: row by row against ADR-011 §3.4 as written,
and over every combination against an oracle transcribed from the ADR separately
from the implementation, so a rule cannot be wrong in both places the same way.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from dask.composition_root import serving_policy as sp
from dask.composition_root.bootstrap import load_corpus_package
from dask.composition_root.corpus_package import (
    read_manifest,
    select_active,
    validate_corpus_package,
)
from dask.composition_root.serving_policy import PolicyOutcome as Outcome
from tests_app import m1_baseline

IDS = ("doc-a-2026", "doc-b-2026", "doc-c-2026")
DECL, EXCL = sp.DECLARATION_NAME, sp.EXCLUSIONS_NAME
RECORDS = [(number, {"document_id": doc}) for number, doc in enumerate(IDS, 1)]
CANONICAL = m1_baseline.ROOT / "scripts/corpus_tools.py"


# ------------------------------------------------------------------- builders


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def jl(*entries: object) -> bytes:
    return ("\n".join(json.dumps(entry, ensure_ascii=False) for entry in entries) + "\n").encode()


def nlines(data: bytes) -> int:
    return data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)


GOOD_F = jl(
    {"document_id": IDS[0], "reason_code": "STALE_ACADEMIC_YEAR", "note": "2025학년도본"},
    {"document_id": IDS[1], "reason_code": "UNPARSEABLE_SCAN"},
)
BAD_REASON_F = jl(
    {"document_id": IDS[0], "reason_code": "STALE_ACADEMIC_YEAR"},
    {"document_id": IDS[1], "reason_code": "NOT_A_CODE"},
)


def declaration(
    f_bytes: bytes, *, sha256: str | None = None, entries: int | None = None, **inner
) -> bytes:
    body = {
        "schema": 1,
        "index_exclusions": {
            "file": EXCL,
            "sha256": sha(f_bytes) if sha256 is None else sha256,
            "entries": nlines(f_bytes) if entries is None else entries,
            **inner,
        },
    }
    return json.dumps(body, indent=2).encode()


def put(package: Path, name: str, data: bytes) -> None:
    (package / name).write_bytes(data)


def make(package: Path, f: bytes | None = GOOD_F, d: bytes | None = ...) -> bytes | None:
    """Write F (and a matching D unless `d` is given). Returns the D bytes written."""
    if f is not None:
        put(package, EXCL, f)
    if d is ...:
        d = declaration(f if f is not None else GOOD_F)
    if d is not None:
        put(package, DECL, d)
    return d


def interpose_reads(monkeypatch, wrap):
    """Wrap the resolver's single file-read seam. It is the only private name these
    tests touch, and only to check that each policy file is read once and that what
    was judged is what was read (ADR-011 §3.5)."""
    real = sp._read_bytes
    monkeypatch.setattr(sp, "_read_bytes", lambda path: wrap(real, path))
    return real


def resolve(package: Path, *, required: bool = True, pin: str | None = None, records=RECORDS):
    return sp.resolve_serving_policy(package, records, required=required, pin=pin)


def verdicts(resolution) -> set[str]:
    return {violation.verdict for violation in resolution.violations}


def causes(resolution) -> set[tuple[str, str]]:
    return {(violation.rule, violation.code) for violation in resolution.violations}


# ------------------------------------------------------------ the truth table

# ADR-011 §3.4, one case per row. (required, pin, D, F, hash_ok, count_ok) -> verdicts
ROWS = {
    "1 LEGACY": (False, "unset", "absent", "absent", True, True, Outcome.LEGACY, set()),
    "2 P1": (False, "unset", "valid", "valid", True, True, Outcome.REFUSE, {"P1"}),
    "3 P2": (False, "unset", "absent", "valid", True, True, Outcome.REFUSE, {"P2"}),
    "4 S0": (False, "ok", "valid", "valid", True, True, Outcome.REFUSE, {"S0"}),
    "5 P3": (True, "unset", "absent", "valid", True, True, Outcome.REFUSE, {"P3"}),
    "6 P4": (True, "unset", "invalid", "valid", True, True, Outcome.REFUSE, {"P4"}),
    "7 P5": (True, "unset", "valid", "absent", True, True, Outcome.REFUSE, {"P5"}),
    "8 P6": (True, "unset", "valid", "invalid", True, True, Outcome.REFUSE, {"P6"}),
    "9 P7": (True, "unset", "valid", "valid", False, True, Outcome.REFUSE, {"P7"}),
    "10 P8": (True, "unset", "valid", "valid", True, False, Outcome.REFUSE, {"P8"}),
    "11 P9": (True, "bad", "valid", "valid", True, True, Outcome.REFUSE, {"P9"}),
    "12 APPLY": (True, "unset", "valid", "valid", True, True, Outcome.APPLY, set()),
    "12 APPLY, pin matches": (True, "ok", "valid", "valid", True, True, Outcome.APPLY, set()),
}


def build(package: Path, d: str, f: str, hash_ok: bool, count_ok: bool) -> bytes | None:
    f_bytes = {"valid": GOOD_F, "invalid": BAD_REASON_F}.get(f)
    if f_bytes is not None:
        put(package, EXCL, f_bytes)
    described = f_bytes if f_bytes is not None else GOOD_F
    d_bytes = {
        "valid": declaration(
            described,
            sha256=sha(described) if hash_ok else sha(described + b" "),
            entries=nlines(described) if count_ok else nlines(described) + 1,
        ),
        "invalid": b"{ not json",
        "absent": None,
    }[d]
    if d_bytes is not None:
        put(package, DECL, d_bytes)
    return d_bytes


def pin_for(pin: str, d_bytes: bytes | None) -> str | None:
    if pin == "unset":
        return None
    if pin == "ok":
        return sha(d_bytes) if d_bytes is not None else "a" * 64
    return "b" * 64


@pytest.mark.parametrize("row", ROWS, ids=list(ROWS))
def test_truth_table_row_by_row(tmp_path, row):
    required, pin, d, f, hash_ok, count_ok, outcome, expected = ROWS[row]
    d_bytes = build(tmp_path, d, f, hash_ok, count_ok)
    result = resolve(tmp_path, required=required, pin=pin_for(pin, d_bytes))
    assert result.outcome is outcome
    assert verdicts(result) == expected
    assert result.refused is (outcome is Outcome.REFUSE)
    if outcome is Outcome.APPLY:
        assert result.excluded_ids == {IDS[0], IDS[1]}
        assert result.pinned is (pin == "ok")
        assert result.entries == 2
    if outcome is Outcome.LEGACY:
        assert (result.excluded, result.declaration_sha256, result.exclusions_sha256) == ((), None, None)


def oracle(required, pin, d, f, hash_ok, count_ok):
    """ADR-011 §3.4–§3.5 transcribed on its own; not derived from the implementation."""
    if pin != "unset" and not required:
        return Outcome.REFUSE, {"S0"}
    if not required:
        if d != "absent":
            return Outcome.REFUSE, {"P1"}
        if f != "absent":
            return Outcome.REFUSE, {"P2"}
        return Outcome.LEGACY, set()
    if d == "absent":
        return Outcome.REFUSE, {"P3"}
    found = set()
    if pin == "bad":
        found.add("P9")
    if d == "invalid":
        found.add("P4")
    elif f == "absent":
        found.add("P5")
    else:
        if f == "invalid":
            found.add("P6")
        if not hash_ok:
            found.add("P7")
        if not count_ok:
            found.add("P8")
    return (Outcome.REFUSE, found) if found else (Outcome.APPLY, set())


COMBINATIONS = list(
    itertools.product(
        (False, True),
        ("unset", "ok", "bad"),
        ("absent", "invalid", "valid"),
        ("absent", "invalid", "valid"),
        (True, False),
        (True, False),
    )
)


def test_the_truth_table_is_exhaustive(tmp_path_factory):
    seen_verdicts: set[str] = set()
    outcomes: dict[Outcome, set[tuple]] = {o: set() for o in Outcome}
    for required, pin, d, f, hash_ok, count_ok in COMBINATIONS:
        package = tmp_path_factory.mktemp("combo")
        d_bytes = build(package, d, f, hash_ok, count_ok)
        result = resolve(package, required=required, pin=pin_for(pin, d_bytes))
        want_outcome, want_verdicts = oracle(required, pin, d, f, hash_ok, count_ok)
        label = (required, pin, d, f, hash_ok, count_ok)
        assert (result.outcome, verdicts(result)) == (want_outcome, want_verdicts), label
        assert bool(result.violations) is result.refused, label
        seen_verdicts |= verdicts(result)
        outcomes[result.outcome].add((required, pin, d, f))
    assert len(COMBINATIONS) == 2 * 3 * 3 * 3 * 2 * 2
    # LEGACY only for row 1; APPLY only for row 12; every other row refuses.
    assert outcomes[Outcome.LEGACY] == {(False, "unset", "absent", "absent")}
    assert outcomes[Outcome.APPLY] == {
        (True, "unset", "valid", "valid"),
        (True, "ok", "valid", "valid"),
    }
    assert seen_verdicts == {"S0", *(f"P{n}" for n in range(1, 10))}


def test_a_refusal_never_applies_anything(tmp_path):
    build(tmp_path, "valid", "valid", False, True)
    result = resolve(tmp_path)
    assert result.refused and result.excluded == ()
    with pytest.raises(sp.ServingPolicyError) as raised:
        result.raise_if_refused()
    assert raised.value.violations == result.violations
    assert "P7" in str(raised.value)
    with pytest.raises(ValueError):
        sp.served_after_selection(result, IDS)


# ------------------------------------------------------------------ S0 (settings)


def test_a_pin_needs_required(tmp_path):
    result = resolve(tmp_path, required=False, pin="a" * 64)
    assert causes(result) == {("S0", "PIN_WITHOUT_REQUIRED")}


@pytest.mark.parametrize(
    "pin",
    ["A" * 64, "a" * 63, "a" * 65, "g" * 64, "", " " + "a" * 64, "a" * 64 + "\n", "a" * 64 + " "],
)
def test_a_pin_must_be_64_lowercase_hex(tmp_path, pin):
    assert causes(resolve(tmp_path, required=True, pin=pin)) == {("S0", "PIN_NOT_SHA256")}
    # Both faults at once are both reported.
    both = resolve(tmp_path, required=False, pin=pin)
    assert causes(both) == {("S0", "PIN_NOT_SHA256"), ("S0", "PIN_WITHOUT_REQUIRED")}


def test_s0_is_judged_before_any_file(tmp_path):
    # A garbage declaration would be P1/P4 if it were looked at; S0 refuses first.
    put(tmp_path, DECL, b"\xff not json")
    put(tmp_path, EXCL, b"\xff")
    assert causes(resolve(tmp_path, required=False, pin="a" * 64)) == {("S0", "PIN_WITHOUT_REQUIRED")}
    assert causes(resolve(tmp_path, required=True, pin="A" * 64)) == {("S0", "PIN_NOT_SHA256")}


def test_an_unenforced_policy_is_judged_by_presence_not_content(tmp_path):
    # S false: a garbage declaration is P1 (present), never P4 (invalid); a garbage
    # exclusions file with no declaration is P2, never an X-rule.
    put(tmp_path, DECL, b"\xff not json")
    assert causes(resolve(tmp_path, required=False)) == {("P1", "DECLARATION_NOT_ENFORCED")}
    (tmp_path / DECL).unlink()
    put(tmp_path, EXCL, b"\xff")
    assert causes(resolve(tmp_path, required=False)) == {("P2", "POLICY_UNDECLARED")}


@pytest.mark.parametrize("required", [1, 0, "true", None])
def test_required_must_be_a_bool(tmp_path, required):
    with pytest.raises(TypeError):
        sp.resolve_serving_policy(tmp_path, RECORDS, required=required, pin=None)


@pytest.mark.parametrize("pin", [123, b"a" * 64, ["a" * 64]])
def test_pin_must_be_a_string_or_none(tmp_path, pin):
    with pytest.raises(TypeError):
        sp.resolve_serving_policy(tmp_path, RECORDS, required=True, pin=pin)


# -------------------------------------------------------- D1–D4 (the declaration)

VALID_INNER = {"file": EXCL, "sha256": sha(GOOD_F), "entries": 2}


def dj(**top) -> bytes:
    return json.dumps({"schema": 1, "index_exclusions": VALID_INNER, **top}).encode()


def inner(**changes) -> bytes:
    merged = {**VALID_INNER, **changes}
    return json.dumps({"schema": 1, "index_exclusions": merged}).encode()


def without(key: str) -> bytes:
    return json.dumps({"schema": 1, "index_exclusions": {k: v for k, v in VALID_INNER.items() if k != key}}).encode()


RAW_INNER = json.dumps(VALID_INNER)
D_CASES = {
    "invalid JSON": (b"{", {("D2", "INVALID_JSON")}),
    "NaN is not JSON": (b'{"schema": NaN}', {("D2", "INVALID_JSON")}),
    "BOM is not stripped": (b"\xef\xbb\xbf" + dj(), {("D2", "INVALID_JSON")}),
    "not UTF-8": (b"\xff\xfe\x00", {("D1", "NOT_UTF8")}),
    "a list": (b"[]", {("D2", "NOT_OBJECT")}),
    "a string": (b'"x"', {("D2", "NOT_OBJECT")}),
    "unknown top-level key": (dj(extra=1), {("D3", "UNKNOWN_KEY")}),
    "missing index_exclusions": (b'{"schema": 1}', {("D3", "MISSING_KEY")}),
    "missing schema": (json.dumps({"index_exclusions": VALID_INNER}).encode(), {("D3", "MISSING_KEY")}),
    "schema 2": (json.dumps({"schema": 2, "index_exclusions": VALID_INNER}).encode(), {("D3", "BAD_SCHEMA")}),
    "schema '1'": (json.dumps({"schema": "1", "index_exclusions": VALID_INNER}).encode(), {("D3", "BAD_SCHEMA")}),
    "schema true": (json.dumps({"schema": True, "index_exclusions": VALID_INNER}).encode(), {("D3", "BAD_SCHEMA")}),
    "schema 1.0": (json.dumps({"schema": 1.0, "index_exclusions": VALID_INNER}).encode(), {("D3", "BAD_SCHEMA")}),
    "index_exclusions is a list": (b'{"schema": 1, "index_exclusions": []}', {("D4", "BAD_TYPE")}),
    "inner unknown key": (inner(extra=1), {("D4", "UNKNOWN_KEY")}),
    "inner missing entries": (without("entries"), {("D4", "MISSING_KEY")}),
    "inner missing sha256": (without("sha256"), {("D4", "MISSING_KEY")}),
    "inner missing file": (without("file"), {("D4", "MISSING_KEY")}),
    "file is another name": (inner(file="other.jsonl"), {("D4", "BAD_FILE")}),
    "file with a directory": (inner(file="./index-exclusions.jsonl"), {("D4", "BAD_FILE")}),
    "file traversal": (inner(file="../index-exclusions.jsonl"), {("D4", "BAD_FILE")}),
    "file not a string": (inner(file=7), {("D4", "BAD_FILE")}),
    "sha256 uppercase": (inner(sha256=sha(GOOD_F).upper()), {("D4", "BAD_SHA256")}),
    "sha256 short": (inner(sha256="ab" * 31), {("D4", "BAD_SHA256")}),
    "sha256 with a trailing newline": (inner(sha256=sha(GOOD_F) + "\n"), {("D4", "BAD_SHA256")}),
    "sha256 not a string": (inner(sha256=123), {("D4", "BAD_SHA256")}),
    "entries 0": (inner(entries=0), {("D4", "BAD_ENTRIES")}),
    "entries negative": (inner(entries=-1), {("D4", "BAD_ENTRIES")}),
    "entries a string": (inner(entries="2"), {("D4", "BAD_ENTRIES")}),
    "entries true": (inner(entries=True), {("D4", "BAD_ENTRIES")}),
    "entries 2.0": (inner(entries=2.0), {("D4", "BAD_ENTRIES")}),
    "repeated top-level key": (
        ('{"schema": 1, "schema": 1, "index_exclusions": ' + RAW_INNER + "}").encode(),
        {("D3", "DUPLICATE_KEY")},
    ),
    "repeated inner key": (
        ('{"schema": 1, "index_exclusions": {"file": "' + EXCL + '", "file": "' + EXCL
         + '", "sha256": "' + sha(GOOD_F) + '", "entries": 2}}').encode(),
        {("D4", "DUPLICATE_KEY")},
    ),
    # A repeated key is D3 only in the top-level object and D4 only in the real
    # index_exclusions object. Inside any other value the value's own rule decides.
    "repeated key inside an unknown top-level object": (
        ('{"schema": 1, "index_exclusions": ' + RAW_INNER + ', "extra": {"a": 1, "a": 2}}').encode(),
        {("D3", "UNKNOWN_KEY")},
    ),
    "repeated key inside the schema value": (
        ('{"schema": {"a": 1, "a": 2}, "index_exclusions": ' + RAW_INNER + "}").encode(),
        {("D3", "BAD_SCHEMA")},
    ),
    "repeated key inside a list under index_exclusions": (
        b'{"schema": 1, "index_exclusions": [{"a": 1, "a": 2}]}',
        {("D4", "BAD_TYPE")},
    ),
    "repeated key inside an unknown key of index_exclusions": (
        ('{"schema": 1, "index_exclusions": ' + RAW_INNER[:-1] + ', "x": {"a": 1, "a": 2}}}').encode(),
        {("D4", "UNKNOWN_KEY")},
    ),
    "repeated unknown top-level key": (
        ('{"schema": 1, "index_exclusions": ' + RAW_INNER + ', "extra": 1, "extra": 2}').encode(),
        {("D3", "DUPLICATE_KEY"), ("D3", "UNKNOWN_KEY")},
    ),
    "repeated index_exclusions key": (
        ('{"schema": 1, "index_exclusions": ' + RAW_INNER + ', "index_exclusions": ' + RAW_INNER + "}").encode(),
        {("D3", "DUPLICATE_KEY")},
    ),
    "several at once": (
        b'{"schema": 2, "extra": 1}',
        {("D3", "BAD_SCHEMA"), ("D3", "UNKNOWN_KEY"), ("D3", "MISSING_KEY")},
    ),
}


@pytest.mark.parametrize("case", D_CASES, ids=list(D_CASES))
def test_declaration_rules(tmp_path, case):
    d_bytes, expected = D_CASES[case]
    make(tmp_path, GOOD_F, d_bytes)
    result = resolve(tmp_path)
    assert result.outcome is Outcome.REFUSE
    assert causes(result) == expected
    assert verdicts(result) == {"P4"}  # D1–D4 are reported under P4, never P5–P8
    assert result.excluded == ()


def test_a_valid_declaration_is_accepted(tmp_path):
    make(tmp_path, GOOD_F, dj())
    assert resolve(tmp_path).outcome is Outcome.APPLY


def test_declaration_that_is_a_directory(tmp_path):
    make(tmp_path, GOOD_F, None)
    (tmp_path / DECL).mkdir()
    assert causes(resolve(tmp_path)) == {("D1", "NOT_REGULAR")}


def test_declaration_that_is_a_dangling_symlink(tmp_path):
    make(tmp_path, GOOD_F, None)
    (tmp_path / DECL).symlink_to(tmp_path / "missing.json")
    assert causes(resolve(tmp_path)) == {("D1", "NOT_REGULAR")}


def test_declaration_symlink_leaving_the_package_is_refused(tmp_path):
    package = tmp_path / "package"
    package.mkdir()
    (tmp_path / "outside.json").write_bytes(dj())
    make(package, GOOD_F, None)
    (package / DECL).symlink_to(tmp_path / "outside.json")
    assert causes(resolve(package)) == {("D1", "ESCAPES")}


def test_declaration_symlink_inside_the_package_is_allowed(tmp_path):
    make(tmp_path, GOOD_F, None)
    (tmp_path / "real.json").write_bytes(dj())
    (tmp_path / DECL).symlink_to(tmp_path / "real.json")
    assert resolve(tmp_path).outcome is Outcome.APPLY


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads files whatever their mode")
def test_unreadable_declaration(tmp_path):
    make(tmp_path, GOOD_F, dj())
    (tmp_path / DECL).chmod(0)
    try:
        assert causes(resolve(tmp_path)) == {("D1", "UNREADABLE")}
    finally:
        (tmp_path / DECL).chmod(0o644)


# ------------------------------------------------------------ X1–X7 (the policy)


def entry(document_id: str = IDS[0], reason: str = "POLICY_HOLD", **extra) -> dict:
    return {"document_id": document_id, "reason_code": reason, **extra}


def matching(f_bytes: bytes) -> tuple[bytes, bytes]:
    """F and a declaration that describes exactly those bytes, so only X-rules fire."""
    return f_bytes, declaration(f_bytes)


def raw_lines(*lines: bytes) -> bytes:
    return b"\n".join(lines) + b"\n"


def line(**fields) -> bytes:
    return json.dumps(fields).encode()


GOOD_LINE = line(**entry(IDS[0]))
def plus_good(*faulty: bytes) -> bytes:
    """A valid policy object first, so a case judges only the faulty lines after it
    (X7 would otherwise fire for any file whose only line is faulty)."""
    return raw_lines(GOOD_LINE, *faulty)


def dup_line() -> bytes:
    """A line that repeats `document_id`, for the document `IDS[1]`."""
    return (b'{"document_id": "' + IDS[1].encode() + b'", "document_id": "' + IDS[1].encode()
            + b'", "reason_code": "POLICY_HOLD"}')


NESTED_DUP = b'{"a": 1, "a": 2}'
B_PREFIX = b'{"document_id": "' + IDS[1].encode() + b'", "reason_code": "POLICY_HOLD"'
F_CASES = {
    # X2 — the line is not a JSON object
    "blank line": (raw_lines(GOOD_LINE, b"", line(**entry(IDS[1]))), {("X2", "BLANK_LINE")}),
    "trailing blank line": (GOOD_LINE + b"\n\n", {("X2", "BLANK_LINE")}),
    "spaces only line": (plus_good(b"   "), {("X2", "BLANK_LINE")}),
    "invalid JSON line": (plus_good(b"{nope"), {("X2", "INVALID_JSON")}),
    "NaN is not JSON": (plus_good(b'{"document_id": NaN}'), {("X2", "INVALID_JSON")}),
    "BOM on the first line": (
        b"\xef\xbb\xbf" + GOOD_LINE + b"\n" + line(**entry(IDS[1])) + b"\n",
        {("X2", "INVALID_JSON")},
    ),
    "a list line": (plus_good(b"[1]"), {("X2", "NOT_OBJECT")}),
    "a string line": (plus_good(b'"x"'), {("X2", "NOT_OBJECT")}),
    # X3 — keys and types
    "missing reason_code": (plus_good(line(document_id=IDS[1])), {("X3", "MISSING_KEY")}),
    "missing document_id": (plus_good(line(reason_code="POLICY_HOLD")), {("X3", "MISSING_KEY")}),
    "misspelt key": (
        plus_good(line(document_id=IDS[1], reasoncode="POLICY_HOLD")),
        {("X3", "UNKNOWN_KEY"), ("X3", "MISSING_KEY")},
    ),
    "unknown key": (plus_good(line(**entry(IDS[1], extra=1))), {("X3", "UNKNOWN_KEY")}),
    "document_id not a string": (
        plus_good(line(document_id=7, reason_code="POLICY_HOLD")), {("X3", "BAD_TYPE")}
    ),
    "empty document_id": (
        plus_good(line(document_id="", reason_code="POLICY_HOLD")), {("X3", "BAD_TYPE")}
    ),
    "reason_code not a string": (
        plus_good(line(document_id=IDS[1], reason_code=3)), {("X3", "BAD_TYPE")}
    ),
    "empty note": (plus_good(line(**entry(IDS[1], note=""))), {("X3", "BAD_TYPE")}),
    "note not a string": (plus_good(line(**entry(IDS[1], note=5))), {("X3", "BAD_TYPE")}),
    # X3 — a repeated key is judged in the line's own object; inside a value, that value's rule decides
    "repeated key": (plus_good(dup_line()), {("X3", "DUPLICATE_KEY")}),
    "repeated unknown key": (
        plus_good(B_PREFIX + b', "extra": 1, "extra": 2}'),
        {("X3", "DUPLICATE_KEY"), ("X3", "UNKNOWN_KEY")},
    ),
    "repeated key inside an unknown key's object": (
        plus_good(B_PREFIX + b', "extra": ' + NESTED_DUP + b"}"), {("X3", "UNKNOWN_KEY")}
    ),
    "repeated key inside note": (
        plus_good(B_PREFIX + b', "note": ' + NESTED_DUP + b"}"), {("X3", "BAD_TYPE")}
    ),
    # X4
    "invalid reason_code": (
        plus_good(line(**entry(IDS[1], "NOT_A_CODE"))), {("X4", "INVALID_REASON_CODE")}
    ),
    "reason_code is case sensitive": (
        plus_good(line(**entry(IDS[1], "stale_academic_year"))), {("X4", "INVALID_REASON_CODE")}
    ),
    # X5, X6 — relations; a well-formed object that names an unknown document is still a valid object
    "unknown document_id": (raw_lines(line(**entry("not-in-manifest"))), {("X5", "UNKNOWN_DOCUMENT_ID")}),
    "duplicate document_id": (
        raw_lines(GOOD_LINE, line(**entry(IDS[1])), GOOD_LINE),
        {("X6", "DUPLICATE_DOCUMENT_ID")},
    ),
    "unknown and duplicate": (
        raw_lines(line(**entry("ghost")), line(**entry("ghost"))),
        {("X5", "UNKNOWN_DOCUMENT_ID"), ("X6", "DUPLICATE_DOCUMENT_ID")},
    ),
    # X7 — no valid policy object, whatever the number of non-blank lines
    "only blank lines": (b"\n", {("X2", "BLANK_LINE"), ("X7", "NO_ENTRIES")}),
    "invalid JSON lines only": (
        raw_lines(b"{a", b"{b"), {("X2", "INVALID_JSON"), ("X7", "NO_ENTRIES")}
    ),
    "non-object lines only": (
        raw_lines(b"[1]", b'"s"'), {("X2", "NOT_OBJECT"), ("X7", "NO_ENTRIES")}
    ),
    "malformed objects only": (
        raw_lines(line(document_id=IDS[0]), line(reason_code="POLICY_HOLD")),
        {("X3", "MISSING_KEY"), ("X7", "NO_ENTRIES")},
    ),
    "invalid reason_code lines only": (
        raw_lines(line(**entry(IDS[0], "NOPE")), line(**entry(IDS[1], "NOPE"))),
        {("X4", "INVALID_REASON_CODE"), ("X7", "NO_ENTRIES")},
    ),
    "a single invalid line": (
        raw_lines(line(**entry(IDS[0], extra=1))), {("X3", "UNKNOWN_KEY"), ("X7", "NO_ENTRIES")}
    ),
    "mixed invalid lines only": (
        raw_lines(b"{a", b"[1]", line(document_id=IDS[0]), b""),
        {("X2", "INVALID_JSON"), ("X2", "NOT_OBJECT"), ("X2", "BLANK_LINE"),
         ("X3", "MISSING_KEY"), ("X7", "NO_ENTRIES")},
    ),
    # X1 — a file that is not text is not read line by line; X2–X7 are not judged
    "not UTF-8": (b"\xff\xfe\n", {("X1", "NOT_UTF8")}),
}


@pytest.mark.parametrize("case", F_CASES, ids=list(F_CASES))
def test_exclusions_file_rules(tmp_path, case):
    f_bytes, expected = F_CASES[case]
    make(tmp_path, f_bytes, matching(f_bytes)[1])
    result = resolve(tmp_path)
    assert result.outcome is Outcome.REFUSE
    assert causes(result) == expected
    assert verdicts(result) == {"P6"}  # X1–X7 are reported under P6; the hash and count agree here
    assert result.excluded == ()
    assert result.exclusions_sha256 == sha(f_bytes)  # the bytes judged are reported


def test_an_empty_file_is_no_entries_and_cannot_match_a_declaration(tmp_path):
    make(tmp_path, b"", declaration(b"", entries=1))
    result = resolve(tmp_path)
    assert causes(result) == {("X7", "NO_ENTRIES"), ("P8", "POLICY_ENTRY_COUNT_MISMATCH")}
    assert verdicts(result) == {"P6", "P8"}  # the declaration's own hash of b"" does match


def test_x7_counts_valid_policy_objects_not_physical_lines(tmp_path):
    f_bytes = raw_lines(b"{a", b"{b", b"{c")  # three non-blank lines, no valid object
    make(tmp_path, f_bytes)  # the declaration describes exactly these bytes
    result = resolve(tmp_path)
    assert result.entries == 3  # P8's physical line count is unchanged by X7
    assert {v.verdict for v in result.violations} == {"P6"}  # so no P7, no P8
    (x7,) = [v for v in result.violations if v.rule == "X7"]
    assert "no valid policy object" in x7.detail and "3 non-blank" in x7.detail
    # One valid object among the same lines removes X7 but not the other faults.
    package = tmp_path / "with-valid"
    package.mkdir()
    f_bytes = raw_lines(b"{a", GOOD_LINE, b"{c")
    make(package, f_bytes)
    assert causes(resolve(package)) == {("X2", "INVALID_JSON")}


def test_x7_can_accompany_other_x_rules_and_the_count_and_hash_rules(tmp_path):
    f_bytes = raw_lines(b"{a", b"[1]")
    make(tmp_path, f_bytes, declaration(f_bytes, sha256=sha(b"other"), entries=5))
    result = resolve(tmp_path)
    assert causes(result) == {
        ("X2", "INVALID_JSON"),
        ("X2", "NOT_OBJECT"),
        ("X7", "NO_ENTRIES"),
        ("P7", "POLICY_HASH_MISMATCH"),
        ("P8", "POLICY_ENTRY_COUNT_MISMATCH"),
    }
    assert verdicts(result) == {"P6", "P7", "P8"}


def test_a_well_formed_object_naming_an_unknown_document_is_still_a_valid_object(tmp_path):
    f_bytes = raw_lines(line(**entry("ghost")))
    make(tmp_path, f_bytes)
    assert causes(resolve(tmp_path)) == {("X5", "UNKNOWN_DOCUMENT_ID")}  # no X7


def test_valid_spellings_are_accepted(tmp_path):
    crlf = GOOD_F.replace(b"\n", b"\r\n")
    no_final_newline = GOOD_F.rstrip(b"\n")
    for name, f_bytes in (("crlf", crlf), ("no final newline", no_final_newline)):
        package = tmp_path / name.replace(" ", "-")
        package.mkdir()
        make(package, f_bytes, declaration(f_bytes))
        result = resolve(package)
        assert result.outcome is Outcome.APPLY, name
        assert result.excluded == (
            sp.ExcludedDocument(IDS[0], "STALE_ACADEMIC_YEAR", "2025학년도본"),
            sp.ExcludedDocument(IDS[1], "UNPARSEABLE_SCAN", None),
        )


def test_every_reason_code_is_accepted(tmp_path):
    f_bytes = jl(*[entry(doc, code) for doc, code in zip(IDS, sorted(sp.REASON_CODES), strict=False)])
    make(tmp_path, f_bytes)
    assert resolve(tmp_path).outcome is Outcome.APPLY
    assert sp.REASON_CODES == {"UNPARSEABLE_SCAN", "UNSUPPORTED_SOURCE_TYPE", "STALE_ACADEMIC_YEAR", "POLICY_HOLD"}


def test_the_exclusions_file_that_is_a_directory(tmp_path):
    make(tmp_path, None, declaration(GOOD_F))
    (tmp_path / EXCL).mkdir()
    result = resolve(tmp_path)
    assert causes(result) == {("X1", "NOT_REGULAR")} and verdicts(result) == {"P6"}


def test_the_exclusions_file_leaving_the_package_is_refused(tmp_path):
    package = tmp_path / "package"
    package.mkdir()
    (tmp_path / "outside.jsonl").write_bytes(GOOD_F)
    make(package, None, declaration(GOOD_F))
    (package / EXCL).symlink_to(tmp_path / "outside.jsonl")
    assert causes(resolve(package)) == {("X1", "ESCAPES")}


def test_a_missing_exclusions_file_is_p5_not_p6(tmp_path):
    make(tmp_path, None, declaration(GOOD_F))
    result = resolve(tmp_path)
    assert (verdicts(result), causes(result)) == ({"P5"}, {("P5", "POLICY_FILE_MISSING")})


# ------------------------------------------------------ ordering and listing


def test_every_violation_is_listed_not_just_the_first(tmp_path):
    f_bytes = raw_lines(b"{nope", line(**entry("ghost", "NOT_A_CODE")), line(**entry("ghost")), b"")
    make(tmp_path, f_bytes, declaration(f_bytes, entries=1))
    result = resolve(tmp_path, pin="c" * 64)
    # The file's lines: 1 not JSON · 2 ghost, bad reason · 3 ghost (valid object) · 4 blank.
    # ADR-011 §3.6: by verdict (P6, P8, P9); in P6 the line-bound errors by line, then
    # the relational ones by document; every cause is present, none dropped.
    assert [(v.verdict, v.rule) for v in result.violations] == [
        ("P6", "X2"),  # line 1
        ("P6", "X4"),  # line 2
        ("P6", "X2"),  # line 4
        ("P6", "X5"),  # ghost
        ("P6", "X6"),  # ghost
        ("P8", "P8"),
        ("P9", "P9"),
    ]
    assert [v.line for v in result.violations[:3]] == [1, 2, 4]


def test_violations_are_ordered_by_verdict_then_line_then_rule(tmp_path):
    f_bytes = raw_lines(line(document_id=IDS[0]), b"{bad", line(**entry(IDS[1], "NOPE")))
    make(tmp_path, f_bytes, declaration(f_bytes, sha256="d" * 64))
    result = resolve(tmp_path)
    ordered = [(v.verdict, v.line, v.rule) for v in result.violations]
    assert ordered == [
        ("P6", 1, "X3"),
        ("P6", 2, "X2"),
        ("P6", 3, "X4"),
        ("P6", None, "X7"),  # no valid object: judged after the line-bound errors of its verdict
        ("P7", None, "P7"),
    ]


def test_a_broken_declaration_is_reported_before_a_pin_mismatch(tmp_path):
    make(tmp_path, GOOD_F, b"{")
    result = resolve(tmp_path, pin="e" * 64)
    assert [v.verdict for v in result.violations] == ["P4", "P9"]


def test_semantic_errors_do_not_depend_on_the_line_order(tmp_path):
    entries = [
        line(**entry("zzz-unknown")),
        line(**entry("aaa-unknown")),
        line(**entry(IDS[0])),
        line(**entry(IDS[0])),
        line(**entry("mmm-unknown")),
        line(**entry("mmm-unknown")),
    ]
    reports = []
    for order in (entries, list(reversed(entries)), entries[3:] + entries[:3]):
        package = tmp_path / f"order{len(reports)}"
        package.mkdir()
        f_bytes = raw_lines(*order)
        make(package, f_bytes, declaration(f_bytes))
        result = resolve(package)
        reports.append([(v.rule, v.document_id) for v in result.violations if v.rule in ("X5", "X6")])
    assert reports[0] == reports[1] == reports[2]
    assert reports[0] == sorted(reports[0], key=lambda item: (item[1], item[0]))
    assert [item for item in reports[0] if item[0] == "X5"] == [
        ("X5", "aaa-unknown"), ("X5", "mmm-unknown"), ("X5", "zzz-unknown")
    ]


def test_a_violation_names_its_rule_and_place(tmp_path):
    f_bytes = raw_lines(GOOD_LINE, line(**entry("ghost")))
    make(tmp_path, f_bytes)
    (violation,) = resolve(tmp_path).violations
    text = str(violation)
    assert "P6/X5" in text and "UNKNOWN_DOCUMENT_ID" in text and "ghost" in text and "line 2" in text


# --------------------------------------------------------------- tampering


def test_a_policy_file_changed_in_place_is_p7(tmp_path):
    make(tmp_path, GOOD_F)
    tampered = GOOD_F.replace("2025학년도본".encode(), "2026학년도본".encode())
    assert nlines(tampered) == nlines(GOOD_F) and tampered != GOOD_F
    put(tmp_path, EXCL, tampered)
    result = resolve(tmp_path)
    assert verdicts(result) == {"P7"} and result.exclusions_sha256 == sha(tampered)


def test_a_truncated_policy_file_is_p7_and_p8(tmp_path):
    make(tmp_path, GOOD_F)
    put(tmp_path, EXCL, raw_lines(GOOD_F.split(b"\n")[0]))  # the first of its two lines
    result = resolve(tmp_path)
    assert verdicts(result) == {"P7", "P8"}
    assert result.entries == 1


def test_an_extended_policy_file_is_p7_and_p8(tmp_path):
    make(tmp_path, GOOD_F)
    put(tmp_path, EXCL, GOOD_F + line(**entry(IDS[2])) + b"\n")
    result = resolve(tmp_path)
    assert verdicts(result) == {"P7", "P8"} and result.entries == 3


def test_a_declaration_with_another_hash_is_p7(tmp_path):
    make(tmp_path, GOOD_F, declaration(GOOD_F, sha256=sha(b"something else")))
    assert verdicts(resolve(tmp_path)) == {"P7"}


def test_a_declaration_with_another_count_is_p8(tmp_path):
    make(tmp_path, GOOD_F, declaration(GOOD_F, entries=3))
    assert verdicts(resolve(tmp_path)) == {"P8"}


def test_a_reformatted_declaration_is_caught_only_by_the_pin(tmp_path):
    d_bytes = make(tmp_path, GOOD_F)
    reformatted = d_bytes + b"\n"  # same meaning, different bytes
    put(tmp_path, DECL, reformatted)
    assert resolve(tmp_path).outcome is Outcome.APPLY  # no pin: undetected, by design (ADR-011 §3.5)
    pinned = resolve(tmp_path, pin=sha(d_bytes))
    assert verdicts(pinned) == {"P9"} and pinned.pinned is False
    assert resolve(tmp_path, pin=sha(reformatted)).pinned is True


def test_replacing_declaration_and_policy_together_is_caught_only_by_the_pin(tmp_path):
    original = make(tmp_path, GOOD_F)
    pin = sha(original)
    other_f = jl(entry(IDS[2], "STALE_ACADEMIC_YEAR"))
    make(tmp_path, other_f, declaration(other_f))  # coherent replacement of both files
    assert resolve(tmp_path).outcome is Outcome.APPLY
    assert verdicts(resolve(tmp_path, pin=pin)) == {"P9"}


def test_the_pin_judges_an_unparseable_declaration_too(tmp_path):
    make(tmp_path, GOOD_F, b"{")
    assert verdicts(resolve(tmp_path, pin=sha(b"{"))) == {"P4"}  # pin matches: only D is wrong
    assert verdicts(resolve(tmp_path, pin="f" * 64)) == {"P4", "P9"}


# ------------------------------------------------------- X8 and the served set


def lineage(*docs: tuple[str, str | None]):
    return [
        (
            number,
            {
                "document_id": doc,
                "topic_slug": "notice",
                "published_at": f"2026-0{number}-01",
                "supersedes": supersedes,
            },
        )
        for number, (doc, supersedes) in enumerate(docs, 1)
    ]


def test_served_is_the_candidates_minus_the_excluded_in_order(tmp_path):
    make(tmp_path, GOOD_F)
    result = resolve(tmp_path)
    selection = sp.served_after_selection(result, [IDS[2], IDS[1], IDS[0]])
    assert selection.served == (IDS[2],)
    assert selection.policy_dropped == (IDS[1], IDS[0])
    assert not selection.refused


def test_no_served_document_is_x8(tmp_path):
    make(tmp_path, GOOD_F)
    selection = sp.served_after_selection(resolve(tmp_path), [IDS[0], IDS[1]])
    assert selection.served == () and selection.refused
    assert [(v.verdict, v.rule, v.code) for v in selection.violations] == [("X8", "X8", "NO_SERVED_DOCUMENTS")]
    assert sp.served_after_selection(resolve(tmp_path), []).refused  # nothing to serve at all


def test_legacy_judges_no_served_set(tmp_path):
    result = resolve(tmp_path, required=False)
    assert result.outcome is Outcome.LEGACY
    selection = sp.served_after_selection(result, IDS)
    assert selection.served == IDS and selection.policy_dropped == () and not selection.refused
    assert sp.served_after_selection(result, []).served == () and not sp.served_after_selection(result, []).refused


def test_an_excluded_successor_does_not_bring_back_its_predecessor(tmp_path):
    # doc-a-2026 <- doc-b-2026. The selection runs over every record first.
    records = lineage((IDS[0], None), (IDS[1], IDS[0]), (IDS[2], None))
    active = select_active(records).active_ids
    assert active == (IDS[1], IDS[2])  # doc-a-2026 is superseded
    make(tmp_path, jl(entry(IDS[1], "STALE_ACADEMIC_YEAR")))
    selection = sp.served_after_selection(resolve(tmp_path, records=records), active)
    assert selection.served == (IDS[2],)
    assert selection.policy_dropped == (IDS[1],)
    assert IDS[0] not in selection.served  # the predecessor stays out
    # Were it excluded and nothing else left, the policy refuses rather than guesses.
    only = lineage((IDS[0], None), (IDS[1], IDS[0]))
    make(tmp_path, jl(entry(IDS[1], "STALE_ACADEMIC_YEAR")))
    refused = sp.served_after_selection(
        resolve(tmp_path, records=only), select_active(only).active_ids
    )
    assert refused.served == () and refused.refused


def test_the_policy_set_and_the_dropped_set_are_different_sets(tmp_path):
    """`resolution.excluded` is every F entry; `policy_dropped` only those that were still candidates.

    doc-a-2026 <- doc-b-2026, and doc-c-2026 stands alone. F lists doc-a-2026
    (already superseded, so not a candidate) and doc-c-2026 (an active candidate).
    """
    records = lineage((IDS[0], None), (IDS[1], IDS[0]), (IDS[2], None))
    active = select_active(records).active_ids
    assert active == (IDS[1], IDS[2])
    make(tmp_path, jl(entry(IDS[0], "STALE_ACADEMIC_YEAR"), entry(IDS[2], "POLICY_HOLD")))
    resolution = resolve(tmp_path, records=records)
    selection = sp.served_after_selection(resolution, active)

    assert resolution.excluded_ids == {IDS[0], IDS[2]} and len(resolution.excluded) == 2
    assert selection.policy_dropped == (IDS[2],)  # policy set ∩ active candidates
    assert selection.served == (IDS[1],)
    assert len(selection.policy_dropped) < len(resolution.excluded)
    # A document that is both superseded and excluded is in neither the served nor the dropped set.
    assert IDS[0] not in selection.served and IDS[0] not in selection.policy_dropped
    # ADR-011 §3.11: indexed = documents − |excluded ∪ superseded|, counting that document once.
    superseded = {IDS[0]}
    assert len(IDS) - len(resolution.excluded_ids | superseded) == len(selection.served)
    # Subtracting the two counts separately would count it twice.
    assert len(IDS) - len(resolution.excluded) - len(superseded) != len(selection.served)


# --------------------------------------------------------- byte consistency


def test_each_file_is_read_exactly_once(tmp_path, monkeypatch):
    make(tmp_path, GOOD_F)
    calls: list[str] = []

    def spy(real, path):
        calls.append(path.name)
        return real(path)

    interpose_reads(monkeypatch, spy)
    assert resolve(tmp_path, pin=None).outcome is Outcome.APPLY
    assert calls == [DECL, EXCL]
    calls.clear()
    put(tmp_path, DECL, b"{")  # a refusal at D never reads F
    assert resolve(tmp_path).refused
    assert calls == [DECL]
    calls.clear()
    assert resolve(tmp_path, required=False).refused  # P1: presence only, no read
    assert calls == []


def test_the_judged_bytes_are_the_bytes_that_were_read(tmp_path, monkeypatch):
    original_d = make(tmp_path, GOOD_F)
    swapped = {DECL: b"{}", EXCL: b"not the policy\n"}

    def read_then_replace(real, path):
        data = real(path)
        path.write_bytes(swapped[path.name])  # the file changes after it was read
        return data

    interpose_reads(monkeypatch, read_then_replace)
    result = resolve(tmp_path, pin=sha(original_d))
    # What was decided is what was read: the original, valid, pinned policy.
    assert result.outcome is Outcome.APPLY and result.pinned
    assert result.declaration_sha256 == sha(original_d)
    assert result.exclusions_sha256 == sha(GOOD_F)
    assert result.excluded_ids == {IDS[0], IDS[1]}
    # A second look reads what is on disk now.
    monkeypatch.undo()
    assert resolve(tmp_path).refused


def test_the_hash_is_over_the_stored_bytes_not_a_normalised_copy(tmp_path):
    f_bytes = GOOD_F.replace(b"\n", b"\r\n")
    make(tmp_path, f_bytes)
    result = resolve(tmp_path)
    assert result.outcome is Outcome.APPLY
    assert result.exclusions_sha256 == sha(f_bytes) != sha(GOOD_F)
    # A declaration that hashed the LF form does not describe the CRLF file.
    make(tmp_path, f_bytes, declaration(f_bytes, sha256=sha(GOOD_F)))
    assert verdicts(resolve(tmp_path)) == {"P7"}


def test_the_resolver_takes_s_and_p_from_its_arguments_not_the_environment(tmp_path, monkeypatch):
    """The variables that carry S and P in production are read by settings loading, not here."""
    required_var = "DASK_CORPUS_EXCLUSIONS_REQUIRED"
    pin_var = "DASK_CORPUS_SERVING_POLICY_SHA256"
    monkeypatch.setenv(required_var, "true")
    monkeypatch.setenv(pin_var, "a" * 64)
    assert resolve(tmp_path, required=False).outcome is Outcome.LEGACY  # the argument wins
    monkeypatch.setenv(required_var, "false")
    monkeypatch.delenv(pin_var)
    assert verdicts(resolve(tmp_path, required=True)) == {"P3"}


# ------------------------------------------------ Pilot and the existing paths


def test_the_pilot_package_is_legacy():
    pilot = m1_baseline.CORPUS_DIR
    assert not (pilot / DECL).exists() and not (pilot / EXCL).exists()  # Pilot is never given a policy
    records, errors = read_manifest(pilot)
    assert not errors
    result = sp.resolve_serving_policy(pilot, records, required=False, pin=None)
    assert result.outcome is Outcome.LEGACY and result.violations == () and result.excluded == ()
    served = sp.served_after_selection(result, [record["document_id"] for _, record in records])
    assert len(served.served) == len(records) and not served.refused


def test_requiring_a_policy_of_the_pilot_is_refused():
    records, _ = read_manifest(m1_baseline.CORPUS_DIR)
    result = sp.resolve_serving_policy(m1_baseline.CORPUS_DIR, records, required=True, pin=None)
    assert verdicts(result) == {"P3"}


def tiny_package(root: Path) -> Path:
    content = b"%PDF-1.4 tiny"
    (root / "raw").mkdir(parents=True)
    (root / "raw/a.pdf").write_bytes(content)
    record = {
        "document_id": "notice-2026", "topic_slug": "notice", "title": "t", "source_type": "PDF",
        "source_url": "https://example.test/a", "source_attachment_name": "a.pdf",
        "published_at": "2026-01-01", "target_academic_year": 2026, "local_path": "raw/a.pdf",
        "sha256": sha(content), "size_bytes": len(content), "supersedes": None,
    }
    (root / "manifest.jsonl").write_text(json.dumps(record) + "\n", encoding="utf-8")
    (root / "corpus-scope.yaml").write_text("corpus_version: tiny\n", encoding="utf-8")
    return root


POLICY_FILES = {
    "no policy files": {},
    "valid policy files": {DECL: dj(), EXCL: GOOD_F},
    "garbage policy files": {DECL: b"\xff not json", EXCL: b"\xff\xfe"},
    "empty policy files": {DECL: b"", EXCL: b""},
    "policy directories": {DECL: None, EXCL: None},
}


def canonical_verdict(package: Path) -> tuple[bool, list[str]]:
    completed = subprocess.run(
        [sys.executable, str(CANONICAL), "validate", "--corpus", str(package)],
        capture_output=True, text=True, timeout=60, check=False,
    )
    errors = [l.removeprefix("ERROR: ") for l in completed.stderr.splitlines() if l.startswith("ERROR: ")]
    return completed.returncode == 0, errors


@pytest.mark.parametrize("case", POLICY_FILES, ids=list(POLICY_FILES))
def test_policy_files_do_not_change_the_m_series_verdict_or_the_evaluation_loader(tmp_path, case):
    """Permanent (ADR-011 §3.9, §3.12): `serving-policy.json` and `index-exclusions.jsonl`
    are invisible to the runtime and canonical M-series validators and to
    `load_corpus_package`, the loader the evaluation runners call. Whatever
    `bootstrap.load_corpus` does with them is the next step's business and is not
    pinned here."""
    bare = tiny_package(tmp_path / "bare")
    package = tiny_package(tmp_path / "package")
    for name, data in POLICY_FILES[case].items():
        if data is None:
            (package / name).mkdir()
        else:
            (package / name).write_bytes(data)

    assert validate_corpus_package(package) == validate_corpus_package(bare) == []
    assert canonical_verdict(package) == canonical_verdict(bare) == (True, [])
    assert load_corpus_package(package / "manifest.jsonl") == load_corpus_package(
        bare / "manifest.jsonl"
    )
