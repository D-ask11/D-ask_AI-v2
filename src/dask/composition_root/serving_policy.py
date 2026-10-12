"""Serving-policy resolution — ADR-011 §3.1–§3.6.

A corpus package may declare that it must be served with an index-exclusion
policy. Three independent statements are compared, and any disagreement refuses
the package instead of guessing:

    F  `index-exclusions.jsonl`     which documents are not served
    D  `serving-policy.json`        the package says it needs F, and pins its bytes
    S  `DASK_CORPUS_EXCLUSIONS_REQUIRED`          the operator says F must be applied
    P  `DASK_CORPUS_SERVING_POLICY_SHA256`        the operator pins D (optional)

`resolve_serving_policy` is the single implementation of ADR-011 §3.4's truth
table. It is a pure function over (S, P, the package directory, the manifest
records): it reads no environment variable and applies nothing. The service,
preflight and `corpus_check` are meant to call it through the corpus loader, so
"preflight accepts, the service refuses" cannot arise from two readers of one
policy.

    outcome  LEGACY   S false, no pin, neither D nor F: exactly the behaviour
                      before ADR-011 (every Pilot package)
             APPLY    every statement agrees and every file is valid
             REFUSE   anything else; `violations` lists every cause

Rule vocabulary (ADR-011):

    S0      settings: a pin needs S true, and must be 64 lowercase hex
    D1–D4   the declaration D            reported under verdict P4
    X1–X7   the exclusions file F        reported under verdict P6
    X8      no served document remains   (`served_after_selection`)
    P1–P9   the truth table's verdicts

Each file is read exactly once and the same bytes are hashed and parsed
(ADR-011 §3.5): replacing a file after it was read changes nothing that was
decided. The manifest records are the ones the caller already validated.

Where it is used. `settings_violations` is S0, and `config.Settings` calls it, so
the settings rule has one implementation. `bootstrap.load_corpus` calls
`resolve_serving_policy` after the M-series validation and `served_after_selection`
after the active selection. Not here, on purpose: reading the environment (this
module takes S and P as values), running the active selection, building the
`SourceDocument`s, and what the service, preflight and `corpus_check` do with the
result. The service wiring does not pass the settings yet.

Pure standard library: no framework, no adapter, nothing read beyond the two
package-root files.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from dask.composition_root.corpus_package import ManifestRecords

__all__ = [
    "DECLARATION_NAME",
    "DECLARATION_SCHEMA",
    "EXCLUSIONS_NAME",
    "REASON_CODES",
    "ExcludedDocument",
    "PolicyOutcome",
    "PolicyViolation",
    "ServedSelection",
    "ServingPolicyError",
    "ServingPolicyResolution",
    "resolve_serving_policy",
    "served_after_selection",
    "settings_violations",
]

DECLARATION_NAME = "serving-policy.json"
EXCLUSIONS_NAME = "index-exclusions.jsonl"
DECLARATION_SCHEMA = 1

# ADR-011 §3.2. Adding a code is an ADR revision, not a code change.
REASON_CODES = frozenset(
    {
        "UNPARSEABLE_SCAN",
        "UNSUPPORTED_SOURCE_TYPE",
        "STALE_ACADEMIC_YEAR",
        "POLICY_HOLD",
    }
)

_SHA256 = re.compile(r"[0-9a-f]{64}")
_DECLARATION_KEYS = frozenset({"schema", "index_exclusions"})
_DECLARED_FILE_KEYS = frozenset({"file", "sha256", "entries"})
_ENTRY_REQUIRED = frozenset({"document_id", "reason_code"})
_ENTRY_ALLOWED = _ENTRY_REQUIRED | {"note"}

# Report order: the verdict first (the truth table's order), then the cause.
_VERDICT_RANK = {
    verdict: rank
    for rank, verdict in enumerate(
        ("S0", "P1", "P2", "P3", "P4", "P5", "P6", "P7", "P8", "P9", "X8")
    )
}


class PolicyOutcome(StrEnum):
    LEGACY = "LEGACY"
    APPLY = "APPLY"
    REFUSE = "REFUSE"


@dataclass(frozen=True, slots=True)
class PolicyViolation:
    """One reason a package is refused.

    `verdict` is the truth-table row's rule (S0, P1–P9) or `X8`. For the two
    rows that are about a file's content, `rule` is the finer rule that was
    broken (D1–D4 under P4, X1–X7 under P6); otherwise `rule == verdict`. `code`
    is the machine-readable cause and `detail` the sentence for an operator.
    """

    verdict: str
    rule: str
    code: str
    detail: str
    document_id: str | None = None
    line: int | None = None

    def __str__(self) -> str:
        head = self.verdict if self.rule == self.verdict else f"{self.verdict}/{self.rule}"
        where = ""
        if self.line is not None:
            where += f" line {self.line}"
        if self.document_id is not None:
            where += f" [{self.document_id}]"
        return f"{head} {self.code}{where}: {self.detail}"

    def _order(self) -> tuple[int, int, int, str, str]:
        # ADR-011 §3.6: line-bound errors by (line, rule); the semantic ones
        # (X5–X8) by document_id, so a reordered file reports the same list.
        semantic = self.rule in ("X5", "X6", "X7", "X8")
        return (
            _VERDICT_RANK[self.verdict],
            1 if semantic else 0,
            0 if semantic else (self.line or 0),
            (self.document_id or "") if semantic else "",
            self.rule,
        )


@dataclass(frozen=True, slots=True)
class ExcludedDocument:
    document_id: str
    reason_code: str
    note: str | None = None


class ServingPolicyError(ValueError):
    """A refused package. Every violation is listed, none is chosen over another."""

    def __init__(self, violations: tuple[PolicyViolation, ...]) -> None:
        self.violations = violations
        super().__init__(
            f"serving policy refused ({len(violations)} violation(s)): "
            + "; ".join(str(violation) for violation in violations)
        )


@dataclass(frozen=True, slots=True)
class ServingPolicyResolution:
    """The outcome of ADR-011 §3.4 for one package and one set of settings.

    The hashes and `entries` are filled in as far as the files were read, also on
    a refusal, so an operator can see which bytes were judged. `entries` is the
    number of lines of F. `pinned` is true only when a pin was given and matched.

    `excluded` is the **whole policy set**: every entry of F, in file order,
    whether or not the active selection has already left that document out (a
    document can be both superseded and excluded). Its length is what the log's
    `excluded_document_count` means (ADR-011 §3.11). It is not the number of
    documents the policy removed from the served set; for that see
    `ServedSelection.policy_dropped`.
    """

    outcome: PolicyOutcome
    violations: tuple[PolicyViolation, ...] = ()
    excluded: tuple[ExcludedDocument, ...] = ()
    declaration_sha256: str | None = None
    exclusions_sha256: str | None = None
    entries: int | None = None
    pinned: bool = False

    @property
    def refused(self) -> bool:
        return self.outcome is PolicyOutcome.REFUSE

    @property
    def excluded_ids(self) -> frozenset[str]:
        return frozenset(entry.document_id for entry in self.excluded)

    def raise_if_refused(self) -> ServingPolicyResolution:
        if self.refused:
            raise ServingPolicyError(self.violations)
        return self


@dataclass(frozen=True, slots=True)
class ServedSelection:
    """ADR-011 §3.7 step 5: the active candidates minus the policy's exclusions.

    `served` is what is indexed. `policy_dropped` is the **intersection** of the
    active candidates and the policy set: only the documents the policy itself
    removed from the served set. A document the active selection had already
    left out (superseded) is not in it even if F lists it, so
    `len(policy_dropped) <= len(ServingPolicyResolution.excluded)`. Do not use
    one for the other (ADR-011 §3.11: `indexed = documents − |excluded ∪ superseded|`).
    """

    served: tuple[str, ...]
    policy_dropped: tuple[str, ...]
    violations: tuple[PolicyViolation, ...] = ()

    @property
    def refused(self) -> bool:
        return bool(self.violations)


# ------------------------------------------------------------------ public API


def resolve_serving_policy(
    package: str | Path,
    records: ManifestRecords,
    *,
    required: bool,
    pin: str | None,
) -> ServingPolicyResolution:
    """Judge `package` against ADR-011's truth table; never raise for a policy fault.

    `records` are the manifest records the caller already read and validated
    (`corpus_package.read_manifest` / `validate_records`); X5 and X6 are judged
    against them. `required` is S and `pin` is P, passed in as values: this
    function never looks at the environment.
    """
    if not isinstance(required, bool):
        raise TypeError("required must be a bool")
    if pin is not None and not isinstance(pin, str):
        raise TypeError("pin must be a string or None")
    package = Path(package)

    settings = settings_violations(required, pin)
    if settings:
        # Row 4 is refused where settings load; no file is read for it.
        return _refuse(settings)
    if not required:
        return _resolve_not_required(package)
    return _resolve_required(package, records, pin)


def served_after_selection(
    resolution: ServingPolicyResolution, candidate_ids: Iterable[str]
) -> ServedSelection:
    """ADR-011 §3.7 steps 4–5: served = active candidates that are not excluded.

    `candidate_ids` are the documents the active selection kept (all documents
    when it is off). The caller selects over **every** manifest record first, so
    an excluded successor never brings its predecessor back. With a policy in
    force, an empty result is `X8`. Without one (LEGACY) nothing is excluded and
    nothing is judged.
    """
    if resolution.refused:
        raise ValueError("a refused serving policy has no served set")
    candidates = tuple(candidate_ids)
    excluded_ids = resolution.excluded_ids
    served = tuple(doc for doc in candidates if doc not in excluded_ids)
    dropped = tuple(doc for doc in candidates if doc in excluded_ids)
    violations: tuple[PolicyViolation, ...] = ()
    if resolution.outcome is PolicyOutcome.APPLY and not served:
        violations = (
            PolicyViolation(
                "X8",
                "X8",
                "NO_SERVED_DOCUMENTS",
                "no document remains to serve after the exclusions and the active selection",
            ),
        )
    return ServedSelection(served=served, policy_dropped=dropped, violations=violations)


# ------------------------------------------------------------------- resolution


def settings_violations(
    required: bool, pin: str | None, *, manifest_configured: bool = True
) -> list[PolicyViolation]:
    """ADR-011 `S0`: what is wrong with S and P alone, before any file is looked at.

    `manifest_configured` is whether a corpus manifest is configured at all; the
    resolver always has a package, so it leaves the default. Settings loading
    passes the real answer, because `REQUIRED` without a corpus to apply it to is
    a settings fault, not a missing file.
    """
    found: list[PolicyViolation] = []
    if pin is not None and not (isinstance(pin, str) and _SHA256.fullmatch(pin)):
        found.append(
            PolicyViolation(
                "S0", "S0", "PIN_NOT_SHA256", "the serving-policy pin must be 64 lowercase hex"
            )
        )
    if pin is not None and not required:
        found.append(
            PolicyViolation(
                "S0",
                "S0",
                "PIN_WITHOUT_REQUIRED",
                "a serving-policy pin requires the exclusions to be required",
            )
        )
    if required and not manifest_configured:
        found.append(
            PolicyViolation(
                "S0",
                "S0",
                "REQUIRED_WITHOUT_MANIFEST",
                "the exclusions are required but no corpus manifest is configured to apply them to",
            )
        )
    return found


def _resolve_not_required(package: Path) -> ServingPolicyResolution:
    # S false: presence alone is judged. Neither file's content is read, so a
    # LEGACY package costs no read and an unenforced policy is never half-parsed.
    declared = os.path.lexists(package / DECLARATION_NAME)
    excluded = os.path.lexists(package / EXCLUSIONS_NAME)
    if declared:
        return _refuse(
            [
                PolicyViolation(
                    "P1",
                    "P1",
                    "DECLARATION_NOT_ENFORCED",
                    f"the package declares a serving policy ({DECLARATION_NAME}) "
                    "but the exclusions are not required by the settings",
                )
            ]
        )
    if excluded:
        return _refuse(
            [
                PolicyViolation(
                    "P2",
                    "P2",
                    "POLICY_UNDECLARED",
                    f"{EXCLUSIONS_NAME} exists without a declaration ({DECLARATION_NAME}) "
                    "and the exclusions are not required by the settings",
                )
            ]
        )
    return ServingPolicyResolution(outcome=PolicyOutcome.LEGACY)


def _resolve_required(
    package: Path, records: ManifestRecords, pin: str | None
) -> ServingPolicyResolution:
    declaration = _read_once(package, DECLARATION_NAME)
    if declaration.state == "absent":
        return _refuse(
            [
                PolicyViolation(
                    "P3",
                    "P3",
                    "DECLARATION_MISSING",
                    f"the exclusions are required but the package has no {DECLARATION_NAME}",
                )
            ]
        )

    violations: list[PolicyViolation] = []
    declaration_sha = _sha256(declaration.data) if declaration.data is not None else None
    pinned = False
    if pin is not None and declaration_sha is not None:
        if declaration_sha == pin:
            pinned = True
        else:
            violations.append(
                PolicyViolation(
                    "P9",
                    "P9",
                    "PIN_MISMATCH",
                    f"{DECLARATION_NAME} (sha256 {declaration_sha[:12]}) is not the declaration "
                    f"the operator pinned ({pin[:12]})",
                )
            )

    declared, declaration_violations = _parse_declaration(declaration)
    violations.extend(declaration_violations)
    if declared is None:
        return _refuse(violations, declaration_sha=declaration_sha, pinned=pinned)

    exclusions = _read_once(package, declared.file)
    if exclusions.state == "absent":
        violations.append(
            PolicyViolation(
                "P5",
                "P5",
                "POLICY_FILE_MISSING",
                f"{DECLARATION_NAME} declares {declared.file} but it is missing",
            )
        )
        return _refuse(violations, declaration_sha=declaration_sha, pinned=pinned)

    file_violations, entries, lines, exclusions_sha = _check_exclusions(
        exclusions, declared, _manifest_ids(records)
    )
    violations.extend(file_violations)
    if violations:
        return _refuse(
            violations,
            declaration_sha=declaration_sha,
            exclusions_sha=exclusions_sha,
            entries=lines,
            pinned=pinned,
        )
    return ServingPolicyResolution(
        outcome=PolicyOutcome.APPLY,
        excluded=tuple(entries),
        declaration_sha256=declaration_sha,
        exclusions_sha256=exclusions_sha,
        entries=lines,
        pinned=pinned,
    )


def _refuse(
    violations: list[PolicyViolation],
    *,
    declaration_sha: str | None = None,
    exclusions_sha: str | None = None,
    entries: int | None = None,
    pinned: bool = False,
) -> ServingPolicyResolution:
    ordered = tuple(sorted(violations, key=PolicyViolation._order))
    return ServingPolicyResolution(
        outcome=PolicyOutcome.REFUSE,
        violations=ordered,
        declaration_sha256=declaration_sha,
        exclusions_sha256=exclusions_sha,
        entries=entries,
        pinned=pinned,
    )


# ------------------------------------------------------------------ file access


@dataclass(frozen=True, slots=True)
class _Read:
    """One look at a package-root file. `data` is set only when it was read."""

    state: str  # absent | ok | not_regular | escapes | unreadable
    data: bytes | None = None
    detail: str = ""


def _read_bytes(path: Path) -> bytes:
    """The one place a policy file's bytes are read. Tests count and interpose here."""
    return path.read_bytes()


def _read_once(package: Path, name: str) -> _Read:
    path = package / name
    if not os.path.lexists(path):
        return _Read("absent")
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:  # dangling symlink, symlink loop
        return _Read("not_regular", detail=f"cannot be resolved ({type(exc).__name__})")
    if not resolved.is_relative_to(package.resolve()):
        return _Read("escapes", detail="resolves outside the package")
    if not resolved.is_file():
        return _Read("not_regular", detail="is not a regular file")
    try:
        return _Read("ok", data=_read_bytes(resolved))
    except OSError as exc:
        return _Read("unreadable", detail=f"cannot be read ({type(exc).__name__})")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _manifest_ids(records: ManifestRecords) -> frozenset[str]:
    return frozenset(
        record["document_id"]
        for _, record in records
        if isinstance(record, dict) and isinstance(record.get("document_id"), str)
    )


# ---------------------------------------------------------------- strict JSON


class _Duplicates:
    """The objects of one parse that repeated a key, with the repeated keys."""

    def __init__(self) -> None:
        self.found: list[tuple[dict[str, Any], tuple[str, ...]]] = []

    def hook(self, pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        repeated: list[str] = []
        for key, value in pairs:
            if key in result and key not in repeated:
                repeated.append(key)
            result[key] = value
        if repeated:
            self.found.append((result, tuple(repeated)))
        return result


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not valid JSON")


def _loads(text: str) -> tuple[Any, _Duplicates]:
    """`json.loads` that reports repeated keys instead of keeping the last one."""
    duplicates = _Duplicates()
    value = json.loads(
        text, object_pairs_hook=duplicates.hook, parse_constant=_reject_constant
    )
    return value, duplicates


def _is_int(value: Any) -> bool:
    return type(value) is int  # a bool is not an integer here


# ---------------------------------------------------------------- declaration D


@dataclass(frozen=True, slots=True)
class _Declared:
    file: str
    sha256: str
    entries: int


def _d(rule: str, code: str, detail: str) -> PolicyViolation:
    return PolicyViolation("P4", rule, code, detail)


def _parse_declaration(read: _Read) -> tuple[_Declared | None, list[PolicyViolation]]:
    """ADR-011 §3.3 `D1`–`D4`. `(None, violations)` when D is not valid."""
    name = DECLARATION_NAME
    if read.data is None:
        return None, [_d("D1", read.state.upper(), f"{name} {read.detail}")]
    try:
        text = read.data.decode("utf-8")
    except UnicodeDecodeError:
        return None, [_d("D1", "NOT_UTF8", f"{name} is not UTF-8")]
    try:
        document, duplicates = _loads(text)
    except ValueError as exc:
        return None, [_d("D2", "INVALID_JSON", f"{name} is not valid JSON ({exc})")]
    if not isinstance(document, dict):
        return None, [_d("D2", "NOT_OBJECT", f"{name} is not a JSON object")]

    violations: list[PolicyViolation] = []
    inner = document.get("index_exclusions")
    for obj, keys in duplicates.found:
        # A repeated key is judged where it sits in the declaration: in the
        # top-level object (D3) or in the real `index_exclusions` object (D4).
        # An object inside any other value (an unknown key's value, `schema`,
        # a list under `index_exclusions`) is not D4's: that value is already
        # refused by its own rule (D3 unknown key / bad schema, D4 bad type).
        if obj is document:
            rule = "D3"
        elif isinstance(inner, dict) and obj is inner:
            rule = "D4"
        else:
            continue
        for key in keys:
            violations.append(_d(rule, "DUPLICATE_KEY", f"{name} repeats the key {key!r}"))

    for key in sorted(_DECLARATION_KEYS - document.keys()):
        violations.append(_d("D3", "MISSING_KEY", f"{name} lacks the key {key!r}"))
    for key in sorted(document.keys() - _DECLARATION_KEYS):
        violations.append(_d("D3", "UNKNOWN_KEY", f"{name} has the unknown key {key!r}"))
    if "schema" in document and not (
        _is_int(document["schema"]) and document["schema"] == DECLARATION_SCHEMA
    ):
        violations.append(
            _d("D3", "BAD_SCHEMA", f"{name} schema must be the integer {DECLARATION_SCHEMA}")
        )

    if "index_exclusions" in document:
        if not isinstance(inner, dict):
            violations.append(_d("D4", "BAD_TYPE", f"{name} index_exclusions is not an object"))
        else:
            for key in sorted(_DECLARED_FILE_KEYS - inner.keys()):
                violations.append(
                    _d("D4", "MISSING_KEY", f"{name} index_exclusions lacks the key {key!r}")
                )
            for key in sorted(inner.keys() - _DECLARED_FILE_KEYS):
                violations.append(
                    _d("D4", "UNKNOWN_KEY", f"{name} index_exclusions has the unknown key {key!r}")
                )
            if "file" in inner and inner["file"] != EXCLUSIONS_NAME:
                violations.append(
                    _d("D4", "BAD_FILE", f"{name} file must be exactly {EXCLUSIONS_NAME!r}")
                )
            if "sha256" in inner and not (
                isinstance(inner["sha256"], str) and _SHA256.fullmatch(inner["sha256"])
            ):
                violations.append(
                    _d("D4", "BAD_SHA256", f"{name} sha256 must be 64 lowercase hex")
                )
            if "entries" in inner and not (_is_int(inner["entries"]) and inner["entries"] >= 1):
                violations.append(
                    _d("D4", "BAD_ENTRIES", f"{name} entries must be an integer of at least 1")
                )

    if violations:
        return None, violations
    return (
        _Declared(file=inner["file"], sha256=inner["sha256"], entries=inner["entries"]),
        [],
    )


# ----------------------------------------------------------- exclusions file F


def _x(rule: str, code: str, detail: str, **where: Any) -> PolicyViolation:
    return PolicyViolation("P6", rule, code, detail, **where)


def _line_count(data: bytes) -> int:
    """Lines of F as ADR-011 §3.3 counts them: records separated by `\\n`, the last
    one needing no newline. `splitlines` is not used: it also splits on characters
    that are legal inside a JSON string."""
    return data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)


def _check_exclusions(
    read: _Read, declared: _Declared, manifest_ids: frozenset[str]
) -> tuple[list[PolicyViolation], list[ExcludedDocument], int | None, str | None]:
    """P5–P8 and `X1`–`X7` for F, judged against what D declared.

    Returns (violations, excluded entries, line count, sha256 of the bytes read).
    """
    name = declared.file
    if read.data is None:
        return [_x("X1", read.state.upper(), f"{name} {read.detail}")], [], None, None

    data = read.data
    sha = _sha256(data)
    lines = _line_count(data)
    violations: list[PolicyViolation] = []
    if sha != declared.sha256:
        violations.append(
            PolicyViolation(
                "P7",
                "P7",
                "POLICY_HASH_MISMATCH",
                f"{name} (sha256 {sha[:12]}) is not the file {DECLARATION_NAME} declared "
                f"({declared.sha256[:12]})",
            )
        )
    if lines != declared.entries:
        violations.append(
            PolicyViolation(
                "P8",
                "P8",
                "POLICY_ENTRY_COUNT_MISMATCH",
                f"{name} has {lines} line(s) but {DECLARATION_NAME} declared {declared.entries}",
            )
        )

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        violations.append(_x("X1", "NOT_UTF8", f"{name} is not UTF-8"))
        return violations, [], lines, sha

    # An empty file has no line at all (not one blank line): that is `X7`, not `X2`.
    pieces = text.split("\n") if text else []
    if text.endswith("\n"):
        pieces.pop()

    # Two different counts (ADR-011 `X7`): the physical non-blank lines, and the
    # valid policy objects among them. A line is a valid object when it is a JSON
    # object that passes X2, X3 and X4. X5 and X6 relate objects to the manifest
    # and to each other; they do not make an object invalid.
    valid: list[dict[str, Any]] = []
    seen: dict[str, list[int]] = {}
    non_blank = 0
    for number, raw in enumerate(pieces, 1):
        if raw.strip() == "":
            violations.append(_x("X2", "BLANK_LINE", f"{name} has a blank line", line=number))
            continue
        non_blank += 1
        try:
            entry, duplicates = _loads(raw)
        except ValueError as exc:
            violations.append(
                _x("X2", "INVALID_JSON", f"{name} line is not valid JSON ({exc})", line=number)
            )
            continue
        if not isinstance(entry, dict):
            violations.append(
                _x("X2", "NOT_OBJECT", f"{name} line is not a JSON object", line=number)
            )
            continue

        line_start = len(violations)
        for obj, keys in duplicates.found:
            if obj is not entry:
                continue  # inside a value: that value's own X3 (type, unknown key) refuses it
            for key in keys:
                violations.append(
                    _x("X3", "DUPLICATE_KEY", f"the key {key!r} is repeated", line=number)
                )
        for key in sorted(_ENTRY_REQUIRED - entry.keys()):
            violations.append(_x("X3", "MISSING_KEY", f"lacks the key {key!r}", line=number))
        for key in sorted(entry.keys() - _ENTRY_ALLOWED):
            violations.append(_x("X3", "UNKNOWN_KEY", f"has the unknown key {key!r}", line=number))
        document_id = entry.get("document_id")
        reason = entry.get("reason_code")
        if "document_id" in entry and not (isinstance(document_id, str) and document_id):
            violations.append(
                _x("X3", "BAD_TYPE", "document_id must be a non-empty string", line=number)
            )
        if "reason_code" in entry and not isinstance(reason, str):
            violations.append(_x("X3", "BAD_TYPE", "reason_code must be a string", line=number))
        elif isinstance(reason, str) and reason not in REASON_CODES:
            violations.append(
                _x(
                    "X4",
                    "INVALID_REASON_CODE",
                    f"reason_code {reason!r} is not one of {sorted(REASON_CODES)}",
                    document_id=document_id if isinstance(document_id, str) else None,
                    line=number,
                )
            )
        note = entry.get("note")
        if "note" in entry and not (isinstance(note, str) and note):
            violations.append(
                _x("X3", "BAD_TYPE", "note must be a non-empty string when present", line=number)
            )

        if len(violations) == line_start:
            valid.append(entry)
        if isinstance(document_id, str) and document_id:
            seen.setdefault(document_id, []).append(number)

    for document_id in sorted(seen):
        if document_id not in manifest_ids:
            violations.append(
                _x(
                    "X5",
                    "UNKNOWN_DOCUMENT_ID",
                    f"{document_id!r} is not a document of this package's manifest",
                    document_id=document_id,
                    line=seen[document_id][0],
                )
            )
        if len(seen[document_id]) > 1:
            where = ", ".join(str(n) for n in seen[document_id])
            violations.append(
                _x(
                    "X6",
                    "DUPLICATE_DOCUMENT_ID",
                    f"{document_id!r} appears on lines {where}",
                    document_id=document_id,
                    line=seen[document_id][1],
                )
            )
    if not valid:
        violations.append(
            _x(
                "X7",
                "NO_ENTRIES",
                f"{name} contains no valid policy object ({non_blank} non-blank line(s) read); "
                "an empty file cannot be told from a truncated one",
            )
        )

    # Entries are built only from a file with no violation at all, so every
    # line in `valid` carries a valid document_id, reason_code and note.
    entries = (
        []
        if violations
        else [
            ExcludedDocument(entry["document_id"], entry["reason_code"], entry.get("note"))
            for entry in valid
        ]
    )
    return violations, entries, lines, sha
