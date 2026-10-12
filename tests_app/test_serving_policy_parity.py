"""Runtime, preflight and `corpus_check` must reach the same verdict on the same package.

All three read the corpus through `bootstrap.load_corpus`, so they share one
implementation of the ADR-011 rules. That makes agreement likely, not guaranteed:
each caller chooses the arguments, reads the settings and turns the result into its
own output. A path that forgot a setting, kept a `load_corpus_package` branch, or
described the sets with another formula would still "use the same function". So this
file observes all three from the outside on identical inputs and compares:

  * the call each made to `load_corpus` (same package, same three settings);
  * the verdict: LEGACY / APPLY / REFUSE, and for a refusal every violation
    (verdict, rule, code) as that tool prints it;
  * the sets: manifest, ADR-009 active, policy-excluded, served;
  * what each tool *shows*: the runtime's index and registry, preflight's counts,
    `corpus_check`'s ACTIVE / INACTIVE / EXCLUDED labels and what it parsed.

The first test enumerates every combination of ADR-011's truth table.
"""

from __future__ import annotations

import itertools
import re
from dataclasses import dataclass
from pathlib import Path

import pytest

from dask.composition_root import wiring
from dask.composition_root import corpus_check as corpus_check_module
from dask.composition_root.bootstrap import LoadedCorpus, load_corpus
from dask.composition_root.corpus_package import ActiveSelectionError
from dask.composition_root.serving_policy import PolicyOutcome, ServingPolicyError
from dask.composition_root.wiring import build_chat_runtime
from tests_app.test_corpus_check import ScriptedParser, corpus_check_cli, good
from tests_app.test_deploy_preflight import (  # noqa: F401  (fixtures are used by name)
    _command,
    _import,
    preflight,
    runtime_paths,
    shared_python_runtime,
)
from tests_app.test_runtime_composition import HashEmbedding, ScriptedLLM, runtime_settings
from tests_app.test_serving_policy_loading import (
    A,
    B,
    C,
    EXCL,
    DECL,
    FORK,
    HOLD,
    REFUSALS,
    declaration,
    jl,
    package,
    policy,
    sha,
)
from tests_app.test_serving_policy_runtime import plain_text_parser  # noqa: F401  (autouse)

ALL = (A, B, C)
STALE = "STALE_ACADEMIC_YEAR"
S0 = "S0"
LABEL = re.compile(
    r"^\[(PASS|FAIL|WARN|SKIP)\] (\S+) \((\w+)\)(?: (ACTIVE|INACTIVE|EXCLUDED)\b[^:]*)?:", re.M
)


@dataclass(frozen=True)
class Case:
    manifest: Path
    active_only: bool = False
    required: bool = False
    pin: str | None = None

    def env(self) -> dict[str, str]:
        env = {}
        if self.active_only:
            env["DASK_CORPUS_ACTIVE_ONLY"] = "true"
        if self.required:
            env["DASK_CORPUS_EXCLUSIONS_REQUIRED"] = "true"
        if self.pin is not None:
            env["DASK_CORPUS_SERVING_POLICY_SHA256"] = self.pin
        return env

    def kwargs(self) -> dict:
        return {
            "active_only": self.active_only,
            "exclusions_required": self.required,
            "serving_policy_sha256": self.pin,
        }


def recorder(log: list[dict], real=load_corpus):
    """Wrap `load_corpus`: remember what each caller passed and what it got back."""

    def wrapper(path, **kwargs):
        entry = {"path": Path(path), "kwargs": dict(kwargs)}
        log.append(entry)
        try:
            entry["loaded"] = real(path, **kwargs)
        except BaseException as exc:
            entry["error"] = exc
            raise
        return entry["loaded"]

    return wrapper


# ---------------------------------------------------------------- the three observers


@dataclass
class Seen:
    calls: list
    outcome: object = None  # runtime / preflight check / (exit code, lines, parsed ids)
    settings_error: str | None = None


def observe_runtime(case: Case, monkeypatch) -> Seen:
    calls: list[dict] = []
    with monkeypatch.context() as patch:
        patch.setattr(wiring, "load_corpus", recorder(calls))
        try:
            settings = runtime_settings(
                corpus_manifest_path=str(case.manifest),
                corpus_active_only=case.active_only,
                corpus_exclusions_required=case.required,
                corpus_serving_policy_sha256=case.pin,
            )
        except ValueError as exc:
            return Seen(calls, settings_error=str(exc))
        try:
            return Seen(
                calls,
                build_chat_runtime(settings, llm=ScriptedLLM(), embedding=HashEmbedding()),
            )
        except Exception as exc:  # noqa: BLE001 - the refusal is the observation
            return Seen(calls, exc)


def observe_preflight(case: Case, runtime_paths, tmp_path: Path) -> Seen:
    calls: list[dict] = []
    environ = {**runtime_paths, "DASK_CORPUS_MANIFEST_PATH": str(case.manifest), **case.env()}
    checks = preflight.run_preflight(
        environ,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=recorder(calls),
        snapshot_resolver=lambda *_a, **_k: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
    )
    corpus = next(check for check in checks if check.component == "corpus")
    settings_error = corpus.detail if (not corpus.passed and not calls) else None
    return Seen(calls, corpus, settings_error)


def observe_corpus_check(case: Case, monkeypatch, capsys) -> Seen:
    calls: list[dict] = []
    scripted = ScriptedParser({doc: good(doc, 10 + n) for n, doc in enumerate(ALL)})
    with monkeypatch.context() as patch:
        patch.setattr(corpus_check_module, "load_corpus", recorder(calls))
        patch.setattr(corpus_check_cli, "build_parser", lambda _settings: scripted)
        code = corpus_check_cli.main(["--manifest", str(case.manifest)], case.env())
    out = capsys.readouterr().out
    settings_error = out if (code == 1 and not calls) else None
    return Seen(calls, (code, out.splitlines(), scripted.parsed), settings_error)


# ------------------------------------------------------------------ the comparison


def ids(documents) -> tuple[str, ...]:
    return tuple(document.document_id for document in documents)


def labels(lines: list[str]) -> dict[str, str | None]:
    return {match.group(2): match.group(4) for match in LABEL.finditer("\n".join(lines))}


def assert_parity(case: Case, runtime: Seen, pre: Seen, check: Seen) -> str:
    """Compare the three observations of one case; returns the kind of outcome."""
    # 1. Settings: if the settings are invalid, every path refuses on rule S0 and calls nothing.
    if runtime.settings_error is not None:
        assert S0 in runtime.settings_error
        assert S0 in str(pre.settings_error) and S0 in str(check.settings_error)
        assert runtime.calls == pre.calls == check.calls == []
        assert check.outcome[0] == 1 and not pre.outcome.passed
        return "settings"
    assert pre.settings_error is None and check.settings_error is None

    # 2. The same single call: same package, same three settings.
    for seen in (runtime, pre, check):
        assert len(seen.calls) == 1
    assert runtime.calls[0]["kwargs"] == pre.calls[0]["kwargs"] == check.calls[0]["kwargs"] == case.kwargs()
    assert runtime.calls[0]["path"] == pre.calls[0]["path"] == check.calls[0]["path"] == case.manifest
    first, second, third = runtime.calls[0], pre.calls[0], check.calls[0]
    code, lines, parsed = check.outcome

    # 3. A refusal: the same exception, and each tool shows the same causes.
    errors = [entry.get("error") for entry in (first, second, third)]
    if any(errors):
        assert all(errors), "one path refused and another did not"
        kinds = {type(error) for error in errors}
        assert len(kinds) == 1
        assert str(errors[0]) == str(errors[1]) == str(errors[2])
        assert code == 1 and lines[-1] == "CORPUS NOT READY" and parsed == []
        assert not pre.outcome.passed and isinstance(runtime.outcome, type(errors[0]))
        if isinstance(errors[0], ServingPolicyError):
            violations = errors[0].violations
            assert errors[1].violations == errors[2].violations == violations
            assert pre.outcome.detail == str(errors[0])  # verdict, rule, code, as preflight prints them
            assert [l for l in lines if l.startswith("[FAIL] serving policy: ")] == [
                f"[FAIL] serving policy: {violation}" for violation in violations
            ]
            return "refused:" + ",".join(sorted({v.verdict for v in violations}))
        assert isinstance(errors[0], ActiveSelectionError)
        return "selection-refused"

    # 4. A load: identical sets from the three loads, and each tool shows them.
    loaded = [entry["loaded"] for entry in (first, second, third)]
    reference = loaded[0]
    for other in loaded[1:]:
        assert ids(other.documents) == ids(reference.documents)
        assert ids(other.active) == ids(reference.active)
        assert ids(other.served) == ids(reference.served)
        assert ids(other.policy_excluded) == ids(reference.policy_excluded)
        assert ids(other.policy_dropped) == ids(reference.policy_dropped)
        assert other.serving_policy == reference.serving_policy
        assert dict(other.superseded_by) == dict(reference.superseded_by)
    documents, active = ids(reference.documents), set(ids(reference.active))
    served, excluded = set(ids(reference.served)), set(ids(reference.policy_excluded))
    superseded = set(reference.superseded_by)
    # the sets mean what ADR-011 says, computed here rather than read back from the object
    assert served == active - excluded
    assert set(ids(reference.policy_dropped)) == active & excluded
    assert len(documents) - len(excluded | superseded) == len(served)
    assert (reference.serving_policy.outcome is PolicyOutcome.APPLY) == bool(
        case.required
    )

    # runtime: index, registry and the runtime's counts
    rt = runtime.outcome
    held = set(rt.stack.search_index.document_ids)
    assert held == {d for d in ALL if rt.registry.get(d) is not None} == served
    assert {r.document_id for r in rt.indexed} == served and len(rt.indexed) == len(served)
    assert (rt.corpus_document_count, rt.superseded_document_count, rt.excluded_document_count) == (
        len(documents), len(superseded), len(excluded),
    )
    assert rt.serving_policy == reference.serving_policy

    # preflight: the counts it prints, checked against the sets above
    applied = reference.serving_policy.outcome is PolicyOutcome.APPLY
    assert pre.outcome.passed
    detail = pre.outcome.detail
    if applied:
        match = re.fullmatch(
            r"serving_policy=enforced; declaration_sha256=([0-9a-f]{12}); "
            r"exclusions_sha256=([0-9a-f]{12}); entries=(\d+); pin=(matched|unset); "
            r"documents=(\d+); excluded=(\d+); active=(\d+); superseded=(\d+); served=(\d+)",
            detail,
        )
        assert match, detail
        policy_facts = reference.serving_policy
        assert match.group(1) == policy_facts.declaration_sha256[:12]
        assert match.group(2) == policy_facts.exclusions_sha256[:12]
        assert int(match.group(3)) == policy_facts.entries == len(policy_facts.excluded)
        assert match.group(4) == ("matched" if case.pin is not None else "unset")
        assert tuple(int(match.group(n)) for n in range(5, 10)) == (
            len(documents), len(excluded), len(active), len(superseded), len(served),
        )
    elif case.active_only:
        assert detail == (
            "manifest/raw integrity valid; active selection applied; "
            f"documents={len(documents)}; active={len(active)}; superseded={len(superseded)}"
        )
    else:
        assert detail == f"manifest/raw integrity valid; documents={len(documents)}"

    # corpus_check: what it labelled and what it parsed
    assert code == 0 and lines[-1] == "CORPUS READY"
    shown = labels(lines)
    assert tuple(shown) == documents  # every document once, in manifest order
    if applied or case.active_only:
        assert {d for d, label in shown.items() if label == "ACTIVE"} == served
        assert {d for d, label in shown.items() if label == "EXCLUDED"} == excluded
        assert {d for d, label in shown.items() if label == "INACTIVE"} == superseded - excluded
        assert None not in shown.values()
    else:
        assert set(shown.values()) == {None}  # no policy of either kind: no labels, as before
    assert parsed == [d for d in documents if d not in excluded]  # an excluded document is never parsed
    if applied:
        assert lines[-2] == detail  # both tools print the very same line
    return "applied" if applied else "legacy"


def observe_all(case: Case, monkeypatch, capsys, runtime_paths, tmp_path: Path) -> str:
    runtime = observe_runtime(case, monkeypatch)
    pre = observe_preflight(case, runtime_paths, tmp_path)
    check = observe_corpus_check(case, monkeypatch, capsys)
    return assert_parity(case, runtime, pre, check)


# ------------------------------------------------------------------- the truth table


def write_row(root: Path, d: str, f: str, hash_ok: bool, count_ok: bool) -> bytes | None:
    """Files for one truth-table combination, over the package's own document ids."""
    good, bad = (
        jl({"document_id": C, "reason_code": HOLD}),
        jl({"document_id": C, "reason_code": "NOT_A_CODE"}),
    )
    f_bytes = {"valid": good, "invalid": bad}.get(f)
    if f_bytes is not None:
        (root / EXCL).write_bytes(f_bytes)
    described = f_bytes if f_bytes is not None else good
    lines = described.count(b"\n")
    d_bytes = {
        "valid": declaration(
            described,
            sha256=sha(described) if hash_ok else sha(described + b" "),
            entries=lines if count_ok else lines + 1,
        ),
        "invalid": b"{ not json",
        "absent": None,
    }[d]
    if d_bytes is not None:
        (root / DECL).write_bytes(d_bytes)
    return d_bytes


def pin_value(mode: str, d_bytes: bytes | None) -> str | None:
    if mode == "unset":
        return None
    if mode == "ok":
        return sha(d_bytes) if d_bytes is not None else "a" * 64
    return "b" * 64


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


def test_every_truth_table_combination_gets_one_verdict_on_all_three_paths(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths
) -> None:
    from tests_app.test_serving_policy import Outcome, oracle  # the ADR transcribed independently

    kinds: dict[str, int] = {}
    for required, pin_mode, d, f, hash_ok, count_ok in COMBINATIONS:
        root = tmp_path_factory.mktemp("row")
        manifest = package(root)
        d_bytes = write_row(root, d, f, hash_ok, count_ok)
        case = Case(manifest, False, required, pin_value(pin_mode, d_bytes))

        kind = observe_all(case, monkeypatch, capsys, runtime_paths, tmp_path)

        want_outcome, want_verdicts = oracle(required, pin_mode, d, f, hash_ok, count_ok)
        label = (required, pin_mode, d, f, hash_ok, count_ok)
        if want_outcome is Outcome.LEGACY:
            assert kind == "legacy", label
        elif want_outcome is Outcome.APPLY:
            assert kind == "applied", label
        elif want_verdicts == {"S0"}:
            assert kind == "settings", label
        else:
            assert kind == "refused:" + ",".join(sorted(want_verdicts)), label
        kinds[kind.split(":")[0]] = kinds.get(kind.split(":")[0], 0) + 1

    assert len(COMBINATIONS) == 216
    # LEGACY only on row 1 and APPLY only on row 12; every other combination refused somewhere.
    assert kinds["legacy"] == 4  # required false, pin unset, no D, no F: the hash/count flags are free
    assert kinds["applied"] == 2  # row 12: pin unset, and pin matching the declaration
    assert kinds["settings"] == 72  # a pin without required: 1 * 2 pins * 3 D * 3 F * 2 * 2
    assert kinds["refused"] == 216 - 4 - 2 - 72  # every other combination is refused
    assert sum(kinds.values()) == 216


# --------------------------------------------------------- the sets and the settings

LINEAGE_CASES = {
    "an active document": [(C, HOLD)],
    "a successor": [(B, HOLD)],
    "a superseded document": [(A, STALE)],
    "superseded and active": [(A, STALE), (C, HOLD)],
    "a superseded document and its successor": [(A, STALE), (B, HOLD)],
}


@pytest.mark.parametrize("excluded", list(LINEAGE_CASES.values()), ids=list(LINEAGE_CASES))
@pytest.mark.parametrize("active_only", [False, True])
@pytest.mark.parametrize("pinned", [False, True])
def test_the_sets_agree_across_runtime_preflight_and_corpus_check(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths, excluded, active_only, pinned
) -> None:
    root = tmp_path_factory.mktemp("lineage")
    manifest = package(root)
    d_bytes = policy(root, *excluded)
    case = Case(manifest, active_only, True, sha(d_bytes) if pinned else None)
    assert observe_all(case, monkeypatch, capsys, runtime_paths, tmp_path) == "applied"


@pytest.mark.parametrize("active_only", [False, True])
def test_without_a_policy_the_three_paths_agree(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths, active_only
) -> None:
    manifest = package(tmp_path_factory.mktemp("legacy"))
    case = Case(manifest, active_only)
    assert observe_all(case, monkeypatch, capsys, runtime_paths, tmp_path) == "legacy"


@pytest.mark.parametrize("case_name", list(REFUSALS))
@pytest.mark.parametrize("active_only", [False, True])
def test_every_refusal_is_the_same_refusal_on_all_three_paths(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths, case_name, active_only
) -> None:
    root = tmp_path_factory.mktemp("refusal")
    manifest = package(root)
    setup, verdict = REFUSALS[case_name]
    loader_settings = setup(root)
    case = Case(
        manifest,
        active_only,
        bool(loader_settings.get("exclusions_required", False)),
        loader_settings.get("serving_policy_sha256"),
    )
    kind = observe_all(case, monkeypatch, capsys, runtime_paths, tmp_path)
    assert kind == ("settings" if verdict == S0 else f"refused:{verdict}")


@pytest.mark.parametrize(
    ("specs", "excluded", "active_only"),
    [
        ([(A, "2026-01-01", None), (B, "2026-03-01", A), (C, "2026-02-01", None)],
         [(A, HOLD), (B, HOLD), (C, HOLD)], False),
        ([(A, "2026-01-01", None), (B, "2026-03-01", A), (C, "2026-02-01", None)],
         [(B, HOLD), (C, HOLD)], True),
        ([(A, "2026-01-01", None), (B, "2026-03-01", A)], [(B, HOLD)], True),
    ],
    ids=["every document excluded", "every active document excluded", "the only head excluded"],
)
def test_no_served_document_is_refused_alike_on_all_three_paths(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths, specs, excluded, active_only
) -> None:
    root = tmp_path_factory.mktemp("x8")
    manifest = package(root, specs)
    policy(root, *excluded)
    case = Case(manifest, active_only, True)
    assert observe_all(case, monkeypatch, capsys, runtime_paths, tmp_path) == "refused:X8"


def test_a_selection_refusal_after_a_valid_policy_is_the_same_on_all_three_paths(
    tmp_path_factory, tmp_path, monkeypatch, capsys, runtime_paths
) -> None:
    root = tmp_path_factory.mktemp("fork")
    manifest = package(root, FORK)
    policy(root, (C, HOLD))
    refused = Case(manifest, True, True)
    assert observe_all(refused, monkeypatch, capsys, runtime_paths, tmp_path) == "selection-refused"
    # Without active-only no selection rule can refuse the fork, and the three agree on the load.
    assert observe_all(Case(manifest, False, True), monkeypatch, capsys, runtime_paths, tmp_path) == "applied"


def test_the_service_settings_parse_to_the_same_values_in_every_path(
    tmp_path_factory, tmp_path, runtime_paths
) -> None:
    """Runtime, preflight and corpus_check each build `Settings` from the same variables."""
    from dask.composition_root.config import load_settings

    manifest = package(tmp_path_factory.mktemp("settings"))
    d_bytes = policy(manifest.parent, (C, HOLD))
    case = Case(manifest, True, True, sha(d_bytes))
    settings = load_settings({**runtime_paths, "DASK_CORPUS_MANIFEST_PATH": str(manifest), **case.env()})
    runtime_side = runtime_settings(
        corpus_manifest_path=str(manifest), corpus_active_only=True,
        corpus_exclusions_required=True, corpus_serving_policy_sha256=sha(d_bytes),
    )
    for name in ("corpus_active_only", "corpus_exclusions_required", "corpus_serving_policy_sha256"):
        assert getattr(settings, name) == getattr(runtime_side, name)
