"""ADR-011 in `scripts/deploy/corpus_check.py` and `composition_root.corpus_check`.

`corpus_check` takes the service's own settings, hands them to the service's own
`bootstrap.load_corpus`, and labels every document ACTIVE, INACTIVE or EXCLUDED.
A document the policy excludes is never parsed or chunked, but it still went through
the manifest and raw integrity check. The scripted parser records what it was asked
to parse, so "not parsed" is observed, not assumed.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dask.composition_root.corpus_check import (
    ACTIVE,
    EXCLUDED,
    INACTIVE,
    check_corpus,
    serving_policy_summary,
)
from dask.composition_root.bootstrap import load_corpus
from tests_app.test_corpus_check import ScriptedParser, corpus_check_cli, good
from tests_app.test_serving_policy_loading import (
    A,
    B,
    C,
    DECL,
    FORK,
    HOLD,
    REFUSALS,
    package,
    policy,
    sha,
)

STALE = "STALE_ACADEMIC_YEAR"
ENFORCED = {"DASK_CORPUS_EXCLUSIONS_REQUIRED": "true"}
BEHAVIOUR = {A: good(A, 900), B: good(B, 10), C: good(C, 1700)}


def run_cli(monkeypatch, manifest: Path, environ: dict, behaviour: dict | None = None):
    scripted = ScriptedParser(BEHAVIOUR if behaviour is None else behaviour)
    monkeypatch.setattr(corpus_check_cli, "build_parser", lambda _settings: scripted)
    return corpus_check_cli.main(["--manifest", str(manifest)], environ), scripted


def as_env(loader_settings: dict) -> dict[str, str]:
    env = {}
    if loader_settings.get("exclusions_required"):
        env["DASK_CORPUS_EXCLUSIONS_REQUIRED"] = "true"
    if loader_settings.get("serving_policy_sha256"):
        env["DASK_CORPUS_SERVING_POLICY_SHA256"] = loader_settings["serving_policy_sha256"]
    return env


# ------------------------------------------------------------- the applied policy


def test_every_document_is_active_inactive_or_excluded_and_excluded_ones_are_not_parsed(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)  # a <- b, and c on its own
    d_bytes = policy(tmp_path, (C, HOLD))
    environ = {**ENFORCED, "DASK_CORPUS_ACTIVE_ONLY": "true",
               "DASK_CORPUS_SERVING_POLICY_SHA256": sha(d_bytes)}

    code, scripted = run_cli(monkeypatch, manifest, environ)

    out = capsys.readouterr().out.splitlines()
    assert code == 0 and out[-1] == "CORPUS READY"
    assert scripted.parsed == [A, B]  # the excluded c is not parsed; the inactive a still is
    assert f"[PASS] {A} (PDF) INACTIVE (superseded by {B}): chunks=2 boundaries=1" in out
    assert f"[PASS] {B} (PDF) ACTIVE: chunks=1 boundaries=1" in out
    assert f"[SKIP] {C} (PDF) EXCLUDED ({HOLD}): not parsed: excluded by the serving policy" in out
    assert "documents total=3 served=1 inactive=1 excluded=1" in out
    assert "chunks total=3 served=1 inactive=2 excluded=0 (not parsed)" in out
    assert out[-2].startswith("serving_policy=enforced; declaration_sha256=")
    assert out[-2].endswith(
        "pin=matched; documents=3; excluded=1; active=2; superseded=1; served=1"
    )


def test_a_document_both_superseded_and_excluded_is_excluded_and_keeps_its_successor(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, STALE), (C, HOLD))  # a is superseded by b AND excluded

    code, scripted = run_cli(monkeypatch, manifest, {**ENFORCED, "DASK_CORPUS_ACTIVE_ONLY": "true"})

    out = capsys.readouterr().out.splitlines()
    assert code == 0 and scripted.parsed == [B]
    assert f"[SKIP] {A} (PDF) EXCLUDED ({STALE}; superseded by {B}): not parsed: " \
           "excluded by the serving policy" in out
    assert "documents total=3 served=1 inactive=0 excluded=2" in out  # each document has one label
    assert any("excluded=2; active=2; superseded=1; served=1" in line for line in out)


def test_without_active_only_documents_are_active_or_excluded(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    code, scripted = run_cli(monkeypatch, manifest, ENFORCED)
    out = capsys.readouterr().out.splitlines()
    assert code == 0 and scripted.parsed == [A, B]
    assert f"[PASS] {A} (PDF) ACTIVE: chunks=2 boundaries=1" in out  # no selection: a is not inactive
    assert not any("INACTIVE" in line and line.startswith("[") for line in out)
    assert "documents total=3 served=2 inactive=0 excluded=1" in out


def test_an_excluded_document_the_parser_could_never_read_does_not_block(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, "UNPARSEABLE_SCAN"))
    behaviour = {A: good(A), B: good(B), C: RuntimeError("must never be asked to parse this")}
    code, scripted = run_cli(monkeypatch, manifest, ENFORCED, behaviour)
    assert code == 0 and C not in scripted.parsed
    assert capsys.readouterr().out.splitlines()[-1] == "CORPUS READY"


def test_a_served_document_that_fails_still_blocks_readiness(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    behaviour = {A: good(A), B: RuntimeError("boom"), C: good(C)}
    code, _ = run_cli(monkeypatch, manifest, ENFORCED, behaviour)
    out = capsys.readouterr().out.splitlines()
    assert code == 1 and out[-1] == "CORPUS NOT READY"
    assert any(line.startswith(f"[FAIL] {B} (PDF) ACTIVE") for line in out)


def test_an_inactive_failure_is_still_only_a_warning_under_a_policy(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    behaviour = {A: RuntimeError("old revision unreadable"), B: good(B), C: good(C)}
    code, _ = run_cli(monkeypatch, manifest, {**ENFORCED, "DASK_CORPUS_ACTIVE_ONLY": "true"}, behaviour)
    out = capsys.readouterr().out.splitlines()
    assert code == 0 and out[-1] == "CORPUS READY"
    assert any(line.startswith(f"[WARN] {A} (PDF) INACTIVE") for line in out)


# --------------------------------------------------------------------- refusals


@pytest.mark.parametrize("case", [name for name in REFUSALS if name != "a pin without required"])
@pytest.mark.parametrize("active_only", [False, True])
def test_a_refused_policy_exits_1_names_the_rule_and_parses_nothing(
    tmp_path: Path, monkeypatch, capsys, case: str, active_only: bool
) -> None:
    manifest = package(tmp_path)
    setup, verdict = REFUSALS[case]
    environ = as_env(setup(tmp_path))
    if active_only:
        environ["DASK_CORPUS_ACTIVE_ONLY"] = "true"

    code, scripted = run_cli(monkeypatch, manifest, environ)

    out = capsys.readouterr().out.splitlines()
    assert code == 1 and out[-1] == "CORPUS NOT READY"
    assert scripted.parsed == []  # the served set is unknown, so nothing is parsed
    failures = [line for line in out if line.startswith("[FAIL] serving policy: ")]
    assert failures and verdict in "\n".join(failures)
    assert "no document was parsed: the served set is unknown" in "\n".join(out)
    assert not any(line.startswith("[PASS]") for line in out)


def test_a_pin_without_required_is_a_settings_failure(tmp_path: Path, monkeypatch, capsys) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    code, scripted = run_cli(monkeypatch, manifest, {"DASK_CORPUS_SERVING_POLICY_SHA256": "a" * 64})
    out = capsys.readouterr().out
    assert code == 1 and "[FAIL] settings:" in out and "S0 PIN_WITHOUT_REQUIRED" in out
    assert scripted.parsed == []


def test_every_violation_gets_its_own_line(tmp_path: Path, monkeypatch, capsys) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    (tmp_path / "index-exclusions.jsonl").write_bytes(b"{nope\n\n")  # X2 twice, plus P7 and P8
    code, _ = run_cli(monkeypatch, manifest, ENFORCED)
    out = capsys.readouterr().out.splitlines()
    assert code == 1
    causes = " ".join(line for line in out if line.startswith("[FAIL] serving policy: "))
    for expected in ("P6/X2", "P6/X7", "P7", "P8"):
        assert expected in causes


def test_no_served_document_exits_1(tmp_path: Path, monkeypatch, capsys) -> None:
    manifest = package(tmp_path, [(A, "2026-01-01", None), (B, "2026-03-01", A)])
    policy(tmp_path, (B, HOLD))
    code, scripted = run_cli(monkeypatch, manifest, {**ENFORCED, "DASK_CORPUS_ACTIVE_ONLY": "true"},
                             {A: good(A), B: good(B)})
    out = capsys.readouterr().out
    assert code == 1 and "X8 NO_SERVED_DOCUMENTS" in out and scripted.parsed == []


def test_the_active_selection_is_still_refused_after_a_valid_policy(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path, FORK)
    policy(tmp_path, (C, HOLD))
    code, scripted = run_cli(monkeypatch, manifest, {**ENFORCED, "DASK_CORPUS_ACTIVE_ONLY": "true"})
    out = capsys.readouterr().out
    assert code == 1 and "[FAIL] active selection:" in out and scripted.parsed == []


def test_integrity_is_judged_before_the_policy_and_still_covers_excluded_documents(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    (tmp_path / "raw" / f"{C}.pdf").write_bytes(b"tampered")  # the EXCLUDED document's bytes
    (tmp_path / DECL).write_bytes(b"{ garbage")
    code, scripted = run_cli(monkeypatch, manifest, ENFORCED)
    out = capsys.readouterr().out
    assert code == 1 and "[FAIL] corpus integrity:" in out and "serving policy" not in out
    assert scripted.parsed == []


# ---------------------------------------------------------------- the rehearsal


def test_a_rehearsal_with_manifest_and_required_needs_no_manifest_variable(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    """`--manifest` names the package; REQUIRED must not be refused for "no manifest" (S0)."""
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    code, _ = run_cli(monkeypatch, manifest, ENFORCED)  # no DASK_CORPUS_MANIFEST_PATH in the env
    assert code == 0 and capsys.readouterr().out.splitlines()[-1] == "CORPUS READY"


def test_without_a_policy_nothing_about_it_is_printed(tmp_path: Path, monkeypatch, capsys) -> None:
    manifest = package(tmp_path)
    code, scripted = run_cli(monkeypatch, manifest, {})
    out = capsys.readouterr().out
    assert code == 0 and scripted.parsed == [A, B, C]
    assert "EXCLUDED" not in out and "serving_policy" not in out and "SKIP" not in out
    assert "documents 3/3 passed" in out  # the original summary line


# ------------------------------------------------------------------- the library


def test_the_library_report_carries_the_policy_facts(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (A, STALE), (C, HOLD))
    scripted = ScriptedParser(BEHAVIOUR)
    report = check_corpus(manifest, scripted, active_only=True, exclusions_required=True)

    by_id = {check.document_id: check for check in report.documents}
    assert {k: v.status for k, v in by_id.items()} == {A: EXCLUDED, B: ACTIVE, C: EXCLUDED}
    assert (by_id[A].reason_code, by_id[A].superseded_by) == (STALE, B)
    assert (by_id[C].reason_code, by_id[C].superseded_by) == (HOLD, None)
    assert all(by_id[x].passed and not by_id[x].blocking for x in (A, C))
    assert by_id[A].chunk_count == by_id[C].chunk_count == 0
    assert report.passed and report.policy_error is None and report.serving_summary
    assert scripted.parsed == [B]


def test_the_library_reports_a_refused_policy_without_parsing(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    scripted = ScriptedParser(BEHAVIOUR)
    report = check_corpus(manifest, scripted)  # REQUIRED unset: the declaration is refused (P1)
    assert not report.passed and report.documents == () and scripted.parsed == []
    assert report.integrity_error is None and report.selection_error is None
    assert {v.verdict for v in report.policy_violations} == {"P1"}
    assert "P1" in str(report.policy_error)


def test_a_report_with_a_policy_error_is_never_ready_whatever_else_it_holds() -> None:
    from dask.composition_root.corpus_check import CorpusParseReport, DocumentCheck

    parsed_fine = DocumentCheck("notice-a", "PDF", chunk_count=1, boundary_count=1)
    assert CorpusParseReport(documents=(parsed_fine,)).passed  # the same report, no policy error
    assert not CorpusParseReport(documents=(parsed_fine,), policy_error="P3 DECLARATION_MISSING").passed


def test_the_summary_line_is_the_one_both_tools_print(tmp_path: Path) -> None:
    manifest = package(tmp_path)
    d_bytes = policy(tmp_path, (C, HOLD))
    loaded = load_corpus(manifest, active_only=True, exclusions_required=True,
                         serving_policy_sha256=sha(d_bytes))
    summary = serving_policy_summary(loaded)
    report = check_corpus(manifest, ScriptedParser(BEHAVIOUR), active_only=True,
                          exclusions_required=True, serving_policy_sha256=sha(d_bytes))
    assert summary == report.serving_summary
    assert "pin=matched" in str(summary) and "served=1" in str(summary)
    assert serving_policy_summary(load_corpus(package(tmp_path / "bare"), active_only=False)) is None


def test_an_unmodified_check_without_settings_is_what_it_was(tmp_path: Path) -> None:
    manifest = package(tmp_path / "plain")
    report = check_corpus(manifest, ScriptedParser(BEHAVIOUR))
    assert report.passed and [c.status for c in report.documents] == [None, None, None]
    assert report.serving_summary is None and report.policy_error is None
    assert [c.document_id for c in report.documents] == [A, B, C]
    assert INACTIVE not in {c.status for c in report.documents}
