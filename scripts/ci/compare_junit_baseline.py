#!/usr/bin/env python3
"""Compare a pytest JUnit report with the committed list of known failures.

The CI job runs the whole `tests_app` suite and must tell three things apart without
hiding any of them:

    a regression       a test that fails (or errors) and is NOT in the baseline  -> exit 1
    a known failure    a test that fails and IS in the baseline (reported, not hidden)
    a silent skip      a test of a "must-run" module that was skipped for a reason other
                       than the allowed ones                                       -> exit 1

The last one matters: the PostgreSQL tests skip themselves when `DASK_TEST_DATABASE_URL` is
unset, and a job that lost its database would otherwise be green with nothing verified.

Nothing here skips, xfails or deselects a test. A baseline entry that now passes, or names a
test that no longer exists, is reported as stale so the list does not rot; it does not fail
the job (fixing something must not turn CI red).

Standard library only, so it runs before or without the project's dependencies.

    python scripts/ci/compare_junit_baseline.py --junit reports/junit.xml \\
        --baseline .github/ci/tests_app-known-failures.txt \\
        --must-run 'test_postgres_*' --allowed-skip 'no reachable systemd user manager'

Exit status: 0 no regression and no violation, 1 regression or violation, 2 unusable input.
"""

from __future__ import annotations

import argparse
import fnmatch
import os
import sys
import xml.etree.ElementTree as ET
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

PASSED, FAILED, SKIPPED = "passed", "failed", "skipped"


@dataclass(frozen=True)
class Outcome:
    node_id: str
    module: str
    status: str
    skip_reason: str = ""


@dataclass
class Report:
    regressions: list[str] = field(default_factory=list)
    known_failures: list[str] = field(default_factory=list)
    stale_passing: list[str] = field(default_factory=list)
    stale_missing: list[str] = field(default_factory=list)
    skip_violations: list[tuple[str, str]] = field(default_factory=list)
    empty_must_run: list[str] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not (self.regressions or self.skip_violations or self.empty_must_run)


def node_id(classname: str, name: str) -> tuple[str, str]:
    """`tests_app.test_x.TestC` + `test_y[p]` -> (`tests_app/test_x.py::TestC::test_y[p]`, `test_x`)."""
    parts = classname.split(".")
    index = next((i for i, part in enumerate(parts) if part.startswith("test_")), len(parts) - 1)
    module = parts[index]
    path = "/".join(parts[: index + 1]) + ".py"
    return "::".join([path, *parts[index + 1 :], name]), module


def read_junit(path: Path) -> list[Outcome]:
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError) as exc:
        raise SystemExit(f"cannot read the JUnit report {path}: {exc}") from None
    outcomes: list[Outcome] = []
    for case in root.iter("testcase"):
        ident, module = node_id(case.get("classname", ""), case.get("name", ""))
        skipped = case.find("skipped")
        if case.find("failure") is not None or case.find("error") is not None:
            outcomes.append(Outcome(ident, module, FAILED))
        elif skipped is not None:
            reason = (skipped.get("message") or skipped.text or "").strip()
            outcomes.append(Outcome(ident, module, SKIPPED, reason))
        else:
            outcomes.append(Outcome(ident, module, PASSED))
    if not outcomes:
        raise SystemExit(f"the JUnit report {path} contains no test cases")
    return outcomes


def read_baseline(path: Path) -> dict[str, str]:
    """`node id  # category: reason` per line; blank lines and `#` lines are comments."""
    known: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SystemExit(f"cannot read the baseline {path}: {exc}") from None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        ident, _, comment = line.partition(" #")
        known[ident.strip()] = comment.strip()
    return known


def compare(
    outcomes: Iterable[Outcome],
    baseline: dict[str, str],
    *,
    must_run: Iterable[str] = (),
    allowed_skip: Iterable[str] = (),
) -> Report:
    outcomes = list(outcomes)
    report = Report()
    seen = {outcome.node_id: outcome for outcome in outcomes}
    for outcome in outcomes:
        report.counts[outcome.status] = report.counts.get(outcome.status, 0) + 1
        if outcome.status == FAILED:
            (report.known_failures if outcome.node_id in baseline else report.regressions).append(outcome.node_id)
    for ident in baseline:
        seen_outcome = seen.get(ident)
        if seen_outcome is None:
            report.stale_missing.append(ident)
        elif seen_outcome.status == PASSED:
            report.stale_passing.append(ident)
    globs = list(must_run)
    allowed = list(allowed_skip)
    for glob in globs:
        matching = [o for o in outcomes if fnmatch.fnmatch(o.module, glob)]
        if not matching:
            report.empty_must_run.append(glob)
        for outcome in matching:
            if outcome.status == SKIPPED and not any(token in outcome.skip_reason for token in allowed):
                report.skip_violations.append((outcome.node_id, outcome.skip_reason))
    return report


def render(report: Report, *, baseline_size: int) -> str:
    counts = report.counts
    lines = [
        "## tests_app against the known-failure baseline",
        "",
        f"passed {counts.get(PASSED, 0)} · failed {counts.get(FAILED, 0)} · skipped {counts.get(SKIPPED, 0)}"
        f" · baseline entries {baseline_size}",
        "",
        f"**Result: {'OK — no regression' if report.ok else 'FAILED'}**",
        "",
    ]

    def section(title: str, items: list[str]) -> None:
        if items:
            lines.extend([f"### {title} ({len(items)})", "", *[f"- `{item}`" for item in items], ""])

    section("Regressions — failing, not in the baseline", report.regressions)
    section(
        "Must-run tests skipped for a reason that is not allowed",
        [f"{ident} — {reason or 'no reason given'}" for ident, reason in report.skip_violations],
    )
    section("Must-run patterns that matched no test", report.empty_must_run)
    section("Known failures (still failing, as recorded)", report.known_failures)
    section("Stale baseline entries: now passing — remove them", report.stale_passing)
    section("Stale baseline entries: no such test in this run", report.stale_missing)
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--junit", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--must-run", action="append", default=[], metavar="MODULE_GLOB")
    parser.add_argument("--allowed-skip", action="append", default=[], metavar="TEXT")
    args = parser.parse_args(argv)

    baseline = read_baseline(args.baseline)
    report = compare(
        read_junit(args.junit), baseline, must_run=args.must_run, allowed_skip=args.allowed_skip
    )
    text = render(report, baseline_size=len(baseline))
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(text + "\n")
    for ident in report.stale_passing + report.stale_missing:
        print(f"::warning title=Stale baseline entry::{ident}")
    for ident in report.regressions:
        print(f"::error title=Regression::{ident}")
    for ident, reason in report.skip_violations:
        print(f"::error title=Must-run test skipped::{ident}: {reason}")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
