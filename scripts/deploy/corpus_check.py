#!/usr/bin/env python3
"""Check, before switching a corpus, that the production parser and chunker read it.

    manifest.jsonl + raw integrity  →  every document through the production
    PDF/HWP parser and the C0 chunker  →  per-document PASS/FAIL, chunks, cause

This is a separate command, not part of `preflight.py`: preflight runs as
`ExecStartPre` on every (re)start and is deliberately light, while this check
launches a parser process per document and the application factory parses the
corpus again at start-up anyway. Run it once, against the package you are about
to point `DASK_CORPUS_MANIFEST_PATH` at (deploy/README.md, "Corpus switch").

It uses no GPU, loads no embedding model and calls no provider. Parser settings
(`DASK_PDFTOTEXT_PATH`, `DASK_HWP_PYTHON_PATH`, the parse timeout) come from the
same `DASK_*` environment the service reads, through the same `build_parser`.

`DASK_CORPUS_ACTIVE_ONLY` (ADR-009) is read the same way. Off (the default) the
output and exit codes are the ones this command has always had. On, every document
is still parsed but is reported ACTIVE or INACTIVE (superseded by <id>): an ACTIVE
failure, a refused active selection or an integrity failure exits 1, while an
INACTIVE failure is a warning that does not block. To rehearse the policy before
the deployment enables it, set the variable for this one command.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence

from dask.composition_root.config import load_settings
from dask.composition_root.corpus_check import ACTIVE, INACTIVE, CorpusParseReport, check_corpus
from dask.composition_root.wiring import build_parser

_MANIFEST_ENV = "DASK_CORPUS_MANIFEST_PATH"


def render(report: CorpusParseReport) -> list[str]:
    if report.integrity_error is not None:
        return [
            f"[FAIL] corpus integrity: {report.integrity_error}",
            "no document was parsed: fix the package first",
        ]
    if report.selection_error is not None:
        return [
            f"[FAIL] active selection: {report.selection_error}",
            "no document was parsed: the active set is unknown; fix the manifest relations",
        ]
    if report.active_only:
        return _render_active_only(report)
    lines = [
        f"[{'PASS' if check.passed else 'FAIL'}] {check.document_id} ({check.source_type}): "
        + (
            f"chunks={check.chunk_count} boundaries={check.boundary_count}"
            if check.passed
            else str(check.failure)
        )
        for check in report.documents
    ]
    passed = sum(check.passed for check in report.documents)
    lines.append(
        f"documents {passed}/{len(report.documents)} passed; chunks={report.chunk_count}"
    )
    return lines


def _render_active_only(report: CorpusParseReport) -> list[str]:
    lines = []
    for check in report.documents:
        label = check.status
        if check.status == INACTIVE:
            label = f"{INACTIVE} (superseded by {check.superseded_by})"
        if check.passed:
            tag, detail = "PASS", f"chunks={check.chunk_count} boundaries={check.boundary_count}"
        else:
            # An INACTIVE document is never parsed by the service: warn, don't block.
            tag, detail = ("WARN" if not check.blocking else "FAIL"), str(check.failure)
        lines.append(f"[{tag}] {check.document_id} ({check.source_type}) {label}: {detail}")
    active, inactive = report.of_status(ACTIVE), report.of_status(INACTIVE)
    lines.append(
        f"documents total={len(report.documents)} active={len(active)} inactive={len(inactive)}"
    )
    lines.append(
        f"chunks total={report.chunk_count} active={sum(c.chunk_count for c in active)} "
        f"inactive={sum(c.chunk_count for c in inactive)}"
    )
    lines.append(
        f"active passed {sum(c.passed for c in active)}/{len(active)}; "
        f"inactive warnings {sum(not c.passed for c in inactive)}"
    )
    return lines


def main(
    argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None
) -> int:
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--manifest",
        help=f"path to the package's manifest.jsonl (default: ${_MANIFEST_ENV})",
    )
    args = parser.parse_args(argv)
    manifest = (args.manifest or env.get(_MANIFEST_ENV, "")).strip()
    if not manifest:
        print(f"[FAIL] corpus: pass --manifest or set {_MANIFEST_ENV}")
        return 1
    try:
        settings = load_settings(env)
        production_parser = build_parser(settings)
    except ValueError as exc:
        print(f"[FAIL] settings: {exc}")
        return 1
    report = check_corpus(
        manifest, production_parser, active_only=settings.corpus_active_only
    )
    for line in render(report):
        print(line)
    if report.passed:
        print("CORPUS READY")
        return 0
    print("CORPUS NOT READY")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
