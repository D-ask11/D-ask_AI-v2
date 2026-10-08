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
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence

from dask.composition_root.config import load_settings
from dask.composition_root.corpus_check import CorpusParseReport, check_corpus
from dask.composition_root.wiring import build_parser

_MANIFEST_ENV = "DASK_CORPUS_MANIFEST_PATH"


def render(report: CorpusParseReport) -> list[str]:
    if report.integrity_error is not None:
        return [
            f"[FAIL] corpus integrity: {report.integrity_error}",
            "no document was parsed: fix the package first",
        ]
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
        production_parser = build_parser(load_settings(env))
    except ValueError as exc:
        print(f"[FAIL] settings: {exc}")
        return 1
    report = check_corpus(manifest, production_parser)
    for line in render(report):
        print(line)
    if report.passed:
        print("CORPUS READY")
        return 0
    print("CORPUS NOT READY")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
