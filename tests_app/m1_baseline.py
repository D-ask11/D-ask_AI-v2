"""Access to the frozen M1 evaluation artifacts, for characterization tests.

These tests hold the production implementation against the *observable
behaviour* of the M1 `P0` / `C0` / `S0` baselines. The artifacts are read as
**data**: nothing here imports `scripts.*` into the application, nothing is
written back, and no frozen file is modified. `src/dask` never reaches these
paths — `test_module_boundaries.py` enforces that separately.

`evaluation/corpus/pilot-v0.1/raw/` is git-ignored, so the raw sources are only
present on a machine that has fetched them. Tests that need real bytes skip
when they are absent; tests that only need P0's recorded *output* (the parse
report and the extracted text, both committed) always run.
"""

from __future__ import annotations

import importlib.util
import json
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

CORPUS_DIR = ROOT / "evaluation/corpus/pilot-v0.1"
MANIFEST_PATH = CORPUS_DIR / "manifest.jsonl"
PARSE_REPORT_PATH = ROOT / "evaluation/parsed/pilot-v0.1/parse-report.json"
CHUNK_PAYLOAD_PATH = ROOT / "evaluation/chunked/pilot-v0.1/c0/chunks/common.json"
STAGE2_RESULT_PATHS = {
    "bge-m3": ROOT / "evaluation/results/stage2-bge-m3-7f1b5f19.json",
    "qwen3-embedding-0-6b": ROOT / "evaluation/results/stage2-qwen3-0-6b-7f1b5f19.json",
    "kanana-nano-2-1b-embedding": ROOT / "evaluation/results/stage2-kanana-2-1b-7f1b5f19.json",
}


# The application's HWP parser is pyhwp in the *same* release venv as the
# application (ADR-006; the `hwp-parser` extra), so the production adapter's
# default `hwp_python or sys.executable` is the interpreter under test. The
# historical CPython 3.10 `.venv-p0` belongs to the frozen evaluation
# runners and is deliberately not consulted here.
PYHWP_INSTALLED = importlib.util.find_spec("hwp5") is not None
PYHWP_SKIP_REASON = (
    "pyhwp is not installed in the application venv "
    "(uv sync --extra hwp-parser; see ADR-006)"
)


@dataclass(frozen=True)
class ManifestRecord:
    document_id: str
    source_type: str
    title: str
    source_attachment_name: str
    source_url: str | None
    local_path: str


def load_manifest() -> dict[str, ManifestRecord]:
    records = {}
    for line in MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        raw = json.loads(line)
        records[raw["document_id"]] = ManifestRecord(
            document_id=raw["document_id"],
            source_type=raw["source_type"],
            title=raw["title"],
            source_attachment_name=raw["source_attachment_name"],
            source_url=raw.get("source_url"),
            local_path=raw["local_path"],
        )
    return records


def load_parse_report() -> dict:
    return json.loads(PARSE_REPORT_PATH.read_bytes())


def load_c0_chunks() -> list[dict]:
    """The frozen C0 payload: every chunk of the pilot corpus, in C0 order."""
    return json.loads(CHUNK_PAYLOAD_PATH.read_bytes())


def load_p0_text(document: dict) -> str:
    """P0's extracted text for one report document, byte-verified as P0 did.

    Read as bytes and decoded explicitly: universal-newline translation would
    silently change offsets that every chunk boundary depends on.
    """
    payload = (ROOT / document["text"]["path"]).read_bytes()
    text = payload.decode("utf-8")
    assert len(payload) == document["text"]["bytes"]
    assert len(text) == document["text"]["characters"]
    return text


def raw_source_bytes(record: ManifestRecord) -> bytes:
    """The original document bytes, or skip when `raw/` was not fetched."""
    path = CORPUS_DIR / record.local_path
    if not path.is_file():
        pytest.skip(f"raw corpus source is not present: {record.local_path}")
    return path.read_bytes()


def stage2_candidate_config(candidate_id: str) -> dict:
    result = json.loads(STAGE2_RESULT_PATHS[candidate_id].read_bytes())
    return result["computation"]["candidate"]["config"]


def stage2_control_config(control: str) -> dict:
    """One frozen control record (`parser` / `chunking` / `search_store`).

    All three Stage 2 runs share these by construction (the controls are the
    constants of the stage), so any of the artifacts answers for them.
    """
    result = json.loads(STAGE2_RESULT_PATHS["kanana-nano-2-1b-embedding"].read_bytes())
    return result["computation"]["controls"][control]
