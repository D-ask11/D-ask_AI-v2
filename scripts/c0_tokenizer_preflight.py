"""Whole frozen C0 tokenizer evidence; no model loading or embedding forward.

Generate once, then --verify to independently retokenize and compare report bytes.
Snapshots must already be cached at the exact frozen candidate revisions.
"""
import argparse
from importlib.metadata import version
import json
import math
from pathlib import Path
import platform
import subprocess

from scripts import c0_chunker as c0
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_results import read_result

C0_REVISION = "9faff1db58f79f2881d561124286b3f264677c06"
REPORT = "evaluation/results/c0-tokenizer-preflight-9faff1db-revision-fix.json"
STAGE1 = dict(zip(CANDIDATES, (
    "stage1-bge-m3-6ece882a.json", "stage1-qwen3-0-6b-6ece882a.json",
    "stage1-kanana-2-1b-6ece882a.json")))
TOKENIZATION = dict(add_special_tokens=True, truncation=False, padding=False,
                    return_attention_mask=True, return_token_type_ids=False)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identity(path):
    return dict(path=str(path.relative_to(c0.ROOT)), sha256=c0.sha(path.read_bytes()))


def validate_revision(root=None):
    root = c0.ROOT if root is None else root
    def git(*args):
        return subprocess.run(["git", *args], cwd=root, capture_output=True)
    require(git("cat-file", "-e", C0_REVISION + "^{commit}").returncode == 0,
            "frozen C0 commit does not exist")
    require(git("merge-base", "--is-ancestor", C0_REVISION, "HEAD").returncode == 0,
            "frozen C0 revision is not an ancestor of HEAD")
    # Reuse the frozen source tree; raw/P0 payload hashes are checked by c0.generate().
    # evaluation/corpus stays protected as a whole, except the later, separate corpus
    # excluded below, which the C0 chain never reads (every C0 path is pilot-v0.1).
    require(git("diff", "--exit-code", C0_REVISION, "--",
                "scripts/c0_chunker.py", "scripts/p0_parser.py",
                "scripts/stage1_candidates.py", "evaluation/chunked",
                "evaluation/parsed", "evaluation/corpus",
                ":(exclude)evaluation/corpus/school-v1", "evaluation/datasets",
                "requirements-stage1.lock", "requirements-p0.lock").returncode == 0,
            "protected files differ from frozen C0 revision")


def validate_report_identity(report):
    require(report["c0_revision"] == C0_REVISION, "wrong report C0 revision")
    validate_revision()
    require(report["c0_artifact"] == identity(c0.OUTPUT / "chunks/common.json"),
            "report C0 artifact identity mismatch")


def load_chunks():
    validate_revision()
    payload, report = c0.generate()
    require((c0.OUTPUT / "chunks/common.json").read_bytes() == payload,
            "C0 artifact bytes changed")
    require((c0.OUTPUT / "chunk-report.json").read_bytes() == report,
            "C0 report bytes changed")
    chunks = json.loads(payload)
    require(len(chunks) == 159 and len({c['document_id'] for c in chunks}) == 7,
            "expected 7 documents / 159 chunks")
    return chunks, json.loads(report)


def raw_identity(chunks):
    return [dict(chunk_id=c["chunk_id"], raw_sha256=c0.sha(c["raw_text"].encode("utf-8")))
            for c in chunks]


def summarize(chunks, lengths, cap):
    require(len(lengths) == len(chunks) and bool(chunks), "incomplete chunk coverage")
    require(all(type(n) is int and n > 0 for n in lengths), "invalid token lengths")
    index = max(range(len(lengths)), key=lengths.__getitem__)  # first in C0 order on ties
    maximum = {k: chunks[index][k] for k in (
        "chunk_id", "document_id", "boundary_type", "boundary_identity", "character_length")}
    maximum["token_length"] = lengths[index]
    overflow = sum(n > cap for n in lengths)
    return dict(checked_chunks=len(lengths), overflow_count=overflow,
                min_tokens=min(lengths), max_tokens=max(lengths),
                mean_tokens=sum(lengths) / len(lengths),
                p95_tokens=sorted(lengths)[math.ceil(.95 * len(lengths)) - 1],
                max_token_chunk=maximum, input_readiness="BLOCKED" if overflow else "READY")


def measure(candidate, tokenizer, chunks):
    candidate.validate()
    checked, lengths = [], []
    for chunk in chunks:
        raw = chunk["raw_text"]
        checked.append(dict(chunk_id=chunk["chunk_id"], raw_sha256=c0.sha(raw.encode("utf-8"))))
        content = raw.strip() if candidate.strip_input else raw
        tokens = tokenizer(candidate.document_prefix + content, **TOKENIZATION)
        require(len(tokens["input_ids"]) == len(tokens["attention_mask"])
                and all(v == 1 for v in tokens["attention_mask"]), "unexpected padding/mask")
        lengths.append(len(tokens["input_ids"]))
    require(checked == raw_identity(chunks), "shared raw input/order mismatch")
    return dict(summary=summarize(chunks, lengths, candidate.max_length),
                checked_input_sha256=c0.sha(c0.canonical_bytes(checked)), token_lengths=lengths)


def load_tokenizer(candidate, cache_dir):
    from huggingface_hub import snapshot_download
    from transformers import AutoTokenizer

    snapshot = Path(snapshot_download(candidate.model, revision=candidate.revision,
                                    cache_dir=cache_dir, local_files_only=True))
    require(snapshot.name == candidate.revision, "snapshot revision mismatch")
    files = {str(p.relative_to(snapshot)): c0.sha(p.read_bytes())
             for p in sorted(snapshot.rglob("*")) if p.is_file()
             and p.suffix in {".json", ".py", ".model", ".txt", ".tiktoken"}}
    require("tokenizer.json" in files and "tokenizer_config.json" in files,
            "missing pinned tokenizer files")
    if candidate.trust_remote_code:
        require("modeling_kanana2vec.py" in files, "missing pinned Kanana custom code")
        source = (snapshot / "modeling_kanana2vec.py").read_text()
        require("self.tokenizer = AutoTokenizer.from_pretrained(config._name_or_path, trust_remote_code=True)" in source
                and "self.tokenizer.pad_token = self.tokenizer.eos_token" in source,
                "unrecognized Kanana tokenizer constructor")
    tokenizer = AutoTokenizer.from_pretrained(
        str(snapshot), local_files_only=True, use_fast=candidate.use_fast,
        trust_remote_code=candidate.trust_remote_code)
    if candidate.trust_remote_code:
        tokenizer.pad_token = tokenizer.eos_token
    tokenizer.padding_side = candidate.padding_side
    require(tokenizer.is_fast, "requires pinned fast tokenizer")
    return tokenizer, dict(model=candidate.model, revision=candidate.revision,
                           files_sha256=files, class_name=type(tokenizer).__name__,
                           custom_code_executed=False)


def build_report(cache_dir):
    chunks, chunk_report = load_chunks()
    before = c0.canonical_bytes(chunks)
    shared = raw_identity(chunks)
    shared_hash = c0.sha(c0.canonical_bytes(shared))
    results = []
    for candidate in CANDIDATES.values():
        stage1_path = c0.ROOT / "evaluation/results" / STAGE1[candidate.candidate_id]
        stage1 = read_result(stage1_path)
        require(stage1["status"] == "PASS" and stage1["candidate"] == dict(
            model_id=candidate.model, revision=candidate.revision, config_sha256=candidate.identity()),
            "requires matching frozen Stage 1 PASS evidence")
        tokenizer, snapshot = load_tokenizer(candidate, cache_dir)
        result = measure(candidate, tokenizer, chunks)
        require(result["checked_input_sha256"] == shared_hash and
                c0.canonical_bytes(chunks) == before, "shared input changed")
        results.append(dict(candidate_id=candidate.candidate_id, model=candidate.model,
                            revision=candidate.revision, config_sha256=candidate.identity(),
                            cap=candidate.max_length, stage1_evidence=identity(stage1_path),
                            document_preprocessing=dict(prefix=candidate.document_prefix,
                                                        strip_input=candidate.strip_input),
                            tokenizer_snapshot=snapshot, **result))
    require(c0.canonical_bytes(load_chunks()[0]) == before, "C0 changed during tokenization")
    return dict(kind="WHOLE_C0_TOKENIZER_PREFLIGHT", c0_revision=C0_REVISION,
                c0_report=identity(c0.OUTPUT / "chunk-report.json"),
                c0_artifact=identity(c0.OUTPUT / "chunks/common.json"),
                c0_config_sha256=chunk_report["control"]["config_sha256"],
                implementation=identity(Path(__file__).resolve()),
                candidate_config=identity(c0.ROOT / "scripts/stage1_candidates.py"),
                environment=dict(python=platform.python_version(), packages={
                    p: version(p) for p in ("transformers", "tokenizers", "huggingface-hub")},
                    dependency_lock=identity(c0.ROOT / "requirements-stage1.lock")),
                tokenization=TOKENIZATION, p95_method="nearest-rank: sorted[ceil(0.95*n)-1]",
                max_tie_break="first in canonical C0 order", document_count=7,
                canonical_raw_inputs=shared, candidates=results,
                shared_input=dict(same_chunk_ids=True, same_ordering=True, same_raw_chunks=True,
                                  checked_input_sha256=shared_hash),
                verdict="PASS" if all(r["summary"]["overflow_count"] == 0 for r in results) else "BLOCKED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, required=True)
    parser.add_argument("--report", type=Path, default=c0.ROOT / REPORT)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    if args.verify:
        validate_report_identity(json.loads(args.report.read_bytes()))
    result = build_report(args.cache_dir)
    payload = c0.canonical_bytes(result)
    if args.verify:
        require(args.report.read_bytes() == payload, "report differs from independent preflight")
    else:
        with args.report.open("xb") as output:
            output.write(payload)
    print(json.dumps({r["candidate_id"]: r["summary"] for r in result["candidates"]}, indent=2))
    print(f'{result["verdict"]}: {args.report.name}; SHA-256={c0.sha(payload)}')
    return 0 if result["verdict"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
