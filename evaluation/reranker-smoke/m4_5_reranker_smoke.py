"""M4-5 reranker candidate smoke benchmark (research only, NOT canonical).

Scope: docs/evaluation/m4-5-reranker-candidate-selection.md. This script is
deliberately outside `src/` and `scripts/`. It does not touch RetrievalService,
RerankerPort, the composition root, the protocol, the Golden, the corpus, RRF,
BM25 or candidate_depth. It reads the M4-4 canonical Hybrid result read-only.

What it does, for one candidate model per process:
  1. Fix the candidate pool per query from the canonical Hybrid ranking
     (document_id + representative chunk_id, top N=7 = k_max). Every model
     scores the same (query, passage) pairs in the same input order.
  2. Score the pairs with the model card's own input format (fp16, CUDA,
     one batch per query = the RerankerPort.score(query, passages) shape).
  3. Re-order by score desc; an exact tie keeps the fused (Hybrid) order.
  4. Record load time, VRAM (after load / inference peak), per-query latency
     (warmup 3 passes, measured 10 passes), score determinism across passes,
     and smoke sanity counts.

The sanity counts reuse the canonical §5 sufficiency predicate and §3.4 RR via
scripts.stage2_metrics so no metric is re-derived here, but over a 9-query
subset they are smoke observations only and must not be cited as Phase 2
retrieval metrics.

Remote code (GTE): the model's `auto_map` points at a separate repo
(`Alibaba-NLP/new-impl`) without a revision, so Transformers resolves it at
`main` unless `code_revision` is passed. The loader passes the pinned
`code_revision` explicitly and, after loading, verifies that the classes in use
were imported from that commit's dynamic-module directory and that every loaded
source file matches the pinned git blob id / sha256. A mismatch aborts the run
before any artifact is written (fail-closed).

Usage:
  .venv/bin/python evaluation/reranker-smoke/m4_5_reranker_smoke.py --model bge
  .venv/bin/python evaluation/reranker-smoke/m4_5_reranker_smoke.py --summarize --selected bge
"""
import argparse
import gc
import hashlib
import json
import math
import os
import platform
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.stage2_metrics import reciprocal_rank, relevant_documents, sufficiency_at_k  # noqa: E402

OUT_DIR = ROOT / "evaluation/reranker-smoke/results"
HYBRID_RESULT = "evaluation/results/p2-hybrid-kanana-c0-73547235.json"
DENSE_RESULT = "evaluation/results/p2-dense-kanana-c0-73547235.json"
GOLDEN = "evaluation/datasets/golden-v1.jsonl"
CANONICAL_REVISION = "7354723504b13838e8a62aaa9ae5f62f43cd73e5"

POOL_N = 7            # = Hybrid k_max; pilot-v0.1 has 7 documents
MAX_LENGTH = 2048     # common cap; the run asserts no pair is truncated
WARMUP_PASSES = 3
MEASURED_PASSES = 10
DTYPE = "float16"     # every model card's own example uses fp16

# Fixed before any model was run. Slice tags describe why each item is in.
SMOKE_ITEMS = {
    "gd-001": ["superseded", "latest-version", "hard-negative"],
    "gd-002": ["temporal-comparison", "multi-evidence"],
    "gd-003": ["superseded", "original-version", "hybrid-top1-miss"],
    "gd-004": ["superseded", "intermediate-version", "hybrid-top1-miss"],
    "gd-005": ["alternative-evidence-groups", "cross-document"],
    "gd-007": ["table", "easy"],
    "gd-009": ["terminology-mismatch", "prose"],
    "gd-012": ["list", "easy"],
    "gd-015": ["table", "hard-negative"],
}

# Documents of the same family are plausible distractors; a top-1 from a family
# that holds none of the item's relevant documents is an obvious failure.
def family(document_id):
    for prefix in ("academic-calendar", "admission-guide", "curriculum-plan", "afterschool-fee"):
        if document_id.startswith(prefix):
            return prefix
    raise ValueError(f"unknown document family: {document_id}")


QWEN_INSTRUCTION = "Given a web search query, retrieve relevant passages that answer the query"
QWEN_PREFIX = ("<|im_start|>system\nJudge whether the Document meets the requirements based on "
               "the Query and the Instruct provided. Note that the answer can only be \"yes\" or "
               "\"no\".<|im_end|>\n<|im_start|>user\n")
QWEN_SUFFIX = "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n"

CANDIDATES = {
    "gte": {
        "role": "lightweight",
        "repo": "Alibaba-NLP/gte-multilingual-reranker-base",
        "revision": "8215cf04918ba6f7b6a62bb44238ce2953d8831c",
        "kind": "seq-cls",
        "trust_remote_code": True,
        # auto_map names Alibaba-NLP/new-impl without a revision; it is pinned via
        # code_revision. Blob ids are the Hub tree entries at that commit.
        "remote_code": {
            "repo": "Alibaba-NLP/new-impl",
            "revision": "40ced75c3017eb27626c9d4ea981bde21a2662f4",
            "files": {
                "configuration.py": {
                    "git_blob_sha1": "8f8b2bd73f37c270aed02826ed1dee44a8691a0a",
                    "sha256": "3411088045ffb8a9a0aa9936eae275896b39983a2ee5b08f091b44e6289e4fe4"},
                "modeling.py": {
                    "git_blob_sha1": "5470302b8f4ccaea67eba9a3ca6fbdeea657343b",
                    "sha256": "374670b416fcc82f081c9cd28b5fd61c2bd91bbe18eb4798fcc48a81f9c250a0"},
            },
        },
        "input_format": "tokenizer([query, passage]) pair; logits.view(-1) (model card)",
    },
    "bge": {
        "role": "balanced",
        "repo": "BAAI/bge-reranker-v2-m3",
        "revision": "953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e",
        "kind": "seq-cls",
        "trust_remote_code": False,
        "input_format": "tokenizer([query, passage]) pair; logits.view(-1) (model card)",
    },
    "qwen4b": {
        "role": "stronger/heavier",
        "repo": "Qwen/Qwen3-Reranker-4B",
        "revision": "22e683669bc0f0bd69640a1354a6d0aebcfeede5",
        "kind": "causal-yes-no",
        "trust_remote_code": False,
        "input_format": ("chat prefix + '<Instruct>: {default instruction}\\n<Query>: {q}\\n"
                         "<Document>: {d}' + suffix; P(yes) from last-token yes/no "
                         "log_softmax (model card), left padding"),
    },
}


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(rel):
    return sha256_bytes((ROOT / rel).read_bytes())


def percentile(values, p):
    # Same nearest-rank rule as the Phase 2 protocol latency summary.
    ordered = sorted(values)
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def git_blob_sha1(data):
    """Git's content id for a file, as listed in a Hub repo tree at a commit."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


CONDITIONS = {"pool_n": POOL_N, "max_length": MAX_LENGTH, "dtype": DTYPE,
              "device": "cuda", "batch": f"one batch per query ({POOL_N} pairs)",
              "warmup_passes": WARMUP_PASSES, "measured_passes": MEASURED_PASSES,
              "attention": "transformers default", "tie_break": "fused (Hybrid) order"}
SPEC_FIELDS = ("repo", "revision", "kind", "trust_remote_code", "input_format")
REMOTE_CODE_VERIFICATION = (
    "loader passed code_revision=<pinned>; each pinned file's module "
    "transformers_modules.<sanitized repo>.<commit>.<stem> must be imported from that commit "
    "directory, the model/config classes must come from those modules, no other commit of the "
    "repo may be imported, and each imported source file's git blob sha1 and sha256 must equal "
    "the pinned values (Hub tree entries at the pinned commit)")


class RemoteCodeIdentityError(RuntimeError):
    """Loaded remote code is not the pinned commit; the run must not produce an artifact."""


def loader_kwargs(spec):
    """from_pretrained kwargs (tokenizer, model). Remote code requires a full pin."""
    common = dict(revision=spec["revision"], local_files_only=True,
                  trust_remote_code=spec["trust_remote_code"])
    model = dict(common)
    if spec["trust_remote_code"]:
        pin = spec.get("remote_code") or {}
        if not (pin.get("repo") and pin.get("revision") and pin.get("files")):
            raise RemoteCodeIdentityError(
                f"{spec['repo']}: trust_remote_code without a pinned remote_code repo/revision/files")
        # Without this Transformers resolves an external auto_map repo at `main`.
        model["code_revision"] = pin["revision"]
    return common, model


def remote_module_prefix(pin):
    repo = ".".join(part.replace(".", "_dot_").replace("-", "_hyphen_") for part in pin["repo"].split("/"))
    return f"transformers_modules.{repo}"


def check_auto_map(spec, auto_map):
    """Every external auto_map reference must name the pinned remote-code repo."""
    external = {ref.split("--")[0] for ref in (auto_map or {}).values() if isinstance(ref, str) and "--" in ref}
    pinned = (spec.get("remote_code") or {}).get("repo")
    if external and external != {pinned}:
        raise RemoteCodeIdentityError(f"auto_map references {sorted(external)}, pinned remote code is {pinned}")


def verify_remote_code(pin, classes, modules=None):
    """Prove that `classes` were imported from the pinned commit's source files."""
    modules = sys.modules if modules is None else modules
    repo_prefix = remote_module_prefix(pin)
    commit_prefix = f"{repo_prefix}.{pin['revision']}"
    stray = sorted(name for name in modules
                   if name.startswith(repo_prefix + ".") and not name.startswith(commit_prefix + ".")
                   and name.count(".") > repo_prefix.count(".") + 1)
    if stray:
        raise RemoteCodeIdentityError(f"modules from an unpinned commit are imported: {stray}")
    loaded, commits = {}, set()
    for filename, expected in sorted(pin["files"].items()):
        name = f"{commit_prefix}.{Path(filename).stem}"
        module = modules.get(name)
        path = Path(getattr(module, "__file__", None) or "")
        if module is None or path.name != filename or path.parent.name != pin["revision"]:
            raise RemoteCodeIdentityError(f"{filename}: not imported from commit {pin['revision']} ({name})")
        data = path.read_bytes()
        actual = {"git_blob_sha1": git_blob_sha1(data), "sha256": sha256_bytes(data)}
        if actual != expected:
            raise RemoteCodeIdentityError(f"{filename}: loaded source {actual} != pinned {expected}")
        commits.add(path.parent.name)  # Transformers names this directory after the resolved commit
        loaded[filename] = {"module": name, "path": name.replace(".", "/") + ".py", **actual}
    class_modules = {cls.__name__: cls.__module__ for cls in classes}
    for cls_name, module_name in class_modules.items():
        if module_name not in {v["module"] for v in loaded.values()}:
            raise RemoteCodeIdentityError(f"{cls_name} comes from {module_name}, not the pinned source")
    return {"remote_code_repo": pin["repo"], "requested_code_revision": pin["revision"],
            "resolved_module_commit": commits.pop(), "classes": class_modules,
            "loaded_files": loaded, "verification": REMOTE_CODE_VERIFICATION, "verified": True}


def _cmd(args):
    try:
        out = subprocess.run(args, capture_output=True, text=True, cwd=ROOT, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def _proc_field(path, key):
    try:
        for line in Path(path).read_text().splitlines():
            if line.startswith(key):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return None


def script_identity():
    script = Path(__file__).resolve()
    rel = script.relative_to(ROOT).as_posix()
    return {"path": rel, "sha256": sha256_bytes(script.read_bytes()),
            "git_tracked": _cmd(["git", "ls-files", "--error-unmatch", rel]) is not None}


def execution_provenance():
    status = _cmd(["git", "status", "--porcelain=v1"])
    return {"executed_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "script": script_identity(),
            "git": {"head": _cmd(["git", "rev-parse", "HEAD"]),
                    "branch": _cmd(["git", "branch", "--show-current"]),
                    "working_tree_clean": status == "",
                    "status_porcelain": status.splitlines() if status else []},
            "host": {"platform": platform.platform(), "cpu": _proc_field("/proc/cpuinfo", "model name"),
                     "logical_cpus": os.cpu_count(), "ram_total": _proc_field("/proc/meminfo", "MemTotal"),
                     "gpu_driver": _cmd(["nvidia-smi", "--query-gpu=name,driver_version,memory.total",
                                         "--format=csv,noheader"])},
            "hf_env": {k: os.environ.get(k) for k in ("HF_HOME", "HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE")}}


def validate_artifact(key, record, refs):
    """Integrity of one smoke artifact against the current inputs and pins."""
    errors = []
    spec = CANDIDATES[key]
    if record.get("candidate_key") != key:
        errors.append(f"candidate_key {record.get('candidate_key')} != {key}")
    if record.get("inputs") != refs:
        errors.append("inputs (golden/c0/hybrid/dense/candidate pool sha256) differ from the canonical inputs")
    if record.get("conditions") != CONDITIONS:
        errors.append("benchmark conditions differ")
    for field in SPEC_FIELDS:
        if record.get("candidate", {}).get(field) != spec[field]:
            errors.append(f"candidate.{field} differs from the pinned spec")
    if spec["trust_remote_code"]:
        pin = spec["remote_code"]
        identity = record.get("load", {}).get("remote_code_identity") or {}
        if record.get("candidate", {}).get("remote_code") != pin:
            errors.append("declared remote_code differs from the pinned remote_code")
        if record.get("load", {}).get("loader_kwargs", {}).get("model", {}).get("code_revision") != pin["revision"]:
            errors.append("model loader did not receive the pinned code_revision")
        if not (identity.get("verified") is True and identity.get("remote_code_repo") == pin["repo"]
                and identity.get("requested_code_revision") == pin["revision"]
                and identity.get("resolved_module_commit") == pin["revision"]
                and {f: {"git_blob_sha1": v.get("git_blob_sha1"), "sha256": v.get("sha256")}
                     for f, v in identity.get("loaded_files", {}).items()} == pin["files"]):
            errors.append("loaded remote-code identity is missing or does not match the pin")
    provenance = record.get("provenance")
    if provenance is not None and (provenance.get("script") or {}).get("sha256") != script_identity()["sha256"]:
        errors.append("artifact was produced by a different smoke script")
    if spec["trust_remote_code"] and provenance is None:
        errors.append("remote-code candidate artifact lacks execution provenance")
    return errors


def load_inputs():
    hybrid = json.loads((ROOT / HYBRID_RESULT).read_text())
    dense = json.loads((ROOT / DENSE_RESULT).read_text())
    comp = hybrid["computation"]
    if hybrid["provenance"]["source_revision"] != CANONICAL_REVISION or hybrid["run_class"] != "CANONICAL":
        raise SystemExit("Hybrid input is not the M4-4 canonical run")
    for key in ("golden", "c0_payload"):
        ref = comp["inputs"][key]
        if sha256_file(ref["path"]) != ref["sha256"]:
            raise SystemExit(f"{ref['path']} differs from the canonical Hybrid run input")
    golden = {}
    for line in (ROOT / GOLDEN).read_text().splitlines():
        if line.strip():
            item = json.loads(line)
            golden[item["id"]] = item
    chunks = {c["chunk_id"]: c for c in json.loads((ROOT / comp["inputs"]["c0_payload"]["path"]).read_text())}

    pool = {}
    for item_id in SMOKE_ITEMS:
        query = golden[item_id]["query"]
        # Confirm the query text is the one the canonical run retrieved with.
        if sha256_bytes(query.encode("utf-8")) != comp["queries"][item_id]["sha256"]:
            raise SystemExit(f"{item_id}: query differs from the canonical run")
        entries = comp["rankings"][item_id][:POOL_N]
        pool[item_id] = {
            "query": query,
            "candidates": [{"document_id": e["document_id"], "chunk_id": e["chunk_id"],
                            "hybrid_rank": rank, "passage": chunks[e["chunk_id"]]["raw_text"]}
                           for rank, e in enumerate(entries, 1)],
        }
    pool_sha = sha256_bytes(json.dumps(
        {i: [(c["document_id"], c["chunk_id"]) for c in p["candidates"]] for i, p in pool.items()},
        sort_keys=True).encode())
    dense_rankings = {i: [e["document_id"] for e in dense["computation"]["rankings"][i]] for i in SMOKE_ITEMS}
    refs = {"hybrid_result": {"path": HYBRID_RESULT, "sha256": sha256_file(HYBRID_RESULT)},
            "dense_result": {"path": DENSE_RESULT, "sha256": sha256_file(DENSE_RESULT)},
            "golden": comp["inputs"]["golden"], "c0_payload": comp["inputs"]["c0_payload"],
            "candidate_pool_sha256": pool_sha}
    return golden, pool, dense_rankings, refs


def sanity(item, ranked_ids):
    relevant = relevant_documents(item)
    gold_families = {family(d) for d in relevant}
    hard_negatives = {h["document_id"] for h in item.get("hard_negatives", []) if h.get("document_id")}
    first_rel = next(r for r, d in enumerate(ranked_ids, 1) if d in relevant)
    return {
        "ranking": ranked_ids,
        "top1_relevant": ranked_ids[0] in relevant,
        "sufficiency_at_1": sufficiency_at_k(item, ranked_ids, 1),
        "sufficiency_at_3": sufficiency_at_k(item, ranked_ids, 3),
        "reciprocal_rank": reciprocal_rank(item, ranked_ids),
        "first_relevant_rank": first_rel,
        "hard_negative_above_first_relevant": sorted(d for d in ranked_ids[:first_rel - 1] if d in hard_negatives),
        "obvious_offtopic_top1": family(ranked_ids[0]) not in gold_families,
    }


class Scorer:
    def __init__(self, spec, torch, transformers):
        self.spec, self.torch = spec, torch
        dtype = getattr(torch, DTYPE)
        common, model_kwargs = loader_kwargs(spec)
        self.loader_kwargs = {"tokenizer": common, "model": model_kwargs}
        if spec["kind"] == "seq-cls":
            self.tokenizer = transformers.AutoTokenizer.from_pretrained(spec["repo"], **common)
            self.model = transformers.AutoModelForSequenceClassification.from_pretrained(
                spec["repo"], torch_dtype=dtype, **model_kwargs).cuda().eval()
        else:
            self.tokenizer = transformers.AutoTokenizer.from_pretrained(
                spec["repo"], padding_side="left", **common)
            self.model = transformers.AutoModelForCausalLM.from_pretrained(
                spec["repo"], torch_dtype=dtype, **model_kwargs).cuda().eval()
        self.remote_code_identity = None
        if spec["trust_remote_code"]:
            check_auto_map(spec, getattr(self.model.config, "auto_map", None))
            # The tokenizer gets no code_revision, so it must be a built-in class.
            if not type(self.tokenizer).__module__.startswith("transformers."):
                raise RemoteCodeIdentityError(f"tokenizer uses remote code: {type(self.tokenizer).__module__}")
            self.remote_code_identity = verify_remote_code(
                spec["remote_code"], [type(self.model), type(self.model.config)])
            self.yes = self.tokenizer.convert_tokens_to_ids("yes")
            self.no = self.tokenizer.convert_tokens_to_ids("no")
            self.prefix = self.tokenizer.encode(QWEN_PREFIX, add_special_tokens=False)
            self.suffix = self.tokenizer.encode(QWEN_SUFFIX, add_special_tokens=False)

    def token_lengths(self, query, passages):
        """Untruncated input length per pair, to prove MAX_LENGTH never cuts."""
        if self.spec["kind"] == "seq-cls":
            return [len(self.tokenizer(query, p, truncation=False)["input_ids"]) for p in passages]
        return [len(self.prefix) + len(self.suffix) + len(self.tokenizer(
            self._qwen_text(query, p), add_special_tokens=False, truncation=False)["input_ids"])
            for p in passages]

    @staticmethod
    def _qwen_text(query, passage):
        return f"<Instruct>: {QWEN_INSTRUCTION}\n<Query>: {query}\n<Document>: {passage}"

    def score(self, query, passages):
        torch = self.torch
        with torch.inference_mode():
            if self.spec["kind"] == "seq-cls":
                inputs = self.tokenizer([[query, p] for p in passages], padding=True, truncation=True,
                                        max_length=MAX_LENGTH, return_tensors="pt").to("cuda")
                return self.model(**inputs, return_dict=True).logits.view(-1).float().tolist()
            enc = self.tokenizer([self._qwen_text(query, p) for p in passages], padding=False,
                                 truncation="longest_first", return_attention_mask=False,
                                 max_length=MAX_LENGTH - len(self.prefix) - len(self.suffix))
            enc["input_ids"] = [self.prefix + ids + self.suffix for ids in enc["input_ids"]]
            inputs = self.tokenizer.pad(enc, padding=True, return_tensors="pt",
                                        max_length=MAX_LENGTH).to("cuda")
            last = self.model(**inputs).logits[:, -1, :]
            pair = torch.stack([last[:, self.no], last[:, self.yes]], dim=1)
            return torch.nn.functional.log_softmax(pair, dim=1)[:, 1].exp().float().tolist()


def gpu_processes():
    out = subprocess.run(["nvidia-smi", "--query-compute-apps=pid,used_memory", "--format=csv,noheader"],
                         capture_output=True, text=True).stdout.strip()
    return [line for line in out.splitlines() if line.strip()]


def run_model(key):
    import torch
    import transformers

    spec = CANDIDATES[key]
    golden, pool, _, refs = load_inputs()
    others_at_start = gpu_processes()
    record = {"schema": "m4-5-reranker-smoke-v2", "run_class": "SMOKE_NON_CANONICAL",
              "candidate_key": key, "candidate": spec, "inputs": refs,
              "provenance": execution_provenance(),
              "conditions": CONDITIONS,
              "environment": {"python": platform.python_version(), "torch": torch.__version__,
                              "torch_cuda": torch.version.cuda, "transformers": transformers.__version__,
                              "gpu": torch.cuda.get_device_name(0),
                              "other_gpu_processes_at_start": others_at_start},
              "load": {"success": False}, "inference": {"success": False}}
    try:
        torch.cuda.reset_peak_memory_stats()
        torch.cuda.synchronize()
        t0 = time.perf_counter_ns()
        scorer = Scorer(spec, torch, transformers)
        torch.cuda.synchronize()
        record["load"] = {"success": True, "load_time_ms": (time.perf_counter_ns() - t0) / 1e6,
                          "allocated_after_load_bytes": torch.cuda.memory_allocated(),
                          "peak_during_load_bytes": torch.cuda.max_memory_allocated(),
                          "parameters": sum(p.numel() for p in scorer.model.parameters()),
                          "parameter_numel_by_dtype": dict(sum(
                              (Counter({str(p.dtype): p.numel()}) for p in scorer.model.parameters()),
                              Counter())),
                          "model_class": f"{type(scorer.model).__module__}.{type(scorer.model).__name__}",
                          "tokenizer_class": f"{type(scorer.tokenizer).__module__}.{type(scorer.tokenizer).__name__}",
                          "loader_kwargs": scorer.loader_kwargs,
                          "remote_code_identity": scorer.remote_code_identity}
    except RemoteCodeIdentityError:
        raise  # fail-closed: never write an artifact for unverified remote code
    except Exception as exc:  # recorded, not hidden: load failure is a smoke result
        if spec["trust_remote_code"]:
            # e.g. the pinned code revision is not resolvable: the code identity is unproven.
            raise RemoteCodeIdentityError(f"remote-code load failed: {type(exc).__name__}: {exc}") from exc
        record["load"]["error"] = f"{type(exc).__name__}: {exc}"
        return record

    try:
        lengths = {i: scorer.token_lengths(p["query"], [c["passage"] for c in p["candidates"]])
                   for i, p in pool.items()}
        flat = [n for v in lengths.values() for n in v]
        record["token_lengths"] = {"min": min(flat), "max": max(flat), "cap": MAX_LENGTH,
                                   "truncated_pairs": sum(n > MAX_LENGTH for n in flat)}
        if record["token_lengths"]["truncated_pairs"]:
            raise RuntimeError("a pair exceeds MAX_LENGTH; smoke would compare truncated input")

        torch.cuda.reset_peak_memory_stats()
        samples, scores_by_pass = [], []
        for pass_no in range(WARMUP_PASSES + MEASURED_PASSES):
            this_pass = {}
            for item_id, p in pool.items():
                passages = [c["passage"] for c in p["candidates"]]
                torch.cuda.synchronize()
                t0 = time.perf_counter_ns()
                scores = scorer.score(p["query"], passages)
                torch.cuda.synchronize()
                elapsed = time.perf_counter_ns() - t0
                if pass_no >= WARMUP_PASSES:
                    samples.append({"pass": pass_no - WARMUP_PASSES, "item_id": item_id, "ns": elapsed})
                this_pass[item_id] = scores
            if pass_no >= WARMUP_PASSES:
                scores_by_pass.append(this_pass)
        ms = [s["ns"] / 1e6 for s in samples]
        record["latency"] = {"unit": "ms per query (7 pairs, tokenize+forward, synced)",
                             "n": len(ms), "p50": percentile(ms, 50), "p95": percentile(ms, 95),
                             "min": min(ms), "max": max(ms), "raw_samples": samples}
        record["vram"] = {"inference_peak_allocated_bytes": torch.cuda.max_memory_allocated(),
                          "inference_peak_reserved_bytes": torch.cuda.max_memory_reserved(),
                          "allocated_after_load_bytes": record["load"]["allocated_after_load_bytes"]}
        reference = scores_by_pass[0]
        max_drift = max(abs(a - b) for sp in scores_by_pass for i in sp for a, b in zip(sp[i], reference[i]))

        per_item = {}
        for item_id, p in pool.items():
            scores = reference[item_id]
            order = sorted(range(POOL_N), key=lambda j: (-scores[j], j))  # tie -> Hybrid order
            ranked = [p["candidates"][j]["document_id"] for j in order]
            relevant = relevant_documents(golden[item_id])
            rel_scores = [s for s, c in zip(scores, p["candidates"]) if c["document_id"] in relevant]
            non_scores = [s for s, c in zip(scores, p["candidates"]) if c["document_id"] not in relevant]
            stable = all(
                sorted(range(POOL_N), key=lambda j: (-sp[item_id][j], j)) == order for sp in scores_by_pass)
            per_item[item_id] = {
                "slices": SMOKE_ITEMS[item_id],
                "scores_in_hybrid_order": [{"document_id": c["document_id"], "chunk_id": c["chunk_id"],
                                            "score": s} for c, s in zip(p["candidates"], scores)],
                "margin_best_relevant_minus_best_other": max(rel_scores) - max(non_scores),
                "ranking_stable_across_passes": stable,
                **sanity(golden[item_id], ranked),
            }
        record["per_item"] = per_item
        record["score_max_abs_drift_across_passes"] = max_drift
        record["inference"] = {"success": True, "batch_inference": True}
    except Exception as exc:
        record["inference"]["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        record["environment"]["other_gpu_processes_after"] = [
            p for p in gpu_processes() if p not in others_at_start and not p.startswith(f"{__import__('os').getpid()},")]
        del scorer
        gc.collect()
        torch.cuda.empty_cache()
    return record


def artifact_provenance(record):
    """What the artifact itself records about its execution; nothing is back-filled."""
    prov = record.get("provenance")
    if prov is None:
        return {"status": "NOT_RECORDED", "schema": record["schema"],
                "note": "pre-provenance artifact reused byte-unchanged; script sha, git state, timestamp, "
                        "host and loaded dtype were not recorded at execution"}
    return {"status": "RECORDED", "schema": record["schema"], "executed_at_utc": prov["executed_at_utc"],
            "script_sha256": prov["script"]["sha256"], "git_head": prov["git"]["head"],
            "working_tree_clean": prov["git"]["working_tree_clean"],
            "remote_code_identity": record["load"].get("remote_code_identity")}


def summarize(selected):
    golden, pool, dense_rankings, refs = load_inputs()
    rows = {}
    baselines = {
        "hybrid (no rerank)": {i: [c["document_id"] for c in p["candidates"]] for i, p in pool.items()},
        "dense": dense_rankings,
    }
    for name, rankings in baselines.items():
        rows[name] = {i: sanity(golden[i], r) for i, r in rankings.items()}
    models, artifacts, errors = {}, {}, []
    for key in CANDIDATES:
        path = OUT_DIR / f"{key}.json"
        if path.exists():
            raw = path.read_bytes()
            models[key] = json.loads(raw)
            artifacts[key] = {"path": path.relative_to(ROOT).as_posix(), "sha256": sha256_bytes(raw),
                              "provenance": artifact_provenance(models[key])}
            errors += [f"{key}: {e}" for e in validate_artifact(key, models[key], refs)]
            if models[key]["inference"]["success"]:
                rows[key] = models[key]["per_item"]
    if errors:
        raise SystemExit("smoke artifact integrity check failed:\n  " + "\n  ".join(errors))
    if selected not in rows or selected not in CANDIDATES:
        raise SystemExit(f"selected candidate {selected!r} has no successful smoke artifact")

    def counts(per):
        return {"top1_relevant": sum(v["top1_relevant"] for v in per.values()),
                "sufficiency_at_1": sum(v["sufficiency_at_1"] for v in per.values()),
                "sufficiency_at_3": sum(v["sufficiency_at_3"] for v in per.values()),
                "mean_rr": sum(v["reciprocal_rank"] for v in per.values()) / len(per),
                "hard_negative_above_relevant_items": [i for i, v in per.items()
                                                       if v["hard_negative_above_first_relevant"]],
                "obvious_offtopic_top1_items": [i for i, v in per.items() if v["obvious_offtopic_top1"]],
                "top1_misses": [i for i, v in per.items() if not v["top1_relevant"]],
                "n": len(per)}

    summary = {"schema": "m4-5-reranker-smoke-summary-v2", "run_class": "SMOKE_NON_CANONICAL",
               "note": "9-item smoke subset; not a Phase 2 retrieval metric; not comparable to M4-4 values",
               "summarized_by": script_identity(),
               "selected": {"candidate_key": selected, "repo": CANDIDATES[selected]["repo"],
                            "revision": CANDIDATES[selected]["revision"]},
               "inputs": refs, "smoke_items": SMOKE_ITEMS, "artifacts": artifacts,
               "sanity": {name: counts(per) for name, per in rows.items()},
               "per_item_first_relevant_rank": {i: {name: per[i]["first_relevant_rank"] for name, per in rows.items()}
                                                for i in SMOKE_ITEMS},
               "models": {k: {"load_success": m["load"]["success"],
                              "inference_success": m["inference"]["success"],
                              "load_time_ms": m["load"].get("load_time_ms"),
                              "parameters": m["load"].get("parameters"),
                              "allocated_after_load_bytes": m["load"].get("allocated_after_load_bytes"),
                              "inference_peak_allocated_bytes": m.get("vram", {}).get("inference_peak_allocated_bytes"),
                              "p50_ms": m.get("latency", {}).get("p50"), "p95_ms": m.get("latency", {}).get("p95"),
                              "token_lengths": m.get("token_lengths"),
                              "score_max_abs_drift_across_passes": m.get("score_max_abs_drift_across_passes"),
                              "rankings_stable": all(v["ranking_stable_across_passes"] for v in m.get("per_item", {}).values()),
                              "margins": {i: v["margin_best_relevant_minus_best_other"]
                                          for i, v in m.get("per_item", {}).items()},
                              "error": m["load"].get("error") or m["inference"].get("error")}
                          for k, m in models.items()}}
    (OUT_DIR / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({k: v for k, v in summary.items() if k in ("sanity", "per_item_first_relevant_rank", "models")},
                     ensure_ascii=False, indent=1))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", choices=sorted(CANDIDATES))
    parser.add_argument("--summarize", action="store_true")
    parser.add_argument("--selected", choices=sorted(CANDIDATES), help="decided candidate, with --summarize")
    args = parser.parse_args()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if args.summarize:
        if not args.selected:
            parser.error("--summarize requires --selected")
        summarize(args.selected)
        return
    if not args.model:
        parser.error("--model or --summarize is required")
    record = run_model(args.model)
    (OUT_DIR / f"{args.model}.json").write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n")
    print(args.model, "load", record["load"].get("success"), "inference", record["inference"].get("success"),
          record["load"].get("error") or record["inference"].get("error") or "",
          "p50", record.get("latency", {}).get("p50"), "p95", record.get("latency", {}).get("p95"))
    if not (record["load"].get("success") and record["inference"].get("success")):
        sys.exit(1)


if __name__ == "__main__":
    main()
