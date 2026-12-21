"""Offline C0 passage coverage diagnostic. Never changes a ranking or a benchmark result."""
from collections import Counter, defaultdict
from difflib import SequenceMatcher
import hashlib
import json
import math
from pathlib import Path

from dask.infrastructure.search.tokenizer import tokenize

ROOT = Path(__file__).resolve().parents[1]
MODES = ("dense", "hybrid", "hybrid-rerank")


class PassagePool:
    """Keep each representative. Optionally add one distinct passage from its document."""

    def __init__(self, chunks):
        self.by_id = {}
        self.by_doc = defaultdict(list)
        self.tokens = {}
        self.terms = {}
        frequency = Counter()
        for chunk in chunks:
            key = chunk["chunk_id"]
            if key in self.by_id:
                raise ValueError(f"duplicate chunk: {key}")
            self.by_id[key] = chunk
            self.by_doc[chunk["document_id"]].append(key)
            self.tokens[key] = tokenize(chunk["raw_text"])
            self.terms[key] = set(self.tokens[key])
            frequency.update(self.terms[key])
        self.weights = {t: math.log((1 + len(self.by_id)) / (1 + n)) for t, n in frequency.items()}

    def select(self, query, hit, strategy, legs, *, max_extra_characters=None):
        doc, first = hit["document_id"], hit["chunk_id"]
        if self.by_id[first]["document_id"] != doc:
            raise ValueError(f"wrong document for {first}")
        candidates = self.by_doc[doc]
        if strategy == "other_leg":
            candidates = [h["chunk_id"] for leg in legs.values() for h in leg if h["document_id"] == doc]
            if any(self.by_id[key]["document_id"] != doc for key in candidates):
                raise ValueError("leg passage belongs to another document")
            if first not in candidates or len(candidates) > 2:
                raise ValueError("representative must come from one of the two legs")
            return [first] + [key for key in candidates if key != first]
        elif strategy == "representative":
            return [first]
        elif strategy not in ("within_document", "phrase"):
            raise ValueError(strategy)
        tokens = tokenize(query)
        terms = set(tokens)
        scored = []
        for key in candidates:
            if key == first:
                continue
            if max_extra_characters is not None and len(self.by_id[key]["raw_text"]) > max_extra_characters:
                continue
            if strategy == "phrase":
                score = SequenceMatcher(None, tokens, self.tokens[key], autojunk=False).find_longest_match().size
                if score < 3:
                    continue
            else:
                shared = terms & self.terms[key]
                score = math.fsum(self.weights[t] for t in sorted(shared))
            if score > 0:
                scored.append((-score, self.by_id[key]["char_start"], key))
        return [first, min(scored)[2]] if scored else [first]


def locate(item, selected):
    """Count distinct locator hits, never infer sufficiency from a page or quote."""
    found = {}
    for group in item["evidence_groups"]:
        for ref in group["items"]:
            doc = ref["document_id"]
            page, quote = ref.get("page"), ref.get("quote")
            if page is None and not quote:
                raise ValueError(f"unsupported locator: {item['id']} {doc}")
            chunks = [c for c in selected if c["document_id"] == doc and
                      (page is None or c["provenance"].get("page") == page)]
            if page is not None:
                found[doc, page, None] = bool(chunks)
            if quote:
                found[doc, page, quote] = any(quote in c["raw_text"] for c in chunks)
    return found


def replay(pool, items, run, strategy, depth, *, extra_percent=None):
    if extra_percent is not None and (strategy not in ("phrase", "phrase_first") or extra_percent < 0):
        raise ValueError("a nonnegative budget applies only to phrase selection")
    rows, totals = [], Counter()
    for qid in run["evaluation"]["evaluable_item_ids"]:
        item = items[qid]
        hits = run["rankings"][qid][:depth]
        legs = run["legs"][qid] if strategy == "other_leg" else {}
        baseline = sum(len(pool.by_id[hit["chunk_id"]]["raw_text"]) for hit in hits)
        remaining = None if extra_percent is None else baseline * extra_percent // 100
        budget = remaining
        choices = []
        for rank, hit in enumerate(hits, 1):
            method = strategy
            if strategy == "phrase_first":
                method = "phrase" if rank == 1 else "representative"
            choice = pool.select(item["query"], hit, method, legs, max_extra_characters=remaining)
            if remaining is not None and len(choice) > 1:
                remaining -= len(pool.by_id[choice[1]]["raw_text"])
            choices.append(choice)
        selected = [pool.by_id[key] for choice in choices for key in choice]
        matches = locate(item, selected)
        counts = Counter(chunks=len(selected), characters=sum(len(c["raw_text"]) for c in selected))
        for (_, _, quote), matched in matches.items():
            kind = "page" if quote is None else "quote"
            counts[kind + "_total"] += 1
            counts[kind + "_hits"] += int(matched)
        totals.update(counts)
        rows.append({"id": qid, "choices": choices, "baseline_characters": baseline,
                     "extra_character_budget": budget, **counts})
    return {"totals": dict(totals), "rows": rows}


def main():
    from scripts import phase2_final_validate as gate, run_manifest

    manifests = [ROOT / f"evaluation/manifests/run-p2-final-{mode}-kanana-c0-ff55b9e0.yaml"
                 for mode in MODES]
    comparison = ROOT / "evaluation/results/p2-final-comparison-ff55b9e0.json"
    errors = gate.validate_triple(*manifests, comparison, root=ROOT)
    if errors:
        raise SystemExit("\n".join(errors))
    runs = {}
    for mode, path in zip(MODES, manifests, strict=True):
        result = ROOT / run_manifest.load(path)["artifacts"]["result_path"]
        runs[mode] = json.loads(result.read_bytes())["computation"]
    inputs = runs["dense"]["inputs"]

    def verified(name):
        content = (ROOT / inputs[name]["path"]).read_bytes()
        if hashlib.sha256(content).hexdigest() != inputs[name]["sha256"]:
            raise ValueError(f"input hash mismatch: {name}")
        return content

    verified("corpus")
    pool = PassagePool(json.loads(verified("c0_payload")))
    items = {item["id"]: item for item in map(json.loads, verified("golden").splitlines())}
    report = {"kind": "noncanonical-passage-diagnostic", "inputs": inputs,
              "excluded": runs["dense"]["evaluation"]["excluded_items"], "results": []}
    for mode, run in runs.items():
        strategies = ["representative", "within_document", "phrase", "phrase_first"]
        if mode != "dense":
            strategies.append("other_leg")
        for depth in (1, 3, 5):
            for strategy in strategies:
                report["results"].append({"mode": mode, "documents": depth, "strategy": strategy,
                                          **replay(pool, items, run, strategy, depth)})
        for strategy in ("phrase", "phrase_first"):
            for percent in (10, 20, 30):
                report["results"].append({"mode": mode, "documents": 3, "strategy": strategy,
                                          "extra_percent": percent, **replay(
                                              pool, items, run, strategy, 3, extra_percent=percent)})
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
