"""Stage 2 retrieval metrics; Benchmark Plan §3.2-§3.5.

Candidate-independent. The input is an already deterministic document ranking
(S0 output, §3.1.1) per Golden item; this module never embeds, searches,
ranks, re-orders or computes eligibility. The caller owns the run-scoped
`Evaluable(run)` partition (§4.3) and passes only evaluable items.

Metric definitions are not re-derived here. `sufficient()` (the K-free §5
predicate) and `normalize()` (the §3.5.2 NFC/whitespace rule) are reused from
golden_tools rather than reimplemented.
"""
from dataclasses import dataclass
from types import MappingProxyType

try:
    from scripts.golden_tools import nonempty, normalize, sufficient
except ModuleNotFoundError:
    from golden_tools import nonempty, normalize, sufficient

# §3.1 pilot-v0.1 protocol default. The run manifest owns the actual values.
K_VALUES = (1, 3, 5)

# §3.5.4 reporting slices.
EVIDENCE_FORMS = ("PROSE", "TABLE", "LIST")


@dataclass(frozen=True)
class ItemScores:
    """Per-item observations; aggregation happens over the evaluable set."""
    item_id: str
    sufficiency: bool
    recall_hits: int          # |S(item) ∩ top_K|
    relevant_total: int       # |S(item)|
    reciprocal_rank: float
    quote_hit: bool | None    # None = N/A (§3.5.1), never a miss


def _ranked(ranked_document_ids):
    values = list(ranked_document_ids)
    if any(not nonempty(value) for value in values):
        raise ValueError("invalid document_id in ranking")
    if len(set(values)) != len(values):
        # §3.1.1: a document appears in the ranked result exactly once.
        raise ValueError("duplicate document_id in ranking")
    return values


def _answerable_groups(item):
    """Reject unanswerable items instead of scoring them as a miss (§3.2.1)."""
    groups = item.get("evidence_groups") if isinstance(item, dict) else None
    if not isinstance(groups, list):
        raise ValueError("item has no evidence_groups list")
    if not groups:
        raise ValueError(
            f"{item.get('id')!r} is unanswerable; excluded from the denominator "
            "by Benchmark Plan §3.2.1, not scored as false"
        )
    return groups


def top_k(ranked_document_ids, k):
    """§3.1.1: K applies to the deduplicated document ranking."""
    if type(k) is not int or k < 1:
        raise ValueError("K must be a positive integer")
    # A K larger than the ranking is not an error; the whole ranking is used.
    return _ranked(ranked_document_ids)[:k]


def relevant_documents(item):
    """S(item) = union of every evidence_group's document_ids (§3.3).

    partial_evidence_items are excluded by §3.3.1.
    """
    return {evidence["document_id"]
            for group in _answerable_groups(item) for evidence in group["items"]}


def sufficiency_at_k(item, ranked_document_ids, k):
    """§3.2: the §5 predicate applied to the top-K document set."""
    _answerable_groups(item)
    return bool(sufficient(item, top_k(ranked_document_ids, k)))


def document_recall_at_k(item, ranked_document_ids, k):
    """§3.3: returns (|S ∩ top_K|, |S|) so micro-average can reuse the counts."""
    relevant = relevant_documents(item)
    return len(relevant & set(top_k(ranked_document_ids, k))), len(relevant)


def reciprocal_rank(item, ranked_document_ids):
    """§3.4: 1/rank of the first relevant document over the full ranking.

    Not truncated by K. The caller records the ranking it supplied.
    """
    relevant = relevant_documents(item)
    for rank, document_id in enumerate(_ranked(ranked_document_ids), 1):
        if document_id in relevant:
            return 1.0 / rank
    return 0.0


def quoted_evidence(item, form=None):
    """Evidence items carrying a quote, optionally restricted to one form."""
    return [evidence for group in _answerable_groups(item) for evidence in group["items"]
            if nonempty(evidence.get("quote"))
            and (form is None or evidence["evidence_form"] == form)]


def unquoted_evidence(item, form=None):
    """Quote-less evidence; the §3.5.1 N/A source, not a miss."""
    return [evidence for group in _answerable_groups(item) for evidence in group["items"]
            if not nonempty(evidence.get("quote"))
            and (form is None or evidence["evidence_form"] == form)]


def quote_hit_at_k(item, ranked_document_ids, k, parsed_texts, form=None):
    """§3.5.2 diagnostic. Returns None for N/A (§3.5.1), never False.

    `parsed_texts` maps document_id to the run's whole P0 text. Chunk
    boundaries are not consulted; matching is document-level.
    """
    evidence = quoted_evidence(item, form)
    if not evidence:
        return None
    retrieved = set(top_k(ranked_document_ids, k))
    for candidate in evidence:
        document_id = candidate["document_id"]
        if document_id not in retrieved:
            continue
        if document_id not in parsed_texts:
            raise ValueError(f"missing parsed text for {document_id!r}")
        # Exact substring after NFC + whitespace collapse + trim. No casefold,
        # punctuation rewrite, OCR correction or fuzzy matching (§3.5.2).
        if normalize(candidate["quote"]) in normalize(parsed_texts[document_id]):
            return True
    return False


def _mean(values):
    values = list(values)
    return sum(values) / len(values) if values else None


def score_item(item, ranked_document_ids, k, parsed_texts):
    hits, total = document_recall_at_k(item, ranked_document_ids, k)
    return ItemScores(
        item_id=item["id"],
        sufficiency=sufficiency_at_k(item, ranked_document_ids, k),
        recall_hits=hits,
        relevant_total=total,
        reciprocal_rank=reciprocal_rank(item, ranked_document_ids),
        quote_hit=quote_hit_at_k(item, ranked_document_ids, k, parsed_texts),
    )


def _quote_hit_slice(items, rankings, k, parsed_texts, form):
    """§3.5.4 per-form slice; N/A items are preserved as a count, not a miss."""
    hits, denominator, not_applicable = 0, [], []
    for item in items:
        result = quote_hit_at_k(item, rankings[item["id"]], k, parsed_texts, form)
        if result is None:
            # §3.5.1/§3.5.4: quote-less evidence of this form is N/A.
            if unquoted_evidence(item, form):
                not_applicable.append(item["id"])
            continue
        denominator.append(item["id"])
        hits += result
    return dict(hits=hits, denominator=len(denominator),
                rate=hits / len(denominator) if denominator else None,
                not_applicable=len(not_applicable),
                not_applicable_item_ids=tuple(not_applicable))


def evaluate(items, rankings, *, parsed_texts, k_values=K_VALUES):
    """Compute §3.2-§3.5 over one candidate's rankings.

    `items` are the run's evaluable Golden items (§4.3) and `rankings` maps
    item_id to that item's full deterministic document ranking. Items are
    processed in item_id order so aggregates do not depend on input order.
    """
    items = sorted(items, key=lambda item: item["id"])
    if not items:
        raise ValueError("no evaluable items")
    identities = [item["id"] for item in items]
    if len(set(identities)) != len(identities):
        raise ValueError("duplicate item_id")
    missing = [i for i in identities if i not in rankings]
    if missing:
        raise ValueError(f"missing ranking for {missing[0]!r}")
    for item in items:
        _answerable_groups(item)

    per_k = {}
    for k in k_values:
        scored = [score_item(item, rankings[item["id"]], k, parsed_texts) for item in items]
        recall_hits = sum(s.recall_hits for s in scored)
        recall_total = sum(s.relevant_total for s in scored)
        quote_scored = [s for s in scored if s.quote_hit is not None]
        per_k[k] = dict(
            sufficiency=_mean(float(s.sufficiency) for s in scored),
            document_recall_macro=_mean(s.recall_hits / s.relevant_total for s in scored),
            document_recall_micro=recall_hits / recall_total if recall_total else None,
            quote_hit=dict(
                hits=sum(s.quote_hit for s in quote_scored),
                denominator=len(quote_scored),
                rate=_mean(float(s.quote_hit) for s in quote_scored),
                not_applicable=len(scored) - len(quote_scored),
                not_applicable_item_ids=tuple(
                    s.item_id for s in scored if s.quote_hit is None),
                by_evidence_form={
                    form: _quote_hit_slice(items, rankings, k, parsed_texts, form)
                    for form in EVIDENCE_FORMS
                },
            ),
            items={s.item_id: s for s in scored},
        )
    # MRR is K-free (§3.4); computed once over the full supplied ranking.
    return MappingProxyType(dict(
        evaluable_item_ids=tuple(identities),
        evaluable_item_count=len(items),
        k_values=tuple(k_values),
        mrr=_mean(reciprocal_rank(item, rankings[item["id"]]) for item in items),
        at_k=per_k,
    ))
