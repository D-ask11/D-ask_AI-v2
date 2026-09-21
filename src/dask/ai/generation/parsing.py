"""Provider output validation — §25 Citation Invariant, §31 Failure Boundary.

The model returns text; this module turns it into a value the application can
trust, or refuses it:

    raw completion → GeneratedAnswer(answer, evidence_ids)

Two rules decide everything here.

§25 / NFR-AI04.
    A citation may reference only a `RetrievedEvidence` of the current
    execution. So the set of ids the model may return is fixed before the call,
    and an id outside it is rejected. The model selects identities; it never
    invents them, and it never writes a citation string.

§31 / NFR-AI03.
    A refusal here is a **System Failure**, never `INSUFFICIENT_EVIDENCE`. The
    evidence was judged sufficient by the stage that owns that judgement (§29);
    unusable provider output is a generation-path fault, and degrading it into a
    domain result would put a fabricated "근거 부족" answer into evaluation data
    and hide a broken provider (§32).

An answer citing **no** evidence is refused too, and that is a fail-closed
reading of an undecided contract rather than a decision about it. §30 declares
`citations[]` without a minimum cardinality, while UC-001 step 7 has the system
present the answer *together with* its source information and the §33 sequence
draws `GROUNDED_ANSWER` with a Citation. Those do not settle whether a grounded
answer may cite nothing, so this slice does not settle it either: it refuses the
case (AGENTS.md §8, "prefer an explicit validation failure over silent
coercion") and leaves the semantics to §30 / F-007 / F-008. Accepting it would
have been the larger move — it would let an answer with no stated basis reach a
user under a type that promises one.

Note what is *not* undone: the `EvidenceDecision` that already judged this
retrieval `SUFFICIENT` stands. §29 places that stage before generation, so a
generation-path failure cannot retroactively rewrite it, and the pipeline records
the decision before calling a provider (see `dask.ai.pipeline`).

`FailedComponent.LLM` is used rather than `EXTERNAL_PROVIDER`: §31 enumerates
"LLM Timeout" as its own System Failure source, `LLMPort` fixes this mapping in
its contract, and §32 needs a generation failure to be distinguishable from an
embedding-provider failure.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass

from dask.errors import FailedComponent, SystemFailure

__all__ = ["GeneratedAnswer", "parse_generation_output"]

_ANSWER_KEY = "answer"
_EVIDENCE_KEY = "evidence_ids"
_FENCE = "```"


@dataclass(frozen=True, slots=True)
class GeneratedAnswer:
    """A validated grounded answer: text plus the evidence it actually used."""

    answer: str
    evidence_ids: tuple[str, ...]


def _failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.LLM, message)


def _strip_fence(raw: str) -> str:
    """Remove a single surrounding code fence, if the model added one.

    This is the one accommodation made, and it is syntactic: a fence wraps the
    JSON document without changing it. Nothing else is repaired — no substring
    hunting for the first `{`, no quote fixing, no truncation recovery — because
    those guess at what the model meant, and a guess would let a malformed
    generation pass as a grounded answer.
    """
    text = raw.strip()
    if not text.startswith(_FENCE):
        return text
    body = text[len(_FENCE) :]
    newline = body.find("\n")
    if newline == -1 or not body.rstrip().endswith(_FENCE):
        return text
    # The opening fence may carry a language tag ("```json"); the rest is the
    # document, minus the closing fence.
    return body[newline + 1 :].rstrip()[: -len(_FENCE)].strip()


def parse_generation_output(raw: str, available_evidence_ids: Iterable[str]) -> GeneratedAnswer:
    """Validate one completion against the evidence of this execution.

    Raises `SystemFailure(LLM)` when the output is not the agreed JSON object,
    when the answer is empty, when no `evidence_id` is cited, or when an
    `evidence_id` was not offered in the prompt. Duplicate ids are accepted and
    collapsed: naming the same real evidence twice is redundant, not a fabricated
    source, and `ResponseResult` forbids duplicate citations.
    """
    available = tuple(available_evidence_ids)
    known = set(available)
    try:
        payload = json.loads(_strip_fence(raw))
    except (json.JSONDecodeError, TypeError) as exc:
        raise _failure("the provider returned output that is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise _failure("the provider returned JSON that is not an object")

    answer = payload.get(_ANSWER_KEY)
    if not isinstance(answer, str) or not answer.strip():
        raise _failure("the provider returned no answer text")

    # Absent is not treated as empty: a missing key would otherwise pass as "cited
    # nothing", which is the very case below refuses, and it is indistinguishable
    # from a provider that ignored the output contract.
    raw_ids = payload.get(_EVIDENCE_KEY)
    # A bare string is rejected rather than wrapped: `"ev-001"` iterated as
    # characters would silently become five unknown ids, and accepting it would
    # be inventing the model's intent.
    if not isinstance(raw_ids, list):
        raise _failure(f"{_EVIDENCE_KEY} must be a list of evidence ids")
    if any(not isinstance(item, str) for item in raw_ids):
        raise _failure(f"{_EVIDENCE_KEY} must contain only evidence ids")
    if not raw_ids:
        # Fail closed on an undecided contract; see the module docstring.
        raise _failure("the provider returned an answer that cites no evidence")

    unknown = sorted(set(raw_ids) - known)
    if unknown:
        # §25 Invariant: an id that was not retrieved in this execution is a
        # hallucinated source. It is not silently dropped — a dropped id means
        # the answer's stated basis and its citations disagree.
        raise _failure(f"the provider cited evidence outside this execution: {unknown}")

    # Deterministic order: retrieval order, not the order the model happened to
    # list. The same answer therefore always produces the same citations.
    cited = {item for item in raw_ids}
    return GeneratedAnswer(
        answer=answer.strip(),
        evidence_ids=tuple(item for item in available if item in cited),
    )
