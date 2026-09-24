"""Shared handling of raw `LLMPort` completions.

Two AI stages parse a provider completion as one JSON object — grounded
generation (`generation.parsing`) and query contextualization
(`retrieval.contextualization`). The one syntactic accommodation both make lives
here, so that the rule cannot drift between them.
"""

from __future__ import annotations

__all__ = ["strip_code_fence"]

_FENCE = "```"


def strip_code_fence(raw: str) -> str:
    """Remove a single surrounding code fence, if the model added one.

    This is the one accommodation made, and it is syntactic: a fence wraps the
    JSON document without changing it. Nothing else is repaired — no substring
    hunting for the first `{`, no quote fixing, no truncation recovery — because
    those guess at what the model meant, and a guess would let malformed output
    pass as a valid result.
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
