"""Untrusted data inside a single-string prompt — PRD 보안 절, §18.

`LLMPort.generate(prompt: str)` takes one string (§18 keeps provider message
roles out of the port), so a prompt's instruction/data separation has to be a
property of the text. Every AI prompt that carries user-controlled or
model-derived text renders that text through `to_prompt_json`: the whole value
becomes **one JSON document on one line**, and the prompt's fixed structure
lives only outside it.

Why this is structural rather than cosmetic: inside a JSON string, a quote,
backslash or control character is escaped, so the text cannot close the string,
add a field or end the document. And because the line never contains a line
break, the text cannot start a new line of the prompt — which is where every
section header (`[근거]`, `[질문 해석]`, …) and delimiter lives.

`json.dumps(..., ensure_ascii=False)` alone does not give the second property:
it leaves U+0085, U+2028 and U+2029 raw, and each of them is a line break to
`str.splitlines()` and plausibly to a model. They are escaped here as `\\u`
sequences, which is still valid JSON for the same value. Korean stays
unescaped so the model reads it as text.
"""

from __future__ import annotations

import json

__all__ = ["to_prompt_json"]

# Line breaks `json.dumps(ensure_ascii=False)` leaves raw. Every other one
# `str.splitlines()` recognizes (\n \r \v \f \x1c-\x1e) is a control character
# below U+0020 and is already escaped by `json.dumps`.
_RAW_LINE_BREAKS = {
    "\u0085": "\\u0085",
    " ": "\\u2028",
    " ": "\\u2029",
}


def to_prompt_json(value: object) -> str:
    """Serialize `value` as one JSON document that is exactly one line."""
    text = json.dumps(value, ensure_ascii=False)
    for raw, escaped in _RAW_LINE_BREAKS.items():
        text = text.replace(raw, escaped)
    return text
