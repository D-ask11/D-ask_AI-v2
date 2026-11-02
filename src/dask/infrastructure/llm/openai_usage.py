"""Reads token usage out of an OpenAI Responses response — M11-2 (ADR-021, Proposed).

This is the one place that knows where the provider puts its counts:

    response.usage.input_tokens
    response.usage.output_tokens
    response.usage.input_tokens_details.cached_tokens

Defensive by rule, because `Response.usage` is `Optional` in the SDK and the counts feed
spend accounting later. Nothing is estimated, defaulted or repaired:

  - `usage` missing, or an attribute missing or raising on access → `None`
  - `input_tokens` or `output_tokens` not a non-negative `int` (a `bool` is not one) → `None`,
    so a half-known pair is never reported
  - `cached_tokens` is judged on its own: missing, malformed, or larger than
    `input_tokens` (a subset cannot exceed its whole) → `None` for that field only

`None` means "unknown", never zero. This function never raises.
"""

from __future__ import annotations

from typing import Any

from dask.usage import ResponseMeta, TokenUsage, sanitize_model_name, sanitize_service_tier

__all__ = ["extract_response_meta", "extract_usage"]


def _count(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def extract_usage(response: object) -> TokenUsage | None:
    try:
        usage = getattr(response, "usage", None)
        if usage is None:
            return None
        input_tokens = _count(getattr(usage, "input_tokens", None))
        output_tokens = _count(getattr(usage, "output_tokens", None))
        if input_tokens is None or output_tokens is None:
            return None
        cached_tokens: int | None = None
        try:
            details = getattr(usage, "input_tokens_details", None)
            if details is not None:
                cached_tokens = _count(getattr(details, "cached_tokens", None))
        except Exception:
            cached_tokens = None
        if cached_tokens is not None and cached_tokens > input_tokens:
            cached_tokens = None
        return TokenUsage(input_tokens, output_tokens, cached_tokens)
    except Exception:
        return None


def extract_response_meta(response: object) -> ResponseMeta:
    """What the response says about itself: `service_tier` and `model`, as words (M11-4 S3).

    The provider answers with the tier it actually used (which can differ from the one asked
    for) and the model that served the request (a dated snapshot of an alias). Each is kept only
    if it has the expected shape — a tier the SDK names, a string that looks like a model name —
    and is `None` otherwise, whether it was absent, malformed or raised on access. Nothing is
    guessed or repaired, and this function never raises.
    """
    try:
        tier = sanitize_service_tier(getattr(response, "service_tier", None))
    except Exception:
        tier = None
    try:
        model = sanitize_model_name(getattr(response, "model", None))
    except Exception:
        model = None
    return ResponseMeta(service_tier=tier, model=model)
