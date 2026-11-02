"""OpenAI Responses API adapter — §18 `LLMPort`, §19, §31.

    prompt: str → provider call → completion text: str

The **only implemented** generation adapter. That is a fact about this
repository's code, not a decision: System-Architecture §42 still lists the LLM
Provider as an Open Decision, NFR §15 still defers Provider/Model to an ADR, no
candidate comparison exists here, and nothing in the Composition Root selects a
provider. Reaching this adapter means calling
`composition_root.wiring.build_openai_llm` by name.

Kept at the port's capability, not the provider's
-------------------------------------------------
The Responses API offers JSON-schema-enforced structured output (`text.format`),
and it is **deliberately not used**. Three reasons:

  - §18 keeps `LLMPort` at "produce text from a prompt" and names
    `structured_output` among the capabilities it must not grow.
  - Ownership. The envelope (`answer` + `evidence_ids`) is owned by
    `dask.ai.generation.parsing`; expressing it a second time as a provider
    request schema would split one contract across two layers, where they can
    drift apart silently.
  - Phase 3. PRD §Phase 3 moves generation onto a locally served open-source
    model, which must satisfy this same port. Depending on a hosted provider's
    schema enforcement now would make the port unsatisfiable then — and would
    hide, until that moment, how well a model actually follows the envelope.

Measured instead of assumed: with the envelope requested in the prompt and
validated application-side, a real run over the pilot corpus returned bare JSON
(no code fence) on a 3379-character prompt carrying 2400 characters of
PDF-extracted Korean text. Adopting structured output later remains possible; it
would be recorded in m2-service-baseline §2.5 as a change to what the adapter
requests.

Failure boundary (§31, §32, NFR-R01, NFR-R02)
---------------------------------------------
Every provider, transport and protocol fault leaves as
`SystemFailure(FailedComponent.LLM, ...)`. `LLMPort`'s contract fixes that
mapping, and §32 needs a generation failure to stay distinguishable from an
embedding-provider failure (`EXTERNAL_PROVIDER`):

    authentication / rate limit / 4xx / 5xx   → SystemFailure(LLM)
    timeout / connection error                → SystemFailure(LLM)
    incomplete (max_output_tokens, filter)    → SystemFailure(LLM)
    refusal                                   → SystemFailure(LLM)
    response without usable text              → SystemFailure(LLM)

    unusable response shape                   → SystemFailure(LLM)

No raw `openai` exception escapes, and no failure is turned into a domain result:
a refusal or a content filter says nothing about whether the school documents
contain an answer, so it must never become `INSUFFICIENT_EVIDENCE` (§31).

The boundary covers **reading** the response as well as making the call. An
unexpected response shape (a non-iterable `output`, a content part that is not a
part) is a provider protocol fault, so a raw `TypeError`/`AttributeError` from
extraction must not escape either — it would bypass §32 attribution exactly as a
raw SDK error would.

Every raise here uses `from None` (NFR-S05)
-------------------------------------------
The provider exception is deliberately **not** chained. A provider message can
echo request content or a credential, and `raise ... from exc` keeps that message
reachable: the `text` log format uses the standard `logging.Formatter`, which
prints the chained traceback whenever a record carries `exc_info` — and
`dask.api.errors` logs a `SystemFailure` with `exc_info=exc`. `from None` sets
`__suppress_context__`, so no supported log format can print the original text.

What is kept is what an operator needs and what is safe: the exception's **type
name** in the message, and `FailedComponent.LLM` for §32 attribution. The
provider's own wording is not reconstructed anywhere.

Request configuration
---------------------
    input            one user message carrying the whole grounded prompt
    instructions     unset — the prompt is one versioned artifact
                     (`dask.ai.generation.prompt`), and splitting it across
                     `instructions` and `input` would make PROMPT_VERSION stop
                     identifying the text actually sent
    text.format      unset — see "Port symmetry" above
    temperature      unset — the provider default applies; determinism for tests
                     comes from a fake adapter, not from a sampling parameter
    store            False — the prompt carries school-document content, and this
                     adapter does not ask a provider to retain it (NFR-S03 keeps
                     source access bounded; no canonical document authorizes
                     provider-side retention)
    max_retries      0 — NFR-R02 wants a bounded wait and retries would make the
                     bound `timeout × (n + 1)`; NFR-R03 defers the retry and
                     idempotency strategy, so this adapter invents none
    tools/streaming  absent — Phase 1 scope (§18, PRD §5.1)

Token usage (ADR-021)
---------------------
`generate` still returns only the text. Right after a response arrives — before any
text is read, so a truncated or refused response that was billed is still counted — the
adapter hands `usage.input_tokens`, `usage.output_tokens` and
`usage.input_tokens_details.cached_tokens` to `dask.usage.report_usage`, which writes
into a slot a `UsageRecordingLLM` opened for that call. With no slot open it does
nothing, and nothing is held on the adapter itself. Missing or unusable counts are
reported as unknown, never as zero (`openai_usage.extract_usage`).

Admission and the service tier (M11-4 S3, ADR-023 §3.1, §3.3.1)
---------------------------------------------------------------
Two opt-in behaviours, both off by default so that nothing that builds this adapter today (the
service, the evaluation scripts) sends a different request or fails differently:

  admission_required   The monthly budget guard reserves a call *before* the provider is reached
                       and hands the reservation over as a `dask.usage` call binding. With this
                       on, `generate` raises `SystemFailure(LLM)` **before any request is made**
                       unless a binding is in force and has not already been used to send — so
                       code that obtained this object without going through the guard cannot
                       spend, and one admission cannot stand behind two requests.

  service_tier_policy  `UNSPECIFIED` (default) sends no tier, as before: the project's setting
                       decides. `PINNED_DEFAULT` sends `service_tier="default"`, the tier whose
                       pricing the guard has verified. `PROJECT_ATTESTED_DEFAULT` sends none and
                       relies on a dated, evidenced attestation that the project is set to
                       `default`; that attestation is checked **on every call** and an
                       expired, future-dated or missing one fails the call before a request.
                       A guarded adapter (`admission_required`) must pin or attest a tier.

A policy is a claim about the request, not about the answer: whatever the policy, the tier and
model the *response* reports are read (`extract_response_meta`) and a response that is not on a
verified tier is recorded as unverified. Changing a setting therefore cannot make an unverified
response look verified; the database-side check that the adapter's policy matches the attestation
stored with the price is the guard's (S6).

Credentials (NFR-S04, NFR-S05)
------------------------------
The API key is never a `Settings` field, never a constructor argument and never
passed through application code: the SDK reads `OPENAI_API_KEY` from the process
environment. The secret therefore cannot appear in a `Settings` repr, a log
record or a traceback frame, and it can be rotated without touching code. No
error message raised here includes a provider message body, which can echo
request content.

One behaviour worth knowing: this client validates credential presence when it is
**constructed**, so a missing key surfaces from `build_openai_llm` rather than at
the first request. That is still a generation-component failure
(`SystemFailure(LLM)`) and still fails closed — it just happens earlier. The
message names the component, never the variable's value.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.llm.openai_usage import extract_response_meta, extract_usage
from dask.usage import current_binding, report_not_sent, report_send_started, report_usage

__all__ = [
    "ATTESTATION_MAX_AGE",
    "OpenAIResponsesLLM",
    "ServiceTierAttestation",
    "ServiceTierPolicy",
    "attestation_problem",
]

ATTESTATION_MAX_AGE = timedelta(days=35)  # a service-tier attestation is a dated statement and it expires

_VERIFIED_TIER = "default"  # the tier whose pricing the budget guard has verified (ADR-023 §3.3.1)

_TEXT_PART = "output_text"
_REFUSAL_PART = "refusal"

# A response that did not complete carries no usable answer, and each reason is a
# different fault — none of them a statement about the evidence.
_INCOMPLETE_REASONS = {
    "max_output_tokens": "the provider truncated the generation at max_output_tokens",
    "content_filter": "the provider stopped the generation at a content filter",
}


def _failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.LLM, message)


def attestation_problem(
    attestation: "ServiceTierAttestation | None", *, now: datetime, max_age: timedelta = ATTESTATION_MAX_AGE
) -> str | None:
    """Why an attestation cannot back a call at `now`, or `None` when it can.

    One rule for every place that asks — the adapter before each call, and start-up and the deploy preflight before
    the first one — so that they cannot disagree: missing, dated in the future, or `max_age` old (the boundary is
    closed: exactly `max_age` is already expired). The words name the problem and never the date.
    """
    if attestation is None:
        return "missing"
    age = now - attestation.checked_at
    if age < timedelta(0):
        return "dated in the future"
    if age >= max_age:
        return "expired"
    return None


class ServiceTierPolicy(str, Enum):
    """How the request relates to the service tier. The two non-legacy values are the strings
    the price row's attestation carries (`dask.budget.SERVICE_TIER_POLICIES`)."""

    UNSPECIFIED = "UNSPECIFIED"  # legacy: no tier is requested; the project's setting decides
    PINNED_DEFAULT = "PINNED_DEFAULT"
    PROJECT_ATTESTED_DEFAULT = "PROJECT_ATTESTED_DEFAULT"


@dataclass(frozen=True, slots=True)
class ServiceTierAttestation:
    """A person's dated statement, with evidence, that the project serves the `default` tier.

    It is a claim and is treated as one: it names who made it, when, and where the evidence is,
    and it expires. It is not a setting that can be flipped to turn a check off.
    """

    attested_by: str
    checked_at: datetime
    evidence_urls: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.attested_by, str) or not self.attested_by.strip():
            raise ValueError("an attestation names who attests it")
        if not isinstance(self.checked_at, datetime) or self.checked_at.utcoffset() is None:
            raise ValueError("checked_at must be a timezone-aware datetime")
        urls = self.evidence_urls
        if (
            not isinstance(urls, tuple)
            or not urls
            or not all(isinstance(u, str) and u.startswith("https://") and len(u) > 8 and not any(c.isspace() for c in u) for u in urls)
        ):
            raise ValueError("an attestation cites at least one https evidence URL")


class OpenAIResponsesLLM:
    """`LLMPort` over the OpenAI Responses API."""

    def __init__(
        self,
        *,
        model: str,
        max_output_tokens: int,
        timeout_seconds: float,
        client: object | None = None,
        admission_required: bool = False,
        service_tier_policy: ServiceTierPolicy = ServiceTierPolicy.UNSPECIFIED,
        tier_attestation: ServiceTierAttestation | None = None,
        attestation_max_age: timedelta = ATTESTATION_MAX_AGE,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if not model.strip():
            raise ValueError("model must be non-empty")
        if isinstance(max_output_tokens, bool) or not isinstance(max_output_tokens, int):
            raise ValueError("max_output_tokens must be an integer")
        if max_output_tokens < 1:
            raise ValueError("max_output_tokens must be positive")
        # Finite for the same reason the parser timeout is (NFR-R02): `None` and
        # infinity are unbounded waits, and NaN would reach the SDK only to fail
        # there. There is no way to configure an unbounded generation call.
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite positive number")
        if not isinstance(admission_required, bool):
            raise ValueError("admission_required must be a bool")
        if not isinstance(service_tier_policy, ServiceTierPolicy):
            raise ValueError("service_tier_policy must be a ServiceTierPolicy")
        attested = service_tier_policy is ServiceTierPolicy.PROJECT_ATTESTED_DEFAULT
        if attested and not isinstance(tier_attestation, ServiceTierAttestation):
            # Attesting a tier is not a flag: without the evidence there is nothing to attest.
            raise ValueError("PROJECT_ATTESTED_DEFAULT needs a ServiceTierAttestation")
        if not attested and tier_attestation is not None:
            raise ValueError("an attestation belongs to PROJECT_ATTESTED_DEFAULT only")
        if admission_required and service_tier_policy is ServiceTierPolicy.UNSPECIFIED:
            raise ValueError("a guarded adapter must pin or attest a service tier")
        if not isinstance(attestation_max_age, timedelta) or attestation_max_age <= timedelta(0):
            raise ValueError("attestation_max_age must be a positive timedelta")
        self._model = model
        self._max_output_tokens = max_output_tokens
        self._timeout_seconds = timeout_seconds
        self._admission_required = admission_required
        self._tier_policy = service_tier_policy
        self._tier_attestation = tier_attestation
        self._attestation_max_age = attestation_max_age
        self._now = now if now is not None else (lambda: datetime.now(timezone.utc))
        self._client = client if client is not None else self._build_client()

    @property
    def model(self) -> str:
        return self._model

    @property
    def max_output_tokens(self) -> int:
        """The most output the provider may bill for one call: the upper bound a reservation uses."""
        return self._max_output_tokens

    @property
    def service_tier_policy(self) -> ServiceTierPolicy:
        return self._tier_policy

    @property
    def admission_required(self) -> bool:
        return self._admission_required

    def _check_attestation(self) -> None:
        """Fail the call, before any request, unless a current attestation backs the policy."""
        if attestation_problem(self._tier_attestation, now=self._now(), max_age=self._attestation_max_age) is not None:
            raise _failure("the service tier attestation is missing or expired")

    def _build_client(self) -> object:
        """Construct the SDK client. Imports the provider SDK lazily.

        The import sits here, not at module scope, so that importing
        `dask.infrastructure` — or starting the API — needs no provider SDK. A
        process that never generates with this provider never loads it.
        """
        try:
            import openai
        except ImportError:  # pragma: no cover - depends on the extra
            raise _failure(
                "the OpenAI provider SDK is not installed; "
                "install the 'generation-openai' extra"
            ) from None
        try:
            # The key comes from OPENAI_API_KEY in the environment; it is never
            # read, held or logged by application code.
            return openai.OpenAI(
                timeout=self._timeout_seconds,
                max_retries=0,
            )
        except Exception as exc:  # noqa: BLE001 - client construction is provider territory
            # A missing or malformed credential surfaces here. NFR-U03: the
            # message names the component, never the credential.
            raise _failure(
                f"could not initialize the generation provider: {type(exc).__name__}"
            ) from None

    def generate(self, prompt: str) -> str:
        """Return the completion for `prompt` (§18)."""
        # Each refusal below happens before a request exists, and says so (`report_not_sent`) so that a call the
        # budget guard reserved for is settled at nothing (M11-4 R3). Only these three places say it: they are the
        # adapter's own checks, ahead of the point of no return (`report_send_started`, below). Nothing that
        # follows is ever reported as not sent, whatever it raises: a timeout, a 429 or a 5xx can come after a
        # request left.
        if not isinstance(prompt, str) or not prompt.strip():
            # A caller bug, not a provider fault — but still not a domain result.
            report_not_sent()
            raise ValueError("prompt must be a non-empty string")
        # Both checks below fail the call before any request exists. The attestation comes first:
        # a call that cannot be sent should not use up the admission that was made for it.
        if self._tier_policy is ServiceTierPolicy.PROJECT_ATTESTED_DEFAULT:
            try:
                self._check_attestation()
            except SystemFailure:
                report_not_sent()
                raise
        if self._admission_required:
            binding = current_binding()
            if binding is None or not binding.claim_for_send():
                report_not_sent()
                raise _failure("the provider call was not admitted by the budget guard")
        request: dict[str, object] = {
            "model": self._model,
            "input": [{"role": "user", "content": prompt}],
            "max_output_tokens": self._max_output_tokens,
            "store": False,
        }
        if self._tier_policy is ServiceTierPolicy.PINNED_DEFAULT:
            request["service_tier"] = _VERIFIED_TIER
        report_send_started()  # the point of no return: whatever happens now, the provider may have been reached
        try:
            response = self._client.responses.create(**request)
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - every provider fault is an LLM failure
            # Deliberately one branch: §32 needs "the LLM failed", and splitting
            # authentication / timeout / rate limit / 5xx into different
            # components would claim a distinction the taxonomy does not have.
            # The type name goes to the operator; the user-facing message is
            # produced at the API boundary.
            raise _failure(f"generation provider call failed: {type(exc).__name__}") from None
        # Token usage is reported before any text is read, so a response that is then
        # refused or found truncated — and still billed — is counted (ADR-021). Neither
        # call raises, and with no capture open this does nothing.
        report_usage(extract_usage(response), meta=extract_response_meta(response))
        # Reading the response is inside the boundary too: an unexpected response
        # shape is a provider protocol fault, and a raw `TypeError` escaping here
        # would bypass §32 attribution exactly as a raw SDK error would.
        try:
            return self._extract_text(response)
        except SystemFailure:
            # Already attributed by `_extract_text` (truncation, refusal, no
            # text): keep its specific message rather than wrapping it twice.
            raise
        except Exception as exc:  # noqa: BLE001 - a malformed response is a provider fault
            raise _failure(
                f"the provider returned an unusable response shape: {type(exc).__name__}"
            ) from None

    def _extract_text(self, response: object) -> str:
        """Pull the completion text out of the provider's response object.

        This is the point where provider shape stops: a `str` leaves, and no SDK
        type reaches `dask.ai`.
        """
        status = getattr(response, "status", None)
        if status == "incomplete":
            details = getattr(response, "incomplete_details", None)
            reason = getattr(details, "reason", None)
            raise _failure(
                _INCOMPLETE_REASONS.get(reason, "the provider returned an incomplete generation")
            )
        if status not in (None, "completed"):
            # `failed` / `in_progress` / anything new: no usable answer, and the
            # provider's own error body is not repeated (NFR-S05).
            raise _failure(f"the provider returned a response with status {status!r}")

        parts: list[str] = []
        for item in getattr(response, "output", None) or []:
            for part in getattr(item, "content", None) or []:
                part_type = getattr(part, "type", None)
                if part_type == _REFUSAL_PART:
                    # A policy decline is a provider fault, not an absence of
                    # evidence (§31).
                    raise _failure("the provider declined to answer")
                if part_type == _TEXT_PART and isinstance(getattr(part, "text", None), str):
                    parts.append(part.text)

        text = "".join(parts).strip()
        if not text:
            # Reasoning items and tool items carry no `output_text`, so an empty
            # join means there was no answer — not that one should be guessed at.
            raise _failure("the provider returned no text content")
        return text
