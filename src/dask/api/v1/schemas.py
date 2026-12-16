"""`/api/v1` request and response models — `api-specification.md` §4-§6.

These are the **API view** (§26): denormalized, shaped for a caller, and
deliberately not the domain types. No model here subclasses, wraps or re-exports
a `dask.ai` / `dask.conversation` dataclass. The translation happens once, in
`mappers.py`, so that a change to an internal type cannot silently change the
published contract — it breaks the mapper instead, which is where it should
break.

Field sets are closed. What a citation must **not** expose (`evidence_id`,
`chunk_id`, `document_id`, retrieval score, char span, chunk boundary, parser
section/stream) is enforced by those fields not existing on `CitationResponse`
rather than by remembering to strip them. `excerpt` is the user-facing evidence
text (§6.4), not an internal chunk representation.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_serializer, model_validator

from dask.application.assistant_result import EXCERPT_MAX
from dask.conversation.text import has_unstorable_character

# `api-specification.md` §4.3. A bound on stored client input (NFR-S01), not a
# format rule: a UUID (36) fits with room to spare.
TURN_ID_MAX_LENGTH = 128

# `api-specification.md` §4.3. The public bound on a chat query, in code points
# (Python `len`, like the other limits here), for every retrieval mode alike
# (NFR-S01: refused here, before anything is embedded or searched). It is an API
# contract, independent of any model: it is not the reranker's pair-token budget
# (`dask.infrastructure.reranking.transformers_bge.MAX_LENGTH`), which the
# adapter checks on its own.
QUERY_MAX_LENGTH = 1000

__all__ = [
    "ChatRequest",
    "ChatResponse",
    "ChatResultType",
    "CitationResponse",
    "ConversationListResponse",
    "ConversationResponse",
    "DocumentResponse",
    "MessageListResponse",
    "MessageResponse",
    "MessageRoleType",
    "PageLocationResponse",
    "QUERY_MAX_LENGTH",
    "StructuredResponse",
    "StructuredSourceResponse",
    "TURN_ID_MAX_LENGTH",
]


def _non_blank(value: str, field: str) -> str:
    # NFR-S01: refuse at the boundary. Pydantic's `min_length` would accept a
    # string of spaces, which the domain types reject anyway — catching it here
    # turns it into a 400 instead of a 500.
    if not value.strip():
        raise ValueError(f"{field} must not be blank")
    # ADR-016 §9.4: a NUL or lone surrogate cannot be stored by PostgreSQL. Same
    # 400 for every store; the message names the field, never the value.
    if has_unstorable_character(value):
        raise ValueError(f"{field} must not contain NUL or a lone surrogate")
    return value


class ChatResultType(StrEnum):
    """The response types, spelled for the external contract.

    `GROUNDED_ANSWER` and `INSUFFICIENT_EVIDENCE` are the §30 AI results;
    `STRUCTURED_ANSWER` (`api-specification.md` §5.4) is an answer read from
    structured data, with its provenance in `structured` and no citations.

    A separate enum from `dask.ai.generation.response.ResponseType` on purpose
    (§26): the domain may gain a state that is not externally visible, or rename
    one, without that being a published API change. The two vocabularies must
    still agree today, and a test asserts exactly that rather than an import
    making it true by construction.

    The separation is not hypothetical here — the wire field is `result_type`
    while the domain attribute is `response_type`. The mapper is what reconciles
    the two, which is precisely the §26 boundary doing its job.
    """

    GROUNDED_ANSWER = "GROUNDED_ANSWER"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"
    STRUCTURED_ANSWER = "STRUCTURED_ANSWER"


class MessageRoleType(StrEnum):
    """§4.8 message roles, spelled for the external contract (§26)."""

    USER = "USER"
    ASSISTANT = "ASSISTANT"


class ConversationResponse(BaseModel):
    """§4.1 / §4.2. `owner_id` is stored but not echoed back.

    `title` is the conversation's own derived title (§4.9) — `null` until a
    first question is stored.
    """

    model_config = ConfigDict(frozen=True)

    conversation_id: str
    created_at: datetime
    title: str | None


class ConversationListResponse(BaseModel):
    """§4.6. The caller's own conversations, newest first; no pagination.

    Wrapped in an object rather than returned as a bare array so that
    pagination, when a contract adds it, is a new field and not a breaking
    change of the response's top-level type.
    """

    model_config = ConfigDict(frozen=True)

    conversations: tuple[ConversationResponse, ...]


class ChatRequest(BaseModel):
    """§4.3.

    `turn_id` is the client-generated identity of this logical request
    (NFR-R03): unique within the conversation, bound to `query`, and sent
    unchanged on every retry of the same request. It is not the per-attempt
    `X-Request-ID`. Opaque: only non-blank and at most `TURN_ID_MAX_LENGTH`
    characters are checked — a UUID is recommended, not required.

    `query` is non-blank and at most `QUERY_MAX_LENGTH` code points; a longer
    one is a 400 `INVALID_REQUEST` before any retrieval, in every mode.

    `extra="forbid"` is part of the contract, not strictness for its own sake:
    it is what makes "there is no `top_k` API parameter" observable. A silently
    ignored field would let a caller believe it had changed retrieval breadth
    while the service used its configured default (F-006 Open Decision,
    m2-service-baseline §3).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    conversation_id: str
    turn_id: str = Field(max_length=TURN_ID_MAX_LENGTH)
    query: str = Field(max_length=QUERY_MAX_LENGTH)

    @field_validator("conversation_id")
    @classmethod
    def _check_conversation_id(cls, value: str) -> str:
        return _non_blank(value, "conversation_id")

    @field_validator("turn_id")
    @classmethod
    def _check_turn_id(cls, value: str) -> str:
        return _non_blank(value, "turn_id")

    @field_validator("query")
    @classmethod
    def _check_query(cls, value: str) -> str:
        return _non_blank(value, "query")


class PageLocationResponse(BaseModel):
    """§6.2 — a physical PDF page, 1-based."""

    model_config = ConfigDict(frozen=True)

    type: Literal["page"]
    # `ge=1` states the 1-based rule in the generated OpenAPI document, not only
    # in prose and tests. `PageLocation` already rejects a smaller value, so this
    # publishes the constraint rather than adding one.
    page: int = Field(ge=1)


class CitationResponse(BaseModel):
    """External Citation v1.1 — `api-specification.md` §6.1.

    `source_type` stays a plain string: the corpus enum is owned by
    `corpus-manifest-spec.md` and must not be re-declared here (AGENTS.md §4). It
    includes `TXT`, a corpus-only plain-text post snapshot (ADR-013): a TXT citation
    keeps this structure, with `source_type: "TXT"` and `location: null`. Uploads
    never produce one (`api-specification.md` §4.4).

    `source_name` is a non-empty string. For a document that has an attachment it is
    the attachment's display name; a page-body snapshot (official post or static page) has none, so it is the
    official page title — never a generated file name (corpus-manifest-spec §4.1).

    `location` is `null` for HWP, HWPX and TXT. The internal `BodyText/Section{n}` /
    `Contents/section{n}.xml` / `text` stream is a parser storage identifier, not a
    place a reader can turn to, and §24 refuses to invent an HWP, HWPX or TXT page
    number (HWPX: ADR-012 §3.4, TXT: ADR-013 §3.4). A null says "no external location is known",
    which is true, rather than exposing an identifier that means nothing outside
    the parser.
    """

    model_config = ConfigDict(frozen=True)

    title: str
    source_name: str
    source_type: str
    source_uri: str | None
    location: PageLocationResponse | None
    # §6.4: the cited evidence's source-derived text, whitespace-normalized.
    # The bounds are published in the OpenAPI document, not only in prose.
    excerpt: str = Field(min_length=1, max_length=EXCERPT_MAX)


class StructuredSourceResponse(BaseModel):
    """`api-specification.md` §5.4. Where the structured data came from.

    `source_type` is deliberately absent: this is not a corpus document, and the
    corpus `source_type` enum is not widened for it. `cross_check` appears only when
    the data was checked against a second source.
    """

    model_config = ConfigDict(frozen=True)

    kind: str
    name: str
    organization: str | None
    cross_check: dict[str, Any] | None = None

    @model_serializer(mode="wrap")
    def _omit_absent_cross_check(self, handler):  # noqa: ANN001, ANN202
        data = handler(self)
        if data.get("cross_check") is None:
            data.pop("cross_check", None)
        return data


class StructuredResponse(BaseModel):
    """`api-specification.md` §5.4. A structured answer's provenance and payload.

    Opaque to the API layer: `kind`, `status` and `freshness` are strings and `query`
    / `data` JSON objects whose shape the producer and the contract own. `as_of` is
    when the data was last successfully collected, in the same form as `created_at`.
    """

    model_config = ConfigDict(frozen=True)

    schema_version: int
    kind: str
    status: str
    source: StructuredSourceResponse
    as_of: datetime
    freshness: str
    query: dict[str, Any]
    data: dict[str, Any]


def _check_structured(
    result_type: ChatResultType | None,
    citations: tuple[CitationResponse, ...] | None,
    structured: StructuredResponse | None,
) -> None:
    """§5.4: `structured` is present exactly for `STRUCTURED_ANSWER`, which has no citations."""
    if result_type is ChatResultType.STRUCTURED_ANSWER:
        if structured is None:
            raise ValueError("STRUCTURED_ANSWER requires structured")
        if citations:
            raise ValueError("STRUCTURED_ANSWER has no citations")
    elif structured is not None:
        raise ValueError("structured is only for STRUCTURED_ANSWER")


def _omit_absent_structured(data: dict[str, Any]) -> dict[str, Any]:
    """Keep the two original result types byte-identical: no `structured` key at all."""
    if data.get("structured") is None:
        data.pop("structured", None)
    return data


class ChatResponse(BaseModel):
    """§5.

    Both result types are successful 200 responses. `INSUFFICIENT_EVIDENCE` is
    a normal domain result (§31, Invariant 18) and is never converted into an
    HTTP error; the reverse conversion — a System Failure presented as
    `INSUFFICIENT_EVIDENCE` — is forbidden by the same section.

    `conversation_id` is echoed back so a caller holding several turns in flight
    can attribute an answer without correlating on request order.

    Field order follows the published contract so the rendered example and the
    served payload read the same way.
    """

    model_config = ConfigDict(frozen=True)

    conversation_id: str
    answer: str
    result_type: ChatResultType
    citations: tuple[CitationResponse, ...]
    # Present only for STRUCTURED_ANSWER (§5.4); the key is absent otherwise, so a
    # GROUNDED_ANSWER / INSUFFICIENT_EVIDENCE response is unchanged.
    structured: StructuredResponse | None = None

    @model_validator(mode="after")
    def _structured_matches_result_type(self) -> "ChatResponse":
        _check_structured(self.result_type, self.citations, self.structured)
        return self

    @model_serializer(mode="wrap")
    def _omit_absent_structured_key(self, handler):  # noqa: ANN001, ANN202
        return _omit_absent_structured(handler(self))


class MessageResponse(BaseModel):
    """§4.8. One stored message.

    Every key is always present. On a USER message `reply_to`, `result_type`
    and `citations` are `null` — not applicable, rather than empty. On an
    ASSISTANT message they are what the Chat response returned for that turn.
    """

    model_config = ConfigDict(frozen=True)

    message_id: str
    role: MessageRoleType
    content: str
    created_at: datetime
    reply_to: str | None
    result_type: ChatResultType | None
    citations: tuple[CitationResponse, ...] | None
    # Present only on a STRUCTURED_ANSWER message (§5.4), absent from every other.
    structured: StructuredResponse | None = None

    @model_validator(mode="after")
    def _structured_matches_result_type(self) -> "MessageResponse":
        _check_structured(self.result_type, self.citations, self.structured)
        return self

    @model_serializer(mode="wrap")
    def _omit_absent_structured_key(self, handler):  # noqa: ANN001, ANN202
        return _omit_absent_structured(handler(self))


class MessageListResponse(BaseModel):
    """§4.8. A conversation's messages in store order; no pagination.

    Wrapped in an object for the reason `ConversationListResponse` gives.
    """

    model_config = ConfigDict(frozen=True)

    messages: tuple[MessageResponse, ...]


class DocumentResponse(BaseModel):
    """`api-specification.md` §4.4 / §4.5 — Document metadata, and nothing else.

    What must **not** be exposed — the content hash, chunk list and chunk ids,
    embeddings, retrieval scores, the extracted text and any index state — is
    enforced by those fields not existing here, the same way `CitationResponse`
    enforces its own exclusions. There is no `status` field: registration is
    synchronous, so a document that has a response at all is indexed.

    `source_type` stays a plain string for the reason `CitationResponse` gives.
    """

    model_config = ConfigDict(frozen=True)

    document_id: str
    title: str
    source_name: str
    source_type: str
