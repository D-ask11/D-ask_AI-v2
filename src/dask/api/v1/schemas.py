"""`/api/v1` request and response models — `api-specification.md` §4-§6.

These are the **API view** (§26): denormalized, shaped for a caller, and
deliberately not the domain types. No model here subclasses, wraps or re-exports
a `dask.ai` / `dask.conversation` dataclass. The translation happens once, in
`mappers.py`, so that a change to an internal type cannot silently change the
published contract — it breaks the mapper instead, which is where it should
break.

Field sets are closed. What a citation must **not** expose (`evidence_id`,
`chunk_id`, `document_id`, retrieval score, char span, parser section/stream,
chunk content) is enforced by those fields not existing on `CitationResponse`
rather than by remembering to strip them.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

__all__ = [
    "ChatRequest",
    "ChatResponse",
    "ChatResultType",
    "CitationResponse",
    "ConversationListResponse",
    "ConversationResponse",
    "DocumentResponse",
    "PageLocationResponse",
]


def _non_blank(value: str, field: str) -> str:
    # NFR-S01: refuse at the boundary. Pydantic's `min_length` would accept a
    # string of spaces, which the domain types reject anyway — catching it here
    # turns it into a 400 instead of a 500.
    if not value.strip():
        raise ValueError(f"{field} must not be blank")
    return value


class ChatResultType(StrEnum):
    """The two §30 response types, spelled for the external contract.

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


class ConversationResponse(BaseModel):
    """§4.1 / §4.2. `owner_id` is stored but not echoed back."""

    model_config = ConfigDict(frozen=True)

    conversation_id: str
    created_at: datetime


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

    `extra="forbid"` is part of the contract, not strictness for its own sake:
    it is what makes "there is no `top_k` API parameter" observable. A silently
    ignored field would let a caller believe it had changed retrieval breadth
    while the service used its configured default (F-006 Open Decision,
    m2-service-baseline §3).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    conversation_id: str
    query: str

    @field_validator("conversation_id")
    @classmethod
    def _check_conversation_id(cls, value: str) -> str:
        return _non_blank(value, "conversation_id")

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
    """External Citation v1 — `api-specification.md` §6.1.

    `source_type` stays a plain string: the `PDF | HTML | HWP | HWPX` enum is
    owned by `corpus-manifest-spec.md` and must not be re-declared here
    (AGENTS.md §4).

    `location` is `null` for HWP. The internal `BodyText/Section{n}` stream is a
    parser storage identifier, not a place a reader can turn to, and §24 refuses
    to invent an HWP page number. A null says "no external location is known",
    which is true, rather than exposing an identifier that means nothing outside
    the parser.
    """

    model_config = ConfigDict(frozen=True)

    title: str
    source_name: str
    source_type: str
    source_uri: str | None
    location: PageLocationResponse | None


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
