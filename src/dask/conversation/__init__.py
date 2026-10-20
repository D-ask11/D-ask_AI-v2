"""Conversation module — §6.

Owns conversation creation/lookup, message storage/lookup, message ordering and
conversation ownership.

    models.py      Conversation / Message / MessageRole / Exchange,
                   AssistantResult / ResultSource / ResultType (§6 / §33 snapshot),
    structured.py  StructuredResult / StructuredSource — the provenance of a
                   STRUCTURED_ANSWER (a source-agnostic, immutable JSON record),
                   Turn / TurnStatus / TurnClaim (NFR-R03 logical request)
    repository.py  ConversationRepositoryPort (§18)
    service.py     creation, FR-C02 ownership lookup / listing / deletion,
                   message storage
    errors.py      the two §31 Request Errors this module raises

Must not know (§6): retrieval, embedding, vector search, LLM, prompt, citation
or evidence sufficiency. It also never hands its domain objects to AI
(Invariant 4) — Application converts them into `dask.ai.input.AIInput`.

No storage technology is selected here. The relational database is an Open
Decision (System-Architecture §42, §41 item 5) and ADR-003 §2.2 warns that
choosing Postgres couples the search-store decision, so persistence sits behind
`ConversationRepositoryPort` and the M2 adapter is the provisional in-process
one in `dask.infrastructure.persistence` (`docs/m2-service-baseline.md` §2.8).
"""

from dask.conversation.errors import (
    ConversationAccessDenied,
    ConversationNotFound,
    TurnIdConflict,
    TurnInProgress,
)
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Exchange,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    StructuredResult,
    Turn,
    TurnClaim,
    TurnStatus,
)
from dask.conversation.structured import FrozenMapping, StructuredSource
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.service import ConversationService

__all__ = [
    "AssistantResult",
    "ClaimOutcome",
    "Conversation",
    "ConversationAccessDenied",
    "ConversationNotFound",
    "ConversationRepositoryPort",
    "ConversationService",
    "Exchange",
    "FrozenMapping",
    "Message",
    "MessageRole",
    "ResultSource",
    "ResultType",
    "StructuredResult",
    "StructuredSource",
    "Turn",
    "TurnClaim",
    "TurnIdConflict",
    "TurnInProgress",
    "TurnStatus",
]
