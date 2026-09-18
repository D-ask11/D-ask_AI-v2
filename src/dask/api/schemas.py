"""HTTP request/response models — the API view, kept apart from the domain.

§26 / §27 separate the normalized internal domain from the denormalized API and
observability views, so a FastAPI model is never reused as a domain type and a
domain dataclass is never returned directly from a route.

Only the health and error payloads exist in this slice. `POST /chat`, the
conversation API and the document API belong to later slices, and the external
citation schema is still an F-008 Open Decision.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

__all__ = ["ErrorBody", "ErrorResponse", "HealthResponse"]


class HealthResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: str
    app_name: str
    environment: str


class ErrorBody(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: str
    message: str
    request_id: str


class ErrorResponse(BaseModel):
    """Minimal error envelope.

    No canonical document defines an error response contract, so this stays at
    what the existing NFRs actually require and no larger taxonomy is invented:
    NFR-O02 wants the request identity recoverable, and NFR-U03 forbids exposing
    internal detail or a stack trace to the user.
    """

    model_config = ConfigDict(frozen=True)

    error: ErrorBody
