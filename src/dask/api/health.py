"""Health endpoint.

No API version prefix is applied: no canonical document defines one, and fixing
a URL contract here would pre-empt the API specification that M2-5 needs to
write.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from dask.api.schemas import HealthResponse

__all__ = ["router"]

router = APIRouter()


@router.get("/health", response_model=HealthResponse, tags=["ops"])
async def health(request: Request) -> HealthResponse:
    """Report that the process is up. It asserts nothing about dependencies:
    no adapter exists yet, so a dependency readiness check would be fiction."""
    settings = request.app.state.settings
    return HealthResponse(
        status="ok", app_name=settings.app_name, environment=settings.environment
    )
