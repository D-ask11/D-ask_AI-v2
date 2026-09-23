"""Health endpoint.

Outside the API version prefix, by decision rather than by omission:
`api-specification.md` §8 keeps `/health` at the root because a version is a
product contract that evolves, while the liveness endpoint deployment tooling
watches should not move when it does. It requires no `X-Owner-Id`.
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
