"""`/api/v1` — the versioned external API.

`api-specification.md` owns this contract: transport, endpoints, DTO fields,
the external Citation schema and the error contract.

    schemas.py  request/response models (the §26 API view)
    mappers.py  AIExecutionResult / RegisteredDocument → API view (§26)
    router.py   the Phase 1 routes (`api-specification.md` §4)

Kept apart from `dask.api.schemas` and `dask.api.health`, which serve the
operational surface. `/health` is deliberately outside this package and outside
this prefix: a version is a product contract, and the liveness endpoint that
deployment tooling watches should not move when that contract changes
(`api-specification.md` §8).
"""

__all__: list[str] = []
