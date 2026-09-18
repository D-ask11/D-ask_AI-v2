"""API Layer — §3 / §36.

The outermost layer and the only place a HTTP framework appears. It maps
transport concerns onto Application use cases and maps internal results onto the
denormalized API view (§26, §27).

Nothing in `dask.application`, `dask.conversation`, `dask.knowledge` or
`dask.ai` may import this package.
"""

__all__: list[str] = []
