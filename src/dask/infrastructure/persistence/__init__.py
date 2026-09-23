"""Persistence adapters — §19.

The concrete storage behind `ConversationRepositoryPort` and
`DocumentRegistryPort`.

**No database product is selected.** `Relational Database` is an Open Decision
(System-Architecture §42) and ADR-003 §2.2 records that choosing Postgres would
couple the search-store decision, so this package holds the same kind of thing
`dask.infrastructure.search` holds: a provisional in-process baseline that makes
the M2 path runnable, recorded in `docs/m2-service-baseline.md`, not an adoption.
"""

__all__: list[str] = []
