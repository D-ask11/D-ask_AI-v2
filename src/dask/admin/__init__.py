"""Operator tools — command-line only, never an HTTP route (ADR-017, M8-6).

An operator tool runs with the operator's own shell and credentials. It is not part
of the served API: there is deliberately no administrative HTTP endpoint for any of
this, because an unauthenticated one would be a way to fail somebody's turn and an
authenticated one needs an access model the repository does not have (ADR-007).
"""

__all__: list[str] = []
