"""AI Evaluation — §14.

Retrieval and generation evaluation live here so that quality measurement
changes independently of the serving path (Invariant 17).

Empty in this slice, and deliberately so: the M1 evaluation pipeline under
`scripts/` and `evaluation/` is frozen benchmark tooling with its own pinned
environments, and a production service must not call an evaluation runner. Any
sharing happens later as a shared deterministic core, not by importing
`scripts.*` from here.
"""

__all__: list[str] = []
