"""Infrastructure — §19 / §20.

The only place concrete technology lives: persistence, embedding, search, llm
and parser adapters. Adapters implement the `dask.ai.ports` protocols and
depend inward on them (§20, Invariant 15). No inner module may import this one.

Empty in this slice by instruction and by contract: every adapter's technology
is an Open Decision (§42), and `S0`/`P0`/`C0` from M1 are benchmark controls,
not production adoptions (retrieval-benchmark-plan §5.1).
"""

__all__: list[str] = []
