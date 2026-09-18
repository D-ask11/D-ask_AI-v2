"""Composition Root — §17.

§17 assembles configuration into adapters here rather than trusting a written
rule: indexing and retrieval must end up on a compatible retrieval
representation space, and this is where that is guaranteed.

In this slice the composition root only reads settings. No adapter is wired
because no infrastructure technology has been chosen (§42), and
`embedding_model` / `embedding_dimension` / `embedding_space_version` runtime
validation (§17) arrives with the first embedding adapter in M2-3.
"""

from dask.composition_root.config import ENV_PREFIX, Settings, load_settings

__all__ = ["ENV_PREFIX", "Settings", "load_settings"]
