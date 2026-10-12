"""Composite document parser — §19 Infrastructure, ADR-012 §3.3.

Selects, per document, the adapter that owns its `source_type`. It adds no
extraction behaviour of its own: a document is handed to exactly one adapter,
unchanged, and that adapter's result or failure is returned as it came. So the
PDF and HWP output of the composite is the `P0CompatibleParser` output, byte for
byte, and `P0CompatibleParser` itself stays untouched (ADR-012 §3.3).

Ownership is exclusive. Two adapters claiming the same `source_type` would make
the choice depend on construction order, which is a configuration error, so it is
refused when the composite is built rather than resolved silently.

`supported_source_types` is the union of the adapters', and a `source_type` no
adapter owns fails as `UNSUPPORTED_SOURCE_TYPE` — the same code a single adapter
uses (§31), so runtime, `corpus_check` and preflight, which all go through this
one object, agree on what is indexable.
"""

from __future__ import annotations

from collections.abc import Sequence

from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    DocumentParserPort,
    ParsedDocument,
    ParseFailureCode,
)

__all__ = ["CompositeDocumentParser"]


class CompositeDocumentParser:
    """A `DocumentParserPort` that routes by `source_type`."""

    def __init__(self, parsers: Sequence[DocumentParserPort]) -> None:
        if not parsers:
            raise ValueError("a composite parser needs at least one parser")
        owners: dict[str, DocumentParserPort] = {}
        for parser in parsers:
            for source_type in parser.supported_source_types:
                if source_type in owners:
                    raise ValueError(f"source_type {source_type!r} is claimed by two parsers")
                owners[source_type] = parser
        self._owners = owners

    @property
    def supported_source_types(self) -> frozenset[str]:
        return frozenset(self._owners)

    def parse(self, document: SourceDocument) -> ParsedDocument:
        parser = self._owners.get(document.source_type)
        if parser is None:
            raise DocumentParseError(
                ParseFailureCode.UNSUPPORTED_SOURCE_TYPE,
                f"parsing supports {'/'.join(sorted(self._owners))}, not {document.source_type}",
            )
        return parser.parse(document)
