"""Corpus pre-switch check — can the service actually index this package?

`load_corpus_package` proves a package is a valid *corpus*: M-series metadata and
raw-byte integrity. It says nothing about whether the production parser and
chunker can read it, and the service finds out only at start-up, after the
embedding model is loaded, where one unreadable document refuses the whole
corpus (`bootstrap_index` is all-or-nothing) and systemd restarts the process
every 15 seconds. Corpus membership and parser support are distinct questions
(AGENTS.md §6); this module answers the second one, before the corpus is
switched, for every document at once:

    integrity (load_corpus_package, first)  → refuse, parse nothing, on any error
    each document: parse → C0 chunk         → pass / fail, chunk count, cause

The per-document step is `knowledge.indexing.parse_and_chunk`, the same function
`prepare_document` runs, so "passes here" and "is indexable at start-up" cannot
drift apart. Nothing here embeds, reads a GPU, calls a provider or writes
anything: the embedding step is the only part of indexing it leaves out.

A failing document does not stop the check; every document is reported, so one
run lists everything the operator has to fix. A failure is never converted into
a pass and never dropped.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from dask.composition_root.bootstrap import load_corpus_package
from dask.knowledge.chunking import ChunkingError
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import NoChunksError, parse_and_chunk
from dask.knowledge.parsing import DocumentParseError, DocumentParserPort

__all__ = ["CorpusParseReport", "DocumentCheck", "check_corpus", "check_documents"]


@dataclass(frozen=True, slots=True)
class DocumentCheck:
    """One document's outcome. `failure` is `None` exactly when `passed`."""

    document_id: str
    source_type: str
    chunk_count: int = 0
    boundary_count: int = 0
    failure: str | None = None

    @property
    def passed(self) -> bool:
        return self.failure is None


@dataclass(frozen=True, slots=True)
class CorpusParseReport:
    """The integrity verdict and, when integrity held, every document's outcome.

    `integrity_error` set means no document was parsed: parsing bytes that the
    manifest does not vouch for would report on a corpus that is not the one the
    service would load.
    """

    documents: tuple[DocumentCheck, ...] = ()
    integrity_error: str | None = None

    @property
    def passed(self) -> bool:
        return (
            self.integrity_error is None
            and bool(self.documents)
            and all(check.passed for check in self.documents)
        )

    @property
    def chunk_count(self) -> int:
        return sum(check.chunk_count for check in self.documents)


def check_documents(
    documents: Iterable[SourceDocument], parser: DocumentParserPort
) -> tuple[DocumentCheck, ...]:
    """Parse and chunk each document with `parser`; report, never raise per document."""
    return tuple(_check_one(document, parser) for document in documents)


def check_corpus(manifest_path: str | Path, parser: DocumentParserPort) -> CorpusParseReport:
    """Integrity first, then every document through `parser` and the C0 chunker."""
    try:
        documents = load_corpus_package(manifest_path)
    except (ValueError, OSError) as exc:
        return CorpusParseReport(integrity_error=str(exc))
    return CorpusParseReport(documents=check_documents(documents, parser))


def _one_line(message: str) -> str:
    """A tool's stderr (a traceback, for pyhwp) as one report line per document."""
    return " ".join(message.split())


def _check_one(document: SourceDocument, parser: DocumentParserPort) -> DocumentCheck:
    identity = {"document_id": document.document_id, "source_type": document.source_type}
    try:
        parsed, chunks = parse_and_chunk(parser, document)
    except DocumentParseError as exc:
        # The parser's own code (UNSUPPORTED_SOURCE_TYPE, EMPTY_OUTPUT,
        # PARSER_TIMEOUT, PARSER_EXECUTION_FAILED) is the cause an operator needs.
        return DocumentCheck(**identity, failure=_one_line(f"{exc.code}: {exc.detail}"))
    except NoChunksError as exc:
        return DocumentCheck(**identity, failure=_one_line(f"NO_CHUNKS: {exc}"))
    except ChunkingError as exc:
        return DocumentCheck(**identity, failure=_one_line(f"CHUNKING_FAILED: {exc}"))
    except Exception as exc:  # noqa: BLE001 - a per-document report must survive any parser fault
        return DocumentCheck(
            **identity, failure=_one_line(f"UNEXPECTED {type(exc).__name__}: {exc}")
        )
    return DocumentCheck(
        **identity, chunk_count=len(chunks), boundary_count=len(parsed.boundaries)
    )
