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

**Active-only policy (ADR-009).** With `active_only`, every manifest document is
still parsed and chunked, and each is reported ACTIVE or INACTIVE (superseded by
a named document). The service never parses an INACTIVE document, so its failure
is a warning that does not block readiness; an ACTIVE failure does, and so does a
package whose active selection is refused (fork, cross-topic edge, date
inversion) — nothing is parsed then, because the active set is unknown. Without
it, the check is exactly what it was: no statuses, every failure blocks.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path

from dask.composition_root.bootstrap import load_corpus
from dask.composition_root.corpus_package import ActiveSelectionError
from dask.knowledge.chunking import ChunkingError
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import NoChunksError, parse_and_chunk
from dask.knowledge.parsing import DocumentParseError, DocumentParserPort

__all__ = [
    "ACTIVE",
    "INACTIVE",
    "CorpusParseReport",
    "DocumentCheck",
    "check_corpus",
    "check_documents",
]

ACTIVE = "ACTIVE"
INACTIVE = "INACTIVE"


@dataclass(frozen=True, slots=True)
class DocumentCheck:
    """One document's outcome. `failure` is `None` exactly when `passed`.

    `status` is `None` without the active-only policy, otherwise `"ACTIVE"` or
    `"INACTIVE"`; an INACTIVE document names the one that supersedes it.
    """

    document_id: str
    source_type: str
    chunk_count: int = 0
    boundary_count: int = 0
    failure: str | None = None
    status: str | None = None
    superseded_by: str | None = None

    @property
    def passed(self) -> bool:
        return self.failure is None

    @property
    def blocking(self) -> bool:
        """A failure the readiness verdict counts: any, except an INACTIVE one."""
        return self.failure is not None and self.status != INACTIVE


@dataclass(frozen=True, slots=True)
class CorpusParseReport:
    """The integrity and selection verdicts and, when both held, every document.

    `integrity_error` or `selection_error` set means no document was parsed:
    parsing bytes the manifest does not vouch for, or an active set that is not
    known, would report on a corpus the service would not load.
    """

    documents: tuple[DocumentCheck, ...] = ()
    integrity_error: str | None = None
    selection_error: str | None = None
    active_only: bool = False

    @property
    def passed(self) -> bool:
        return (
            self.integrity_error is None
            and self.selection_error is None
            and bool(self.documents)
            and not any(check.blocking for check in self.documents)
        )

    @property
    def chunk_count(self) -> int:
        return sum(check.chunk_count for check in self.documents)

    def of_status(self, status: str) -> tuple[DocumentCheck, ...]:
        return tuple(check for check in self.documents if check.status == status)


def check_documents(
    documents: Iterable[SourceDocument], parser: DocumentParserPort
) -> tuple[DocumentCheck, ...]:
    """Parse and chunk each document with `parser`; report, never raise per document."""
    return tuple(_check_one(document, parser) for document in documents)


def check_corpus(
    manifest_path: str | Path, parser: DocumentParserPort, *, active_only: bool = False
) -> CorpusParseReport:
    """Integrity first, then every document through `parser` and the C0 chunker.

    With `active_only`, the active selection is made right after integrity and
    each document is labelled ACTIVE or INACTIVE; a refused selection ends the
    check with `selection_error`.
    """
    try:
        loaded = load_corpus(manifest_path, active_only=active_only)
    except ActiveSelectionError as exc:
        return CorpusParseReport(selection_error=str(exc), active_only=True)
    except (ValueError, OSError) as exc:
        return CorpusParseReport(integrity_error=str(exc), active_only=active_only)
    checks = check_documents(loaded.documents, parser)
    if loaded.selection is not None:
        superseded_by = loaded.superseded_by
        checks = tuple(
            replace(check, status=INACTIVE, superseded_by=superseded_by[check.document_id])
            if check.document_id in superseded_by
            else replace(check, status=ACTIVE)
            for check in checks
        )
    return CorpusParseReport(documents=checks, active_only=active_only)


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
