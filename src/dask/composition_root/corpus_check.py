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

**Serving policy (ADR-011).** `check_corpus` takes the same two settings the
service takes (`exclusions_required`, `serving_policy_sha256`) and passes them to
`bootstrap.load_corpus`, so the policy is resolved by the one implementation the
runtime uses and the same rules refuse the same packages. A refused policy ends the
check with `policy_error` and the violations (verdict, rule, code): nothing is
parsed, because the served set is unknown. With a policy in force every document is
ACTIVE, INACTIVE or EXCLUDED(reason_code). An EXCLUDED document is **not parsed or
chunked** — the service never parses it — but it was part of the manifest and raw
integrity check like any other; a document that is both superseded and excluded is
EXCLUDED and keeps its `superseded_by`. Documents the policy does not exclude are
checked exactly as before.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path

from dask.composition_root.bootstrap import LoadedCorpus, load_corpus
from dask.composition_root.corpus_package import ActiveSelectionError
from dask.composition_root.serving_policy import PolicyOutcome, PolicyViolation, ServingPolicyError
from dask.knowledge.chunking import ChunkingError
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import NoChunksError, parse_and_chunk
from dask.knowledge.parsing import DocumentParseError, DocumentParserPort

__all__ = [
    "ACTIVE",
    "EXCLUDED",
    "INACTIVE",
    "CorpusParseReport",
    "DocumentCheck",
    "check_corpus",
    "check_documents",
    "serving_policy_summary",
]

ACTIVE = "ACTIVE"
INACTIVE = "INACTIVE"
EXCLUDED = "EXCLUDED"


@dataclass(frozen=True, slots=True)
class DocumentCheck:
    """One document's outcome. `failure` is `None` exactly when `passed`.

    `status` is `None` when neither the active-only policy nor a serving policy is
    in force, otherwise `"ACTIVE"`, `"INACTIVE"` or `"EXCLUDED"`. An INACTIVE
    document names the one that supersedes it. An EXCLUDED document carries the
    policy's `reason_code`, was not parsed (so `failure` is `None` and it never
    blocks) and, if it is also superseded, keeps its `superseded_by`.
    """

    document_id: str
    source_type: str
    chunk_count: int = 0
    boundary_count: int = 0
    failure: str | None = None
    status: str | None = None
    superseded_by: str | None = None
    reason_code: str | None = None

    @property
    def passed(self) -> bool:
        return self.failure is None

    @property
    def blocking(self) -> bool:
        """A failure the readiness verdict counts: any, except an INACTIVE one."""
        return self.failure is not None and self.status != INACTIVE


@dataclass(frozen=True, slots=True)
class CorpusParseReport:
    """The integrity, policy and selection verdicts and, when all held, every document.

    `integrity_error`, `selection_error` or `policy_error` set means no document
    was parsed: parsing bytes the manifest does not vouch for, an active set that
    is not known, or a served set that is not known, would report on a corpus the
    service would not load. `policy_violations` are the ADR-011 causes behind
    `policy_error`; `serving_summary` is the one-line report of an applied policy
    (the same line preflight prints).
    """

    documents: tuple[DocumentCheck, ...] = ()
    integrity_error: str | None = None
    selection_error: str | None = None
    active_only: bool = False
    policy_error: str | None = None
    policy_violations: tuple[PolicyViolation, ...] = ()
    serving_summary: str | None = None

    @property
    def passed(self) -> bool:
        return (
            self.integrity_error is None
            and self.selection_error is None
            and self.policy_error is None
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


def serving_policy_summary(loaded: LoadedCorpus) -> str | None:
    """ADR-011 §3.10's one line for an **applied** policy; `None` when none is in force.

    Preflight and `corpus_check` print this same line, built from the same
    `LoadedCorpus` the runtime logs its counts from, so the three cannot describe
    different numbers. `active` is the ADR-009 selection (blind to the policy);
    `served` is what a serving index holds; `excluded` is the whole policy set. The
    two removals overlap: a document that is both superseded and excluded is in
    `superseded` and in `excluded`, and is simply not served.
    """
    policy = loaded.serving_policy
    if policy.outcome is not PolicyOutcome.APPLY:
        return None
    assert policy.declaration_sha256 is not None and policy.exclusions_sha256 is not None
    return (
        "serving_policy=enforced; "
        f"declaration_sha256={policy.declaration_sha256[:12]}; "
        f"exclusions_sha256={policy.exclusions_sha256[:12]}; "
        f"entries={policy.entries}; "
        f"pin={'matched' if policy.pinned else 'unset'}; "
        f"documents={len(loaded.documents)}; excluded={len(loaded.policy_excluded)}; "
        f"active={len(loaded.active)}; superseded={len(loaded.inactive)}; "
        f"served={len(loaded.served)}"
    )


def check_corpus(
    manifest_path: str | Path,
    parser: DocumentParserPort,
    *,
    active_only: bool = False,
    exclusions_required: bool = False,
    serving_policy_sha256: str | None = None,
) -> CorpusParseReport:
    """Integrity first, then every served document through `parser` and the C0 chunker.

    The three keyword settings are the service's own (`Settings.corpus_active_only`,
    `corpus_exclusions_required`, `corpus_serving_policy_sha256`) and go to the same
    `bootstrap.load_corpus`, so a package the service would refuse is refused here
    with the same rules and codes. With `active_only`, the active selection is made
    right after the policy and each document is labelled ACTIVE or INACTIVE; a
    refused selection ends the check with `selection_error`, a refused policy with
    `policy_error`. With a policy in force, a document the policy excludes is
    labelled EXCLUDED and is not parsed.
    """
    try:
        loaded = load_corpus(
            manifest_path,
            active_only=active_only,
            exclusions_required=exclusions_required,
            serving_policy_sha256=serving_policy_sha256,
        )
    except ServingPolicyError as exc:
        return CorpusParseReport(
            policy_error=str(exc), policy_violations=exc.violations, active_only=active_only
        )
    except ActiveSelectionError as exc:
        return CorpusParseReport(selection_error=str(exc), active_only=True)
    except (ValueError, OSError) as exc:
        return CorpusParseReport(integrity_error=str(exc), active_only=active_only)

    applied = loaded.serving_policy.outcome is PolicyOutcome.APPLY
    reasons = {entry.document_id: entry.reason_code for entry in loaded.serving_policy.excluded}
    superseded_by = loaded.superseded_by
    labelled = loaded.selection is not None or applied
    checks: list[DocumentCheck] = []
    for document in loaded.documents:
        document_id = document.document_id
        if document_id in reasons:
            # The service never parses an excluded document, so neither does this check.
            checks.append(
                DocumentCheck(
                    document_id,
                    document.source_type,
                    status=EXCLUDED,
                    superseded_by=superseded_by.get(document_id),
                    reason_code=reasons[document_id],
                )
            )
            continue
        check = _check_one(document, parser)
        if labelled:
            check = (
                replace(check, status=INACTIVE, superseded_by=superseded_by[document_id])
                if document_id in superseded_by
                else replace(check, status=ACTIVE)
            )
        checks.append(check)
    return CorpusParseReport(
        documents=tuple(checks),
        active_only=active_only,
        serving_summary=serving_policy_summary(loaded),
    )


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
