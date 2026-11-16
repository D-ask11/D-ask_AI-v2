"""Adapter assembly — §17 Composition Root.

§17 puts the Representation Invariant's enforcement here: indexing and
retrieval must end up on a *compatible retrieval representation space*, and
that is guaranteed by construction rather than by a written rule. `build_stack`
below does exactly that — one embedding adapter and one index instance are
shared by the indexing service and the retrieval service, so there is no way to
configure the two halves onto different spaces.

Apart from the embedding model (ADR-001) and C0 chunking (ADR-002), which are
accepted, everything assembled here is a provisional service baseline
(retrieval-benchmark-plan §5.1); see `dask.infrastructure`.

M2-5 adds Conversation persistence (`build_conversation_service`) and the
UC-001 use case (`build_chat_use_case`) alongside it. Its default adapter is
in-process, as the search index is.

M8-5 makes the Conversation store selectable (ADR-016): `build_conversation_store`
reads `Settings.conversation_store` and builds either the in-process store or
`PostgresConversationRepository` over a SQLAlchemy engine it owns. The default is
unchanged; PostgreSQL is reached only by the explicit setting, and an
unreachable or un-migrated database stops start-up rather than falling back. The
engine's lifetime is the process's: `ChatRuntime.close` (and `create_app`'s
lifespan) dispose it.

M8-6 (ADR-017) adds single-instance enforcement and crash recovery to the PostgreSQL
store, in `build_conversation_store`: after the database and its schema are verified,
the process takes the instance lock on a dedicated connection, fails every orphaned
PROCESSING turn in one transaction, and only then returns — so nothing can be served
before the lock is held and the recovery is done. The lock is monitored; losing it
closes the `ServingGate` (the API refuses requests) and ends the process with a
non-zero exit code that systemd's `Restart=on-failure` acts on.

M2-4 adds the generation half of the pipeline to the same assembly:

    retrieval → evidence sufficiency → generation → AIExecutionResult

UC-002 puts §34 query contextualization in front of retrieval. It runs on the
same `LLMPort` as generation, so a stack with no provider has neither — the
contextualizer is built only where `pipeline` is.

The sufficiency policy is injected rather than chosen inside `dask.ai`, because
the judging algorithm is an F-009 Open Decision: closing it later is a change
here, not in the pipeline.

**No LLM provider is selected here.** §42 makes the LLM Provider an Open Decision
settled by candidates → trade-off → PoC/benchmark → ADR, and this repository
holds no such comparison. So `build_stack` never builds a provider on its own: a
caller that wants generation passes an `LLMPort` explicitly, and one that does
not gets a stack whose `generation` and `pipeline` are `None`.

One adapter is implemented — OpenAI — and it is reached only through
`build_openai_llm`, a factory named after its provider. "Implemented" is not
"decided": being the only available implementation is a fact about this
repository's code, while the provider decision still belongs to an ADR that does
not exist. Keeping the factory provider-named, with deliberately **no** neutral
`build_llm` and no provider-name setting, is what keeps those two apart — a
neutral entry point would read as "the" provider. A second candidate would be a
second named factory, not an entry in a table.

`build_chat_runtime` is the whole chat runtime in one call: it builds the stack
around the `LLMPort` the caller supplies, loads the configured corpus through the
production indexing path (`bootstrap`), and assembles UC-001 on top. It is
provider-neutral — the provider is still named by the caller (the provider-named
app factory in `dask.api.app`), never chosen here.

The Document API (UC-003) is assembled in the same runtime, on the same
`stack.indexing` — so an uploaded document lands on exactly the parser, embedding
adapter and index retrieval reads (§17) — and on one document registry that the
start-up load and every later upload share. The registry lives in the index's
publication cell, so a document's registry entry and its chunks are published
in one step.

Phase 2 (M4-2): `build_hybrid_indexes` builds the BM25 index on the dense
index's publication cell, together with the one-generation `HybridReadPort` over
both. It is the only place the pair is built, so the shared cell is enforced
here and not left to convention.

Phase 2 (M4-3): `HYBRID` is assembled. `build_stack` then builds the pair,
injects RRF (`ReciprocalRankFusionPolicy`, `RRF_K`) and the provisional
`retrieval_candidate_depth` into `RetrievalService`, and exposes the BM25 index
as `RetrievalStack.sparse_index`. The start-up load and the Document API both
publish through it: bootstrap and every upload stage registry, dense and BM25
in one `PublicationCell` transaction. `DENSE` builds exactly what it built
before: no BM25 index, no reader, no fusion.

Phase 2 (M4-6): `HYBRID_RERANK` is assembled. `build_stack` builds everything
HYBRID builds and injects the pinned BGE cross-encoder
(`dask.infrastructure.reranking.transformers_bge`) as the `RerankerPort`. Only
this mode loads it: DENSE and HYBRID never construct a reranker, and a reranker
that cannot load fails start-up rather than leaving a HYBRID stack behind.

Import discipline: `torch` and `transformers` are imported only inside
`build_embedding` and `build_reranker`, and the provider SDK only inside the LLM
adapter, so importing this module — or starting the API — costs nothing and
needs no ML runtime or provider client. A process that never indexes, retrieves
or generates loads neither.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NamedTuple

from dask.ai.evidence_screen import SemesterMismatchScreen
from dask.ai.generation.service import GenerationService
from dask.ai.pipeline import AIPipeline
from dask.ai.ports.embedding import EmbeddingPort
from dask.ai.ports.llm import LLMPort
from dask.ai.ports.rerank import RerankerPort
from dask.ai.retrieval.contextualization import QueryContextualizer
from dask.ai.retrieval.rrf import ReciprocalRankFusionPolicy
from dask.ai.retrieval.service import HybridComponents, RetrievalMode, RetrievalService
from dask.ai.sufficiency import EvidenceSufficiencyPolicy, RetrievalPresencePolicy
from dask.application.chat import ChatUseCase, StructuredAnswerPort
from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredMealService
from dask.application.structured_schedule import StructuredScheduleService
from dask.application.structured_timetable import StructuredTimetableService
from dask.application.structured_timetable_lookup import StructuredTimetableLookupService
from dask.application.documents import DocumentUseCase
from dask.budget import BlockReason, BudgetConfig, BudgetGuardedLLM, GuardMode
from dask.composition_root.bootstrap import bootstrap_index, load_corpus
from dask.composition_root.config import POSTGRES_OPERATING_ENVIRONMENT, Settings
from dask.composition_root.serving_gate import ServingGate
from dask.composition_root.serving_policy import PolicyOutcome, ServingPolicyResolution
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.service import ConversationService
from dask.infrastructure.embedding.frozen_candidate import (
    FROZEN_CANDIDATES,
    FrozenEmbeddingCandidate,
)
from dask.infrastructure.llm.openai_responses import (
    ATTESTATION_MAX_AGE,
    OpenAIResponsesLLM,
    ServiceTierAttestation,
    ServiceTierPolicy,
    attestation_problem,
)
from dask.infrastructure.parsing.composite import CompositeDocumentParser
from dask.infrastructure.parsing.hwpx import HwpxParser
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.infrastructure.parsing.txt import TxtParser
from dask.infrastructure.persistence.in_memory_conversations import (
    InMemoryConversationRepository,
)
from dask.infrastructure.persistence.in_memory_documents import (
    InMemoryDocumentPublisher,
    InMemoryDocumentRegistry,
)
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.hybrid_read import PublicationHybridReader
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    TIMETABLE,
    JsonSnapshotStore,
    MealLookup,
    ScheduleLookup,
    SnapshotCorruptError,
    TimetableLookup,
    VerificationGate,
    VerificationRecordError,
    load_verification_record,
)
from dask.structured_lookup.timetable_verification import KST as _KST
from dask.structured_lookup.timetable_verification import verification_problem
from dask.knowledge.indexing import DocumentIndexed, DocumentIndexingService
from dask.knowledge.parsing import DocumentParserPort
from dask.knowledge.registration import DocumentRegistrationService
from dask.latency import timed_stage
from dask.usage import (
    CompositeUsageSink,
    LoggingUsageSink,
    UsagePurpose,
    UsageRecordingLLM,
    UsageSink,
)
from dask.usage_ledger import UsageLedgerReader

_logger = logging.getLogger("dask.composition_root.wiring")

__all__ = [
    "BudgetGuardHandle",
    "ChatRuntime",
    "ConversationStore",
    "HybridIndexes",
    "RetrievalStack",
    "build_budget_guard",
    "build_chat_runtime",
    "build_chat_use_case",
    "build_structured_meal_service",
    "build_structured_schedule_service",
    "build_structured_service",
    "UsageLedgerHandle",
    "build_usage_ledger",
    "build_conversation_service",
    "build_conversation_store",
    "build_document_registry",
    "build_document_use_case",
    "build_hybrid_indexes",
    "build_openai_llm",
    "build_parser",
    "build_reranker",
    "build_stack",
    "require_assemblable_retrieval_mode",
    "check_service_tier_attestation",
    "require_budget_guard_for_serving",
    "select_candidate",
]


@dataclass(frozen=True, slots=True)
class RetrievalStack:
    """The assembled AI path.

    Indexing and retrieval share one representation space (§17). `generation` and
    `pipeline` exist only when an `LLMPort` was supplied: with no provider
    decided (§42), "generation is not configured" is a state the stack must be
    able to represent honestly rather than paper over by picking one.
    """

    indexing: DocumentIndexingService
    retrieval: RetrievalService
    search_index: InMemoryExactSearchIndex
    # The instances `indexing` and `retrieval` were built around, exposed so a
    # corpus bootstrap can stage a load on the same parser and representation
    # space without reaching into either service.
    parser: DocumentParserPort
    embedding: EmbeddingPort
    candidate: FrozenEmbeddingCandidate
    sufficiency: EvidenceSufficiencyPolicy
    generation: GenerationService | None
    pipeline: AIPipeline | None
    # HYBRID / HYBRID_RERANK only: the BM25 index in `search_index`'s
    # publication cell. `None` in DENSE, which builds no sparse index at all.
    sparse_index: InMemoryBm25Index | None = None


def _no_close() -> None:
    return None


# ---- PostgreSQL single-instance guard (ADR-017, M8-6). Provisional: nothing here was measured.
#
# How soon a lost lock is noticed is bounded by interval + check timeout; a silently dead
# connection is bounded by the kernel (keepalive settings in `postgres_instance_lock`).
# The grace period is how long requests already running may finish before the process
# exits — the gate refuses new ones from the moment of loss, and the wait ends early as
# soon as the last one is done. Module constants rather than Settings: nothing here is an
# operator decision, and a test overrides them by assigning the module attribute.
INSTANCE_LOCK_CHECK_INTERVAL_SECONDS = 5.0
INSTANCE_LOCK_CHECK_TIMEOUT_SECONDS = 5.0
INSTANCE_LOCK_LOSS_GRACE_SECONDS = 10.0
# Non-zero, so that systemd's `Restart=on-failure` restarts the unit. A clean exit (0) or
# SIGTERM would not be restarted, which is why a lost lock does not go through uvicorn's
# graceful shutdown. 75 is EX_TEMPFAIL ("try again"); deploy/systemd/dask.service.in
# defines no SuccessExitStatus / RestartPreventExitStatus that would claim it.
LOCK_LOST_EXIT_CODE = 75


def _terminate_process(exit_code: int) -> None:
    """End this process now, without running the shutdown that assumes a healthy store."""
    logging.shutdown()
    os._exit(exit_code)


@dataclass(frozen=True, slots=True)
class ConversationStore:
    """The assembled Conversation persistence and what it needs to be shut down.

    `backend` is `"memory"` or `"postgres"`. `close` releases the store's
    resources (the PostgreSQL engine's pooled connections and, last, the
    single-instance lock); it is idempotent and a no-op for the in-process store.
    The process that built the store calls it exactly once when it stops serving.

    `gate` is set for PostgreSQL only: the API layer installs it in front of every
    route, and the instance-lock monitor closes it when the lock is lost.
    """

    service: ConversationService
    backend: str
    close: Callable[[], None] = _no_close
    gate: ServingGate | None = None


def build_conversation_service(
    *, repository: ConversationRepositoryPort | None = None
) -> ConversationService:
    """Assemble a `ConversationService` over `repository` (default: in-process).

    The settings-driven path is `build_conversation_store`; this one takes an
    explicit repository (a test's, or a caller that owns its own engine) and
    never reads configuration, so it cannot reach a database by accident.
    """
    return ConversationService(
        InMemoryConversationRepository() if repository is None else repository
    )


def build_conversation_store(settings: Settings) -> ConversationStore:
    """Assemble Conversation persistence from `settings` — ADR-016, M8-5.

    `conversation_store == "memory"` (the default) builds exactly what
    `build_conversation_service()` builds: nothing here touches a database, imports
    SQLAlchemy or reads `database_url`.

    `"postgres"` is reached only by that explicit value. It then:

      1. imports the optional `postgres` extra — missing, that is a start-up
         error naming the extra, not a reason to use memory;
      2. creates an engine with the configured pool bounds and the lock,
         statement and connect timeouts (`Settings`, ADR-016 §10);
      3. verifies the database declares itself a database for this process's
         environment (`verify_database_environment`, the `dask.environment`
         marker) — which also proves it is reachable;
      4. verifies the database holds the revision-0002 schema this release supports
         (`verify_schema_revision`: the revision row *and* the catalog structure).
         It never applies a migration and never repairs a schema;
      5. for `production` only: verifies the server is the database the URL named and
         the connecting role is the least-privileged runtime role
         (`verify_production_runtime`, M11-5-10) — a DDL-capable role, a superuser or a
         role that still holds `CREATE` stops start-up here, before step 6 writes;
      6. takes the single-instance advisory lock on a dedicated connection
         (`InstanceLock`, ADR-017) — refused if another process holds it;
      7. fails every PROCESSING turn left behind by a dead process, in one
         transaction (`recover_orphaned_turns`), and starts the lock monitor.

    Any failure disposes the engine, releases the lock and raises; nothing falls back
    to memory. The message and the log carry the failure class and SQLSTATE, never the
    URL.
    """
    if settings.conversation_store == "memory":
        return ConversationStore(build_conversation_service(), "memory")
    if settings.database_url is None:  # Settings requires it; checked again, not assumed
        raise ValueError("conversation_store is postgres but database_url is not set")
    try:
        from dask.infrastructure.persistence.postgres_conversations import (
            PostgresConversationRepository,
            create_conversation_engine,
            verify_database_environment,
            verify_schema_revision,
        )
        from dask.infrastructure.persistence.postgres_instance_lock import (
            InstanceLock,
            InstanceLockMonitor,
        )
        from dask.infrastructure.persistence.postgres_production_guard import (
            verify_production_runtime,
        )
        from dask.infrastructure.persistence.postgres_recovery import recover_orphaned_turns
    except ImportError:
        # Deliberately not chained: the ImportError text names nothing secret, but
        # the rule for this module is that a store failure carries no cause.
        raise ValueError(
            "conversation_store is postgres but the optional `postgres` extra is not "
            "installed (uv sync --extra postgres)"
        ) from None
    engine = create_conversation_engine(
        settings.database_url,
        lock_timeout_ms=settings.database_lock_timeout_ms,
        statement_timeout_ms=settings.database_statement_timeout_ms,
        connect_timeout_seconds=settings.database_connect_timeout_seconds,
        pool_size=settings.database_pool_size,
        max_overflow=settings.database_max_overflow,
        pool_timeout=settings.database_pool_timeout_seconds,
    )
    lock = None
    try:
        # Cheapest and most important first: an unmarked database (the operating one)
        # is refused after a single SELECT, before anything about its schema is read.
        verify_database_environment(engine, settings.environment)
        verify_schema_revision(engine)
        if settings.environment == POSTGRES_OPERATING_ENVIRONMENT:
            # Read-only, and before the lock and recovery (which write): the role that
            # reaches this point in production must be unable to change the schema.
            verify_production_runtime(engine)
        # ADR-017 R2′. Only now, with the database and schema proven to be the right
        # ones, take the single-instance lock — and only with the lock held is "every
        # PROCESSING turn belongs to a dead process" true, so recovery follows it
        # directly. A lock held elsewhere stops start-up here, before a model is
        # loaded or a request can be accepted; a recovery that fails stops it too.
        lock = InstanceLock.acquire(
            engine,
            connect_timeout_seconds=settings.database_connect_timeout_seconds,
            statement_timeout_ms=settings.database_statement_timeout_ms,
        )
        recovered = recover_orphaned_turns(engine)
    except BaseException:
        if lock is not None:
            lock.release()
        engine.dispose()
        raise
    if recovered.turns:
        # Identity and counts only (NFR-S05): never a question, an answer or a token.
        _logger.warning(
            "orphaned PROCESSING turns failed at start-up",
            extra={
                "recovered_turn_count": recovered.turns,
                "recovered_conversation_count": len(recovered.conversation_ids),
                "recovered_conversation_ids": list(recovered.conversation_ids[:50]),
            },
        )
    else:
        _logger.info("no orphaned PROCESSING turns at start-up", extra={"recovered_turn_count": 0})

    gate = ServingGate()

    def lost(reason: str) -> None:
        # Fail closed (ADR-017 §10): stop taking requests, let the running ones finish
        # for a bounded time, then exit non-zero so the supervisor restarts the process.
        # Looked up at call time so the constants and the terminator can be replaced.
        gate.close()
        _logger.critical(
            "conversation-store instance lock lost; refusing requests and exiting",
            extra={
                "reason": reason,
                "in_flight_requests": gate.in_flight,
                "grace_seconds": INSTANCE_LOCK_LOSS_GRACE_SECONDS,
                "exit_code": LOCK_LOST_EXIT_CODE,
            },
        )
        gate.wait_drained(INSTANCE_LOCK_LOSS_GRACE_SECONDS)
        _terminate_process(LOCK_LOST_EXIT_CODE)

    monitor = InstanceLockMonitor(
        lock,
        interval_seconds=INSTANCE_LOCK_CHECK_INTERVAL_SECONDS,
        check_timeout_seconds=INSTANCE_LOCK_CHECK_TIMEOUT_SECONDS,
        on_lost=lost,
    )
    monitor.start()
    closed = False

    def close() -> None:
        nonlocal closed
        if not closed:
            closed = True
            # Stop checking first (the connection closing is then expected, not a loss),
            # drain the pool, and release the instance lock last: until the pool is gone
            # this process could still write, so no other instance may start before it.
            monitor.stop()
            try:
                engine.dispose()
            finally:
                lock.release()

    _logger.info(
        "conversation store ready",
        extra={
            "conversation_store": "postgres",
            "database_pool_size": settings.database_pool_size,
            "database_max_overflow": settings.database_max_overflow,
            "instance_lock": "held",
        },
    )
    return ConversationStore(
        build_conversation_service(repository=PostgresConversationRepository(engine)),
        "postgres",
        close,
        gate,
    )


def build_structured_meal_service(settings: Settings) -> StructuredMealService | None:
    """The structured meal path, or `None` when `settings.structured_lookup_enabled` is off.

    Reads the NEIS snapshot cache the refresh job wrote; it never builds a `NeisClient`, never reads
    `NEIS_API_KEY` and never opens a connection — the request path stays offline. The cache
    directory must exist (the snapshot inside it may not, yet: a meal question then fails as a
    System Failure instead of answering). A directory that is missing is a start-up error: the flag
    says the deployment wants meals served, and a path that points nowhere is a misconfiguration.
    """
    if not settings.structured_lookup_enabled:
        return None
    cache_dir = settings.structured_lookup_cache_dir
    school = settings.structured_lookup_school_name
    if cache_dir is None or school is None:  # Settings already refuses this; fail closed regardless
        raise ValueError("structured lookup needs a cache directory and a school name")
    if not os.path.isdir(cache_dir):
        raise ValueError("DASK_STRUCTURED_LOOKUP_CACHE_DIR is not an existing directory")
    return StructuredMealService(
        MealLookup(JsonSnapshotStore(cache_dir, MEALS)), organization=school
    )


def build_structured_schedule_service(settings: Settings) -> StructuredScheduleService | None:
    """The structured academic-schedule path, or `None` when `settings.structured_lookup_enabled` is off.

    Same rules as `build_structured_meal_service`: the request path only reads the cache the refresh
    job wrote, and a cache directory that does not exist is a start-up error. The schedule snapshot
    inside the directory may not exist yet — a schedule question then fails as a System Failure while
    meal questions keep answering from their own snapshot.
    """
    if not settings.structured_lookup_enabled:
        return None
    cache_dir = settings.structured_lookup_cache_dir
    school = settings.structured_lookup_school_name
    if cache_dir is None or school is None:  # Settings already refuses this; fail closed regardless
        raise ValueError("structured lookup needs a cache directory and a school name")
    if not os.path.isdir(cache_dir):
        raise ValueError("DASK_STRUCTURED_LOOKUP_CACHE_DIR is not an existing directory")
    return StructuredScheduleService(
        ScheduleLookup(JsonSnapshotStore(cache_dir, SCHEDULE)), organization=school
    )


def build_structured_timetable_service(settings: Settings) -> StructuredTimetableLookupService | None:
    """The timetable lookup path, or `None` unless `structured_lookup_enabled` **and** `structured_timetable_enabled`.

    Off, the composite keeps the fixed timetable guidance it always had (api-specification §5.4.3). On, the
    path needs a valid verification record — the person's comparison of NEIS's timetable with the school's
    official one (`dask.structured_lookup.timetable_verification`) — and it is checked here: a record that
    cannot be read, is malformed, expired or dated in the future, or was made for another school, stops
    start-up instead of serving an unchecked timetable. The snapshot itself may be missing (a timetable
    question then fails as a System Failure while meals and the schedule keep answering); a snapshot that is
    not the one the record names is only logged here — the path stays closed for it, per request.

    The request path only reads the cache the refresh job wrote: it never builds a `NeisClient` and never
    reads `NEIS_API_KEY`.
    """
    if not (settings.structured_lookup_enabled and settings.structured_timetable_enabled):
        return None
    cache_dir = settings.structured_lookup_cache_dir
    school = settings.structured_lookup_school_name
    record_path = settings.structured_timetable_verification_file
    if cache_dir is None or school is None or record_path is None:  # Settings already refuses this
        raise ValueError("the structured timetable needs a cache directory, a school name and a verification record")
    if not os.path.isdir(cache_dir):
        raise ValueError("DASK_STRUCTURED_LOOKUP_CACHE_DIR is not an existing directory")
    try:
        record = load_verification_record(record_path)
    except VerificationRecordError as error:
        raise ValueError(f"DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE is not usable: {error}") from None
    problem = verification_problem(record, datetime.now(_KST).date())
    if problem is not None:
        raise ValueError(
            f"the timetable verification record is {problem.value}: compare the NEIS timetable with the "
            "school's official one again and record the new comparison"
        )
    store = JsonSnapshotStore(cache_dir, TIMETABLE)
    gate = VerificationGate(record, clock=lambda: datetime.now(_KST))
    try:
        snapshot = store.load()
    except (SnapshotCorruptError, UnicodeDecodeError, RecursionError):
        snapshot = None  # every request will fail as a System Failure; there is nothing to compare now
    if snapshot is not None:
        if not gate.check_school(snapshot.atpt_code, snapshot.school_code):
            raise ValueError("the timetable verification record was made for another school than the snapshot's")
        if gate.after_lookup(snapshot.created_at, snapshot.content_sha256) is not None:
            _logger.warning(
                "the timetable snapshot is not the one (or not the content) the verification record names; "
                "timetable questions get the fixed guidance until it is verified again"
            )
    _logger.info(
        "structured timetable lookup enabled",
        extra={
            "verified_on": record.verified_on.isoformat(),
            "approvers": len(record.approvers),
            "classes": len(record.classes),
            "weeks": len(record.weeks),
            "comparison_report_sha256": record.report_sha256[:12],
        },
    )
    return StructuredTimetableLookupService(TimetableLookup(store), organization=school, gate=gate)


def build_structured_service(settings: Settings) -> CompositeStructuredService | None:
    """Meals, the academic schedule, then the timetable path, behind one `StructuredAnswerPort`.

    `None` when the flag is off. The timetable path is the lookup only when `structured_timetable_enabled` and its
    verification record say so; otherwise it is the fixed guidance that keeps a timetable question away from
    retrieval (api-specification §5.4.3). The two never coexist: exactly one timetable path is in the composite.
    """
    meal = build_structured_meal_service(settings)
    schedule = build_structured_schedule_service(settings)
    if meal is None or schedule is None:
        return None
    timetable = build_structured_timetable_service(settings)
    return CompositeStructuredService(meal, schedule, StructuredTimetableService() if timetable is None else timetable)


def build_chat_use_case(
    conversations: ConversationService,
    pipeline: AIPipeline | None,
    *,
    settings: Settings,
    structured: StructuredAnswerPort | None = None,
) -> ChatUseCase:
    """Assemble UC-001 / UC-002, including the undecided-provider deployment state.

    `pipeline` is `None` whenever no `LLMPort` was supplied, because §42 leaves
    the provider undecided and `build_stack` refuses to pick one by omission. The
    use case remains assembled in that state so it can validate Conversation
    ownership and preserve the User Message before reporting the LLM System
    Failure required by §33 and the service baseline.

    `settings` supplies §42.2's N (`conversation_context_max_exchanges`).

    `structured` is the structured-answer path (R3). Left `None`, it is built from `settings`:
    absent unless `structured_lookup_enabled` — so with the flag off this is the use case it always
    was. A caller (a test) may inject its own.
    """
    return ChatUseCase(
        conversations,
        pipeline,
        max_context_exchanges=settings.conversation_context_max_exchanges,
        structured=build_structured_service(settings) if structured is None else structured,
    )


def build_document_registry(
    search_index: InMemoryExactSearchIndex | None = None,
) -> InMemoryDocumentRegistry:
    """The document registry — provisional and in-process, like the index.

    Given the runtime's `search_index`, the registry is built on that index's
    `PublicationCell`: that is what lets a document's registry entry and its
    chunks become visible in one step (service baseline §2.11). Without one
    (the default composition, which has no index to publish into) it gets a
    private cell.

    No `Settings`, for the reason `build_conversation_service` takes none: no
    store has been selected (§42).
    """
    if search_index is None:
        return InMemoryDocumentRegistry()
    return InMemoryDocumentRegistry.coupled_to(search_index)


def build_document_use_case(
    registry: InMemoryDocumentRegistry, stack: RetrievalStack | None
) -> DocumentUseCase:
    """Assemble UC-003, including the no-indexing deployment state.

    `stack` is `None` in the default composition, which loads no embedding
    model. The use case is still assembled so the published routes exist:
    lookups answer from the (empty) registry and a registration reports the
    missing indexing capability as a System Failure.

    With a `stack`, `registry` must have been built on `stack.search_index`
    (`build_document_registry(stack.search_index)`); the publisher refuses a
    pair that does not share one publication cell.

    A HYBRID stack's BM25 index goes to the same publisher (M4-3), so an upload
    stages registry, dense and sparse in one transaction, exactly as the
    start-up load does. The publisher refuses a cell whose sparse index it was
    not given, so a hybrid upload cannot skip the BM25 index.
    """
    registration = (
        None
        if stack is None
        else DocumentRegistrationService(
            registry,
            stack.indexing,
            InMemoryDocumentPublisher(
                registry=registry,
                search_index=stack.search_index,
                sparse_index=stack.sparse_index,
            ),
            supported_source_types=stack.parser.supported_source_types,
        )
    )
    return DocumentUseCase(registry, registration)


@dataclass(frozen=True, slots=True)
class HybridIndexes:
    """The dense and BM25 indexes on one publication cell, and their reader."""

    dense: InMemoryExactSearchIndex
    sparse: InMemoryBm25Index
    reader: PublicationHybridReader


def build_hybrid_indexes(dense: InMemoryExactSearchIndex | None = None) -> HybridIndexes:
    """The Phase 2 retrieval legs over one cell — M4-2.

    The BM25 index joins `dense`'s cell (a new S0-compatible index if omitted),
    so registry, dense and sparse are published in one transaction, and the
    reader scores both legs against one read of that cell. Call it before the
    cell's first publication, as for the registry. Retrying on the same
    `dense` returns the same BM25 index.

    Both indexes start not ready and share one readiness flag, the cell's.
    Load them with `bootstrap_index(..., sparse_index=...)` and a registry
    built on `dense`.

    This builds legs, not a mode. `build_stack` adds RRF on top for `HYBRID`.
    """
    index = InMemoryExactSearchIndex() if dense is None else dense
    sparse = InMemoryBm25Index.coupled_to(index)
    return HybridIndexes(dense=index, sparse=sparse, reader=PublicationHybridReader(index, sparse))


def require_assemblable_retrieval_mode(settings: Settings) -> None:
    """Refuse, at start-up, a retrieval mode this code base cannot assemble.

    The one rule every entry point applies — `build_stack`, `build_chat_runtime`
    and `dask.api.app.create_app` — so that no process starts claiming a mode it
    does not run. A hybrid mode is never degraded to dense: a "hybrid" deployment
    serving the Phase 1 control would be indistinguishable from a real one.

    DENSE (Phase 1 control), HYBRID (dense + BM25 → RRF, M4-3) and
    HYBRID_RERANK (… → BGE reranker, M4-6) are assemblable. Whether the reranker
    can actually load is checked where it is built (`build_reranker`), which
    fails start-up just as loudly.
    """
    if settings.retrieval_mode not in tuple(RetrievalMode):
        raise ValueError(f"retrieval_mode {settings.retrieval_mode} is not assemblable")


def select_candidate(settings: Settings) -> FrozenEmbeddingCandidate:
    """Resolve the configured embedding candidate, failing at startup."""
    candidate = FROZEN_CANDIDATES.get(settings.embedding_candidate_id)
    if candidate is None:
        raise ValueError(
            f"unknown embedding candidate {settings.embedding_candidate_id!r}; "
            f"known: {sorted(FROZEN_CANDIDATES)}"
        )
    return candidate


def build_parser(settings: Settings) -> CompositeDocumentParser:
    """The one production parser: P0-compatible PDF/HWP plus the HWPX and TXT adapters.

    Runtime, `corpus_check` and preflight all build it here, so they agree on what
    is indexable (ADR-012 §3.3). `P0CompatibleParser` is passed through unchanged;
    the composite only routes by `source_type`.
    """
    return CompositeDocumentParser(
        [
            P0CompatibleParser(
                pdftotext=settings.pdftotext_path,
                hwp_python=settings.hwp_python_path,
                timeout_seconds=settings.parse_timeout_seconds,
            ),
            HwpxParser(timeout_seconds=settings.parse_timeout_seconds),
            TxtParser(),
        ]
    )


def build_embedding(settings: Settings) -> EmbeddingPort:
    """Load the configured embedding adapter. Imports the ML runtime lazily."""
    from dask.infrastructure.embedding.transformers_adapter import TransformersEmbeddingAdapter

    return TransformersEmbeddingAdapter.load(
        select_candidate(settings),
        device=settings.embedding_device,
        cache_dir=settings.embedding_cache_dir,
        local_files_only=settings.embedding_local_files_only,
    )


def build_reranker(settings: Settings) -> RerankerPort:
    """Load the pinned BGE reranker (M4-5 selection). Imports the ML runtime lazily.

    Model, revision, device (CUDA) and dtype (fp16) are pinned in the adapter;
    only where the snapshot is cached comes from `settings`. Any failure is a
    `SystemFailure` that stops start-up — there is no reranker-less fallback.
    """
    from dask.infrastructure.reranking.transformers_bge import TransformersBgeReranker

    return TransformersBgeReranker.load(
        cache_dir=settings.reranker_cache_dir,
        local_files_only=settings.reranker_local_files_only,
    )


def _require_generation_model(settings: Settings) -> str:
    """The configured model, or a start-up refusal.

    `generation_model` has no default, so an unset value means the model is
    undecided and no adapter may substitute one. Refused here rather than at first
    request — the same treatment `select_candidate` gives an unknown embedding
    candidate. Kept separate from the factory so that a second provider added
    later cannot acquire a fallback model of its own.
    """
    if settings.generation_model is None:
        raise ValueError(
            "generation_model is not configured: the LLM provider and model are an "
            "Open Decision (System-Architecture §42) with no ADR and no candidate "
            "comparison in this repository. Set DASK_GENERATION_MODEL explicitly to "
            "choose one for this deployment."
        )
    return settings.generation_model


def build_openai_llm(settings: Settings) -> LLMPort:
    """Build the OpenAI Responses adapter — **one candidate implementation**.

    Named after its provider on purpose: no canonical document selects a provider
    (§42, NFR §15) and no candidate comparison exists here, so the choice must be
    legible at the call site that makes it. Nothing in `build_stack` calls this,
    and being the only implemented adapter does not make OpenAI D-ask's
    generation provider — that remains an Open Decision awaiting an ADR, and
    Phase 3 replaces the external API with local serving regardless
    (PRD §Phase 3).

    `generation_model` has no default, so an unset value is refused here rather
    than substituted. The SDK is imported lazily inside the adapter, and
    `OPENAI_API_KEY` is read from the environment by the SDK — never by
    application code.

    **The one place the adapter is constructed** (ADR-023 P-3; an AST test holds it). With the monthly
    budget guard OFF (the default) it is built exactly as it always was. With SHADOW or ENFORCE it is built
    with `admission_required`: it then sends nothing that was not reserved first (`bind_call`), whoever
    holds a reference to it — the stack's own `generation` included — and it pins or attests the service
    tier the setting declares.
    """
    model = _require_generation_model(settings)
    if settings.budget_guard_mode == "OFF":
        return OpenAIResponsesLLM(
            model=model,
            max_output_tokens=settings.generation_max_output_tokens,
            timeout_seconds=settings.generation_timeout_seconds,
        )
    check_service_tier_attestation(settings)  # (a start-up that could not make its first call does not start)
    policy = ServiceTierPolicy(settings.budget_service_tier_policy)  # (Settings has refused anything else)
    attestation = None
    if policy is ServiceTierPolicy.PROJECT_ATTESTED_DEFAULT:
        attestation = ServiceTierAttestation(
            attested_by=settings.budget_tier_attestation_by,
            checked_at=settings.budget_tier_attestation_checked_at,
            evidence_urls=tuple(settings.budget_tier_attestation_evidence_urls),
        )
    return OpenAIResponsesLLM(
        model=model,
        max_output_tokens=settings.generation_max_output_tokens,
        timeout_seconds=settings.generation_timeout_seconds,
        admission_required=True,
        service_tier_policy=policy,
        tier_attestation=attestation,
    )


@dataclass(frozen=True, slots=True)
class BudgetGuardHandle:
    """The assembled monthly budget guard (ADR-023): the reserver, its numbers, and how it is closed.

    `guard` is a `dask.budget.BudgetReserver` (the PostgreSQL guard in a process; a stand-in in a test).
    `config` is the `BudgetConfig` every wrapper is built with, and `mode` the configured mode — the
    state is derived from the database, not carried here.
    """

    guard: Any
    config: BudgetConfig
    mode: GuardMode
    close: Callable[[], None]


# What a production start-up will not go on without: a price and its attestation for the model. A guard
# without them blocks every call anyway; starting it would only hide that nobody registered them (the D0 step
# of the roll-out registers them *before* the first start, ADR-023 §3.6).
_PRODUCTION_START_REFUSALS = frozenset({BlockReason.PRICE_MISSING, BlockReason.ASSUMPTION_UNVERIFIED})


def check_service_tier_attestation(settings: Settings, *, now: datetime | None = None) -> None:
    """With `PROJECT_ATTESTED_DEFAULT`, the person's dated statement must be usable **now** (M11-4 R3, review F-D).

    The statement is a claim with a shelf life (35 days). The adapter judges it before every call, but a process
    whose statement has already expired would start, accept requests, and refuse every one of them: each reserved
    and each failed. So the same rule — `attestation_problem` — is asked at start-up (`build_openai_llm`), by the
    entry point (`require_budget_guard_for_serving`) and, through that, by the deploy preflight. It judges the
    environment's statement only; the price row's own attestation is the guard's (`ASSUMPTION_STALE`). It runs in
    every environment where the guard is on and the policy is attested, and it never prints a date or a URL.
    """
    if settings.budget_guard_mode == "OFF" or settings.budget_service_tier_policy != "PROJECT_ATTESTED_DEFAULT":
        return
    attestation = ServiceTierAttestation(
        attested_by=settings.budget_tier_attestation_by,
        checked_at=settings.budget_tier_attestation_checked_at,
        evidence_urls=tuple(settings.budget_tier_attestation_evidence_urls),
    )
    problem = attestation_problem(attestation, now=datetime.now(timezone.utc) if now is None else now)
    if problem is not None:
        raise ValueError(
            f"the service tier attestation (DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT) is {problem}: "
            f"it must be dated, not in the future and less than {ATTESTATION_MAX_AGE.days} days old; "
            "check the tier again and record the new date (calls would otherwise be refused one by one)"
        )


def require_budget_guard_for_serving(settings: Settings, *, now: datetime | None = None) -> None:
    """The production invariant (ADR-023 P-1): a production process that talks to a provider has a guard.

    Called by the entry point that connects the provider (`create_openai_app`), before anything is loaded.
    In production the guard must be SHADOW or ENFORCE and the usage ledger must be on; a deployment that
    lost the variables fails to start instead of serving, unprotected, from a stale environment file. The
    environment's service-tier attestation, if the policy is attested, must be usable now (M11-4 R3).
    """
    if settings.environment == "production":
        _require_production_guard(settings)
    check_service_tier_attestation(settings, now=now)


def _require_production_guard(settings: Settings) -> None:
    if settings.budget_guard_mode == "OFF":
        raise ValueError(
            "production with a generation provider requires the monthly budget guard: set "
            "DASK_BUDGET_GUARD_MODE to SHADOW or ENFORCE (ADR-023 P-1), with the values it requires"
        )
    if not settings.usage_ledger_enabled:
        raise ValueError("production with the budget guard requires DASK_USAGE_LEDGER_ENABLED=true")


def build_budget_guard(settings: Settings, *, start: bool = True) -> BudgetGuardHandle | None:
    """The PostgreSQL budget guard (M11-4), or `None` when `budget_guard_mode` is OFF.

    OFF imports nothing and opens no connection. Otherwise it opens the guard's own small pool against
    `settings.database_url`, verifies the database as the Conversation store does (marker, exact revision with
    its catalog, and in production the least-privileged role), records this start as an epoch in the
    configured mode, and **declares the adapter's service-tier policy to the guard** — a guard that is not told
    cannot check that the price row attests the policy the adapter uses (ADR-023 §3.3.1-7e), so one that is
    not told does not start.

    In production the start is also refused when the model has no registered price or no valid attestation:
    that is a deployment that was not prepared, not a guard that is momentarily not ready. Every other reason a
    guard is not ready (a gap, a stale reconciliation, a bypass) starts it anyway — a SHADOW guard exists
    precisely to run through those — and blocks calls in ENFORCE.

    `start=False` (the deploy preflight, M11-4 S11) runs every one of those checks, the production readiness
    refusal included, and writes nothing: no epoch is recorded. It is the same function, so a preflight that
    passes is a start that is not refused for these reasons.
    """
    if settings.budget_guard_mode == "OFF":
        return None
    if settings.conversation_store != "postgres" or settings.database_url is None:
        raise ValueError("the budget guard needs conversation_store=postgres and database_url")  # (Settings too)
    if settings.budget_service_tier_policy is None:
        raise ValueError("the budget guard needs the adapter's service tier policy declared")  # (Settings too)
    try:
        from dask.infrastructure.persistence.postgres_budget_guard import open_budget_guard
    except ImportError:
        raise ValueError(
            "the budget guard is on but the optional `postgres` extra is not installed (uv sync --extra postgres)"
        ) from None
    mode = GuardMode(settings.budget_guard_mode)
    config = settings.budget_config()
    guard = open_budget_guard(
        settings.database_url,
        environment=settings.environment,
        connect_timeout_seconds=settings.database_connect_timeout_seconds,
        config=config,
        model=settings.generation_model,
        ledger_enabled=settings.usage_ledger_enabled,
        service_tier_policy=settings.budget_service_tier_policy,
        mode=mode,
        start=start,
    )
    try:
        if settings.environment == "production":
            try:
                report = guard.readiness()
            except Exception as exc:  # noqa: BLE001 - an unreadable guard is not a prepared one
                raise ValueError(
                    f"the budget guard could not read its own readiness at start-up ({type(exc).__name__})"
                ) from None
            unprepared = [r for r in report.reasons if r in _PRODUCTION_START_REFUSALS]
            if unprepared:
                raise ValueError(
                    "production start refused: the model has no usable price declaration "
                    f"({', '.join(r.value for r in unprepared)}); register the price and its attestation "
                    "(deploy/postgres/04_register_price.sql) before the first start"
                )
    except BaseException:
        guard.close()
        raise
    _logger.info(
        "budget guard assembled",
        extra={"budget_guard_mode": mode.value, "service_tier_policy": settings.budget_service_tier_policy},
    )
    return BudgetGuardHandle(guard=guard, config=config, mode=mode, close=guard.close)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class _PipelineStages(NamedTuple):
    """The four collaborators `AIPipeline` is handed."""

    retrieval: RetrievalService
    sufficiency: EvidenceSufficiencyPolicy
    generation: GenerationService
    contextualizer: QueryContextualizer


def _pipeline_stages(
    settings: Settings,
    llm: LLMPort,
    retrieval: RetrievalService,
    sufficiency: EvidenceSufficiencyPolicy,
    generation: GenerationService,
    usage_sink: UsageSink | None = None,
    budget: BudgetGuardHandle | None = None,
) -> _PipelineStages:
    """What the pipeline calls — the stack's own objects, or instrumented stand-ins.

    With `latency_log_enabled` (M10, ADR-020) and `usage_log_enabled` (M11-2, ADR-021)
    both false this is exactly what `build_stack` always passed: the stack's `retrieval`,
    `sufficiency` and `generation`, and a plain contextualizer.

    With `latency_log_enabled` true, the pipeline gets its own copies that report stage
    times into the request's latency record. `RetrievalStack`'s fields stay the real objects, so the
    benchmarks and tests that inspect them are unaffected. Retrieval and the
    sufficiency decision are timed at the stage call. The two provider-backed stages
    are timed at `LLMPort.generate`, one wrapper per stage around the same provider:
    a stage's time is then the provider call alone, a stage that makes no call (no
    history, or insufficient evidence) records nothing, and the two cannot be counted
    twice.

    With `usage_log_enabled` or `usage_ledger_enabled` (M11-3, ADR-022) true, each of those
    two provider-backed stages also gets its own `UsageRecordingLLM` (purposes `GENERATION` and `CONTEXTUALIZE`), so a call's
    token usage is recorded under the stage that made it. The usage wrapper is the outer
    one: the latency wrapper still times the provider call alone. `usage_sink` replaces
    the observability `LoggingUsageSink`, e.g. with a durable one.

    With `budget` (M11-4, ADR-023) each of those two stages is, outermost of all, a
    `BudgetGuardedLLM` for its purpose: the call is reserved before the provider is reached, and the
    provider is reached only under that reservation. A provider that does not itself refuse to send
    without one (`admission_required`) is refused here — a guard in front of a door that can also be
    opened from the side is not a guard.
    """
    generation_llm: LLMPort = llm
    contextualizer_llm: LLMPort = llm
    if settings.latency_log_enabled:
        generation_llm = timed_stage(llm, "generate", "generation_ms")
        contextualizer_llm = timed_stage(llm, "generate", "contextualize_ms")
    usage_on = settings.usage_log_enabled or settings.usage_ledger_enabled
    if usage_on:
        if usage_sink is None and settings.usage_ledger_enabled:
            # The ledger needs a database connection `build_stack` does not open; a
            # silent fall-back to the log sink would look like a ledger and be none.
            raise ValueError("usage_ledger_enabled needs a usage_sink (build_chat_runtime builds it)")
        sink = LoggingUsageSink() if usage_sink is None else usage_sink
        generation_llm = UsageRecordingLLM(generation_llm, UsagePurpose.GENERATION, sink)
        contextualizer_llm = UsageRecordingLLM(
            contextualizer_llm, UsagePurpose.CONTEXTUALIZE, sink
        )
    if budget is not None:
        if getattr(llm, "admission_required", False) is not True:
            raise ValueError(
                "the budget guard needs a provider adapter that sends only under an admission "
                "(admission_required); refusing to guard one that can also be called directly"
            )
        generation_llm = BudgetGuardedLLM(
            generation_llm, UsagePurpose.GENERATION, budget.guard, config=budget.config, clock=_utcnow
        )
        contextualizer_llm = BudgetGuardedLLM(
            contextualizer_llm, UsagePurpose.CONTEXTUALIZE, budget.guard, config=budget.config, clock=_utcnow
        )
    if not (settings.latency_log_enabled or usage_on or budget is not None):
        return _PipelineStages(retrieval, sufficiency, generation, QueryContextualizer(llm))
    if settings.latency_log_enabled:
        retrieval = timed_stage(retrieval, "retrieve", "retrieval_ms")
        sufficiency = timed_stage(sufficiency, "decide", "sufficiency_ms")
    return _PipelineStages(
        retrieval=retrieval,
        sufficiency=sufficiency,
        generation=GenerationService(generation_llm),
        contextualizer=QueryContextualizer(contextualizer_llm),
    )


def build_stack(
    settings: Settings,
    *,
    embedding: EmbeddingPort | None = None,
    search_index: InMemoryExactSearchIndex | None = None,
    llm: LLMPort | None = None,
    sufficiency: EvidenceSufficiencyPolicy | None = None,
    reranker: RerankerPort | None = None,
    usage_sink: UsageSink | None = None,
    budget_guard: BudgetGuardHandle | None = None,
) -> RetrievalStack:
    """Assemble the M2 document-indexing, retrieval and generation path.

    `embedding`, `search_index`, `llm`, `sufficiency` and `reranker` are
    injectable so a test — or a future worker that already holds a loaded
    model — can supply them; left out, they are built from `settings`.

    `budget_guard` (M11-4, ADR-023) puts a reservation in front of the two provider-backed stages of the
    pipeline; left out, nothing changes. `stack.generation` is the unwrapped service over `llm`: it stays
    safe because a guarded provider is required to refuse to send without an admission.

    `usage_sink` (M11-2, ADR-021) is where token-usage records go when
    `settings.usage_log_enabled` is true; left out, that is the observability-only
    `LoggingUsageSink`. It has no effect while the flag is false.

    Leaving `llm` out does **not** fall back to a provider: `generation` and
    `pipeline` come back `None`, because picking one by omission would settle an
    Open Decision (§42) that no ADR or benchmark has settled. Indexing and
    retrieval are fully usable in that state.

    The returned index is **not ready**: `build_stack` assembles adapters, it
    does not load a corpus, and only the caller that finishes loading can say
    that searching is meaningful. Call `stack.search_index.mark_ready()` when
    it is.

    `RetrievalMode.DENSE` assembles the Phase 1 path exactly as before:
    `RetrievalService` over the S0-compatible index and nothing else.
    `RetrievalMode.HYBRID` adds the BM25 index on `index`'s publication cell,
    the one-generation reader and RRF at `settings.retrieval_candidate_depth`
    (M4-3), so `index` must not have published yet. `RetrievalMode.HYBRID_RERANK`
    builds the same and adds the reranker (M4-6), loaded before the embedding so
    a missing snapshot or CUDA fails before the larger load. A `reranker` passed
    in any other mode is refused rather than silently ignored.

    In HYBRID, `stack.sparse_index` shares `stack.search_index`'s readiness,
    so `stack.search_index.mark_ready()` makes both legs ready at once.
    """
    require_assemblable_retrieval_mode(settings)
    candidate = select_candidate(settings)
    reranks = settings.retrieval_mode == RetrievalMode.HYBRID_RERANK
    if reranker is not None and not reranks:
        raise ValueError(
            f"a reranker was supplied but retrieval_mode is {settings.retrieval_mode}; "
            "only HYBRID_RERANK uses one"
        )
    if reranks and reranker is None:
        reranker = build_reranker(settings)
    encoder = build_embedding(settings) if embedding is None else embedding
    index = InMemoryExactSearchIndex() if search_index is None else search_index
    policy = RetrievalPresencePolicy() if sufficiency is None else sufficiency
    generation = None if llm is None else GenerationService(llm)
    parser = build_parser(settings)
    sparse: InMemoryBm25Index | None = None
    hybrid: HybridComponents | None = None
    if settings.retrieval_mode in (RetrievalMode.HYBRID, RetrievalMode.HYBRID_RERANK):
        indexes = build_hybrid_indexes(index)
        sparse = indexes.sparse
        hybrid = HybridComponents(
            legs=indexes.reader,
            fusion=ReciprocalRankFusionPolicy(),
            candidate_depth=settings.retrieval_candidate_depth,
            # `None` in HYBRID; the mode is decided by what is injected.
            reranker=reranker,
        )
    retrieval = RetrievalService(
        embedding=encoder,
        search=index,
        default_top_k=settings.retrieval_top_k,
        hybrid=hybrid,
    )
    stages = (
        None
        if generation is None
        else _pipeline_stages(settings, llm, retrieval, policy, generation, usage_sink, budget_guard)
    )
    return RetrievalStack(
        indexing=DocumentIndexingService(
            parser=parser,
            embedding=encoder,
            search_index=index,
        ),
        retrieval=retrieval,
        search_index=index,
        parser=parser,
        embedding=encoder,
        candidate=candidate,
        sufficiency=policy,
        generation=generation,
        pipeline=None
        if stages is None
        else AIPipeline(
            retrieval=stages.retrieval,
            sufficiency=stages.sufficiency,
            generation=stages.generation,
            # §34 / §42.2: contextualization uses the same `LLMPort` as
            # generation. A second provider would be a choice §42 has not made.
            contextualizer=stages.contextualizer,
            # ADR-014 addendum A: evidence whose title names the other semester than the
            # question never reaches the model. Not part of `RetrievalService`, so the
            # Phase 1/2 retrieval paths (benchmarks, latency) are untouched. Switched by
            # `Settings.evidence_screens_enabled` (default on); off is the pre-screen pipeline.
            evidence_screens=(
                (SemesterMismatchScreen(),) if settings.evidence_screens_enabled else ()
            ),
        ),
        sparse_index=sparse,
    )


@dataclass(frozen=True, slots=True)
class ChatRuntime:
    """Everything a chat-serving process holds for its lifetime.

    Built once per process: the embedding model and the index are loaded here,
    never per request. `indexed` records what the start-up load put into the
    index — empty when no corpus was configured, in which case the index starts
    as a ready, empty Knowledge Base that the Document API fills.
    """

    stack: RetrievalStack
    conversations: ConversationService
    chat: ChatUseCase
    documents: DocumentUseCase
    # Coupled to `stack.search_index`'s publication cell (service baseline §2.11).
    registry: InMemoryDocumentRegistry
    indexed: tuple[DocumentIndexed, ...]
    # Every document of the loaded corpus package, active or not. `indexed` holds
    # what actually reached the index and registry (`LoadedCorpus.served`): the
    # documents the active-only policy (ADR-009) and the serving policy (ADR-011)
    # left out are the difference.
    corpus_document_count: int = 0
    # The counts below are defined once, here, from the `LoadedCorpus`, and only
    # read by the start-up log (ADR-011 §3.11). They overlap: a document can be
    # both superseded and excluded, so they are never added to get `indexed`.
    #   superseded  what the ADR-009 selection left out (`len(corpus.inactive)`)
    #   excluded    the whole serving-policy set (`len(corpus.policy_excluded)`)
    superseded_document_count: int = 0
    excluded_document_count: int = 0
    # The ADR-011 resolution (LEGACY when no policy is in force): hashes, entry
    # count, whether the operator's pin matched. Never document content.
    serving_policy: ServingPolicyResolution = ServingPolicyResolution(
        outcome=PolicyOutcome.LEGACY
    )
    # "memory", "postgres", or "injected" when the caller supplied its own service.
    conversation_backend: str = "injected"
    # Releases what the runtime built for itself (the PostgreSQL engine and the
    # single-instance lock). A no-op when the caller supplied `conversations`: its owner
    # closes it.
    close: Callable[[], None] = _no_close
    # PostgreSQL only: the gate the API layer puts in front of every route (ADR-017).
    serving_gate: ServingGate | None = None
    # M11-3 (ADR-022): the read side of the usage ledger, `None` while it is off. This is the
    # seam a future BudgetGuard reads; nothing in the request path uses it.
    usage_ledger: UsageLedgerReader | None = None
    # M11-4 (ADR-023): the budget guard, `None` while it is OFF. Held so the process can ask it for
    # `readiness()`; the request path reaches it only through the wrappers in the pipeline.
    budget_guard: BudgetGuardHandle | None = None


@dataclass(frozen=True, slots=True)
class UsageLedgerHandle:
    """The assembled usage ledger: where records go, how it is read, how it is closed."""

    sink: UsageSink
    reader: UsageLedgerReader
    close: Callable[[], None]


def _close_all(*closers: Callable[[], None]) -> Callable[[], None]:
    """Each closer in order, every one even if an earlier raised; the first failure is raised at the end."""

    def close() -> None:
        failure: BaseException | None = None
        for closer in closers:
            try:
                closer()
            except BaseException as exc:  # noqa: BLE001
                failure = failure or exc
        if failure is not None:
            raise failure

    return close


def build_usage_ledger(settings: Settings) -> UsageLedgerHandle | None:
    """The PostgreSQL usage ledger (M11-3, ADR-022), or `None` when `usage_ledger_enabled` is off.

    Off, nothing is imported and no connection is opened. On, it opens the ledger's own
    small pool against `settings.database_url` and verifies the database exactly as the
    Conversation store does (marker, the exact supported revision — `0004` — with its catalog, and in production the
    least-privileged role); a failure stops start-up and nothing falls back to the log
    sink. The returned sink fans each record out to the ledger and, when
    `usage_log_enabled` is also on, to the observability log (`LoggingUsageSink`); the log
    is a second copy, never the authority.
    """
    if not settings.usage_ledger_enabled:
        return None
    if settings.conversation_store != "postgres" or settings.database_url is None:
        # `Settings` refuses this too; checked again, not assumed.
        raise ValueError("usage_ledger_enabled needs conversation_store=postgres and database_url")
    try:
        from dask.infrastructure.persistence.postgres_usage_ledger import open_usage_ledger
    except ImportError:
        raise ValueError(
            "usage_ledger_enabled but the optional `postgres` extra is not installed "
            "(uv sync --extra postgres)"
        ) from None
    ledger = open_usage_ledger(
        settings.database_url,
        environment=settings.environment,
        connect_timeout_seconds=settings.database_connect_timeout_seconds,
    )
    sink: UsageSink = (
        CompositeUsageSink((ledger.sink, LoggingUsageSink()))
        if settings.usage_log_enabled
        else ledger.sink
    )
    _logger.info("usage ledger ready", extra={"usage_ledger": "postgres"})
    return UsageLedgerHandle(sink=sink, reader=ledger.reader, close=ledger.close)


def build_chat_runtime(
    settings: Settings,
    *,
    llm: LLMPort,
    embedding: EmbeddingPort | None = None,
    search_index: InMemoryExactSearchIndex | None = None,
    sufficiency: EvidenceSufficiencyPolicy | None = None,
    conversations: ConversationService | None = None,
    reranker: RerankerPort | None = None,
    budget_guard: BudgetGuardHandle | None = None,
) -> ChatRuntime:
    """Assemble UC-001 over a loaded index — HTTP → retrieval → generation.

    `llm` is required and supplied by the caller, for the reason `build_stack`
    gives: this function must not pick a provider (§42). The other overrides
    exist for the same reason as in `build_stack`.

    With `settings.corpus_manifest_path` set, the package is validated against
    the corpus-manifest-spec M-series and read **before** the embedding model is
    loaded, so an invalid package fails in milliseconds rather than after a
    multi-gigabyte load. It is then indexed with `stack.parser` and
    `stack.embedding` — the instances `build_stack` built retrieval around — and
    committed to `stack.search_index` in one atomic write, and each document is
    published to the document registry. Any failure propagates, the process does
    not start, and the index (including a caller-supplied one) is left not
    ready.

    The serving policy (ADR-011) is part of that load: `settings.corpus_exclusions_required`
    and `settings.corpus_serving_policy_sha256` go to `load_corpus`, a refused policy
    stops the assembly there (before the embedding model is loaded, nothing indexed,
    nothing published), and what is indexed and registered is `LoadedCorpus.served`,
    never `LoadedCorpus.active`: the dense index, the BM25 index and the registry hold
    one document set, and the Document API serves that registry.

    Unset, there is nothing to load, so loading is complete: the index is marked
    ready as an empty Knowledge Base (service baseline §2.10). The Document API
    is then how documents enter it, and a registration's 201 has to mean the
    document is retrievable — which an index that is never ready could not
    honour.

    The budget guard (M11-4, ADR-023) is built here from `settings` unless a handle is passed in (a test's
    stand-in; the caller then owns closing it). OFF builds nothing. It is opened after the store and the
    ledger — the same database, so an unreachable one has failed already — and before the model load, and it
    is closed first and the store last.
    """
    # Before the corpus is read or a model loaded: an impossible mode costs nothing.
    require_assemblable_retrieval_mode(settings)
    corpus = (
        None
        if settings.corpus_manifest_path is None
        else load_corpus(
            settings.corpus_manifest_path,
            active_only=settings.corpus_active_only,
            exclusions_required=settings.corpus_exclusions_required,
            serving_policy_sha256=settings.corpus_serving_policy_sha256,
        )
    )
    # `served`, not `active`: `active` is the ADR-009 selection and is blind to the
    # serving policy. Index and registry must receive the same set (ADR-011 §3.7).
    documents = None if corpus is None else corpus.served
    if corpus is not None and settings.corpus_active_only:
        # Identity and counts only (NFR-O02): which documents the policy left out.
        _logger.info(
            "corpus active selection applied",
            extra={
                "corpus_document_count": len(corpus.documents),
                "active_document_count": len(corpus.active),
                "superseded_document_ids": sorted(corpus.superseded_by),
            },
        )
    if corpus is not None and corpus.serving_policy.outcome is PolicyOutcome.APPLY:
        # Identity, reason code and counts only (NFR-O02): never a note, never content.
        _logger.info(
            "corpus serving policy applied",
            extra={
                "corpus_document_count": len(corpus.documents),
                "excluded_document_count": len(corpus.policy_excluded),
                "served_document_count": len(corpus.served),
                "excluded_documents": [
                    {"document_id": entry.document_id, "reason_code": entry.reason_code}
                    for entry in sorted(
                        corpus.serving_policy.excluded, key=lambda e: e.document_id
                    )
                ],
            },
        )
    # The database is reached (and its migration checked) after the cheap local
    # checks above and before the multi-gigabyte embedding load: an unreachable
    # or un-migrated store should fail in seconds, not after the model is in memory.
    if conversations is None:
        store = build_conversation_store(settings)
        conversation_service, backend, close = store.service, store.backend, store.close
        serving_gate = store.gate
    else:
        conversation_service, backend, close = conversations, "injected", _no_close
        serving_gate = None
    ledger: UsageLedgerHandle | None = None
    budget: BudgetGuardHandle | None = None
    owns_budget = False
    try:
        # After the store (same database, so an unreachable one has failed already) and
        # before the multi-gigabyte model load, for the reason the store is built here.
        ledger = build_usage_ledger(settings)
        if budget_guard is None:
            budget = build_budget_guard(settings)
            owns_budget = budget is not None
        else:
            budget = budget_guard
        stack = build_stack(
            settings,
            embedding=embedding,
            search_index=search_index,
            llm=llm,
            sufficiency=sufficiency,
            reranker=reranker,
            usage_sink=None if ledger is None else ledger.sink,
            budget_guard=budget,
        )
        registry = build_document_registry(stack.search_index)
        if documents is None:
            indexed: tuple[DocumentIndexed, ...] = ()
            stack.search_index.mark_ready()
        else:
            indexed = bootstrap_index(
                parser=stack.parser,
                embedding=stack.embedding,
                search_index=stack.search_index,
                documents=documents,
                registry=registry,
                # `None` in DENSE; in the hybrid modes the start-up corpus reaches
                # the BM25 index in the same publication as registry and dense.
                sparse_index=stack.sparse_index,
            )
        return ChatRuntime(
            stack=stack,
            conversations=conversation_service,
            chat=build_chat_use_case(conversation_service, stack.pipeline, settings=settings),
            documents=build_document_use_case(registry, stack),
            registry=registry,
            indexed=indexed,
            corpus_document_count=0 if corpus is None else len(corpus.documents),
            superseded_document_count=0 if corpus is None else len(corpus.inactive),
            excluded_document_count=0 if corpus is None else len(corpus.policy_excluded),
            serving_policy=(
                ServingPolicyResolution(outcome=PolicyOutcome.LEGACY)
                if corpus is None
                else corpus.serving_policy
            ),
            conversation_backend=backend,
            close=_close_all(
                *(() if not owns_budget else (budget.close,)),
                *(() if ledger is None else (ledger.close,)),
                close,
            ),
            serving_gate=serving_gate,
            usage_ledger=None if ledger is None else ledger.reader,
            budget_guard=budget,
        )
    except BaseException:
        # A process that fails to start must not leave pooled connections behind.
        if owns_budget and budget is not None:
            budget.close()
        if ledger is not None:
            ledger.close()
        close()
        raise
