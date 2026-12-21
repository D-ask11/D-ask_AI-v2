"""Application settings — NFR-M02 설정과 코드 분리.

NFR-M02 requires experiment-tunable values (chunk size, chunk overlap,
retrieval top-k, prompt version, embedding model, generation model) to stay out
of application logic, and NFR-S04 requires secrets to live in the environment
rather than in the repository.

Scope of this slice: the M2-3 retrieval path needs values for chunk size, top_k
and the embedding model, so they appear here — as **provisional service
baselines**, each injectable and each reversible:

    retrieval_top_k       F-006 lists `top_k` as an Open Decision and no
                          canonical document gives a service value. The
                          benchmark K set {1, 3, 5} is a *protocol* value owned
                          by retrieval-benchmark-plan §3.1 and is not inherited
                          as a production default. The default below is a
                          provisional application choice; callers may override
                          it per request.
    retrieval_mode        `DENSE` (Phase 1 control) by default. `HYBRID`
                          (dense + BM25 → RRF, M4-3) and `HYBRID_RERANK` are the
                          Phase 2 pipelines
                          (`dask.ai.retrieval.service.RetrievalMode`).
                          `HYBRID_RERANK` (… → BGE reranker, M4-6) loads the
                          reranker at start-up and fails there if it cannot,
                          never degrading to a lesser mode.
    retrieval_candidate_depth
                          Phase 2 only: how many documents each hybrid leg
                          retrieves and fusion keeps before `top_k`. Read only
                          by a hybrid mode. DENSE ignores it, so the Phase 1
                          control has no new input. Provisional; see the
                          constant below.
    conversation_context_max_exchanges
                          §42.2's N for F-003 Context Selection. The strategy
                          is decided there; the value is a provisional service
                          baseline recorded in m2-service-baseline §2.9.
    embedding_candidate   ADR-001 (`Accepted`) selects Kanana at a pinned
                          revision as the Phase 1 embedding. The id selects one
                          of the frozen Stage 2 candidates, so a change under an
                          ADR-001 revisit trigger is a configuration change.
    embedding_device      environment, not candidate identity.
    reranker_cache_dir / reranker_local_files_only
                          HYBRID_RERANK only: where the pinned reranker snapshot
                          is resolved, the environment half of what
                          `embedding_cache_dir` / `embedding_local_files_only`
                          are for the embedding. The model, revision, device
                          (CUDA) and dtype (fp16) are **not** settings: they are
                          the M4-5 selection and its measured condition, pinned
                          in `dask.infrastructure.reranking.transformers_bge`.
    pdftotext / hwp_python
                          the P0-compatible parser's external tools. ADR-002
                          keeps the parser `Proposed`, so these are the P0
                          benchmark control's tools carried into the service.
                          `hwp_python` left unset means the running interpreter
                          (the application venv installs pyhwp; ADR-006).
    parse_timeout_seconds
                          NFR-R02 requires external calls to be bounded and
                          defers the actual number to benchmark evidence, so
                          this is a ceiling that keeps the wait finite rather
                          than a measured budget.
    generation_model      **no default.** §42 lists the LLM Provider as an Open
                          Decision to be settled by candidates → trade-off →
                          PoC/benchmark → ADR, and NFR §15 defers LLM
                          Provider/Model to an ADR as well. NFR-M02 makes this
                          field's job configurability — it does not grant the
                          right to pick a value. No comparison evidence for any
                          provider or model exists in this repository, so an
                          unset variable means "not decided" and no generation
                          adapter can be built.
    generation_max_output_tokens / generation_timeout_seconds
                          NFR-R02: a finite ceiling on the generation call, not
                          a measured budget. These bound *whatever* model is
                          configured and select nothing.
    corpus_manifest_path  **no default.** The corpus manifest whose retained raw
                          sources a chat runtime indexes at start-up
                          (`bootstrap.load_corpus_package`). The index lives in
                          process memory (service baseline §5), so a runtime that
                          answers questions has to load one; which corpus is a
                          deployment's statement, not an application default.
                          Unset is not a start-up failure: there is nothing to
                          load, so the runtime marks the index ready as an empty
                          Knowledge Base (service baseline §2.10). Queries run
                          normally; with no evidence they take the
                          INSUFFICIENT_EVIDENCE path, and documents enter through
                          the Document API.
    corpus_active_only    **default false.** With true, the runtime indexes and
                          registers only the corpus documents no other document
                          supersedes (`bootstrap.load_corpus`, ADR-009); an
                          ambiguous or contradictory `supersedes` relation stops
                          start-up instead of picking a latest document. False is
                          the behaviour before the policy existed: every
                          validated document is loaded. Only the serving runtime
                          reads this; the frozen evaluation runners load the full
                          corpus regardless.
    corpus_exclusions_required / corpus_serving_policy_sha256
                          **defaults false / unset** (ADR-011). With
                          `corpus_exclusions_required` true, `bootstrap.load_corpus`
                          serves the corpus package only if it declares an
                          index-exclusion policy (`serving-policy.json`) that agrees
                          with the exclusions file it names; a package without one
                          is refused, and so is a package that declares a policy
                          while this is false. `corpus_serving_policy_sha256` pins
                          the declaration's SHA-256 (optional, 64 lowercase hex).
                          A pin without `corpus_exclusions_required`, a malformed
                          pin, and `corpus_exclusions_required` with no
                          `corpus_manifest_path` are refused when the settings are
                          built (rule `S0`, `serving_policy.settings_violations`).
                          Only the serving loader reads these; the frozen
                          evaluation runners load the full corpus regardless.
    evidence_screens_enabled
                          **default true** (ADR-014 addendum A). With true, the
                          pipeline `build_stack` assembles runs its evidence
                          screens — today the semester-mismatch screen — between
                          retrieval and the sufficiency decision; they only ever
                          remove evidence. False assembles the pipeline without
                          them, exactly as it was before the screens existed.
                          Only `AIPipeline` is affected; `RetrievalService` and the
                          frozen retrieval evaluation paths never read this.
    structured_lookup_enabled
                          **default false** (`docs/design/structured-lookup-response-contract.md`,
                          R3). With true, a question the rule-based router is certain is
                          about a school **meal** (today / tomorrow / a date / this week)
                          or the **academic schedule** (the same date forms, optionally one
                          grade) is answered from the NEIS snapshot cache as a
                          `STRUCTURED_ANSWER` (api-specification §5.4.1 / §5.4.2) instead
                          of going through retrieval; a request to look at a class
                          **timetable** gets a fixed "not supported" guidance, also without
                          retrieval (§5.4.3; nothing is looked up) unless
                          `structured_timetable_enabled` says otherwise (below);
                          every other question takes the unchanged RAG path. False leaves
                          the chat path exactly as it was. The request path reads the cache
                          files only: it never calls NEIS and never reads `NEIS_API_KEY`
                          (the refresh job, `scripts/neis_refresh.py`, does).
    structured_lookup_cache_dir
                          **no default; required when `structured_lookup_enabled`.** The
                          directory the refresh job writes `meals.json` and `schedule.json`
                          into. It must be an absolute path and (checked when the chat use
                          case is assembled) an existing directory; a snapshot itself may be
                          missing — questions of that kind then fail as a System Failure
                          rather than answer, while the other kind keeps answering.
    structured_lookup_school_name
                          **no default; required when `structured_lookup_enabled`.** The
                          school the meals and schedule belong to, published as
                          `structured.source.organization`. An explicit setting so that a
                          deployment never publishes a school name nobody confirmed.
    structured_timetable_enabled
                          **default false, and not enough on its own.** With true (and
                          `structured_lookup_enabled`) a request for a class timetable that names a
                          grade, a class and a day (api-specification §5.4.4) is answered from the
                          NEIS timetable snapshot as a `STRUCTURED_ANSWER` instead of the fixed
                          guidance. It needs `structured_timetable_verification_file`, and it only
                          serves while that record is valid. False leaves the timetable path exactly
                          as it was: the fixed guidance for every timetable question (§5.4.3).
    structured_timetable_verification_file
                          **no default; required when `structured_timetable_enabled`.** An absolute
                          path to the JSON ledger of comparisons of NEIS's timetable with the school's
                          official one (`dask.structured_lookup.timetable_verification`, schema 2):
                          each verification names who compared, with what, which class-days (and
                          whether the official timetable had lessons or said there are none), how
                          many differences, who approved each explained one, and a digest of what
                          NEIS held for every verified day. Only a verified day of a verified class is
                          answered, and only while NEIS still holds what was verified. The file is
                          read again whenever it is replaced (no restart); a record that is missing,
                          malformed or has no verification usable today stops start-up. Ignored when
                          the flag is false, so a rollback only has to turn the flag off.
    cors_allow_origins    **no default.** The browser origins allowed to call the
                          API cross-origin (m2-service-baseline §2.14). Which
                          frontend a deployment serves is the deployment's
                          statement, so the application names none — not even
                          localhost. Empty means no CORS middleware at all:
                          same-origin only, exactly the pre-CORS behaviour, and a
                          deployment that forgets the variable stays closed
                          rather than open.

    conversation_store    **default `memory`** (ADR-016, M8-5). `memory` is the
                          in-process store every deployment so far has run on.
                          `postgres` selects `PostgresConversationRepository` and is
                          reached **only** by this explicit value: a `database_url`
                          that is merely present selects nothing (the same variable
                          is what Alembic reads). Selecting `postgres` with no URL, or
                          a store that cannot be reached, stops start-up — nothing
                          degrades to `memory`, because a deployment that silently
                          lost its history after a restart would look healthy. Only the
                          environments in `POSTGRES_ENVIRONMENTS` may select it, and
                          `production` carries extra conditions (M11-5-10, below).
                          `DASK_ENVIRONMENT` must also be **set explicitly** (a missing
                          variable would default to `local`), and the database must
                          carry a matching `dask.environment` marker
                          (`verify_database_environment`): the environment string alone
                          never authorises a connection to a database that did not
                          declare itself to be for that environment.
    database_url          **no default**, read only when `conversation_store` is
                          `postgres`. SQLAlchemy form `postgresql+psycopg://…`; it can
                          carry a password, so it is excluded from `repr` and no
                          message in this module quotes it (NFR-S04 / NFR-S05).
    database_pool_* / database_connect_timeout_seconds / database_lock_timeout_ms /
    database_statement_timeout_ms
                          bounds on every wait the store can impose. All provisional
                          and unmeasured; the rationale sits with the constants
                          below. None can be set to "unbounded".

    latency_log_enabled   **default false** (M10 lightweight latency instrumentation,
                          ADR-020 Proposed; `dask.latency`). With true, every
                          `POST /api/v1/chat` writes one extra `chat latency` log
                          record — `http_status`, `e2e_ms`, `chat_outcome` — on the
                          `dask.latency` logger, which is then held at INFO whatever
                          `log_level` says. `e2e_ms` is the value the `request
                          completed` record already carries as `duration_ms`. The
                          record holds numbers and fixed words only (no question,
                          answer, document or identifier) and needs
                          `log_format=json` to carry its fields. False writes no
                          record and leaves the logs exactly as they were.

    usage_log_enabled     **default false** (M11-2 token usage, ADR-021 Proposed;
                          `dask.usage`). With true, every provider call made for a chat
                          request (answer generation, query contextualization) writes one
                          `llm token usage` log record: purpose, model, outcome, a
                          `usage_status` (`REPORTED` / `UNAVAILABLE` / `NO_RESPONSE` / `NOT_SENT`) and,
                          only under `REPORTED`, the provider's `input_tokens`,
                          `output_tokens` and `cached_tokens` (omitted when not given). The
                          record is observability, **not a spend ledger**: it can be lost
                          and must not back a monthly limit. It holds numbers and fixed
                          words only (no question, prompt, answer or key) and needs
                          `log_format=json` to carry its fields. False installs nothing.

    usage_ledger_enabled  **default false** (M11-3 usage ledger, ADR-022 Proposed). With true,
                          every provider call also appends one row to `llm_usage_ledger` in
                          the same PostgreSQL database as the Conversation store (its own
                          small connection pool). Needs `conversation_store=postgres` and a
                          database at the exact revision this release supports (`0004`, which
                          added the budget guard's tables to the ledger's `0003`); start-up is refused
                          otherwise — it never falls back to logging only. A failed write
                          never fails a request (fail-open; `LedgerHealth` counts it), so
                          the ledger is a lower bound of spend, not a limit. Independent of
                          `usage_log_enabled`.

    budget_guard_mode     **default OFF** (M11-4 monthly budget guard, ADR-023 Proposed). OFF wires
                          nothing: the objects and the requests are exactly what they were before the
                          guard existed. SHADOW and ENFORCE put a reservation in front of every paid
                          provider call (`dask.budget.BudgetGuardedLLM`): SHADOW observes what the checks
                          would refuse and refuses nothing for it, for at most seven days of a run that
                          began in SHADOW; ENFORCE refuses. In both, a call whose reservation cannot be
                          recorded does not go out. The mode is written to the database at every start;
                          the state the guard is in is derived from those rows, not from this value.
                          SHADOW and ENFORCE need `conversation_store=postgres`, a database at the exact
                          schema revision, `usage_ledger_enabled=true` (a reservation is settled by the
                          ledger row of the same call) and every value below that has no default.
    budget_monthly_krw    **no default in production** (outside it, 5000 — the monthly budget ADR-023 is
                          written for). The month's budget in KRW; the guard stops at
                          `budget_usable_ratio` of it. Production must state it.
    budget_usable_ratio   default 0.9 (ADR-023 §3.2): the share of the monthly budget the guard lets be spent.
    budget_krw_per_usd_ceiling
                          **no default** (ADR-023 S5: not a number anyone has confirmed). The KRW per USD
                          the guard converts at; a rate registered for the month can only raise it.
    budget_unknown_call_penalty_usd
                          **no default** (same reason). What a ledger row nobody reserved is charged when its
                          cost cannot be priced — never zero, since an unknown cost is not a free one.
    budget_service_tier_policy
                          **no default.** How the adapter reaches the standard tier: `PINNED_DEFAULT` (it
                          asks for `service_tier="default"`) or `PROJECT_ATTESTED_DEFAULT` (it asks for
                          none, and the three `budget_tier_attestation_*` values below are a person's dated
                          statement, with evidence, that the project serves `default`). The price row in the
                          database must attest the same policy, or the model is not covered
                          (ADR-023 §3.3.1 item 7e). A guard whose policy is not declared does not start.
    budget_tier_attestation_by / _checked_at / _evidence_urls
                          only with `PROJECT_ATTESTED_DEFAULT`, and then all three: who attests, when
                          (ISO 8601 with an offset; it expires in 35 days), and one or more `https://`
                          evidence URLs (comma-separated). They are not a switch: they are a claim.

    sentry_dsn            **no default; unset means error reporting is off**
                          (`dask.observability`, ADR-018). A DSN is an ingest
                          credential, so it is excluded from `repr` like
                          `database_url`. It is not validated here: a malformed
                          value disables reporting at start-up rather than
                          stopping the service (observability must not decide
                          availability). The environment tag comes from
                          `environment` above.

The generation **API key is deliberately absent**. NFR-S04 requires the secret
to live in the execution environment, and putting it in this dataclass would let
it appear in a repr, a log record or a traceback frame (NFR-S05). The provider
adapter resolves the credential from the environment itself.

Chunk size is **not** here: C0's 800 characters is part of a frozen chunk
identity (`chunk_id` hashes the boundary and ordinal that follow from it), so
exposing it as a tunable would let configuration invalidate every existing
index and every M1 comparison. It moves when ADR-002 decides it.

Prompt version is **not** here either, and for the same reason as chunk size:
`dask.ai.generation.prompt.PROMPT_VERSION` identifies a fixed prompt text, so a
configurable version would let two processes claim one version while sending
different text.

Framework independence: this module must not import FastAPI. Settings are read
from the process environment so that a CLI, a test or a future worker can build
the same object.
"""

from __future__ import annotations

import base64
import binascii
import ipaddress
import math
import os
import string
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import parse_qs, urlsplit

from dask.ai.retrieval.service import RetrievalMode
from dask.budget import BudgetConfig
from dask.composition_root.serving_policy import settings_violations

__all__ = [
    "BUDGET_GUARD_MODES",
    "BUDGET_TIER_POLICIES",
    "CONVERSATION_STORES",
    "DEFAULT_BUDGET_MONTHLY_KRW",
    "DEFAULT_BUDGET_USABLE_RATIO",
    "DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES",
    "DEFAULT_DATABASE_CONNECT_TIMEOUT_SECONDS",
    "DEFAULT_DATABASE_LOCK_TIMEOUT_MS",
    "DEFAULT_DATABASE_MAX_OVERFLOW",
    "DEFAULT_DATABASE_POOL_SIZE",
    "DEFAULT_DATABASE_POOL_TIMEOUT_SECONDS",
    "DEFAULT_DATABASE_STATEMENT_TIMEOUT_MS",
    "DEFAULT_EMBEDDING_CANDIDATE_ID",
    "DEFAULT_GENERATION_MAX_OUTPUT_TOKENS",
    "DEFAULT_GENERATION_TIMEOUT_SECONDS",
    "DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES",
    "DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS",
    "DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS",
    "DEFAULT_PARSE_TIMEOUT_SECONDS",
    "DEFAULT_RETRIEVAL_CANDIDATE_DEPTH",
    "DEFAULT_RETRIEVAL_TOP_K",
    "ENV_PREFIX",
    "POSTGRES_ENVIRONMENTS",
    "POSTGRES_NON_OPERATING_ENVIRONMENTS",
    "POSTGRES_OPERATING_ENVIRONMENT",
    "Settings",
    "database_socket_directory",
    "load_settings",
    "validate_admin_bearer_secret",
]

ENV_PREFIX = "DASK_"

# ---- M11-4 monthly budget guard (ADR-023). OFF wires nothing. The two numbers with a default are the ones the
# ADR is written for (5,000 KRW a month, 0.9 of it usable); everything the owner has not confirmed has none.
BUDGET_GUARD_MODES = ("OFF", "SHADOW", "ENFORCE")
BUDGET_TIER_POLICIES = ("PINNED_DEFAULT", "PROJECT_ATTESTED_DEFAULT")
DEFAULT_BUDGET_MONTHLY_KRW = Decimal(5000)
DEFAULT_BUDGET_USABLE_RATIO = Decimal("0.9")

_LOG_FORMATS = ("json", "text")
_LOG_LEVELS = ("CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG")


# The provisional service default for F-006 `top_k`. Rationale, recorded here
# because no canonical owner holds it: Stage 2 observed every evaluable Golden
# item satisfied by every candidate at K=5 and saturation at that K (ADR-001
# §5.1), so 5 is the narrowest breadth the repository has evidence for that is
# not narrower than any measured point. It is an application choice, reversible
# per request, and it does not make the benchmark K set a production value.
DEFAULT_RETRIEVAL_TOP_K = 5

# Provisional Phase 2 `candidate_depth` (M4-3), recorded in m2-service-baseline
# §2.13. Four times the service `top_k`: deep enough that a document one leg
# ranks well but the other ranks past `top_k` still reaches fusion, and small
# enough that the reranker planned for M4-5 scores a bounded list. The pilot
# corpus has 7 documents, so at 20 the dense leg returns the whole corpus there.
# It must stay below RRF k + 2 (62) for "both legs beat one leg" to hold
# (`dask.ai.retrieval.rrf`). The Phase 2 benchmark measures it (M4-4).
DEFAULT_RETRIEVAL_CANDIDATE_DEPTH = 20

# §42.2 fixes the F-003 strategy (recent completed exchanges, raw turns) and
# leaves N to the service baseline (m2-service-baseline §2.9). The value is the
# smallest one that covers every canonical follow-up example — F-003, UC-002, §9
# and §34 each lean on exactly the immediately preceding exchange — and Invariant
# 5/7 ask for the minimum context that contextualization needs. No multi-turn
# evaluation exists to argue for more, and a longer history gives §34 Case C more
# stale topics to wrongly attach. Provisional and reversible, like `top_k`.
DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES = 1

# The Phase 1 embedding ADR-001 accepted (§6), pinned to the revision in
# `frozen_candidate`. Changes only under an ADR-001 revisit trigger (§9).
DEFAULT_EMBEDDING_CANDIDATE_ID = "kanana-nano-2-1b-embedding"

# NFR-R02 bounds the wait without fixing the value; see config docstring.
DEFAULT_PARSE_TIMEOUT_SECONDS = 120.0

# There is deliberately no `DEFAULT_GENERATION_MODEL`. Choosing a provider and a
# model is an Open Decision owned by an ADR (§42, NFR §15), and this repository
# holds no candidate comparison for either. A default here would make the choice
# by omission, which is the one thing the Open Decision procedure forbids.

# Large enough that a short Korean answer plus its JSON envelope is not truncated
# even when the model reasons before answering — a truncated generation is a
# System Failure, so the ceiling is set to avoid manufacturing one, not to cap
# cost. It is not a measured budget.
DEFAULT_GENERATION_MAX_OUTPUT_TOKENS = 8192

# NFR-R02: a finite ceiling on one generation call. The adapter performs no
# retries, so this is the whole wait.
DEFAULT_GENERATION_TIMEOUT_SECONDS = 60.0
DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS = 60
DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS = 60
DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES = 10 * 1024 * 1024

CONVERSATION_STORES = ("memory", "postgres")
_DATABASE_URL_PREFIX = "postgresql+psycopg://"

# ADR-016 A-6 (operating activation of the PostgreSQL store) is an approval that is
# **not** given by anything in this file. What this file decides is only which
# environments the code can admit, and under which conditions:
#
#   local, test   as before: a developer's or a test's database, which must carry a
#                 matching `dask.environment` marker.
#   production    admitted since M11-5-10, and only together with every condition below.
#                 None of them is a setting; there is no key that skips one.
#                   * `DASK_ENVIRONMENT` set explicitly (`load_settings`);
#                   * the URL reaches the database directly on this host — a loopback
#                     address or a local socket — and names its role
#                     (`_validate_production_database_url`);
#                   * the database declares `dask.environment = 'production'` itself
#                     (`verify_database_environment`);
#                   * the schema is exactly revision 0002 (`verify_schema_revision`);
#                   * the connecting role is the least-privileged runtime role and the
#                     server confirms the target database
#                     (`verify_production_runtime`), checked before the instance lock
#                     is taken and before start-up recovery writes anything.
#                 A `staging` deployment or a mistyped environment is still refused
#                 (allow-list, fail closed).
# Whether the operating database is actually switched to this store remains A-6's
# decision, taken by the operator (`deploy/postgres-activation-readiness.md`): a release
# that carries this code runs on the in-process store unless `DASK_CONVERSATION_STORE`
# is set to `postgres`, and that value is what A-6 authorises.
POSTGRES_NON_OPERATING_ENVIRONMENTS = ("local", "test")
POSTGRES_OPERATING_ENVIRONMENT = "production"
POSTGRES_ENVIRONMENTS = (*POSTGRES_NON_OPERATING_ENVIRONMENTS, POSTGRES_OPERATING_ENVIRONMENT)
_LOOPBACK_HOSTNAMES = frozenset({"localhost"})

# ---- PostgreSQL store bounds (ADR-016 §10). Provisional: nothing here was measured.
#
# What the numbers are tied to, all facts of this repository: one uvicorn worker
# (`--workers 1`, deploy/systemd), whose request threadpool holds at most 40 threads;
# and a store that holds a connection only for one short transaction — the AI call
# runs between transactions, never inside one. Ten connections therefore serve many
# more than ten in-flight requests, and the ceiling stays a small fraction of
# PostgreSQL's default `max_connections` (100), which the host shares with other
# databases. `max_overflow` is 0 so the ceiling is exact rather than bursty.
DEFAULT_DATABASE_POOL_SIZE = 10
DEFAULT_DATABASE_MAX_OVERFLOW = 0
# Waiting for a free connection, then for a lock, then for a statement are each
# bounded so that the worst case of one operation is finite and short of any
# client/proxy timeout (NFR-R02). They keep a stuck session from becoming an
# unbounded queue of stuck requests; they are not tuned latency budgets.
DEFAULT_DATABASE_POOL_TIMEOUT_SECONDS = 5.0
DEFAULT_DATABASE_CONNECT_TIMEOUT_SECONDS = 5
DEFAULT_DATABASE_LOCK_TIMEOUT_MS = 5000
DEFAULT_DATABASE_STATEMENT_TIMEOUT_MS = 10000

_ADMIN_SECRET_LENGTH = 43
_BASE64URL_CHARS = frozenset(string.ascii_letters + string.digits + "-_")


def validate_admin_bearer_secret(value: str | None) -> None:
    """Validate ADR-007's unpadded base64url encoding of exactly 32 bytes."""
    if value is None:
        return
    if len(value) != _ADMIN_SECRET_LENGTH or not set(value) <= _BASE64URL_CHARS:
        raise ValueError(
            "admin_bearer_secret must be 43 unpadded base64url characters"
        )
    try:
        decoded = base64.b64decode(value + "=", altchars=b"-_", validate=True)
    except (binascii.Error, ValueError):
        raise ValueError(
            "admin_bearer_secret must be 43 unpadded base64url characters"
        ) from None
    canonical = base64.urlsafe_b64encode(decoded).decode("ascii").rstrip("=")
    if len(decoded) != 32 or canonical != value:
        raise ValueError(
            "admin_bearer_secret must canonically encode exactly 32 bytes"
        )

_DEVICES = ("cpu", "cuda", "mps")

_ORIGIN_SCHEMES = ("http", "https")
_DEFAULT_PORTS = {"http": 80, "https": 443}
_MAX_PORT = 65535
# The host alphabet this validator supports: lowercase ASCII letters, digits and
# `-` `.` `_`, in labels that are not IDN (see `_IDN_PREFIX`). For such a host the
# browser sends the configured text unchanged. It is a scope, not a hostname
# grammar: no length or hyphen rules, which browsers do not apply either. Anything
# outside it — non-ASCII, `%`, `\` — is where the browser may rewrite the host, so
# it is refused rather than guessed.
_HOST_CHARS = frozenset(string.ascii_lowercase + string.digits + "-._")

# IDN hostnames — Unicode or their punycode `xn--` form — are not supported.
# Browsers process them with UTS #46, which this code base does not implement, so
# whether a configured value matches what the browser sends cannot be decided here.
# Refused at start-up instead of risking a silent mismatch.
_IDN_PREFIX = "xn--"
_IDN_UNSUPPORTED = (
    "is an IDN/punycode hostname, which D-ask CORS configuration does not support"
)


def _ends_in_a_number(labels: list[str]) -> bool:
    """WHATWG's "ends in a number": the browser then parses the host as IPv4."""
    last = labels[-1]
    if last.isdigit():
        return True
    return last.startswith("0x") and all(c in string.hexdigits for c in last[2:])


def _canonical_host(host: str) -> str:
    if host.startswith("["):
        if not host.endswith("]"):
            raise ValueError("has an unterminated IPv6 literal")
        literal = host[1:-1]
        # A zone id is not allowed in a URL.
        if "%" in literal:
            raise ValueError("uses an IPv6 form outside the supported scope")
        try:
            address = ipaddress.IPv6Address(literal)
        except ValueError:
            raise ValueError("has an invalid IPv6 address") from None
        # 1. Address kind, decided on the parsed value, never on its text: an
        # IPv4-mapped address is out of scope however it is spelled
        # (`::ffff:102:304`, `::ffff:1.2.3.4`, `0:0:0:0:0:ffff:…`). Its textual
        # form is exactly what differs — browsers print `::ffff:102:304`, and
        # CPython 3.12 prints hex or dotted depending on the patch release.
        if address.ipv4_mapped is not None:
            raise ValueError("is an IPv4-mapped IPv6 address, outside the supported scope")
        # 2. Canonical text, for every other address: Python and WHATWG both
        # compress the first longest run of two or more zero pieces and print
        # lowercase hex without leading zeros. A dotted input (`::1.2.3.4`) is
        # therefore not canonical and is refused by the caller's comparison.
        return f"[{address.compressed}]"
    if not host:
        raise ValueError("must be scheme://host[:port] with an http or https scheme")
    if not host.isascii():
        raise ValueError(_IDN_UNSUPPORTED)
    lowered = host.lower()
    if not set(lowered) <= _HOST_CHARS:
        raise ValueError("has a host character outside [a-z0-9-._] (e.g. % or \\)")
    labels = lowered.split(".")
    if "" in labels:
        raise ValueError("has an empty host label (leading, trailing or double dot)")
    if any(label.startswith(_IDN_PREFIX) for label in labels):
        raise ValueError(_IDN_UNSUPPORTED)
    if _ends_in_a_number(labels):
        # The browser reads this as IPv4 and accepts shorthand (`127.1`), octal
        # and hex; `ipaddress` accepts only the canonical dotted quad, so any
        # other spelling — including an out-of-range one — is refused.
        try:
            return str(ipaddress.IPv4Address(lowered))
        except ValueError:
            raise ValueError("is not a canonical dotted-quad IPv4 address") from None
    return lowered


def _canonical_port(port: str | None, scheme: str) -> str:
    if port is None:
        return ""
    if not port:
        return ""  # `https://host:` — the browser drops the empty port
    if not (port.isascii() and port.isdigit()):
        raise ValueError("has an invalid port")
    number = int(port)
    if not 1 <= number <= _MAX_PORT:
        raise ValueError("has a port outside 1-65535")
    return "" if number == _DEFAULT_PORTS[scheme] else f":{number}"


def _canonical_origin(origin: str) -> str:
    """The serialized origin a browser sends for `origin`, within the supported scope.

    Starlette compares origins as exact strings, so a configured value that is
    not byte-for-byte what the browser sends is not an error there; it silently
    never matches. The caller therefore compares its input with this result.
    Raises `ValueError` for anything outside the supported scope — rather than
    reimplementing the WHATWG URL parser, a form whose browser serialization is
    not certain here is refused at start-up. A wildcard or `null` would open the
    API to every page (or to sandboxed and `file:` pages) and is never allowed.
    """
    if not origin or origin != origin.strip():
        raise ValueError("must be non-empty without surrounding whitespace")
    if "*" in origin or origin == "null":
        raise ValueError("must name one origin; wildcards and null are not allowed")
    scheme, separator, authority = origin.partition("://")
    scheme = scheme.lower()
    if not separator or scheme not in _ORIGIN_SCHEMES:
        raise ValueError("must be scheme://host[:port] with an http or https scheme")
    if any(c in authority for c in "/?#\\"):
        raise ValueError("must not have a path, query, fragment or trailing slash")
    if "@" in authority:
        raise ValueError("must not carry userinfo")
    if authority.startswith("["):
        close = authority.find("]")
        host, rest = (authority, "") if close == -1 else (
            authority[: close + 1],
            authority[close + 1 :],
        )
    else:
        host, colon, port = authority.partition(":")
        rest = colon + port
    if rest and not rest.startswith(":"):
        raise ValueError("has an invalid port")
    port = rest[1:] if rest else None
    return f"{scheme}://{_canonical_host(host)}{_canonical_port(port, scheme)}"


# The only libpq parameters a production URL may carry. Everything else is refused, because
# each of the others can change where or as whom the connection is made: `service` reads a
# host from a file outside the repository, `options` can `SET ROLE`, `target_session_attrs`
# and `load_balance_hosts` pick among hosts, and so on. Fail closed: a parameter that is not
# listed is refused rather than judged.
_PRODUCTION_URL_PARAMETERS = frozenset({"host", "port", "sslmode", "passfile"})
_SSL_MODES = frozenset({"disable", "allow", "prefer", "require", "verify-ca", "verify-full"})
# A socket in a directory every local user can write to lets any of them stand up a server of
# their own at the path the URL names (PostgreSQL's real socket directory is root/postgres
# owned). These roots are refused outright; what the actual directory's owner and mode are is
# a fact about the host, checked by `scripts/deploy/preflight.py`.
_SHARED_WRITABLE_ROOTS = ("/tmp", "/var/tmp", "/dev/shm")


def database_socket_directory(url: str) -> str | None:
    """The local socket directory a database URL names (`?host=/dir`), else `None`.

    Pure parsing, no file access. Meant for a URL `Settings` already accepted; it does not
    validate. `scripts/deploy/preflight.py` uses it to look at the directory itself.
    """
    try:
        values = parse_qs(urlsplit(url).query).get("host", [])
    except ValueError:
        return None
    return values[0] if len(values) == 1 and values[0].startswith("/") else None


def _validate_production_database_url(url: str) -> None:
    """The URL of the operating database, checked without a connection (ADR-016 §10.10 item 4).

    D-ask's operating PostgreSQL listens on this host only, so a production URL has to
    name this host — a loopback address, `localhost`, or a local socket directory — and
    one role. Anything else (a remote host, a tunnel's far end written as a name, a
    multi-host list, a `host=` override that contradicts the authority, a parameter that
    can redirect the connection) is refused when the settings are built, which is also
    where `ExecStartPre` preflight reads them.

    A socket directory is `?host=/absolute/normalized/dir` with an empty authority. One
    value, no comma (libpq reads `host=/a,10.0.0.5` as two hosts and would try the second),
    no `..`, `//` or trailing slash, no NUL. That the directory exists and holds the
    server's socket is not decided here; the connection itself proves it, and
    `verify_production_runtime` asks the server which port it answers on.

    This is not the target check: a loopback port may still be forwarded elsewhere, and
    libpq honours `PGHOSTADDR`/`PGSERVICE` from the process environment, which no URL rule
    sees. That is what `verify_production_runtime` asks the server about. No message quotes
    the URL, host, port or role.
    """
    try:
        parts = urlsplit(url)
        hostname = parts.hostname
        authority_port = parts.port
    except ValueError:
        raise ValueError("database_url is not a valid URL") from None
    authority = parts.netloc.rpartition("@")[2]
    if "," in authority:
        raise ValueError("production database_url must name exactly one host")
    if not parts.username:
        raise ValueError("production database_url must name the runtime role")
    if not parts.path.strip("/"):
        raise ValueError("production database_url must name the database")
    query = parse_qs(parts.query, keep_blank_values=True)
    if any(name not in _PRODUCTION_URL_PARAMETERS for name in query):
        raise ValueError(
            "production database_url carries a connection parameter that is not allowed "
            f"(allowed: {sorted(_PRODUCTION_URL_PARAMETERS)})"
        )
    if any(len(values) != 1 for values in query.values()):
        raise ValueError("production database_url repeats a connection parameter")
    if "port" in query:
        raw = query["port"][0]
        if authority_port is not None or not (raw.isascii() and raw.isdigit()) or not 1 <= int(raw) <= 65535:
            raise ValueError("production database_url has an invalid or doubled port")
    if "sslmode" in query and query["sslmode"][0] not in _SSL_MODES:
        raise ValueError("production database_url has an unknown sslmode")
    if "passfile" in query and not os.path.isabs(query["passfile"][0]):
        raise ValueError("production database_url passfile must be an absolute path")
    if "host" in query:
        directory = query["host"][0]
        # libpq lets `host=` replace the authority. Only a local socket directory is
        # accepted, and then the authority has to be empty so the two cannot disagree.
        if any(directory == root or directory.startswith(root + "/") for root in _SHARED_WRITABLE_ROOTS):
            raise ValueError(
                "production database_url must not use a socket directory under a shared "
                "writable location (/tmp, /var/tmp, /dev/shm)"
            )
        if (
            hostname is not None
            or "," in directory
            or "\x00" in directory
            or not directory.startswith("/")
            or os.path.normpath(directory) != directory
        ):
            raise ValueError(
                "production database_url may use host= only for one normalized absolute "
                "local socket directory with an empty authority"
            )
        return
    if hostname is None:
        # No host at all would mean libpq's default (the local socket) — also local, but
        # the production URL says where it connects.
        raise ValueError("production database_url must name its host")
    if hostname in _LOOPBACK_HOSTNAMES:
        return
    try:
        loopback = ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        loopback = False
    if not loopback:
        raise ValueError(
            "production database_url must reach PostgreSQL directly on this host "
            "(a loopback address or a local socket)"
        )


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime settings this slice actually needs."""

    app_name: str = "d-ask"
    environment: str = "local"
    log_level: str = "INFO"
    log_format: str = "json"
    retrieval_top_k: int = DEFAULT_RETRIEVAL_TOP_K
    retrieval_mode: str = RetrievalMode.DENSE.value
    retrieval_candidate_depth: int = DEFAULT_RETRIEVAL_CANDIDATE_DEPTH
    conversation_context_max_exchanges: int = DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES
    embedding_candidate_id: str = DEFAULT_EMBEDDING_CANDIDATE_ID
    embedding_device: str = "cpu"
    embedding_cache_dir: str | None = None
    embedding_local_files_only: bool = False
    reranker_cache_dir: str | None = None
    reranker_local_files_only: bool = False
    pdftotext_path: str = "pdftotext"
    hwp_python_path: str | None = None
    parse_timeout_seconds: float = DEFAULT_PARSE_TIMEOUT_SECONDS
    generation_model: str | None = None
    generation_max_output_tokens: int = DEFAULT_GENERATION_MAX_OUTPUT_TOKENS
    generation_timeout_seconds: float = DEFAULT_GENERATION_TIMEOUT_SECONDS
    corpus_manifest_path: str | None = None
    corpus_active_only: bool = False
    corpus_exclusions_required: bool = False
    corpus_serving_policy_sha256: str | None = None
    evidence_screens_enabled: bool = True
    structured_lookup_enabled: bool = False
    structured_lookup_cache_dir: str | None = None
    structured_lookup_school_name: str | None = None
    structured_timetable_enabled: bool = False
    structured_timetable_verification_file: str | None = None
    cors_allow_origins: tuple[str, ...] = ()
    admin_bearer_secret: str | None = field(default=None, repr=False)
    public_rate_limit_requests: int = DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS
    public_rate_limit_window_seconds: int = DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS
    document_upload_max_bytes: int = DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES
    conversation_store: str = "memory"
    database_url: str | None = field(default=None, repr=False)
    database_pool_size: int = DEFAULT_DATABASE_POOL_SIZE
    database_max_overflow: int = DEFAULT_DATABASE_MAX_OVERFLOW
    database_pool_timeout_seconds: float = DEFAULT_DATABASE_POOL_TIMEOUT_SECONDS
    database_connect_timeout_seconds: int = DEFAULT_DATABASE_CONNECT_TIMEOUT_SECONDS
    database_lock_timeout_ms: int = DEFAULT_DATABASE_LOCK_TIMEOUT_MS
    database_statement_timeout_ms: int = DEFAULT_DATABASE_STATEMENT_TIMEOUT_MS
    sentry_dsn: str | None = field(default=None, repr=False)
    latency_log_enabled: bool = False
    usage_log_enabled: bool = False
    usage_ledger_enabled: bool = False
    budget_guard_mode: str = "OFF"
    budget_monthly_krw: Decimal | None = None
    budget_usable_ratio: Decimal = DEFAULT_BUDGET_USABLE_RATIO
    budget_krw_per_usd_ceiling: Decimal | None = None
    budget_unknown_call_penalty_usd: Decimal | None = None
    budget_service_tier_policy: str | None = None
    budget_tier_attestation_by: str | None = None
    budget_tier_attestation_checked_at: datetime | None = None
    budget_tier_attestation_evidence_urls: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.app_name.strip() or not self.environment.strip():
            raise ValueError("app_name and environment must be non-empty")
        object.__setattr__(self, "environment", self.environment.strip().lower())
        if self.log_level not in _LOG_LEVELS:
            raise ValueError(f"log_level must be one of {_LOG_LEVELS}")
        if self.log_format not in _LOG_FORMATS:
            raise ValueError(f"log_format must be one of {_LOG_FORMATS}")
        if self.retrieval_top_k < 1:
            raise ValueError("retrieval_top_k must be positive")
        if self.retrieval_mode not in tuple(RetrievalMode):
            raise ValueError(f"retrieval_mode must be one of {[m.value for m in RetrievalMode]}")
        # `candidate_depth >= top_k` is checked where a hybrid mode is assembled
        # (`RetrievalService`), not here: DENSE never reads this value, and a
        # DENSE deployment with a large top_k must not fail on it.
        if self.retrieval_candidate_depth < 1:
            raise ValueError("retrieval_candidate_depth must be positive")
        # Zero would switch F-003 off by configuration, which §42.2 does not offer.
        if self.conversation_context_max_exchanges < 1:
            raise ValueError("conversation_context_max_exchanges must be positive")
        if not self.embedding_candidate_id.strip():
            raise ValueError("embedding_candidate_id must be non-empty")
        if self.embedding_device not in _DEVICES:
            raise ValueError(f"embedding_device must be one of {_DEVICES}")
        if not self.pdftotext_path.strip():
            raise ValueError("pdftotext_path must be non-empty")
        # Finite: NFR-R02 requires a bounded wait, and NaN/infinity would pass
        # a bare `<= 0` check only to crash inside `subprocess.run`.
        if not math.isfinite(self.parse_timeout_seconds) or self.parse_timeout_seconds <= 0:
            raise ValueError("parse_timeout_seconds must be a finite positive number")
        # `None` means undecided, which is the default state. An explicitly
        # blank value is a misconfiguration, not a decision.
        if self.generation_model is not None and not self.generation_model.strip():
            raise ValueError("generation_model must be null or non-empty")
        if self.generation_max_output_tokens < 1:
            raise ValueError("generation_max_output_tokens must be positive")
        if (
            not math.isfinite(self.generation_timeout_seconds)
            or self.generation_timeout_seconds <= 0
        ):
            raise ValueError("generation_timeout_seconds must be a finite positive number")
        if self.corpus_manifest_path is not None and not self.corpus_manifest_path.strip():
            raise ValueError("corpus_manifest_path must be null or non-empty")
        # ADR-011 `S0`: one implementation, shared with the corpus loader's resolver.
        policy_faults = settings_violations(
            self.corpus_exclusions_required,
            self.corpus_serving_policy_sha256,
            manifest_configured=self.corpus_manifest_path is not None,
        )
        if policy_faults:
            raise ValueError(
                "invalid serving-policy settings: "
                + "; ".join(str(fault) for fault in policy_faults)
            )
        self._validate_structured_lookup()
        self._validate_conversation_store()
        if self.usage_ledger_enabled and self.conversation_store != "postgres":
            raise ValueError(
                "usage_ledger_enabled needs conversation_store=postgres: the ledger lives "
                "in the same database and never falls back to memory or to logs"
            )
        self._validate_budget_guard()
        validate_admin_bearer_secret(self.admin_bearer_secret)
        if self.public_rate_limit_requests < 1:
            raise ValueError("public_rate_limit_requests must be positive")
        if self.public_rate_limit_window_seconds < 1:
            raise ValueError("public_rate_limit_window_seconds must be positive")
        if self.document_upload_max_bytes < 1:
            raise ValueError("document_upload_max_bytes must be positive")
        canonical: list[str] = []
        for origin in self.cors_allow_origins:
            try:
                serialized = _canonical_origin(origin)
            except ValueError as exc:
                raise ValueError(f"cors_allow_origins entry {origin!r} {exc}") from None
            # Only the exact serialized form is stored: anything else would start
            # "healthy" and never match (e.g. `:05173`, `:443`, uppercase).
            if serialized != origin:
                raise ValueError(
                    f"cors_allow_origins entry {origin!r} is not the origin a browser "
                    f"sends; configure {serialized!r}"
                )
            canonical.append(serialized)
        # Compared on the browser form, so two spellings of one origin are a
        # duplicate even if a future rule starts accepting a non-canonical input.
        if len(set(canonical)) != len(canonical):
            raise ValueError("cors_allow_origins must not repeat an origin")
        if self.environment == "production":
            if self.admin_bearer_secret is None:
                raise ValueError("admin_bearer_secret is required in production")
            if not self.cors_allow_origins:
                raise ValueError("cors_allow_origins is required in production")
            if self.public_rate_limit_requests != DEFAULT_PUBLIC_RATE_LIMIT_REQUESTS:
                raise ValueError("production public_rate_limit_requests must be 60")
            if (
                self.public_rate_limit_window_seconds
                != DEFAULT_PUBLIC_RATE_LIMIT_WINDOW_SECONDS
            ):
                raise ValueError("production public_rate_limit_window_seconds must be 60")
            if self.document_upload_max_bytes != DEFAULT_DOCUMENT_UPLOAD_MAX_BYTES:
                raise ValueError("production document_upload_max_bytes must be 10485760")


    def _validate_budget_guard(self) -> None:
        """ADR-023 / M11-4 S9. Each message names the variable and what it lacks, never a value.

        With the guard OFF nothing is required and nothing is read. With SHADOW or ENFORCE every value the
        guard cannot be safe without must be stated: there is no default for a number the owner has not
        confirmed, and no fallback for a database, a ledger or a service-tier declaration that is missing.
        """
        if self.budget_guard_mode not in BUDGET_GUARD_MODES:
            raise ValueError(f"budget_guard_mode must be one of {BUDGET_GUARD_MODES}")
        for name in (
            "budget_monthly_krw",
            "budget_usable_ratio",
            "budget_krw_per_usd_ceiling",
            "budget_unknown_call_penalty_usd",
        ):
            value = getattr(self, name)
            if value is not None and (
                not isinstance(value, Decimal)
                or not value.is_finite()
                # A budget, a rate, a penalty: below a trillion, at the scale the database stores (10 places).
                # Beyond that is a typo (or an attack on the arithmetic), and it is refused here, not at the
                # first reservation.
                or value.adjusted() >= 12  # (no arithmetic: `abs` itself overflows on 1e999999999999)
                or -value.as_tuple().exponent > 10
            ):
                raise ValueError(f"{name} must be a finite decimal number below 1e12 with at most 10 decimal places")
        for name in ("budget_service_tier_policy", "budget_tier_attestation_by"):
            value = getattr(self, name)
            if value is not None and not value.strip():
                raise ValueError(f"{name} must be null or non-empty")
        if self.budget_guard_mode == "OFF":
            return
        mode = self.budget_guard_mode
        missing = [
            f"{variable} ({reason})"
            for variable, reason, absent in (
                (
                    "DASK_GENERATION_MODEL",
                    "the model the reservation is priced by; no default",
                    self.generation_model is None,
                ),
                (
                    "DASK_USAGE_LEDGER_ENABLED=true",
                    "a reservation is settled by the ledger row of the same call",
                    not self.usage_ledger_enabled,
                ),
                (
                    "DASK_CONVERSATION_STORE=postgres",
                    "the guard lives in the same database and never falls back",
                    self.conversation_store != "postgres" or self.database_url is None,
                ),
                (
                    "DASK_BUDGET_KRW_PER_USD_CEILING",
                    "no default: an exchange rate nobody confirmed",
                    self.budget_krw_per_usd_ceiling is None,
                ),
                (
                    "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD",
                    "no default: what an unpriced call is charged",
                    self.budget_unknown_call_penalty_usd is None,
                ),
                (
                    "DASK_BUDGET_SERVICE_TIER_POLICY",
                    "the adapter's way to the standard tier must be declared",
                    self.budget_service_tier_policy is None,
                ),
                (
                    "DASK_BUDGET_MONTHLY_KRW",
                    "production states its budget",
                    self.environment == "production" and self.budget_monthly_krw is None,
                ),
            )
            if absent
        ]
        if missing:
            raise ValueError(
                f"budget_guard_mode {mode} is not configured completely; missing: " + "; ".join(missing)
            )
        if self.budget_service_tier_policy not in BUDGET_TIER_POLICIES:
            raise ValueError(f"budget_service_tier_policy must be one of {BUDGET_TIER_POLICIES}")
        attestation = (
            self.budget_tier_attestation_by,
            self.budget_tier_attestation_checked_at,
            self.budget_tier_attestation_evidence_urls,
        )
        if self.budget_service_tier_policy == "PROJECT_ATTESTED_DEFAULT":
            if (
                self.budget_tier_attestation_by is None
                or self.budget_tier_attestation_checked_at is None
                or not self.budget_tier_attestation_evidence_urls
            ):
                raise ValueError(
                    "PROJECT_ATTESTED_DEFAULT needs budget_tier_attestation_by, "
                    "budget_tier_attestation_checked_at and budget_tier_attestation_evidence_urls: "
                    "an attestation is a person's dated statement with evidence, not a switch"
                )
            checked = self.budget_tier_attestation_checked_at
            if not isinstance(checked, datetime) or checked.utcoffset() is None:
                raise ValueError("budget_tier_attestation_checked_at must carry a UTC offset")
            if not all(
                isinstance(url, str) and url.startswith("https://") and len(url) > 8 and not any(c.isspace() for c in url)
                for url in self.budget_tier_attestation_evidence_urls
            ):
                raise ValueError("budget_tier_attestation_evidence_urls must all be https:// URLs")
        elif any(item not in (None, ()) for item in attestation):
            raise ValueError("budget_tier_attestation_* belong to PROJECT_ATTESTED_DEFAULT only")
        try:
            self.budget_config()  # the numbers are the policy's to judge (finite, positive, in range)
        except (ValueError, TypeError) as exc:
            raise ValueError(f"invalid budget guard settings: {exc}") from None

    def budget_config(self) -> BudgetConfig:
        """The policy's numbers, from the settings. Refused while the guard is OFF (there is nothing to configure)."""
        if self.budget_guard_mode == "OFF":
            raise ValueError("budget_guard_mode is OFF: there is no budget configuration")
        if self.budget_krw_per_usd_ceiling is None or self.budget_unknown_call_penalty_usd is None:
            raise ValueError("budget_krw_per_usd_ceiling and budget_unknown_call_penalty_usd are not set")
        return BudgetConfig(
            krw_per_usd_ceiling=self.budget_krw_per_usd_ceiling,
            max_output_tokens=self.generation_max_output_tokens,  # what the adapter is capped at: the reservation assumes all of it
            unknown_call_penalty_usd=self.budget_unknown_call_penalty_usd,
            monthly_budget_krw=DEFAULT_BUDGET_MONTHLY_KRW if self.budget_monthly_krw is None else self.budget_monthly_krw,
            usable_ratio=self.budget_usable_ratio,
        )

    def _validate_structured_lookup(self) -> None:
        for name in ("structured_lookup_cache_dir", "structured_lookup_school_name"):
            value = getattr(self, name)
            if value is not None and not value.strip():
                raise ValueError(f"{name} must be null or non-empty")
        verification = self.structured_timetable_verification_file
        if verification is not None and not verification.strip():
            raise ValueError("structured_timetable_verification_file must be null or non-empty")
        if self.structured_timetable_enabled:
            # A flag alone must never publish a timetable nobody compared with the official one.
            if not self.structured_lookup_enabled:
                raise ValueError("structured_timetable_enabled requires structured_lookup_enabled")
            if verification is None:
                raise ValueError(
                    "structured_timetable_enabled requires structured_timetable_verification_file "
                    "(the record of the comparison with the official timetable; a flag alone does not enable it)"
                )
            if not os.path.isabs(verification):
                raise ValueError("structured_timetable_verification_file must be an absolute path")
        if not self.structured_lookup_enabled:
            return
        if self.structured_lookup_cache_dir is None or self.structured_lookup_school_name is None:
            raise ValueError(
                "structured_lookup_enabled requires structured_lookup_cache_dir and "
                "structured_lookup_school_name (no defaults: a deployment states them)"
            )
        if not os.path.isabs(self.structured_lookup_cache_dir):
            raise ValueError("structured_lookup_cache_dir must be an absolute path")
        school = self.structured_lookup_school_name
        if school != school.strip() or len(school) > 200 or "\x00" in school:
            raise ValueError(
                "structured_lookup_school_name must be at most 200 characters without "
                "surrounding whitespace"
            )

    def _validate_conversation_store(self) -> None:
        """ADR-016 / M8-5. No message here quotes `database_url` (it can hold a password)."""
        if self.conversation_store not in CONVERSATION_STORES:
            raise ValueError(f"conversation_store must be one of {CONVERSATION_STORES}")
        if self.database_url is not None and not self.database_url.strip():
            raise ValueError("database_url must be null or non-empty")
        if self.database_pool_size < 1:
            raise ValueError("database_pool_size must be positive")
        if self.database_max_overflow < 0:
            raise ValueError("database_max_overflow must not be negative")
        if (
            not math.isfinite(self.database_pool_timeout_seconds)
            or self.database_pool_timeout_seconds <= 0
        ):
            raise ValueError("database_pool_timeout_seconds must be a finite positive number")
        # PostgreSQL reads 0 as "wait forever" for the two timeouts below, and libpq
        # reads it as "no connect timeout"; none of them may be unbounded.
        if self.database_connect_timeout_seconds < 1:
            raise ValueError("database_connect_timeout_seconds must be at least 1")
        if self.database_lock_timeout_ms < 1:
            raise ValueError("database_lock_timeout_ms must be positive")
        if self.database_statement_timeout_ms < 1:
            raise ValueError("database_statement_timeout_ms must be positive")
        if self.conversation_store != "postgres":
            # A URL alongside the in-process store is allowed and ignored: the same
            # environment file feeds Alembic. It selects nothing.
            return
        if self.database_url is None:
            raise ValueError(
                "conversation_store is postgres but database_url is not set; "
                "the store never falls back to memory"
            )
        # Exactly the driver the adapter and the migrations use. A bare
        # `postgresql://` would resolve to a different driver (psycopg2) that is not
        # installed, and `sqlite://` is not a store this ADR accepted.
        if not self.database_url.startswith(_DATABASE_URL_PREFIX):
            raise ValueError(f"database_url must use the {_DATABASE_URL_PREFIX}… form")
        if self.environment not in POSTGRES_ENVIRONMENTS:
            raise ValueError(
                f"conversation_store postgres is refused in environment {self.environment!r}: "
                "only an explicitly allow-listed environment may use the PostgreSQL store "
                f"(ADR-016 §10.3); allowed environments: {POSTGRES_ENVIRONMENTS}"
            )
        if self.environment == POSTGRES_OPERATING_ENVIRONMENT:
            _validate_production_database_url(self.database_url)


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Build `Settings` from `DASK_*` environment variables.

    An unset variable falls back to the dataclass default; an invalid value is
    rejected here rather than at first use, so a misconfigured process fails at
    startup instead of mid-request.
    """
    source = os.environ if environ is None else environ
    defaults = Settings()

    def value(name: str, fallback: str) -> str:
        return source.get(ENV_PREFIX + name.upper(), fallback)

    def integer(name: str, fallback: int) -> int:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        try:
            return int(raw)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be an integer") from exc

    def number(name: str, fallback: float) -> float:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        try:
            return float(raw)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be a number") from exc

    def flag(name: str, fallback: bool) -> bool:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        normalized = raw.strip().lower()
        if normalized not in ("true", "false", "1", "0"):
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be true or false")
        return normalized in ("true", "1")

    def optional(name: str, fallback: str | None) -> str | None:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        # An explicitly empty variable means "unset", so a deployment can clear
        # an inherited value without the process falling back to a default.
        return raw or None

    def decimal(name: str, fallback: Decimal | None) -> Decimal | None:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        if not raw.strip():
            return None  # explicitly empty clears, like `optional`
        try:
            parsed = Decimal(raw.strip())
        except InvalidOperation:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be a decimal number") from None
        if not parsed.is_finite():
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be a finite decimal number")
        return parsed

    def instant(name: str, fallback: datetime | None) -> datetime | None:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        if not raw.strip():
            return None
        try:
            parsed = datetime.fromisoformat(raw.strip())
        except ValueError:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be an ISO 8601 time with a UTC offset") from None
        if parsed.utcoffset() is None:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must carry a UTC offset")
        return parsed

    def origins(name: str, fallback: tuple[str, ...]) -> tuple[str, ...]:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        # Blank clears, like `optional`. Otherwise every comma-separated item is
        # kept, empty ones included, so `a,,b` or a trailing comma is refused by
        # validation rather than quietly dropped.
        if not raw.strip():
            return ()
        return tuple(item.strip() for item in raw.split(","))

    # A blank DASK_HWP_PYTHON_PATH is "unset" (the parser then runs in the
    # application venv, ADR-006), exactly as scripts/deploy/preflight.py reads it.
    hwp_python_path = (optional("hwp_python_path", defaults.hwp_python_path) or "").strip() or None

    conversation_store = value("conversation_store", defaults.conversation_store).lower()
    # `environment` defaults to "local", which is also what a production host that lost
    # the variable would run as. For the durable store that default is not acceptable:
    # the allow-list below would then pass on an omission. Say it explicitly or stop.
    # (Direct `Settings(...)` construction is code, where `environment=` is typed.)
    if conversation_store == "postgres" and not source.get(ENV_PREFIX + "ENVIRONMENT", "").strip():
        raise ValueError(
            f"{ENV_PREFIX}ENVIRONMENT must be set explicitly (not defaulted) when "
            f"{ENV_PREFIX}CONVERSATION_STORE is postgres"
        )

    return Settings(
        app_name=value("app_name", defaults.app_name),
        environment=value("environment", defaults.environment),
        log_level=value("log_level", defaults.log_level).upper(),
        log_format=value("log_format", defaults.log_format).lower(),
        retrieval_top_k=integer("retrieval_top_k", defaults.retrieval_top_k),
        retrieval_mode=value("retrieval_mode", defaults.retrieval_mode).upper(),
        retrieval_candidate_depth=integer(
            "retrieval_candidate_depth", defaults.retrieval_candidate_depth
        ),
        conversation_context_max_exchanges=integer(
            "conversation_context_max_exchanges",
            defaults.conversation_context_max_exchanges,
        ),
        embedding_candidate_id=value(
            "embedding_candidate_id", defaults.embedding_candidate_id
        ),
        embedding_device=value("embedding_device", defaults.embedding_device).lower(),
        embedding_cache_dir=optional("embedding_cache_dir", defaults.embedding_cache_dir),
        embedding_local_files_only=flag(
            "embedding_local_files_only", defaults.embedding_local_files_only
        ),
        reranker_cache_dir=optional("reranker_cache_dir", defaults.reranker_cache_dir),
        reranker_local_files_only=flag(
            "reranker_local_files_only", defaults.reranker_local_files_only
        ),
        pdftotext_path=value("pdftotext_path", defaults.pdftotext_path),
        hwp_python_path=hwp_python_path,
        parse_timeout_seconds=number(
            "parse_timeout_seconds", defaults.parse_timeout_seconds
        ),
        generation_model=optional("generation_model", defaults.generation_model),
        generation_max_output_tokens=integer(
            "generation_max_output_tokens", defaults.generation_max_output_tokens
        ),
        generation_timeout_seconds=number(
            "generation_timeout_seconds", defaults.generation_timeout_seconds
        ),
        corpus_manifest_path=optional(
            "corpus_manifest_path", defaults.corpus_manifest_path
        ),
        corpus_active_only=flag("corpus_active_only", defaults.corpus_active_only),
        corpus_exclusions_required=flag(
            "corpus_exclusions_required", defaults.corpus_exclusions_required
        ),
        # Like `corpus_manifest_path`, an explicitly empty variable clears the pin.
        corpus_serving_policy_sha256=optional(
            "corpus_serving_policy_sha256", defaults.corpus_serving_policy_sha256
        ),
        evidence_screens_enabled=flag(
            "evidence_screens_enabled", defaults.evidence_screens_enabled
        ),
        structured_lookup_enabled=flag(
            "structured_lookup_enabled", defaults.structured_lookup_enabled
        ),
        structured_lookup_cache_dir=optional(
            "structured_lookup_cache_dir", defaults.structured_lookup_cache_dir
        ),
        structured_lookup_school_name=optional(
            "structured_lookup_school_name", defaults.structured_lookup_school_name
        ),
        structured_timetable_enabled=flag(
            "structured_timetable_enabled", defaults.structured_timetable_enabled
        ),
        structured_timetable_verification_file=optional(
            "structured_timetable_verification_file", defaults.structured_timetable_verification_file
        ),
        cors_allow_origins=origins("cors_allow_origins", defaults.cors_allow_origins),
        admin_bearer_secret=optional(
            "admin_bearer_secret", defaults.admin_bearer_secret
        ),
        public_rate_limit_requests=integer(
            "public_rate_limit_requests", defaults.public_rate_limit_requests
        ),
        public_rate_limit_window_seconds=integer(
            "public_rate_limit_window_seconds",
            defaults.public_rate_limit_window_seconds,
        ),
        document_upload_max_bytes=integer(
            "document_upload_max_bytes", defaults.document_upload_max_bytes
        ),
        conversation_store=conversation_store,
        database_url=optional("database_url", defaults.database_url),
        database_pool_size=integer("database_pool_size", defaults.database_pool_size),
        database_max_overflow=integer(
            "database_max_overflow", defaults.database_max_overflow
        ),
        database_pool_timeout_seconds=number(
            "database_pool_timeout_seconds", defaults.database_pool_timeout_seconds
        ),
        database_connect_timeout_seconds=integer(
            "database_connect_timeout_seconds", defaults.database_connect_timeout_seconds
        ),
        database_lock_timeout_ms=integer(
            "database_lock_timeout_ms", defaults.database_lock_timeout_ms
        ),
        database_statement_timeout_ms=integer(
            "database_statement_timeout_ms", defaults.database_statement_timeout_ms
        ),
        sentry_dsn=optional("sentry_dsn", defaults.sentry_dsn),
        latency_log_enabled=flag(
            "latency_log_enabled", defaults.latency_log_enabled
        ),
        usage_log_enabled=flag("usage_log_enabled", defaults.usage_log_enabled),
        usage_ledger_enabled=flag("usage_ledger_enabled", defaults.usage_ledger_enabled),
        budget_guard_mode=value("budget_guard_mode", defaults.budget_guard_mode).strip().upper(),
        budget_monthly_krw=decimal("budget_monthly_krw", defaults.budget_monthly_krw),
        budget_usable_ratio=decimal("budget_usable_ratio", defaults.budget_usable_ratio)
        or defaults.budget_usable_ratio,
        budget_krw_per_usd_ceiling=decimal(
            "budget_krw_per_usd_ceiling", defaults.budget_krw_per_usd_ceiling
        ),
        budget_unknown_call_penalty_usd=decimal(
            "budget_unknown_call_penalty_usd", defaults.budget_unknown_call_penalty_usd
        ),
        budget_service_tier_policy=(
            lambda raw: None if raw is None else raw.strip().upper()
        )(optional("budget_service_tier_policy", defaults.budget_service_tier_policy)),
        budget_tier_attestation_by=optional(
            "budget_tier_attestation_by", defaults.budget_tier_attestation_by
        ),
        budget_tier_attestation_checked_at=instant(
            "budget_tier_attestation_checked_at", defaults.budget_tier_attestation_checked_at
        ),
        budget_tier_attestation_evidence_urls=origins(
            "budget_tier_attestation_evidence_urls", defaults.budget_tier_attestation_evidence_urls
        ),
    )
