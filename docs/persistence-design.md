# D-ask v2 Persistence Design

## 1. Status and scope

This document records the persistence design baseline approved through M5-2.1–M5-2.3. It answers what must be durable, how source revisions and derived indexes differ, and which existing invariants a persistence adapter must preserve.

The following decisions remain separate:

- The relational database product is an Open Decision owned by [`System-Architecture.md` §42](product/System-Architecture.md).
- The search-store product is an Open Decision owned by [`ADR-003`](adr/ADR-003-search-store.md), whose status remains `Proposed`.
- PostgreSQL + pgvector is the current recommended combined candidate. It is neither adopted nor accepted.

Sections marked **Approved** are the persistence baseline. **Proposed** means a candidate implementation or recovery mechanism that still needs owner approval or PoC evidence. **Conditional** applies only when the named runtime mode or capability is enabled. **Future consideration** is outside the MVP schema.

This document contains no executable SQL and does not select a database product on behalf of either canonical owner.

## 2. Canonical owners and references

This document owns only persistence projection: aggregate boundaries, durable relationships, lifecycle visibility, transaction responsibilities, and raw-file coordination. It consumes, but does not redefine:

- Module ownership, Conversation/Turn semantics, ports, and architecture invariants: [`System-Architecture.md`](product/System-Architecture.md)
- External conversation, retry, message, citation, and synchronous Document API behavior: [`api-specification.md`](product/api-specification.md)
- Corpus membership and corpus metadata semantics: [`corpus-manifest-spec.md`](evaluation/corpus-manifest-spec.md)
- Embedding selection and frozen representation: [`ADR-001`](adr/ADR-001-embedding-model.md)
- Parser and chunking selection: [`ADR-002`](adr/ADR-002-parser-chunking.md)
- Search-store decision: [`ADR-003`](adr/ADR-003-search-store.md)
- Production retrieval default and Phase 2 pipeline decision: [`ADR-004`](adr/ADR-004-production-retrieval-pipeline.md)
- Provisional in-process implementation: [`m2-service-baseline.md`](m2-service-baseline.md)

The retrieval benchmark plan and Run Manifest specification are referenced only for PoC reproducibility and control provenance. Their metrics, baseline roles, and run-record formats are not repeated here:

- [`retrieval-benchmark-plan.md`](evaluation/retrieval-benchmark-plan.md)
- [`run-manifest-spec.md`](evaluation/run-manifest-spec.md)

When an owner changes, this document consumes the updated contract rather than preserving a competing definition.

## 3. Verified current baseline

The current service keeps operational state in process memory:

```text
Conversation / Message / Turn  -> InMemoryConversationRepository
Document metadata              -> InMemoryDocumentRegistry
Dense chunks and vectors       -> InMemoryExactSearchIndex
Sparse postings                -> InMemoryBm25Index
```

Restarting loses conversations, uploaded-document metadata, chunks, embeddings, and both indexes. Corpus-package sources can be read and rebuilt, but an uploaded source cannot because its raw bytes are not retained.

The current implementation also provides these persistence-relevant guarantees:

- turn transitions and message publication follow the atomicity defined by the Conversation owner;
- document metadata, dense chunks, and—when present—BM25 state are published together inside one in-process generation;
- the upload path atomically reserves a content hash, so concurrent identical uploads cannot both start indexing; and
- a successful synchronous Document API response means indexing/publication has completed under the existing API contract.

An external store must preserve the observable guarantees, not copy the in-memory mechanism literally.

## 4. Approved persistence decisions

### D1. Raw source storage — Approved

The single-server MVP stores raw PDF/HWP/HWPX/HTML sources in a managed filesystem. The relational database (candidate: PostgreSQL) stores an opaque relative storage key, SHA-256, byte size, and required source metadata. It does not store raw bytes or absolute host paths.

This choice requires reconciliation and a coordinated database/filesystem backup procedure because file publication and relational commit are not one atomic operation.

### D2. Conversation persistence — Approved

`Conversation` remains the aggregate root. `Message` and `Turn` are normalized durable rows. Assistant result type belongs to the assistant Message because it has no independent lifecycle. `CitationSnapshot` is an immutable historical value owned by that Message.

This decision does not add lease, expiry, or stale-reclaim behavior. Turn semantics remain those of System Architecture §33 and the API specification.

### D3. Source revisions — Approved

A stable logical `Document` and an immutable `DocumentRevision` are distinct. A new source revision does not overwrite the previous raw identity. Runtime activation is represented by the selected build, not by altering canonical corpus metadata.

The MVP schema does not project canonical `supersedes`. Its meaning and validation remain exclusively with the corpus owner. The only runtime consumer is the in-process start-up active selection of [`ADR-009`](adr/ADR-009-production-corpus-selection.md) (`DASK_CORPUS_ACTIVE_ONLY`, default off), which reads the manifest records and persists nothing. If a durable store is adopted, that selection is expressed as the membership of the selected build, as above, not as a projected `supersedes` column.

### D4. Chunk and embedding versions — Approved baseline

A `Chunk` belongs to one `IndexBuild`. A `ChunkEmbedding` records the result of encoding that Chunk under one `EmbeddingConfiguration`. A different chunking configuration creates a new build and chunk set instead of updating old chunks.

Whether `ChunkEmbedding` remains a separate physical table is a future schema review item; the logical separation and representation provenance must remain.

### D5. Indexing lifecycle — Approved

An `IndexBuild` has the minimum lifecycle:

```text
PENDING -> PROCESSING -> READY
                      -> FAILED
```

Parsing, chunking, and embedding occur outside a long database transaction. Validated prepared results are made visible in a short publish transaction. A failed new build does not displace the existing active build.

### D6. Sparse retrieval persistence — Approved

BM25 postings/statistics are not persisted in the MVP. If BM25 is used, it is rebuilt from persisted active chunks. PostgreSQL full-text search does not replace the current BM25 algorithm.

ADR-004 selects DENSE as the production default. Therefore BM25 startup and cross-leg publication behavior are conditional on HYBRID or HYBRID_RERANK being enabled; they are not requirements of the default DENSE path.

## 5. Logical model — Approved baseline

```mermaid
erDiagram
    CONVERSATION ||--o{ MESSAGE : contains
    CONVERSATION ||--o{ TURN : contains
    MESSAGE ||--o{ CITATION_SNAPSHOT : presents
    MESSAGE o|--o| MESSAGE : replies_to
    TURN ||--|| MESSAGE : binds_user_message

    DOCUMENT ||--o{ DOCUMENT_REVISION : has
    DOCUMENT o|--o| INDEX_BUILD : active_build
    DOCUMENT_REVISION ||--o{ INDEX_BUILD : indexed_by

    CHUNKING_CONFIGURATION ||--o{ INDEX_BUILD : configures
    EMBEDDING_CONFIGURATION ||--o{ INDEX_BUILD : configures
    INDEX_BUILD ||--o{ CHUNK : produces
    CHUNK ||--o{ CHUNK_EMBEDDING : encoded_as
    EMBEDDING_CONFIGURATION ||--o{ CHUNK_EMBEDDING : defines_space
```

### 5.1 Conversation aggregate

`Conversation`

- Identity: conversation ID.
- Durable values: opaque `owner_id`, creation instant.
- Owns Messages and Turns; aggregate deletion removes them.
- Title remains derived from the first USER message.

`Message`

- Identity: message ID.
- Durable values: conversation, role, content, creation instant, store-order sequence, optional reply target, optional assistant result type.
- Immutable after insert.

`Turn`

- Identity: client turn ID within one conversation.
- Durable values are those required by the current canonical Turn model: bound USER message, status, and current claim ownership.
- Changes only through the existing begin, complete, and fail operations.

`CitationSnapshot`

- Identity: assistant Message plus presentation order.
- Durable values match `ResultSource` exactly: `title`, `source_name`, `source_type`, `source_uri`, `page`, and `evidence_text`.
- Immutable and owned only by the Conversation aggregate.
- It has no Document/Chunk identifier or lifecycle dependency, so source cleanup cannot alter what the user previously saw.

### 5.2 Knowledge and derived search data

`Document`

- Identity: stable runtime logical-document ID.
- Durable values: creation instant and one nullable active-build pointer.
- The active revision is derived from that build; a second revision pointer and an `is_active` flag are omitted.

`DocumentRevision`

- Identity: immutable internal revision ID.
- Parent: one Document.
- Durable values: externally meaningful source-document ID, title, opaque raw storage key, hash/size, required source metadata, permitted runtime metadata projections, provenance, and creation instant.
- Raw identity and parentage are immutable.
- Corpus metadata is copied only when supplied by its canonical input; missing values or relationships are not inferred.

`IndexBuild`

- Identity: build ID; parent: one DocumentRevision.
- Durable values: lifecycle state, one chunking configuration, one embedding configuration, lifecycle instants, and sanitized failure information.
- READY is necessary but not sufficient for serving; the Document must select the build.

`Chunk`

- Identity: build plus deterministic chunk identifier.
- Durable values: content and the location fields required to restore the current source traceability model.
- Immutable. Chunking behavior and identity remain owned by ADR-002 and its recorded run configuration.

`ChunkEmbedding`

- Identity: Chunk plus EmbeddingConfiguration.
- Durable values: vector and creation instant.
- Immutable. An activatable build requires a compatible embedding for every Chunk.

`ChunkingConfiguration` and `EmbeddingConfiguration`

- Immutable configuration identities with unique canonical fingerprints.
- Preserve complete frozen configuration provenance plus the small fields needed for validation, such as embedding model revision and dimension.
- They consume ADR/run configuration; they do not become competing owners.

## 6. Relational invariants — Approved requirements

The schema and adapter must preserve the current domain contract. The following split prevents cross-row rules from being misrepresented as simple checks.

| Invariant | Declarative relational constraint | Transaction/application responsibility |
|---|---|---|
| Message order | Sequence unique within Conversation | Assign store order atomically and restore the canonical ordering invariant |
| USER/ASSISTANT shape | Role-dependent nullability of reply/result fields | Validate the domain value |
| One assistant reply | Reply target unique | Verify target is an earlier USER Message in the same Conversation |
| Turn identity | Turn ID unique within Conversation | Preserve canonical duplicate/retry outcomes |
| USER Message ↔ Turn | USER message reference unique | Verify referenced role and apply the canonical transition |
| Claim ownership | Status/claim field coherence where row-local | Conditional writes must reject stale/non-owner completion and failure |
| Assistant completion | Foreign keys for inserted children | Assistant Message, result snapshot, citations, and COMPLETED transition commit together |
| Citation cardinality | Child uniqueness/order | Enforce current AssistantResult cardinality in the completion transaction |
| Raw identity | Key/hash/size shape | Verify filesystem bytes before READY |
| One active build | One pointer on Document | Candidate build must be READY and belong to that Document |
| Incomplete build hidden | Lifecycle and pointer relationships | Every read filters to the selected READY build |
| Chunk ownership | Non-null build reference; build-local identity unique | Validate traceability before publication |
| Embedding uniqueness | Chunk/configuration pair unique | Validate dimension and configuration compatibility |
| Historical citation | No source lifecycle dependency | Persist the exact ResultSource values |

For the PostgreSQL relational candidate, row locks, conditional updates, uniqueness, foreign keys, and row checks are candidate implementation tools. They are not a cross-product requirement imposed on the still-open RDB choice.

## 7. Conversation transaction projection

### Approved requirement

A relational `ConversationRepositoryPort` adapter must implement the atomic behavior and observable outcomes already owned by System Architecture §33 and the API specification:

- creating a new turn publishes its USER Message and Turn together;
- completing publishes the ASSISTANT Message, AssistantResult snapshot, CitationSnapshots, and COMPLETED transition together;
- failing changes only the claim owned by the caller;
- duplicate/retry/concurrent calls preserve the existing outcomes; and
- deletion is ordered against turn writes and never permits resurrection.

For the PostgreSQL candidate, locking the aggregate/Turn rows plus declarative uniqueness is the proposed way to serialize these operations. This document does not redefine their state machine.

### Crash recovery — Approved (ADR-017, 2026-10-14): single instance + start-up recovery + operator tool

A durable store retains PROCESSING after a process crash, unlike the in-memory store. The approved semantic is **not** lease/expiry: lease, TTL, heartbeat and request-time stale reclaim (ADR-017 R3/R4) are explicitly out of scope and remain an unapproved, separate decision. Approved instead (R2′ + R1):

- **One active instance per conversation database.** A PostgreSQL session advisory lock on a dedicated connection (outside the pool) is taken at start-up, before any request is accepted, and held for the life of the process. Not obtained: the process does not start. Lost or unprovable: the process stops accepting requests and exits non-zero so the supervisor restarts it. A connection pooler in transaction mode is unsupported.
- **Start-up recovery.** After the lock and before serving, every `PROCESSING` turn is set to `FAILED` with its claim cleared, in one transaction. The USER message is kept, no ASSISTANT message is created, no other turn changes, and nothing is stored for an old claim token (`TurnClaimLost`). The existing `FAILED → PROCESSING` retry path (NFR-R03) is unchanged, so a restart makes a retry of the same `turn_id` succeed instead of answering `TURN_IN_PROGRESS`.
- **Operator tool for a turn stranded in a live process** (`python -m dask.admin.recover_turn`). It acts only when it can take the same lock — i.e. with the service stopped — because nothing in the database can tell a stranded turn from a slow one. Releasing a turn while the service runs is not provided.

No schema, port or domain change: `turns` already holds exactly the state needed, and `ConversationRepositoryPort` and the `Turn` state machine are untouched. The relational adapter still does not invent an expiry or let another attempt reclaim a valid claim; recovery only ever acts under the instance lock. Details, limits and verification: `docs/adr/ADR-017-conversation-turn-crash-recovery.md` §10. Operating activation of the PostgreSQL store is still a separate approval (ADR-016 A-6).

The externally observable change is recorded in System Architecture §33 and the API specification §4.3.1: after a restart, a retry of the same `turn_id` is processed.

## 8. Document publication and activation

### Approved requirement

```text
durable raw revision
-> create/claim build
-> parse, chunk, embed outside a long transaction
-> validate prepared result
-> short relational publish transaction
-> READY
-> optional activation
```

The publish transaction makes the complete Chunk/Embedding set and READY state visible together. PENDING, PROCESSING, FAILED, and unselected READY builds are not retrieval candidates.

Activation uses the Document's single build pointer. The adapter verifies that the candidate is READY, complete, and belongs to the Document before replacing the pointer. An old active build remains selected if preparation, publication, or activation fails.

The existing publication API accepts a batch of Documents. A relational adapter must preserve all-or-nothing visibility for the batch passed to one synchronous publication call; this does not introduce a distributed transaction. The single-document API continues to return success only after its current indexing/publication contract is satisfied.

### Orphan PROCESSING build recovery — Proposed

In the single-process MVP, startup may identify builds left PROCESSING by the previous process and mark them FAILED before accepting new indexing work. This is a recovery candidate, not a domain invariant. Its safe orphan test, failure record, and interaction with any future worker require PoC/implementation approval.

## 9. PostgreSQL + pgvector candidate

**Status: Proposed candidate architecture.** This section is conditional on both the RDB candidate validation and search-store candidate validation in §14.

### Relational projection

PostgreSQL is expected to implement the §6–§8 requirements with transactions, row locking/conditional writes, foreign keys, uniqueness, and checks. The PoC must show that these mechanisms preserve current behavior under concurrency and rollback; naming them here does not close the RDB Open Decision.

### Vector projection

- Candidate column: fixed `vector(1792)`, consuming the current ADR-001 choice.
- Candidate search: exhaustive exact cosine, with no ANN index initially.
- Query and document embeddings must use the same frozen configuration.
- Only chunks belonging to selected READY builds are eligible.
- Current document aggregation, ordering, tie behavior, and Top-K remain owned by the retrieval contracts and benchmark controls; the adapter must prove equivalence rather than restate or alter them here.

A future model with another dimension requires an explicit migration or dimension-specific storage decision. `ChunkEmbedding` physical separation, float32 versus the current NumPy control's float64 arithmetic near ties, and active-build composite/deferrable constraints remain PoC/schema review items.

### Metadata filters — Future/Conditional

The current `SearchPort` has no metadata-filter input. Runtime metadata may be projected for provenance, but filtered vector queries and their indexes are not MVP requirements until the port/use case is approved. A PoC may exercise a representative filter to assess the candidate without turning it into a production contract.

## 10. Relational index strategy

**Status: Approved access paths plus candidate implementation details.**

The first relational schema needs indexes/uniqueness for established paths:

- conversation listing, ordered message history, and Turn lookup;
- source-document and raw content-hash lookup;
- active-build resolution and build lifecycle lookup;
- chunk lookup/uniqueness within a build;
- ChunkEmbedding/configuration lookup and fingerprint uniqueness.

Content-hash lookup is required to preserve duplicate-upload detection. The atomic claim mechanism remains **Proposed/Open**:

1. keep the current process-level reservation and check indexed hashes in the relational store; or
2. use a relational atomic claim/uniqueness strategy.

The PoC must test concurrent identical uploads before choosing. A global UNIQUE constraint on revision hash is not approved because corpus membership may legitimately contain byte-identical sources and revision identity semantics must not be weakened to implement the upload policy.

Do not initially add generic JSON, citation full-text, PostgreSQL FTS, metadata filter, or ANN indexes. Add them only with an approved query path and evidence.

## 11. BM25 readiness — Conditional/Proposed

ADR-004's production default is DENSE, so this section applies only when HYBRID/HYBRID_RERANK is explicitly enabled.

Approved requirements for that mode are limited to:

- rebuild BM25 from the same persisted active Chunk set used by dense search;
- do not report hybrid readiness before rebuild succeeds;
- never fuse dense and sparse results from different active Chunk sets; and
- make failure explicit rather than returning empty evidence or silently changing retrieval mode.

A process-local publication lock, active-build signature, and atomic BM25 snapshot swap are one **Proposed** single-process mechanism. They are not fixed by D6 and must be simplified or validated in the PoC. The DENSE default does not depend on this mechanism. Multiple application processes are a redesign trigger.

## 12. Raw filesystem integrity — Approved requirements

The storage root is infrastructure configuration. Stored keys are opaque and relative to that root. Temporary and final files should share a filesystem so the implementation candidate can use an atomic rename.

Required lifecycle:

```text
temporary write
-> compute and verify size/hash
-> make final file durable
-> create DocumentRevision metadata
```

A relational failure after file publication may leave an orphan, but must not produce a successful revision. A missing or mismatched referenced file prevents the associated build from becoming READY.

Minimum reconciliation reports:

- referenced keys that are missing or have a size/hash mismatch;
- unreferenced final objects; and
- expired temporary files.

Deletion/quarantine policy and grace period remain operational Open Decisions. Database backup and raw-storage snapshot form one recovery procedure, and a restore is incomplete until reconciliation passes.

## 13. Deletion, retention, and migration

### Approved MVP behavior

- Conversation deletion removes its Messages, Turns, and CitationSnapshots as one aggregate.
- Document hard-delete/retirement behavior is not added without an approved use case.
- Active builds cannot be cleaned up.
- Chunk and ChunkEmbedding data is cleaned only with its inactive IndexBuild, never partially.
- CitationSnapshots depend only on their Conversation and survive source/build cleanup.
- A raw object is removable only when no retained DocumentRevision references it.

Rollback and failed-build retention periods remain Open Decisions.

### Proposed implementation order

There is no production database and current in-memory state is disposable development state, so no memory-state data migration is required.

1. Validate the RDB and search-store prerequisites.
2. Add Conversation, Message, Turn, and CitationSnapshot persistence.
3. Add immutable configuration records.
4. Add Document, DocumentRevision, IndexBuild, and activation.
5. Add Chunk and the candidate vector storage.
6. Add adapters, corpus import, reconciliation, and readiness checks.

PostgreSQL/pgvector versions, installation method, extension privileges, filesystem volume, backup mechanism, and process count require deployment verification. No value is fixed by current repository evidence.

## 14. M5-2.4 PoC evidence

M5-2.4 must report the two technology decisions separately. Failure of the pgvector/search-store candidate does not invalidate the approved aggregate model or automatically reject PostgreSQL as a relational candidate.

### 14.1 RDB persistence candidate validation

| Gate | PASS evidence |
|---|---|
| Conversation atomicity | Concurrent duplicate/retry/delete cases preserve the existing repository and API outcomes; partial assistant/citation/completion writes roll back. |
| Relational integrity | The candidate constraints reject broken ownership, ordering, and build relationships without pretending to enforce cross-row rules they cannot express. |
| Publication rollback | An injected persistence failure exposes no partial build and leaves the previous active build unchanged. |
| Duplicate upload claim | Concurrent identical uploads allow at most one indexing attempt while valid byte-identical corpus records remain representable. |
| Restart | Conversation, source revision, build, Chunk, and configuration state survive restart. Proposed orphan-build recovery is reported separately. |
| Raw coordination | Missing, changed, orphan, and temporary files are detected deterministically. |

### 14.2 PostgreSQL + pgvector search-store candidate validation

| Gate | PASS evidence |
|---|---|
| Extension | pgvector is repeatably available in a target-like environment without runtime superuser privileges. |
| Representation | A finite vector of the ADR-001 dimension is stored, associated with the exact frozen configuration, and survives restart; wrong dimensions are refused. |
| Exact retrieval | Candidate exact search is equivalent to the current control for document order, representative evidence, and declared tie cases under a predeclared numerical comparison policy. |
| Active-build filtering | PENDING, PROCESSING, FAILED, and old unselected builds never contribute candidates. |
| Filter exploration | If exercised, a representative metadata filter is reported as candidate capability only, not a new SearchPort contract. |
| Operational observation | Corpus/chunk count, query load, hardware, exact-search CPU cost, and latency distribution are recorded without inventing an acceptance threshold. |

### 14.3 Conditional hybrid evidence

Run only if a HYBRID mode is in the PoC scope:

- BM25 rebuild uses the same active Chunk set as dense search;
- pre-readiness and rebuild failures are explicit;
- a request never combines different dense/sparse generations; and
- the proposed publication mechanism is assessed for simplification.

All PoC inputs and component configurations must be recorded using the existing benchmark/control provenance owners. No corpus, ground truth, retrieval semantics, or validation may be weakened to obtain a pass.

## 15. Open decisions and future considerations

- Relational database product selection and deployment constraints.
- PostgreSQL/pgvector versions and installation route.
- ADR-003 driver priorities/weights and hard constraints.
- ADR-003 candidate comparison and final Decision/Rationale.
- Duplicate-upload atomic claim mechanism.
- ~~Crash recovery semantics for durable PROCESSING Turns.~~ Decided: ADR-017 (§7). Still open: lease/TTL (R3/R4) for multi-instance operation, and operating activation (ADR-016 A-6).
- Safe orphan PROCESSING IndexBuild recovery.
- Turn lease duration, only if canonical owners approve leases.
- Raw backup procedure, orphan grace period, and build retention periods.
- `ChunkEmbedding` physical separation.
- Simpler dense/BM25 snapshot publication for conditional hybrid mode.
- Numerical policy for float32/float64 near ties.
- Detailed active-build foreign-key/deferral strategy.
- Logical Document ID versus external/API document identity mapping.
- Metadata-filter use case and SearchPort extension.
- Any Document retirement/deletion use case.
- Multi-process hybrid publication design.
- Measured trigger for ANN evaluation.

## 16. ADR-003 readiness

```text
ADR-003 readiness: NOT READY
Recommended search-store candidate: pgvector with PostgreSQL
Candidate status: evidence pending; not Accepted
```

M5-2.4 PoC success supplies evidence; it does not automatically accept ADR-003. ADR-003 still has unresolved driver priority/weights, hard constraints, candidate comparison, and final Decision/Rationale. The separate relational database Open Decision must also be resolved by its architecture owner.

Search-store acceptance remains with ADR-003. Relational database selection remains with System Architecture §42 or a future dedicated RDB decision record.
