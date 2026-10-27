# Host-native deployment

This is the canonical host-native runtime for one Ubuntu/NVIDIA host. M5-3-5
adds ADR-005/007/008 application controls, but the service is **not approved for
anonymous public traffic** until the actual Cloudflare ingress excludes
`/health`, production secret/origin values are injected, and server validation
passes.

## Host layout

```text
/opt/dask/
  python/                   shared uv-managed CPython 3.12 install (3.10 only while the legacy parser below exists)
  releases/<revision>/       code + release-local .venv: application AND pyhwp, one CPython 3.12 (prepared off-line from service)
  current -> releases/<revision>
  previous -> releases/<previous-revision>
/etc/dask/dask.env           secrets and runtime configuration
/var/lib/dask/
  corpus/pilot-v0.1/         manifest.jsonl, corpus-scope.yaml, byte-preserved raw/
  huggingface/               shared frozen-model cache
  triton-cache/              writable Triton kernel cache (service-owned)
  parser/p0/.venv/           LEGACY CPython 3.10 pyhwp; kept only for rollback (see Migration)
```

Logs go to journald; there is no `/var/log/dask`. Conversation, message,
turn/idempotency, uploaded-document, and in-memory index state is process-local
and is lost on restart, deployment, or rollback. Corpus and model-cache storage
does not change that limitation.

The PostgreSQL Conversation store (ADR-016) exists in the code but is **not
available to this host until the operating-database approval (ADR-016 A-6) is
given and carried out**: this host runs the in-process store, and a release only
switches when `DASK_CONVERSATION_STORE=postgres` is set. Crash recovery is decided
and implemented (ADR-017). Since M11-5-10 the code admits `DASK_ENVIRONMENT=production`
for that store, together with conditions no setting can skip (ADR-016 §10.10, §12 of
[postgres-activation-readiness.md](postgres-activation-readiness.md)): the variable is set
explicitly, the URL reaches PostgreSQL directly on this host as one named role,
the database carries a `production` `dask.environment` marker of its own, the schema
is exactly revision `0003` (`0002` before M11-3, ADR-022), and the connecting role is the least-privileged runtime role
(an owner/migration role, a superuser or a role that can still `CREATE` stops the start
before anything is locked or recovered). The operating database must never be given a `local`
or `test` marker (ADR-016 §10.10 item 1): it carries an explicit `production` marker. A `local` or
`test` process is refused on a `production` database and the reverse; other names (`staging`,
typos) are refused.
Do not point any variable at the `dask` database (port 5433) or the Docker service
(port 5432) before that approval. The application cannot tell by itself which database
is the operating one: the roles, grants and marker come from the reviewed scripts in
[`postgres/`](postgres/README.md) (owner and runtime role, `PUBLIC` closed, marker
`production`), and keeping developer roles without `CONNECT` is part of the approval.

What is verified and what is still open before that approval — the A-6 checklist, an
incident runbook draft and a rollback draft — is in
[postgres-activation-readiness.md](postgres-activation-readiness.md).

The repository does not know the server account name. In the commands below,
`<service-user>` and `<service-group>` are installation inputs. Give that
account read/traverse access to releases, corpus, model cache,
and `/etc/dask/dask.env`; do not give it permission to edit releases or the
environment file.

## Runtime and environment contract

Provision the CPython 3.12 runtime (application and HWP parser) in the shared,
service-readable `/opt/dask/python` tree. With the repository's uv 0.12 command
contract, a privileged provisioning step is:

```bash
UV_PYTHON_INSTALL_DIR=/opt/dask/python uv python install --managed-python 3.12
```

Do not install the runtime under an operator's home or `/root`. Give the
service account read/traverse access to `/opt/dask/python`, but not write
access. Prepare each release without touching the live release, require the
already-provisioned managed CPython 3.12, and forbid an implicit download:

```bash
cd /opt/dask/releases/<revision>
UV_PYTHON_INSTALL_DIR=/opt/dask/python UV_MANAGED_PYTHON=1 \
  UV_PYTHON_DOWNLOADS=never uv sync --python 3.12 --frozen --no-dev \
  --extra runtime --extra embedding --extra generation-openai --extra hwp-parser --extra postgres
```

`runtime` owns Uvicorn; `embedding` and `generation-openai` own the frozen
embedding runtime and OpenAI SDK; `hwp-parser` owns pyhwp 0.1b15 and `six`; `postgres`
owns SQLAlchemy, psycopg 3 and Alembic, so the release venv is the only Python environment
the service (and the migration step) needs. `--frozen` refuses lock drift.

`postgres` is imported only when `DASK_CONVERSATION_STORE=postgres` is selected
(`wiring.build_conversation_store` imports the adapter inside that branch), so a release synced
with it behaves exactly as before while the in-process store is used. Without it a PostgreSQL
start is refused ("the optional `postgres` extra is not installed") and the `alembic` command
does not exist in the venv. A release synced before this change, such as the current
`/opt/dask/releases/00605c4…`, has none of the three packages. Dependency installation ends
here. systemd calls `.venv/bin/python` directly and never invokes `uv`, so a
restart cannot install or update packages. Preflight resolves the venv's base
interpreter and fails unless it is under `/opt/dask/python`; this catches a
release accidentally built against an operator- or root-home interpreter
before the staged symlink is switched.

Copy `deploy/dask.env.example` to `/etc/dask/dask.env`, populate it outside
Git, and protect it, for example with root as owner and the selected service
group as reader:

```bash
install -o root -g <service-group> -m 0640 deploy/dask.env.example /etc/dask/dask.env
```

The mode is an **open decision** once a database password goes into this file: ADR-016 §10.10
item 5 says root-owned `0600`, this README installs `0640 root:<service-group>`. The options and
their effect on the commands in this README are in
[postgres-activation-readiness.md](postgres-activation-readiness.md) §6; nothing here chooses.

| Class | Variables |
|---|---|
| `REQUIRED` | `OPENAI_API_KEY`, `DASK_GENERATION_MODEL`, `DASK_ADMIN_BEARER_SECRET` (ADR-007 shape; never print the value) |
| `REQUIRED_FOR_PILOT` | `DASK_RETRIEVAL_MODE=DENSE`, `DASK_EMBEDDING_CANDIDATE_ID=kanana-nano-2-1b-embedding`, `DASK_EMBEDDING_DEVICE=cuda`, `DASK_EMBEDDING_CACHE_DIR` / `HF_HOME` (same absolute path), `DASK_EMBEDDING_LOCAL_FILES_ONLY=true`, `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`, `TRITON_CACHE_DIR` (absolute, writable directory), `DASK_CORPUS_MANIFEST_PATH` (absolute), `DASK_PDFTOTEXT_PATH` (absolute), `DASK_PUBLIC_RATE_LIMIT_REQUESTS=60`, `DASK_PUBLIC_RATE_LIMIT_WINDOW_SECONDS=60`, `DASK_DOCUMENT_UPLOAD_MAX_BYTES=10485760`, non-empty canonical exact `DASK_CORS_ALLOW_ORIGINS` |
| `OPTIONAL_WITH_SAFE_DEFAULT` | generation timeout/output-token limits, log level/format, `DASK_CORPUS_ACTIVE_ONLY` (default `false`; see "Active corpus selection"), `DASK_EVIDENCE_SCREENS_ENABLED` (default `true`; see "Evidence screens"), `DASK_SENTRY_DSN` (default unset = no error reporting; see "Error reporting"), `DASK_LATENCY_LOG_ENABLED` (default `false` = no latency records; see "Chat latency records"), `DASK_USAGE_LOG_ENABLED` (default `false` = no token-usage records; see "LLM token usage records"), `DASK_USAGE_LEDGER_ENABLED` (default `false` = no durable usage ledger; see "Usage ledger" — not approved for production), `DASK_HWP_PYTHON_PATH` (leave **unset**: HWP parsing then uses the application's own release venv; preflight rejects a value selecting any other environment) |
| `OPTIONAL_OPERATIONAL` | none for the production Pilot; `DASK_ENVIRONMENT=production` and the actual frontend origin are deployment-required inputs |

The preflight reports `OPENAI_API_KEY: SET` and the admin secret as `VALID` only.
Neither the unit nor any tracked file contains a secret value. It also rejects
an empty/non-canonical production CORS origin or rate/upload values that differ
from ADR-008's Pilot contract.

## Provision shared inputs

The host must provide an NVIDIA driver usable by the locked PyTorch build and
exactly `pdftotext 22.02.0`. Installing a distro package is acceptable only if
its version probe matches; preflight refuses other versions.

pyhwp is not provisioned separately: it is installed into each release venv by
the `hwp-parser` extra above, and the unit's `.venv/bin/python` is the
interpreter that runs `hwp5proc`. Preflight probes that interpreter and requires
CPython 3.12, pyhwp 0.1b15, and the same environment as the running
application. This is the single-runtime contract of ADR-006; it was verified by
parsing the seven `pilot-v0.1` documents and reproducing the frozen C0 chunks
(159/159) with pyhwp on CPython 3.12. The historical CPython 3.10
`requirements-p0.lock` environment (`.venv-p0`) is evaluation-reproduction only
and is neither used nor modified by deployment.

### Build reproducibility of pyhwp

`uv.lock` pins pyhwp's sdist by SHA-256 and every runtime dependency (`lxml`,
`cryptography`, `cffi`, `olefile`, `pycparser`, `six`) by version and file hash.
It does **not** freeze pyhwp's build-time dependencies: pyhwp 0.1b15 is sdist-only
with no `pyproject.toml`, so uv builds it with its default unpinned `setuptools`
backend, and its `setup.py` additionally requests an unpinned `babel` via
`setup_requires`. Both are resolved from the package index at `uv sync` time, so
the built wheel is not guaranteed byte-identical across builds. Controls in place:
the build happens during off-line release preparation, never at service start;
the installed pyhwp version and importability are verified by preflight; and the
repository's HWP characterization tests assert the frozen P0 text and C0 chunks.
Run those tests (`pytest tests_app/test_parsing.py tests_app/test_chunking.py`)
for the release revision in a development environment synced from the same
`uv.lock` with the `hwp-parser` extra (the production venv is `--no-dev` and has
no pytest) before switching `current`. No wheel
registry or build-dependency lock is introduced by this migration.

`cryptography` is not pinned directly. pyhwp declares it unpinned and uses it
only to decrypt password-protected HWP bodies, which the Pilot parsing path does
not exercise. The lock's cryptography 50.0.2 is the version the equivalence
verification ran against; the historical 3.10 lock's 50.0.1 is not copied.

Populate `/var/lib/dask/huggingface` during an explicit online preparation
step, never during service startup:

```bash
.venv/bin/hf download kakaocorp/kanana-nano-2.1b-embedding \
  --revision 32c1bcca1456e32614f23095f8489f2b2a6153f3 \
  --cache-dir /var/lib/dask/huggingface
```

The local-files-only and offline flags then make both preflight and application
startup fail closed if that exact snapshot is absent. The systemd sandbox
grants the service account write access only to this cache
(`ReadWritePaths=/var/lib/dask/huggingface`) so Transformers can materialize the
pinned model's Python module; host permissions must grant the same account
write access there. Network resolution remains disabled.

Create the Triton cache directory during provisioning, owned by the service
account with mode 0750:

```bash
install -d -o <service-user> -g <service-group> -m 0750 /var/lib/dask/triton-cache
```

`TRITON_CACHE_DIR=/var/lib/dask/triton-cache` tells PyTorch/Triton where to
store compiled CUDA kernels when Kanana runs on CUDA. The unit sets
`ProtectHome=true`, so the service must not rely on Triton's default cache under
the account's home directory: without this setting startup fails with
`PermissionError: [Errno 13] Permission denied: '/home/<user>'`. The unit lists
this directory in `ReadWritePaths` (alongside the Hugging Face cache) and keeps
`ProtectHome=true` and `ProtectSystem=strict`; preflight fails if the variable is
unset, relative, missing, or not writable by the account running it.

Git does not carry `raw/`. Transfer the complete, byte-preserved
`evaluation/corpus/pilot-v0.1` package through the approved operator channel to
`/var/lib/dask/corpus/pilot-v0.1`; do not convert or rename source files. The
preflight reuses the production corpus loader, including manifest validation,
path containment, file existence, size, and SHA-256 checks.

## Preflight and installation

Run the full preflight as the service account with the populated EnvironmentFile
loaded. It is lightweight with respect to Kanana: it checks CUDA and resolves
the exact local snapshot but does not load the model. The application factory
performs the expensive model load, parse, chunk, embed, and index bootstrap.

```bash
cd /opt/dask/releases/<revision>
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; exec .venv/bin/python scripts/deploy/preflight.py'
```

Exit 0 and the terminal line `READY` mean every check passed. Any failed check
produces exit 1 and `NOT READY`; do not switch the release. The same lightweight
preflight runs as `ExecStartPre`, catching drift after reboot without loading
Kanana twice.

### Corpus switch: parse/chunk check

Preflight proves a corpus package is *valid* (M-series, raw size/SHA-256) but does
not parse it. One document the production parser or C0 chunker cannot read still
refuses the whole corpus at start-up, after Kanana is loaded, and `Restart=on-failure`
then retries every 15 seconds. Before pointing `DASK_CORPUS_MANIFEST_PATH` at a
new package, run the separate check against it. It runs every document through
the same PDF/HWP parser and C0 chunker the service uses, and uses no GPU, no
embedding model and no provider. It is not part of `ExecStartPre` because it
starts a parser process per document and the application factory parses the
corpus again anyway.

```bash
cd /opt/dask/releases/<revision>
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; exec .venv/bin/python scripts/deploy/corpus_check.py \
   --manifest /var/lib/dask/corpus/<corpus-version>/manifest.jsonl'
```

Integrity is checked first; if it fails nothing is parsed. Otherwise each document
prints `PASS` with its chunk count or `FAIL` with the parser's failure code
(`UNSUPPORTED_SOURCE_TYPE` for HTML — HWPX is read since ADR-012, a corrupt HWPX is
`PARSER_EXECUTION_FAILED: hwpx: ...`; TXT is read since ADR-013, an invalid one is
`PARSER_EXECUTION_FAILED: txt: ...` — `EMPTY_OUTPUT` for a scanned PDF,
`PARSER_EXECUTION_FAILED`, `PARSER_TIMEOUT`, `NO_CHUNKS`, `CHUNKING_FAILED`).
Exit 0 and `CORPUS READY` mean every document is indexable; any failure prints
`CORPUS NOT READY` and exits 1 — do not switch the corpus (with the active-only
policy on, an inactive document's failure is only a warning; see below). Without `--manifest`
it reads `DASK_CORPUS_MANIFEST_PATH`, so it can also check the configured corpus.

### Active corpus selection (`DASK_CORPUS_ACTIVE_ONLY`)

By default the service indexes every document of the corpus package. With
`DASK_CORPUS_ACTIVE_ONLY=true` ([ADR-009](../docs/adr/ADR-009-production-corpus-selection.md))
it indexes and registers only the documents no other document supersedes
(`supersedes` in the manifest, direct relation only), so an older revision of a
document is never retrieved or cited. Superseded documents stay in the manifest
and on disk. A package whose relations name no single latest document — two
documents superseding one, a supersedes edge across `topic_slug`s, dates that run
backwards along a lineage (a `null` date in between is skipped, not trusted), or any
`published_at` that is not a real `YYYY-MM-DD` date — is **refused at start-up and by
preflight**, with the document ids and dates in the message, rather than guessed at.
Selection runs after manifest/raw-SHA-256 validation and before the embedding model is
built.

Enabling it is an operator decision made in `/etc/dask/dask.env`; this repository
never changes that file. Rehearse it first without touching the live environment,
for the preflight and for the parse check, by setting the variable for one command:

```bash
cd /opt/dask/releases/<revision>
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; DASK_CORPUS_ACTIVE_ONLY=true exec .venv/bin/python scripts/deploy/preflight.py'
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; DASK_CORPUS_ACTIVE_ONLY=true exec .venv/bin/python scripts/deploy/corpus_check.py \
   --manifest /var/lib/dask/corpus/<corpus-version>/manifest.jsonl'
```

With the policy on, preflight reports `documents=N; active=M; superseded=K`, and
`corpus_check.py` parses **every** manifest document but labels each `ACTIVE` or
`INACTIVE (superseded by <id>)` and prints total/active/inactive document and chunk
counts. An `ACTIVE` failure, a refused selection or an integrity failure exits 1
(`CORPUS NOT READY`); an `INACTIVE` failure prints `WARN` and does not block,
because the service never parses an inactive document. The start-up log's
`chat runtime assembled` line carries `corpus_document_count`,
`indexed_document_count` and `superseded_document_count` — check that the indexed
count is the one you expect: the active count, less any documents a serving policy
excludes (next section). The Golden Dataset and the benchmark runners
always use the full corpus and are unaffected; Golden v1 cannot be used to evaluate
an active-only corpus.

**Checklist — a READY result does not prove `DASK_CORPUS_ACTIVE_ONLY=true`.** Neither
the serving policy nor its pin enforces the active-only setting, and `corpus_check.py`
prints `CORPUS READY` in both modes. With the `school-v1` package (the latest 2026
academic calendar, the student conduct rules and the dormitory guide are held by `POLICY_HOLD`, ADR-010 §3.5), turning it off serves the
three superseded calendar revisions. Before switching, confirm by eye that the
`serving_policy=` line reads `documents=17; excluded=8; active=14; superseded=3; served=6`
(not `active=17; superseded=0; served=9`), that the environment file has
`DASK_CORPUS_ACTIVE_ONLY=true`, and that the start-up log's `indexed_document_count` is 6.
(M7-12 registered one served document, so these are the 16/13/5/8 values plus one. The exclusion
file is unchanged: the declaration hash, and so the operator pin, did not change.)

### Evidence screens (`DASK_EVIDENCE_SCREENS_ENABLED`)

With the default `true`, the pipeline drops, before the sufficiency decision, any
retrieved evidence whose official title names a different semester than the one the
question names (for example a 1st-semester notice for a 2nd-semester question;
[ADR-014](../docs/adr/ADR-014-evidence-selection-policy.md) addendum A). It only ever
removes evidence, never adds or reorders it, and does nothing when the question or the
title does not name exactly one semester. `false` assembles the pipeline without
screens, exactly as before; the setting does not touch retrieval, the corpus or the
index. The start-up `chat runtime assembled` log carries `evidence_screens_enabled`,
and each execution that dropped evidence logs one `evidence screened` record (screen
name, reason code, dropped/returned counts, dropped `document_id`s — never the question
or evidence text). A restart applies a change; there is no migration.

### Serving exclusion policy (`DASK_CORPUS_EXCLUSIONS_REQUIRED`)

A corpus package can keep a document as a member (manifest record, original bytes,
SHA-256 verified) and still not serve it: a notice for a past academic year, a scanned
PDF the parser cannot read, a format it does not support
([ADR-011](../docs/adr/ADR-011-production-index-exclusion-policy.md)). The package
says so in two files in its directory, and the operator tells the service to enforce
them:

| Piece | Where | What it says |
|---|---|---|
| `index-exclusions.jsonl` | package directory | one JSON object per line: `{"document_id": ..., "reason_code": ..., "note": ...}` (`note` optional). `reason_code` is `UNPARSEABLE_SCAN`, `UNSUPPORTED_SOURCE_TYPE`, `STALE_ACADEMIC_YEAR` or `POLICY_HOLD` |
| `serving-policy.json` | package directory | the package's declaration that it needs the policy: `{"schema": 1, "index_exclusions": {"file": "index-exclusions.jsonl", "sha256": "<SHA-256 of that file's bytes>", "entries": <number of lines>}}` |
| `DASK_CORPUS_EXCLUSIONS_REQUIRED` | `/etc/dask/dask.env` | default `false`. `true`: the service must apply the package's policy |
| `DASK_CORPUS_SERVING_POLICY_SHA256` | `/etc/dask/dask.env` | optional pin: SHA-256 of `serving-policy.json`'s bytes (64 lowercase hex). Needs `DASK_CORPUS_EXCLUSIONS_REQUIRED=true` |

A package with neither file and the settings left alone is exactly what it was: the
Pilot package behaves as before, and preflight, `corpus_check.py` and the service
print the same text they always did. Any disagreement stops all three — the service
at start-up, preflight as a failed `corpus` check, `corpus_check.py` with
`CORPUS NOT READY` and exit 1 — with the same rule and cause on each line (verdict,
then rule when finer, then cause: `P3 DECLARATION_MISSING`, `P6/X5 UNKNOWN_DOCUMENT_ID`):

- the package declares a policy but `REQUIRED` is not set (`P1`), or has an
  exclusions file with no declaration (`P2`), or `REQUIRED` is set and the package
  declares none (`P3`);
- the declaration is invalid (`P4`, rules `D1`–`D4`), the declared file is missing
  (`P5`), is invalid (`P6`, rules `X1`–`X7`), differs from the declared SHA-256 (`P7`)
  or has a different number of lines than declared (`P8`);
- the pin is set and is not the SHA-256 of the declaration (`P9`);
- a pin without `REQUIRED`, a malformed pin, or `REQUIRED` with no
  `DASK_CORPUS_MANIFEST_PATH` (`S0`, refused when the settings are read);
- nothing would be left to serve (`X8`).

A refused policy is never turned into "no policy". The manifest and raw SHA-256
check still covers every document, excluded ones included.

**Writing `serving-policy.json`.** Do not compute the hash or the line count by hand.
With `index-exclusions.jsonl` in the package directory:

```bash
.venv/bin/python scripts/serving_policy_declare.py /path/to/<package-dir>            # create
.venv/bin/python scripts/serving_policy_declare.py /path/to/<package-dir> --check    # judge, write nothing
.venv/bin/python scripts/serving_policy_declare.py /path/to/<package-dir> --overwrite  # replace an existing one
```

The tool reads the exclusions file once, builds the declaration from those bytes (the
hash and line count are the resolver's own numbers, not a second implementation) and
judges the result with the same resolver the service uses (`required`, no pin); a
refused file lists every rule and writes nothing. It prints `declaration_sha256`, the
value to pin below. The same exclusions file always gives the same bytes. It only reads
the exclusions file, the manifest and `raw/`. After any change to the exclusions file,
run it again with `--overwrite`.

- **Existing declaration.** Never replaced without `--overwrite`, and a symlink or
  directory never. `--overwrite` first makes a hard-link backup of the existing file
  (if no hard link can be made it refuses and changes nothing), publishes atomically
  (readers see the old or the new file, never a partial one) and removes the backup
  once the real package verifies. The new file is a new file: mode 0644, owned by whoever
  ran the tool.
- **Concurrency.** Every mode takes an exclusive advisory `flock` on the package
  directory (no lock file is created); a second run waits up to `--lock-timeout`
  seconds (default 5, `0` = do not wait), then exits 6. This serialises runs of this
  tool only, on a local file system. A process that does not take the lock cannot be
  excluded: the tool checks F and D (identity and bytes) around the final verdict,
  stops with exit 7 when one changed and never deletes or overwrites a file it did not
  write. `--check` takes the same lock and works on a read-only package.
- **What "verified" means.** The real package was judged by the resolver and F and D
  were unchanged at the checks before and after that verdict. It does not mean the
  files cannot change afterwards; the service re-verifies at every start.
- **If verification fails.** The change is taken back: a replaced declaration is
  the original file again (same inode, so bytes, mode, owner, ACL, xattrs, mtime and
  other hard links are its own), a created one is removed. Exit 5 says exactly that.
  If it cannot be taken back (exit 8) or another process changed something (exit 7),
  the message lists every path and which file it holds, the backup is kept and nothing
  of another process's is touched; look at the package before using it.
- **Durability.** The file is fsynced before it is published; the directory fsync that
  makes the name survive a crash comes after. If that fails the declaration stays and
  the run prints `durability=unconfirmed` (exit 0). A leftover temp or backup name is
  a `[WARN]` line naming the path.

Exit codes: 0 done, 1 refused, 2 usage, 3 declaration exists, 4 file-system error (the
message says whether anything was published), 5 verification failed and the change was
taken back, 6 lock held by another run, 7 another process changed F or D (left as found),
8 verification failed and the change could not be taken back.

**Setting the pin.** With the package's two files in place:

```bash
sha256sum /var/lib/dask/corpus/<corpus-version>/serving-policy.json
```

put the digest in `/etc/dask/dask.env` as `DASK_CORPUS_SERVING_POLICY_SHA256` next to
`DASK_CORPUS_EXCLUSIONS_REQUIRED=true`. Preflight then prints `pin=matched`. The pin
catches a wrong or partly transferred package; it does not stop someone who can edit
both the package directory and `dask.env`. Without a pin the declaration still binds
the exclusions file by hash and line count. Production deployment of a package that
carries a policy should set the pin and check for `pin=matched`.

Rehearse without touching the live environment, for both tools:

```bash
cd /opt/dask/releases/<revision>
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; DASK_CORPUS_EXCLUSIONS_REQUIRED=true DASK_CORPUS_SERVING_POLICY_SHA256=<digest> \
   exec .venv/bin/python scripts/deploy/corpus_check.py --manifest /var/lib/dask/corpus/<corpus-version>/manifest.jsonl'
```

`--manifest` names the package, so the rehearsal needs no `DASK_CORPUS_MANIFEST_PATH`
for the settings rule. With a policy applied, preflight reports

```text
serving_policy=enforced; declaration_sha256=<12>; exclusions_sha256=<12>; entries=E; pin=matched|unset; documents=N; excluded=X; active=A; superseded=S; served=V
```

and `corpus_check.py` prints that same line last. It labels every document `ACTIVE`,
`INACTIVE (superseded by <id>)` or `EXCLUDED (<reason_code>)`; an `EXCLUDED`
document is shown as `SKIP`, is **not parsed** (the service never parses it), and one
that is also superseded stays `EXCLUDED` and names its successor. The totals line is
`documents total=N served=V inactive=I excluded=X`: each document has one label, so they
add up to `N`.

**What the log counts mean.** The start-up log's `chat runtime assembled` line carries

| Field | Meaning |
|---|---|
| `corpus_document_count` | every document of the manifest |
| `superseded_document_count` | documents the active-only policy (ADR-009) left out |
| `excluded_document_count` | the whole serving-policy set (every line of `index-exclusions.jsonl`) |
| `indexed_document_count` | the **served** set: what the dense index, the BM25 index and the document registry hold |
| `corpus_exclusions_required`, `corpus_serving_policy_sha256`, `corpus_exclusions_sha256`, `corpus_exclusions_entries`, `corpus_serving_policy_pinned` | which policy ran (hashes and a count; never document text or a note) |

The two removals overlap — a document can be both superseded and excluded — so
`indexed` is `corpus − |superseded ∪ excluded|`, not `corpus − superseded − excluded`. A
separate `corpus serving policy applied` line lists the excluded `document_id`s with
their `reason_code`. An excluded document is not in the registry: `GET
/api/v1/documents/{id}` is 404. `superseded_document_count` used to be computed as
`corpus − indexed`; it is now the active-only policy's own count. The two agree unless
a serving policy excludes documents.

Render the account placeholders in `deploy/systemd/dask.service.in` to a
temporary file, review it, then install it as `/etc/systemd/system/dask.service`.
Do not install the `.in` file unchanged. The resulting command binds only
`127.0.0.1:8000`, explicitly uses one worker, restarts only on failure with a
15-second backoff, sends SIGTERM, and allows 120 seconds for graceful stop.

Installation and `systemctl enable/start` mutate the host and are intentionally
operator actions; repository tests do not perform them.

## Staged release and rollback

Prepare release B while release A remains at `current`:

1. Put an immutable source revision in `/opt/dask/releases/<revision-b>`.
2. Run the frozen dependency sync in B and provision no secrets inside B.
3. Run preflight against B using the shared environment/corpus/cache.
4. Set `previous` to the target currently referenced by `current`.
5. Atomically replace `current` with a symlink to B.
6. `systemctl restart dask`; wait for the expensive factory bootstrap.
7. Run `.venv/bin/python scripts/deploy/smoke.py` from `current`.

If startup or smoke fails, atomically replace `current` with the release named
by `previous`, restart, and rerun the health smoke. While the single-runtime
migration below is in progress, rollback has an extra environment-file step. Do not modify shared raw
corpus to make a release pass. Both rollout and rollback restart the process and
therefore lose all process-local state.

**After the PostgreSQL Conversation store is activated (not approved; ADR-016 A-6) this rollback
rule changes.** `previous` would then be a release that does not know the store: it starts, ignores
`DASK_CONVERSATION_STORE=postgres`, and serves an empty in-process store while `/health` and
`smoke.py` stay green — the conversations are still in the database but unreachable, and new ones
vanish at the next restart. Roll back only to a release that supports revision `0002` and ADR-017,
and after every release switch check that the start-up log line `chat runtime assembled` carries
`conversation_store` = `postgres`. The full rollback table is
[postgres-activation-readiness.md](postgres-activation-readiness.md) §4 and ADR-016 §11.5.

`GET /health` returning HTTP 200 with `status=ok` proves process liveness only;
it is not continuous dependency readiness and does not exercise paid OpenAI
generation.

The public Cloudflare/reverse-proxy ingress must use an explicit route allowlist
and must not forward `/health` or a wildcard fallback to this listener. The
application intentionally leaves `/health` credential-free for the localhost
systemd smoke. M5-3-5 application tests therefore do not prove this network
gate; validate the actual tunnel routing on the production server before public
release.

## Migration to the single-runtime HWP parser

The previous release expects `DASK_HWP_PYTHON_PATH=/var/lib/dask/parser/p0/.venv/bin/python`
(CPython 3.10) in `/etc/dask/dask.env` and its preflight fails without it. The
new release requires that variable to be **unset** (or to name its own venv),
and its preflight fails if it still selects the legacy parser. The shared
environment file and the `current` symlink therefore have to change together.
Until the new release is proven stable, do **not** delete
`/var/lib/dask/parser/p0/.venv` or the shared CPython 3.10 install it links to;
removing them is outside this migration.

Forward (release A = legacy parser is running, B = single venv):

1. Prepare B with the sync command above (includes `--extra hwp-parser`) and run
   the HWP/C0 tests for that revision as described under build reproducibility.
2. Rehearse B's preflight without touching the live environment file, with the
   variable removed:

   ```bash
   cd /opt/dask/releases/<revision-b>
   sudo -u <service-user> /bin/bash -c \
     'set -a; . /etc/dask/dask.env; set +a; unset DASK_HWP_PYTHON_PATH; exec .venv/bin/python scripts/deploy/preflight.py'
   ```

3. Back up the environment file: `cp -p /etc/dask/dask.env /etc/dask/dask.env.pre-single-venv`.
4. Perform consecutively: comment out the `DASK_HWP_PYTHON_PATH=` line in
   `/etc/dask/dask.env` (keep the old value in a comment), set `previous` to A,
   atomically switch `current` to B, `systemctl restart dask`, wait for the
   bootstrap, run `smoke.py`. Do not leave the file edited while A is still
   `current`: a crash-restart of A would fail its preflight.

Rollback while the legacy parser still exists, in this order:

1. Restore the A-era line in `/etc/dask/dask.env`:
   `DASK_HWP_PYTHON_PATH=/var/lib/dask/parser/p0/.venv/bin/python`
   (from the backup or the preserved comment).
2. Atomically switch `current` to `previous`, `systemctl restart dask`, run
   `smoke.py`.

Restoring the variable without switching, or switching without restoring it,
leaves one of the two releases failing preflight. Once `previous` is itself a
single-runtime release, rollback needs no environment-file change, and the legacy
parser may be removed in a separate, later operation. Process-local state is lost
on every restart, as above.

Residual detail: the HWP child process is launched through the unit's
`/opt/dask/current/.venv/bin/python` path. Restart immediately after changing
`current`; a still-running old process that parses an uploaded HWP in that window
would resolve the new release's venv.

## Operations

```bash
systemctl status dask
journalctl -u dask -n 200 --no-pager
journalctl -u dask -f
systemctl restart dask
systemctl stop dask
readlink -f /opt/dask/current
/opt/dask/current/.venv/bin/python /opt/dask/current/scripts/deploy/smoke.py
```

For a failure, inspect the `ExecStartPre` component result first, then the
factory bootstrap log. Repeated restarts imply the underlying dependency,
model, parser, corpus, or application failure is still present; systemd's
restart policy does not repair it.

### Error reporting (`DASK_SENTRY_DSN`)

Optional and **off by default** ([ADR-018](../docs/adr/ADR-018-error-reporting-sentry.md),
Proposed). Set `DASK_SENTRY_DSN` in `/etc/dask/dask.env` and restart to turn it on; unset it
and restart to turn it off. The DSN is an ingest credential: keep it in that file only (never in
a tracked file, never in a command line), and expect `error reporting enabled` in the journal.
`DASK_ENVIRONMENT` becomes the Sentry environment. A malformed DSN does not stop the service: it
logs `error reporting disabled: invalid configuration` (the exception class only, never the DSN)
and runs without reporting.

**Reported** (errors only; tracing, profiling, log forwarding, breadcrumbs, sessions /
release health and session replay are off): an exception nothing in the application handled (the `INTERNAL_ERROR` 500 path),
every `SystemFailure` (LLM, database, search store, parser, provider; tagged `component`), a
Starlette 5xx, an exception that escapes a worker thread, and an exception that stops application
start-up after the settings were read (tagged `phase=startup`, flushed before the process exits).
Each event carries the tag `request_id`, equal to the `X-Request-ID` of the response and to
`request_id` in the journal line, which is how an event is joined to its log.

**Sent per event:** event id and time, level, environment, SDK name/version, runtime version,
the HTTP method, the endpoint function name (not the URL), the exception type and module, the
stack (file, function, module, line number, in-app flag; no source text), and the three tags.
**Never sent:** exception messages (every exception in a `__cause__` / `__context__` chain is
replaced by `[redacted]`), frame variables, source lines, the request URL, query string, headers (so no
`Authorization`, `Cookie`, `X-Owner-Id`), cookies, body, user or IP, log records, breadcrumbs,
session aggregates, host name, installed packages. This is an allowlist in
`dask.observability.scrub_event`, so a field a future SDK adds is dropped until it is deliberately
allowed. The detail that is removed stays in the journal (`error_message`), reachable by
`request_id`.

**What the service cannot stop: `user.geo` is added by Sentry, not sent by D-ask.** The SDK sends no
address and no `user` (the test suite searches every byte of every envelope after a flush). Sentry's
server nevertheless looks up the address of the connection that delivers each event and stores the
result as `user.geo` (country code, city, subdivision), even with "Prevent Storing of IP Addresses"
on. It is the location of this service's outbound connection, not of a user, but it is stored by a
third party and no code in this repository can prevent it. It is closed only in the Sentry project
(ADR-018 §3.11, approval A-4).

**Required Sentry project settings** (an operator does these in Sentry; the repository cannot).
Status: **verified in the development project for `user.geo`; production not verified** (ADR-018
A-4 is open). In a development project the rule below was set; in the latest event's JSON every
value under `user.geo` is `null` and `_meta` records the scrubbing, and the Geography item no
longer appears on screen (operator-reported; not seen from this repository). The key is still
present with null values, not removed. That check covers `user.geo` only: other `user` fields,
events stored before the rule, organization-rule precedence and the **production project** are not
verified:

1. Project → Settings → Security & Privacy: keep "Data Scrubber", "Use Default Scrubbers" and
   "Prevent Storing of IP Addresses" on. They cover IP address fields, **not** `user.geo`.
2. Same page → Advanced Data Scrubbing → add the rule `[Remove] [Anything] from [$user.geo.**]`.
   An organization-level rule overrides a project rule, so check the organization settings too.
3. Send a new event (`scripts/sentry_smoke.py --send`, non-production) and open the event's JSON in
   Sentry: there must be no `user.geo`, `user.ip_address` or other `user` content. Events stored
   before the rule existed may keep their geo; whether the rule removes it from them is
   unverified, and deleting those events may be necessary.
4. Do this in a development project before a production DSN is issued (ADR-018 A-2, A-4).

**Not reported — know this before relying on it:**

| Case | Why |
|---|---|
| A failure in `load_settings` (any invalid `DASK_*` value) | the DSN is itself a setting, so reporting does not exist yet |
| `ExecStartPre` preflight failures, import errors, uvicorn failing to import the factory | different process / before the application code runs |
| `SIGKILL`, OOM kill, a segfault, host loss | the process cannot flush |
| The conversation-store lock-loss exit (`os._exit`, ADR-017) | exits without letting the SDK drain |
| `INTERNAL_ERROR` returned by the serving gate while the lock is lost | answered directly, no exception exists |
| Errors that are only logged (`chat turn release failed`, `shutdown callback failed`) | log records are not forwarded; the journal has them |
| 4xx responses (`INVALID_REQUEST`, 404, 409, 429 …) | client errors, not service faults |
| Events while the host cannot reach the ingest host over HTTPS | the SDK drops them silently and never delays a response |

Reporting never changes a response: status, body and `X-Request-ID` are identical with it on or
off, and a failing SDK or `before_send` drops the event rather than the request.

Check it in a non-production environment with `scripts/sentry_smoke.py`: it never adds a route to
the served application. The default `--dry-run` prints the exact events (two failures carrying
marker strings in query, body, headers, cookie, messages and a local variable) and exits 1 if
any marker survived; `DASK_SENTRY_DSN=… DASK_ENVIRONMENT=development … --send` hands the same
two failures to the SDK and refuses `DASK_ENVIRONMENT=production`. `--send` does **not** verify
delivery (the SDK sends in the background and reports no result): exit 0 only means the events
were handed over, so confirm in Sentry that both arrived, by the `request_id` values it prints,
and read their JSON for `user` (see "Required Sentry project settings").

### Chat latency records (`DASK_LATENCY_LOG_ENABLED`)

Optional and **off by default** ([ADR-020](../docs/adr/ADR-020-lightweight-latency-instrumentation.md),
Proposed). Set `DASK_LATENCY_LOG_ENABLED=true` in `/etc/dask/dask.env` and restart to turn it on
(a restart clears an in-memory conversation store). With it on, every `POST /api/v1/chat` writes one
extra JSON log record: `logger` `dask.latency`, `message` `chat latency`, the request's `request_id`,
`http_status`, `e2e_ms` and `chat_outcome`, plus `contextualize_ms` / `retrieval_ms` /
`sufficiency_ms` / `generation_ms` for the stages that ran. A stage that did not run has **no field**.
Values are milliseconds. A record holds no question, answer, document text, identifier or key. It
needs `DASK_LOG_FORMAT=json`, and it is written even when `DASK_LOG_LEVEL` is `WARNING`.

Summarise a window with `scripts/latency_report.py` (standard library only, nothing is installed):

```bash
journalctl -u dask -o cat --since "2026-10-22 14:00" --until "2026-10-22 14:30" > run.jsonl
python scripts/latency_report.py run.jsonl                      # table: HTTP 2xx records
python scripts/latency_report.py run.jsonl --by-outcome         # one block per chat_outcome
python scripts/latency_report.py run.jsonl --population all     # every valid record
python scripts/latency_report.py run.jsonl --expected-count 1200 --format json > report.json
```

* The statistics per metric are `n`, mean, p50, p95 and max. A percentile is **nearest-rank**: the
  value at 1-based rank `ceil(p/100 · n)` of the ascending sample, no interpolation. **p95 is
  withheld below 20 samples.** Each metric has its own `n`; a stage that did not run is left out of
  that metric's sample and is never counted as 0 ms. Do not average percentiles of several windows:
  pass the raw records of the whole window.
* Only `logger=dask.latency`, `message=chat latency` lines are used; every other line is ignored.
  Invalid records (malformed JSON, missing `request_id` / `http_status` / `e2e_ms`, a negative, NaN,
  infinite or non-numeric latency, an unknown outcome, an unexpected field) are left out of every
  statistic and counted.
* Exit status `0` means every check passed, `1` that one failed, `2` unreadable input. The checks:
  no invalid record, no repeated `request_id`, no record whose stage times add up to more than its
  `e2e_ms`, at least one valid record, and — only with `--expected-count N` — exactly `N` valid
  records. The report prints counts, never a `request_id` or a raw line.
* **Log loss is verified only against `--expected-count`.** Without it the report says so and does
  not claim the log is complete. journald rate-limits per service (default 10000 messages per 30 s)
  and drops silently, so for a load test give the number of chat requests the client sent that the
  server answered, rejections and replays included. A match proves only that the count equals the
  number you gave. Requests cancelled before a response write no record.

**Through journald (M10-L5, [results](../docs/proposals/m10-journald-validation-results.md); verdict INCONCLUSIVE).**
What was checked on a real systemd → journald path (a user-level service on this host, fake providers,
8 runs, load below the rate limit): every chat response had exactly one `chat latency` record and one
`request completed` line, none missing, duplicated or invalid; `latency_report.py --expected-count` exited 0;
no question, answer, owner or secret appeared. What was **not** checked: records lost to the rate limit and
whether the tool then notices (no overload test was run), and the rate-limit group of the production
`dask.service` (the test service logged under `user@1000.service`). Things to know before turning it on:

* **Volume.** With the flag on, a chat request writes one more line (about 8.0 → 9.2 lines per request
  counting the conversation call and the uvicorn line; about 1.4 KB per line in journald). journald drops silently
  above its rate limit (default 10000 messages per 30 s per service), so for a load test keep each burst well
  below that and always pass `--expected-count`. The production public limit (60 requests per minute) keeps the
  real rate far below it (estimated, not measured).
* **Retention on this host.** journald sits at its default ~4 GiB cap, and 57% of it is 84 unclean `.journal~`
  files from 2026-10-14. Any extra logging, including a load test, makes journald delete its oldest files
  (one 128 MiB file of 2026-10-14 kernel messages was deleted during the L5 runs). Run load tests against an
  isolated journald, not this one. Changing the cap or vacuuming is a server setting for the operator; the
  repository never does it.
* **Cost.** Per request about +0.3 ms in the L5 runs (+2.3% of a ~14.5 ms fake-provider request), inside the
  run-to-run noise (0.5–0.6 ms); do not read it as a precise figure.
* **Turning it on restarts the service**, which clears the in-memory Conversation store.
* `conversation_id` appears in other (existing) log lines; it is not in the latency record. See
  [the issue note](../docs/proposals/m10-issue-conversation-id-in-logs.md).

### LLM token usage records (`DASK_USAGE_LOG_ENABLED`)

Optional and **off by default** ([ADR-021](../docs/adr/ADR-021-llm-token-usage-collection.md),
Proposed). Set `DASK_USAGE_LOG_ENABLED=true` in `/etc/dask/dask.env` and restart to turn it on (a
restart clears an in-memory conversation store). With it on, every provider call made for a chat
request writes one JSON log record: `logger` `dask.usage`, `message` `llm token usage`, the
request's `request_id`, a per-call `call_id`, `purpose` (`GENERATION` or `CONTEXTUALIZE`), `model`,
`outcome` (`SUCCEEDED`/`FAILED`) and `usage_status`:

| `usage_status` | meaning | token fields |
|---|---|---|
| `REPORTED` | a response arrived with counts | `input_tokens`, `output_tokens`, `cached_tokens` (omitted if the provider did not say) |
| `UNAVAILABLE` | a response arrived without usable counts | none |
| `NO_RESPONSE` | no response was seen (failed first, or the adapter does not report) | none |

A call that gets a response and then fails (truncated, refused) still carries its counts. A request
that makes no provider call (insufficient evidence, a replay, a structured answer) writes nothing.
Missing counts are **omitted, never written as 0**: treat `UNAVAILABLE` and `NO_RESPONSE` as unknown
spend, not as free. It needs `DASK_LOG_FORMAT=json`, and it is written even when `DASK_LOG_LEVEL` is
`WARNING`. Records hold no question, prompt, answer, document text, identifier or key.

**This is observability, not a ledger.** journald rate-limits and vacuums, a record can be lost, and
nothing counts what was lost: do not derive a monthly spending limit from these lines. The durable
store is the usage ledger below. Rollback: unset the variable and restart.

### Usage ledger (`DASK_USAGE_LEDGER_ENABLED`) — not approved for production

Optional, **off by default** and **not approved for the operating environment**
([ADR-022](../docs/adr/ADR-022-llm-usage-ledger-and-cost-aggregation.md), Proposed). With it on, every
provider call also appends one row to `llm_usage_ledger` in the Conversation database (its own small
pool). It needs `DASK_CONVERSATION_STORE=postgres` and a database at **exactly revision `0003`**; the
service refuses to start otherwise and never falls back to the log. Applying `0003` to the operating
database is a separate approval (ADR-022 P-12): stop the service, take a backup, `alembic upgrade head`
as the owner role, `deploy/postgres/02_grants.sql`, `03_verify.sql`, then start a `0003` release. A
`0002` release refuses a `0003` database, and `downgrade` is refused once any row exists (go forward only).

The runtime role holds `SELECT, INSERT` on the ledger and `SELECT` on the price and rate tables; it
can never `UPDATE`, `DELETE` or `TRUNCATE` them, and triggers refuse those even for the owner. **No price
is built in or seeded**: a call with no registered price is counted as unknown spend, not as free.
Register an official price or rate as the owner role with `deploy/postgres/04_register_price.sql` /
`05_register_fx_rate.sql` (each needs an https `source_url`). A write that fails never fails a request, so
the ledger is a **lower bound** of spend; read it only through `UsageLedgerReader.monthly_spend`
(Asia/Seoul calendar month; differs from OpenAI's invoice) and check `write_health()` before trusting it.
Rollback: unset the variable and restart.

### Releasing one stranded Conversation turn (ADR-017 R1)

Only for the PostgreSQL Conversation store (`DASK_CONVERSATION_STORE=postgres`). The
tool reads the service's own `DASK_*` settings, so it keeps the service's refusals:
the environment allow-list, the production URL rules and the `dask.environment` database
marker (a `production` run needs a `production`-marked database). It changes **one** turn and only with the
service stopped; there is no force option and no way to run it against a live service.

Use it only when exactly one turn must be failed and the others left as they are, for
example to inspect them first. If that is not needed, step 1 + step 7 alone are enough:
the restart recovers every stranded turn by itself (see step 7).

All tool commands below run as the service user with the service's environment:

```bash
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; cd /opt/dask/current; \
   exec .venv/bin/python -m dask.admin.recover_turn --conversation-id <C> --turn-id <T> [options]'
```

1. **Stop the service.** `systemctl stop dask` (not `restart`).
2. **Confirm the process and the instance lock are gone.**
   `systemctl is-active dask` must print `inactive`, and
   `pgrep -af 'uvicorn.*dask.api.app'` must print nothing. The lock itself is checked by
   the dry run in step 3: `instance_lock_held_by_pid` must be `null`. A number means
   a D-ask process still holds the database; stop it, do not continue.
3. **Dry run** (the default, no `--execute`): the exact command above with
   `--conversation-id <C> --turn-id <T>`. It changes nothing and takes no lock.
4. **Check the target and read the fingerprint.** The JSON shows `outcome: DRY_RUN`,
   `status: PROCESSING`, `has_claim: true`, the user/assistant message counts
   (normally `1` and `0`), `instance_lock_held_by_pid: null` and `claim_fingerprint`
   (12 hex characters, a hash of the claim — never the claim itself). Any other status or
   `found: false` exits `3`: there is nothing to recover, stop here.
5. **Execute, explicitly.** Add `--execute --expect-claim-fingerprint <fingerprint from
   step 4>`. Without the fingerprint the tool refuses (exit `4`). If the turn's status or
   claim changed since the dry run, nothing is changed (`CLAIM_CHANGED`, exit `4`): start
   again at step 3.
6. **Verify the database state.** Expect `outcome: RELEASED`, exit `0`. Run the dry run
   again: it must now report `status: FAILED`, `has_claim: false`, exit `3`
   (`NOTHING_TO_RECOVER`), with the same user message count and an assistant count of
   `0`. Other turns are untouched.
7. **Start the service.** `systemctl start dask`. **Start-up recovery runs on every
   start and fails every remaining `PROCESSING` turn in the database automatically**
   (USER messages stay, no answer is created), including the ones step 5 deliberately left.
   Finish any inspection of those before this step.
8. **Verify the API.** `scripts/deploy/smoke.py` must pass, and the same `turn_id`
   with the same query now returns the answer (`200`) instead of `409 TURN_IN_PROGRESS`.

| Exit | Meaning |
|---|---|
| `0` | done (or a dry run that found a `PROCESSING` turn) |
| `1` | configuration or database error; nothing changed |
| `2` | usage error (missing option) |
| `3` | nothing to recover: no such conversation or turn, or the turn is not `PROCESSING` |
| `4` | refused: the instance lock is held (service or another tool is running), the fingerprint is missing, or it no longer matches |

A refusal because the lock is held means a D-ask instance is alive: return to step 1.
Every run writes one structured audit line to stderr (identifiers, OS user, mode,
outcome); questions, answers, claim tokens and credentials never appear in the output.
