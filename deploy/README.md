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
/etc/dask/neis.env           NEIS_API_KEY only, for the snapshot refresh (root:<service-group> 0640)
/var/lib/dask/
  neis-cache/                NEIS snapshots (meals, schedule), status files, .refresh.lock (service-user-owned)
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
is exactly revision `0004` (`0003` before M11-4, ADR-023; `0002` before M11-3, ADR-022), and the connecting role is the least-privileged runtime role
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
| `REQUIRED_WITH_THE_BUDGET_GUARD` | **from the M11-4 release on, a production process with a provider refuses to start without the monthly budget guard** (see "Monthly budget guard"): `DASK_BUDGET_GUARD_MODE` (`SHADOW` or `ENFORCE`), `DASK_USAGE_LEDGER_ENABLED=true`, `DASK_CONVERSATION_STORE=postgres`, `DASK_BUDGET_MONTHLY_KRW`, `DASK_BUDGET_KRW_PER_USD_CEILING`, `DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD`, `DASK_BUDGET_SERVICE_TIER_POLICY` — the last three have **no default** and are not decided in this repository. Not approved for the operating environment: do not deploy that release until the roll-out (ADR-023 §3.6, gate G-1 and G-2) is. |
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
`serving_policy=` line reads `documents=18; excluded=9; active=15; superseded=3; served=6`
(not `active=18; superseded=0; served=9`), that the environment file has
`DASK_CORPUS_ACTIVE_ONLY=true`, and that the start-up log's `indexed_document_count` is 6.
(M7-12 registered one served document, so those values were 17/8/14/3/6. M7-13 then registered the
2026 textbook list and held it at once by `POLICY_HOLD`: `documents` and `excluded` and `active` each
rise by one, `served` stays 6. **The exclusion file changed, so the declaration hash and the operator
pin changed too**: the pin is now `a75873ba50a5200a21ceb72f8f4bc6502c571ec16088fda8b57665ff411445e7`
(it was `85f3c74a…`). An environment file that still holds the old pin is refused with `P9`; the
operator must approve the new value before the next deployment of this package.)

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
pool). It needs `DASK_CONVERSATION_STORE=postgres` and a database at **exactly revision `0004`**; the
service refuses to start otherwise and never falls back to the log. Applying `0004` to the operating
database is a separate approval (ADR-022 P-12): stop the service, take a backup, `alembic upgrade head`
as the owner role, `deploy/postgres/02_grants.sql`, `03_verify.sql`, then start a `0004` release. A
`0003` release refuses a `0004` database, and `downgrade` is refused once a price, rate, ledger row or guard record exists (go
forward only; see "Rolling back").

The runtime role holds `SELECT, INSERT` on the ledger and `SELECT` on the price and rate tables; it
can never `UPDATE`, `DELETE` or `TRUNCATE` them, and triggers refuse those even for the owner. **No price
is built in or seeded**: a call with no registered price is counted as unknown spend, not as free.
Register an official price or rate as the owner role with `deploy/postgres/04_register_price.sql` /
`05_register_fx_rate.sql` (each needs an https `source_url`). A write that fails never fails a request, so
the ledger is a **lower bound** of spend; read it only through `UsageLedgerReader.monthly_spend`
(Asia/Seoul calendar month; differs from OpenAI's invoice) and check `write_health()` before trusting it.
Rollback: unset the variable and restart.

### Monthly budget guard (`DASK_BUDGET_GUARD_MODE`) — not approved for production

([ADR-023](../docs/adr/ADR-023-monthly-budget-guard.md), Proposed; M11-4.) A reservation in front of every paid
provider call, so that one month cannot spend more than the budget. **Off by default** (`OFF`: the process is
exactly what it was before the guard existed). **Not approved for the operating environment**: it needs the G-1
probe (real model, snapshot support, price) and a separate activation approval (G-2); nothing here has been
applied to the operating database, and `/opt/dask/current` is untouched.

| Variable | Meaning |
|---|---|
| `DASK_BUDGET_GUARD_MODE` | `OFF` (default), `SHADOW` or `ENFORCE`. The mode is written to the database at every start; the state the guard is in is derived from those rows and the database clock (`SHADOW` is `SHADOW_EXPIRED` after seven days of a run that began in `SHADOW`, or at once after `ENFORCE`). |
| `DASK_BUDGET_MONTHLY_KRW` | the month's budget. **Production must state it**; elsewhere 5000 (the ADR's budget). The guard stops at `DASK_BUDGET_USABLE_RATIO` (default `0.9`) of it. |
| `DASK_BUDGET_KRW_PER_USD_CEILING` | **no default.** The KRW per USD the guard converts at. |
| `DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD` | **no default.** What a ledger row nobody reserved is charged when it cannot be priced. |
| `DASK_BUDGET_SERVICE_TIER_POLICY` | **no default.** `PINNED_DEFAULT` (the adapter asks for `service_tier="default"`) or `PROJECT_ATTESTED_DEFAULT` (with `DASK_BUDGET_TIER_ATTESTATION_BY`, `…_CHECKED_AT`, `…_EVIDENCE_URLS`: a dated statement with evidence, valid 35 days). The price row in the database must attest the same policy. |

**The process does not start** (the message names the variable, never a value) when `SHADOW`/`ENFORCE` lacks the
model (`DASK_GENERATION_MODEL`), the ledger (`DASK_USAGE_LEDGER_ENABLED=true`), the PostgreSQL store, the ceiling, the
penalty or the service-tier declaration, or — in production — the monthly budget; when a number is not a finite
decimal below 1e12 with at most 10 decimal places; when the database is not at the exact schema revision or is
marked for another environment; when the provider adapter could be called without a reservation or uses another
tier policy than the one declared. **In production it also does not start** with the guard `OFF`, and when the model
has no registered price or no valid attestation (`PRICE_MISSING`, `ASSUMPTION_UNVERIFIED`: register them first with
`deploy/postgres/04_register_price.sql`). Any other reason the guard is not ready (no checkpoint yet, a stale
reconciliation, a bypass) does not stop the start: a `SHADOW` guard exists to run through them, and `ENFORCE` refuses
calls while it is not ready. At start-up the log says which: `budget guard ready: state=ENFORCE ready=true`, or
`… NOT READY … blocking=…`; an expired window is never printed as `ENFORCE`.

**What a caller sees.** A call the guard refuses is `503 BUDGET_BLOCKED` with a fixed message and no
`Retry-After` (api-specification §7.2); the turn is `FAILED` and the same `turn_id` can be sent again. Answers that need no model
(no evidence, a replay of a completed turn), `/health`, the Document API and Conversation reads are unaffected. The
provider's own 429 stays `INTERNAL_ERROR`. In `SHADOW` a call the checks would have refused is served and logged
(`budget would block`); a call whose reservation **cannot be recorded** is refused in every mode.

**Reading the guard: `scripts/budget_report.py` (read-only).** Run it with the service's own settings, as the service
user, so that it reads the same `DASK_*` values the process does. It starts no epoch, writes nothing, takes no lock, never
reaches the provider and never reads its key, and needs only `SELECT` on the guard's tables (point `DASK_DATABASE_URL` at a
read-only role if you have one). It prints no connection string, key, prompt, question, answer or call id.

```bash
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; cd /opt/dask/current; \
   exec .venv/bin/python scripts/budget_report.py [--month YYYY-MM] [--json] [--readiness] [--journal-callids FILE]'
```

One report, taken at one snapshot and one instant: the state (never `ready=true` for a guard that is not ready, never
`ENFORCE` for an expired SHADOW window), the SHADOW window (opened, ends, left), the budget and the usable limit, what has
been spent and what is left, the reservations still unsettled (settled / in flight / orphan, with the cause of each orphan,
the amount in USD and KRW and its share of the limit), the checkpoint and why an observation was ignored, the
reconciliation clock (10 days warn, 14 block), coverage and the ledger rows nobody reserved, every priced model's price and
attestation ages and any violated invariant (I1-I4), and the starts with the configuration fingerprint now and at the last
start. `--readiness` prints only whether the guard can enforce and why not; `--journal-callids FILE` counts the orphans
whose call id appears in FILE (`journalctl … | grep 'ledger write failed' > FILE`; the ids are never printed).

| Exit | Meaning |
|---|---|
| `0` | nothing to look at |
| `10` | worth a look: reconciliation due or stale, calls the adapter refused before any request (`NOT_SENT_CALLS`), little or no budget left, orphans at 5% of the month's reservations or more, an ended SHADOW window |
| `20` | should not happen: an invariant violated, a ledger row nobody reserved, the provider's figure above the guard's, a call that cost more than its reservation |
| `11` | `--readiness` only: the guard is not ready (in a report, `ready=false` is a state, not an anomaly) |
| `2` | the command line is wrong |
| `30` `31` `40` `41` `42` `43` `50` | the report could not be made: `CONFIG_INVALID`, `GUARD_OFF`, `DATABASE_UNAVAILABLE`, `PERMISSION_DENIED`, `DATABASE_MISMATCH`, `TIMEOUT`, `INTERNAL_ERROR` (the kind only; never the database's own words) |

Example (a test database; the figures are test values):

```
STATE       ENFORCE ready=false NOT READY blocking=BYPASS_SUSPECTED
            not ready because: BYPASS_SUSPECTED
BUDGET      5000 KRW x 0.9 usable = 4500 KRW (3 USD at 1500 KRW/USD; ceiling only)
            spent 227.02 KRW (5.04%), remaining 4272.98 KRW
HELD        4 reservations: 0 settled, 2 in flight, 2 orphan (50.0%); held 0.151224 USD
            orphans hold 0.075612 USD = 113.42 KRW (2.52% of the limit); oldest 0d 5h 0m
              LEDGER_NO_RESPONSE_FAILED: 1 (0.037806 USD)
              NO_ROW_AFTER_RESTART: 1 (0.037806 USD)
SIGNALS     anomalies: BYPASS_SUSPECTED
            warnings:  ORPHAN_RATIO_HIGH
EXIT        20
```

**The preflight (`ExecStartPre`, M11-4 S11).** `scripts/deploy/preflight.py` has a `monthly budget guard` check that
takes the same three steps the service takes before it builds anything, with the same code: `load_settings` (every missing
or malformed budget value, with the variable named), `require_budget_guard_for_serving` (production with a provider needs
`SHADOW` or `ENFORCE` and the ledger on) and `build_budget_guard(start=False)` (database marker, exact revision `0004`, the
least-privileged runtime role, and in production a registered, attested price for the model) — the last one opens one
short read-only connection with the runtime role and **records no epoch**. It runs **after** the `conversation database
socket` check and connects only if that check passed: through a socket directory the host does not trust it makes no connection
at all (the check then fails with "database check not run"), so the runtime role's login is never offered to whoever
placed a socket there. A host that passes it is not refused by the
service for these reasons; a host that fails it does not start, and the failure ends with the gate (below). It needs the
database URL in its environment, so run it as the service user with both `EnvironmentFile`s (see
`deploy/postgres-activation-readiness.md`). What it cannot check is a decision: it has no record of the G-1 probe or of the
G-2 approval to read, so those stay a human step of the deployment (below).

**Switching it off.** In production there is none, by design: `OFF` is refused with a provider, and `SHADOW` after an
`ENFORCE` start is `SHADOW_EXPIRED` (it enforces). The levers are the configuration the guard reads: a higher
`DASK_BUDGET_MONTHLY_KRW`, a newer price row, a reconciliation observation (`06_register_budget_observation.sql`).
Going back to a release without the guard is refused by the schema (a `0003` release refuses a `0004` database): see
"Rolling back" below. No environment variable, flag or script forces the guard off, and none is to be added without a
product decision (ADR-023 §3.11, D-S11-1).

### Monthly budget guard — runbook (M11-4 S11)

**Do not deploy this release to production before the G-1 probe has passed and the G-2 production-activation approval is
recorded.** This release refuses to start a production process that talks to a provider without the guard, so an
environment file without the guard's values leaves the service down (the preflight says so first). Everything below was
rehearsed on a disposable PostgreSQL with a fake LLM and **test values**; no value in this repository is a production value,
and none is to be copied into an environment file.

**What is not decided (and is therefore not in any file here).** The production model and its dated snapshot (P-22), the
exchange-rate ceiling, the penalty for a call nobody reserved, the service-tier policy and its evidence, the production
price and attestation rows, the monthly budget, and whether migration `0004` has been applied to the production database
(it has not). All of them are G-1/G-2 outputs. A deployment that has them is the one the preflight accepts; one that does
not has nothing to enter.

**Gate check before a production deployment** (a person ticks these; nothing reads them):

1. G-1 completed and judged (`docs/proposals/m11-4-budget-guard-probe-plan.md` §6, SC-1..SC-10), with the model snapshot,
   the price and the tier evidence it produced recorded where the operator can cite them.
2. G-2 approval recorded (ADR-023 P-12), naming the release, the budget, the ceiling and the penalty.
3. Backup of the production database taken **before** `alembic upgrade head` **and before the first price or exchange-rate
   registration** (it is the only way back once either has happened — see "Rolling back"; the way to the release now in
   production closes at the first registered price, not at the first provider call).
4. `alembic upgrade head` as the owner role, `deploy/postgres/02_grants.sql`, `03_verify.sql`; then
   `04_register_price.sql` with the attestation for the model; the environment file with the guard's values.
5. The preflight passes as the service user; `budget_report.py --readiness` reads the production database.

**Activation, in the order that was rehearsed** (`tests_app/test_budget_rehearsal.py`; time is moved on a fixed timeline):

| # | Step | Check |
|---|---|---|
| 1 | settings in the environment file | preflight `monthly budget guard` passes; no epoch yet |
| 2 | migration `0004` as the owner | `03_verify.sql`; the preflight no longer reports the revision |
| 3 | price + attestation (`04_register_price.sql`) | `budget_report.py --readiness` has no `PRICE_MISSING` / `ASSUMPTION_*` |
| 4 | start in `SHADOW` | one `SHADOW` epoch; `enforce_ready=false blocking=COVERAGE_GAP` until a checkpoint |
| 5-6 | calls are served; each is reserved and settled by the ledger row of the same call | the report shows every reservation `settled`, none orphan |
| 7 | the provider's figure at a cutoff after the first epoch, observed ≥ 24 h later (`06_register_budget_observation.sql`); then **every month** (see "Monthly reconciliation") | `--readiness` exit 0, `SHADOW … enforce_ready=true` |
| 8 | restart with `DASK_BUDGET_GUARD_MODE=ENFORCE`, inside the 7-day `SHADOW` window | `ENFORCE ready=true` |
| 9-12 | an ordinary call is admitted; a call over the budget is `503 BUDGET_BLOCKED`; `/health` and Conversation reads still work | report: budget, remaining |
| 13 | restart | the mode, the history and the spend are what they were |
| 14 | `budget_report.py` | exit 0; no anomaly, no warning |

Not calling the checkpoint in time is not an accident that can be talked away: after the 7-day `SHADOW` window a guard that
is not ready blocks the calls (`SHADOW_EXPIRED`), and the reconciliation blocks at 14 days.

**Failure runbook.** Each row was reproduced on a disposable database and recovered with the lever named
(`tests_app/test_budget_recovery.py`). "Auto" is whether the guard recovers without anyone doing anything.

| # | Failure | What the callers see | Diagnose (`budget_report.py`) | Recover | Re-verify | Auto | Operator |
|---|---|---|---|---|---|---|---|
| R1 | a required setting missing or malformed | the service does not start; the preflight fails | exit 30 `CONFIG_INVALID`, names the variable | set it (the preflight message and `load_settings` name it) | preflight passes | no | yes |
| R2 | the model has no price row | `ENFORCE`: 503 `PRICE_MISSING`; `SHADOW`: served, logged | `--readiness` exit 11 `PRICE_MISSING` | `04_register_price.sql` as the owner | `--readiness` exit 0; the **running** process admits the next call | no | yes |
| R3a | the attestation is 35 days old (closed boundary) | 503 `ASSUMPTION_STALE` | `--readiness` names it; models section shows the age | a CHANGE row: same numbers, later `effective_from`, fresh attestation | ready; next call admitted | no | yes |
| R3b | the price was not re-checked (`source_checked_at` too old) | 503 `PRICE_STALE` | `--readiness` | the same CHANGE row with a new `source_checked_at` | as above | no | yes |
| R3c | the declared `DASK_BUDGET_SERVICE_TIER_POLICY` is not the one the price row attests | 503 `ASSUMPTION_UNVERIFIED` | `--readiness`; the production start is refused too | restore the setting, **or** register a row that attests the new policy | ready | no | yes |
| R3d | a settled call contradicts the attestation (I1-I4: tier, model, verification) | 503 `ASSUMPTION_VIOLATED` for that model | the report lists the invariants; exit 20 | find the cause; then a row with a **later** `effective_from` and a fresh attestation (a CORRECTION of the old row does not clear it) | ready | no | yes |
| R3e | the environment's own service-tier statement (`DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT`, policy `PROJECT_ATTESTED_DEFAULT`) is 35 days old or dated ahead | the service **does not start** and the preflight fails, naming the variable and "expired" / "dated in the future" (never the date). If it runs out *while serving*, the adapter refuses each call before any request: `500 INTERNAL_ERROR` (not `BUDGET_BLOCKED`), the provider is never reached, and each refused call is settled at **nothing** (`NOT_SENT`), so the month is not spent | the preflight message; in the report `orphans.not_sent` and the warning `NOT_SENT_CALLS` (exit 10) | check the project's tier again, then set `DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT` to the date you checked (and the evidence) and restart | preflight passes; the next call is sent | no | yes |
| R4a | no checkpoint in a month the guard did not see from its first second | 503 `COVERAGE_GAP` | `--readiness`; coverage section: `continuity_start` | `06_register_budget_observation.sql`: cutoff after the first epoch, observed ≥ 24 h after the cutoff | ready | no | yes |
| R4b | the reconciliation clock reaches 10 days (warning) / 14 days (block); it runs from the cutoff of the month's latest valid observation, or from the month's first instant | from 00:00 KST on the 11th (no observation yet this month) a `RECONCILIATION_DUE` warning; from the 15th 00:00 KST (age ≥ 14 days, closed) 503 `RECONCILIATION_STALE` | `--readiness --json`: `warnings` has `RECONCILIATION_DUE` (exit still 0); at the block `reasons` has `RECONCILIATION_STALE` (exit 11). The report's `reconciliation` section has `anchor`, `due_at`, `stale_at` | a newer observation (see "Monthly reconciliation") | the warning clears; `--readiness` exit 0 | no | yes |
| R5 | the guard's own record has a break (a start with the ledger off) | 503 `COVERAGE_GAP` | `continuity_start` is the first epoch after the break | a checkpoint with a cutoff after the break | ready | no | yes |
| R6 | a ledger row nobody reserved in the guarded run | 503 `BYPASS_SUSPECTED`; report exit 20 | `coverage.unreserved_rows`, anomaly `BYPASS_SUSPECTED` | find where it came from; then a checkpoint whose cutoff is after it. The row stays | exit 0 or 10 | no | yes |
| R7 | PostgreSQL cannot be reached | no call is made, in any mode: 503 `GUARD_UNAVAILABLE`; the service does not start | exit 40 `DATABASE_UNAVAILABLE` (never the address) | bring the database back; the process reconnects by itself | `--readiness` | **yes** | only for the database |
| R8 | the month's budget is exhausted | 503 `BUDGET_EXHAUSTED`; non-model answers still work | `budget.exhausted`, remaining | raise `DASK_BUDGET_MONTHLY_KRW` and restart (a decision about money), **or** the next month (Asia/Seoul) | next call admitted | **yes**, at the month end | for a higher budget |
| R9 | unsettled reservations grow | each is counted at its worst case until the month ends; at the limit, R8 | `orphans` section by cause; warning `ORPHAN_RATIO_HIGH` | **no release exists** (reservations are append-only, for the owner too): raise the budget, or the month ends | — | month end only | budget |

**What is settled at nothing, and what is not (R3).** A call the adapter refused **before any request existed** — its own
prompt check, its own attestation check, its own admission check — is recorded as `NOT_SENT` and costs exactly nothing: its
reservation stops being held the moment the ledger row is written. This is never inferred. The adapter *says* it at those three
places, and the recorder believes it only if no request was ever begun for that call. Everything that can happen once a request is
handed to the provider's client — a timeout, a connection error, a 429, a 5xx, a 4xx, an authentication error, an unusable
response — stays what it was: the call **may** have reached the provider and been billed, so its reservation stays at the worst
case (an orphan, below). A provider outage therefore still spends the month at the worst case per failed call; a circuit breaker
for that is **not built** (open operational risk OR-2, ADR-023 R-14). The settlement is a ledger row written once and never
changed: a call already settled cannot become `NOT_SENT` afterwards, and a second `NOT_SENT` for the same call is the same row.

An orphan is a reservation with no ledger row after the 90-second wait. Find the cause first (`--journal-callids`); the
causes the guard distinguishes are in the report. If orphans keep appearing, the question is why calls die between the
reservation and their record, not how to release the reservations.

### Monthly reconciliation — a duty of every month

The guard's own record covers every call that went through it. The provider's figure for the dedicated key is the only
check on spending it did not see, so each month needs at least one **observation**: the provider's total for the month up to
a cutoff, read from the provider's usage page and entered with `deploy/postgres/06_register_budget_observation.sql` as
the owner role. Without it the guard blocks paid calls part-way through the month. This is **a monthly operating duty**, not
a one-time activation step.

**The clock, exactly** (per call, on the database's time; the month is the call's Asia/Seoul month):

| | |
|---|---|
| anchor | the **cutoff** of the month's latest valid observation; if there is none, the month's first instant (00:00 KST on the 1st). Last month's observations do not count: every month starts from its own first instant |
| age ≥ 10 days | warning `RECONCILIATION_DUE`. Nothing is blocked and `--readiness` still exits 0 |
| age ≥ 14 days | `RECONCILIATION_STALE`: `ENFORCE` (and an expired `SHADOW`) refuses every paid call with 503 `BUDGET_BLOCKED`; `SHADOW` serves and logs it. `--readiness` exits 11 |

Both limits are closed, so with no observation yet in a month the warning starts at **00:00 KST on the 11th** and the block at
**00:00 KST on the 15th**. Checked on a disposable database at 14th 23:59 KST (still a warning) and 15th 00:00 KST (blocked).

**What an observation buys.** It counts from its **cutoff**, not from the day it is entered, and it must be entered at least
24 hours after the cutoff (the provider's page lags), so each one extends the clock by at most 13 days. Two rules decide the
calendar: each observation must be **entered before the previous coverage ends** (the first before 00:00 KST on the 15th,
every later one before the previous cutoff + 14 days), and the **last cutoff must be on or after day (month length − 13)** so
that the coverage reaches the end of the month. A month of 28 to 31 days therefore needs two. Example (not enforced by
anything): cutoffs on the **11th** and the **23rd**, entered on the 12th and the 24th, which leaves one day to spare each time;
earlier is safer.

**Entering an observation: the times.** An observation has three instants. `cutoff_at` ends the interval the figure covers.
`observed_at` is when **you read** the provider's figure — a claim; it can never be later than the database clock, nor than the
moment the row is written down (`entered_at`, the database's own record). The registration script refuses an `observed_at` in
the future and a time without an explicit UTC offset (`+09:00`, `Z`), and writes nothing. So: read the figure first, then
register it with the time you read it, and write the offset. If the guard still shows an observation as ignored
(`budget_report.py`, "checkpoint ... ignored"), the names are `V2_NOT_SETTLED` (read less than 24 hours after the cutoff),
`V6_OBSERVED_IN_FUTURE`, `V7_OBSERVED_AFTER_ENTRY` and the others of ADR-023 §3.4. An ignored row stays on record and has used up
its cutoff (one row per month and cutoff), so enter the corrected reading with **another cutoff**. The entry time shows a claim
can be true, not how much of the provider's usage a figure covers: the figure is only as good as the person who read it.

**A periodic check.** Nothing in this repository runs it; whoever operates the service does (a calendar reminder, a
scheduler the operator sets up, or a monitoring probe). As the service user, with the service's environment:

```bash
# weekly, and every day from the 8th of the month
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/dask.env; set +a; cd /opt/dask/current; exec .venv/bin/python scripts/budget_report.py --readiness --json'
```

Read **`warnings`**, not just the exit code: `RECONCILIATION_DUE` appears with exit **0**, and exit **11** (with
`reasons: ["RECONCILIATION_STALE"]`) means the block has already begun. `budget_report.py --json` shows the dates:
`reconciliation.due_at`, `reconciliation.stale_at`, `reconciliation.seconds_until_stale`. Act when the warning is present or
fewer than three days remain (an observation needs the 24-hour lag plus the time to read and enter it).

**Open operational risk OR-1 — nothing alerts anyone.** No alert, timer, cron job or monitor for this is installed or
implemented by this repository (no alerting system has been built; it is outside the scope done so far). The signals that exist are:
a `budget warning` log line at most once per process and month, written only when a call arrives after the 10-day mark; the
`budget blocked` log lines and `503 BUDGET_BLOCKED` responses after the 14-day mark; and the Sentry report of a blocked call
(once per reason set per hour) **if** Sentry is configured. If nobody runs the periodic check, the first sign of a forgotten
observation is the LLM stopping on the 15th while the rest of the service stays up. It is not solved here.

### NEIS snapshot refresh (`dask-neis-refresh.timer`)

Structured meal and academic-schedule answers (`DASK_STRUCTURED_LOOKUP_ENABLED`) are read from
JSON snapshots in `/var/lib/dask/neis-cache`. The request path only reads them; it never calls NEIS and never
sees `NEIS_API_KEY`. A refresh job writes them: `scripts/neis_refresh.py refresh`, run by
`dask-neis-refresh.timer` at **06:00 and 18:00 Asia/Seoul** (`Persistent=true`, up to 120 s random delay).

What a run does: fetches the whole current academic year (March 1 – end of February) for `meals` and for
`schedule`, one dataset after the other, and replaces a snapshot only after fetch **and** parse succeeded
(temp file + fsync + atomic rename; format unchanged). The service re-reads the files on every request, so
**no `dask.service` restart is needed** — and none must be done for a refresh.
Freshness is judged on the last *successful* fetch: a warning after 48 h, answers refused after 7 days.

Failure behaviour (each dataset is independent):

| Situation | Snapshot | Status file | Exit |
|---|---|---|---|
| fetch/parse failure (outage, bad answer, wrong school) | untouched | `FAILED` + error code | `1` |
| write fails (`OSError`: full disk, permission) | untouched | `FAILED`, `SNAPSHOT_WRITE_FAILED`, `OSError (errno N)` — if the status file cannot be written either, a log line only | `1` |
| empty NEIS answer over a non-empty snapshot | untouched | `FAILED`, `EMPTY_REPLACEMENT_REFUSED` | `1` |
| meals ok, schedule fails (or the reverse) | the successful one is replaced | per dataset | `1` (unit shows failed) |
| `NEIS_API_KEY` missing/blank | untouched | untouched | `2`, no request, nothing created |
| another refresh holds the lock | untouched | untouched | `3`, no request (unit shows failed) |

The key is read from the environment only. There is no `--api-key` option; a wrong command line (an unknown
option, a bad value) is rejected with exit `2` and an error message in which every argument that is not a
known option or sub-command is replaced by `<redacted>`, so a key typed there by mistake is not echoed back.
It still sits in the shell history and in `ps` while the command runs — treat it as exposed and have it re-issued.

The other dataset is always attempted. The report is one JSON line per dataset on stdout
(`journalctl -u dask-neis-refresh`); a message is an error code or the exception type and errno, never the
request URL, the key or an OS message.

**Locking.** `refresh` takes a non-blocking `flock` on `/var/lib/dask/neis-cache/.refresh.lock` before any
request, so the timer and a manual run cannot overlap. The loser fetches nothing, changes nothing, logs
`WARNING refresh skipped: another refresh holds …` and exits `3`. The unit has **no** `SuccessExitStatus`:
a timer run that meets a manual run did not refresh anything, so systemd shows it as failed
(`Main process exited, code=exited, status=3`) and the journal line says why. That failure is expected and harmless
when a manual run was in progress and finished (the manual run did the work; the next slot is normal); it needs a look
only when it repeats, which points to a hung process holding the lock
(`fuser /var/lib/dask/neis-cache/.refresh.lock`). A manual run that meets the timer sees `3` in its shell and can
simply run again. The kernel releases the lock when the process ends, however it ends, so there is no stale lock
to clean up.
`meals`, `reconcile` (read-only commands) ignore the lock.

**Release note.** A release built before this change has no lock and no exit code `3`; the units still work
with it (only systemd prevents two timer runs from overlapping). Deploy a release that contains this
change for the lock and the write-failure handling.

#### Installation (operator; needs root; the service is not restarted)

Preconditions: the files below come from a release (or checkout) that contains this change — the
`deploy/systemd/dask-neis-refresh.*.in` templates and `deploy/neis.env.example` are new, so run the `install`/`sed`
commands from that tree if `/opt/dask/current` is still an older release. `/opt/dask/current` contains `scripts/neis_refresh.py` and its `.venv`;
`/var/lib/dask/neis-cache` exists and belongs to `<service-user>` (it does on this host). The key is issued by
NEIS Open API (open.neis.go.kr) and typed on the server — never into a shell command line or this repository.

```bash
# 1. The key file: a copy of the example, owner root, group the service group, mode 0640.
sudo install -o root -g <service-group> -m 0640 /opt/dask/current/deploy/neis.env.example /etc/dask/neis.env
sudoedit /etc/dask/neis.env            # type the key after NEIS_API_KEY= ; save
sudo ls -l /etc/dask/neis.env          # -rw-r----- root <service-group>
# dask.env is not touched.

# 2. Render the templates (same placeholders as dask.service.in) and verify them.
for u in service timer; do
  sed -e 's/@DASK_USER@/<service-user>/' -e 's/@DASK_GROUP@/<service-group>/' \
    /opt/dask/current/deploy/systemd/dask-neis-refresh.$u.in \
    | sudo tee /etc/systemd/system/dask-neis-refresh.$u >/dev/null
done
systemd-analyze verify /etc/systemd/system/dask-neis-refresh.service /etc/systemd/system/dask-neis-refresh.timer
systemd-analyze calendar '*-*-* 06,18:00:00 Asia/Seoul' --iterations=3
sudo systemctl daemon-reload

# 3. One run by hand through the unit (blocks until done), then look at the result.
sudo systemctl start dask-neis-refresh.service
systemctl status dask-neis-refresh.service --no-pager      # Result: success / status=0
journalctl -u dask-neis-refresh -n 20 --no-pager           # two JSON lines: UPDATED or UNCHANGED
ls -l /var/lib/dask/neis-cache                              # *.json 0600 <service-user>, .refresh.lock
sudo -u <service-user> /opt/dask/current/.venv/bin/python /opt/dask/current/scripts/neis_refresh.py \
  meals --cache-dir /var/lib/dask/neis-cache --today        # reads only, no key needed

# 4. Enable the timer.
sudo systemctl enable --now dask-neis-refresh.timer
systemctl list-timers dask-neis-refresh.timer --no-pager    # NEXT 06:00 or 18:00 KST
```

A manual refresh with the same environment as the unit (the key comes from the file, not from the command line):

```bash
sudo -u <service-user> /bin/bash -c \
  'set -a; . /etc/dask/neis.env; set +a; exec /opt/dask/current/.venv/bin/python \
   /opt/dask/current/scripts/neis_refresh.py refresh --cache-dir /var/lib/dask/neis-cache'
```

Checks after the first scheduled runs: `journalctl -u dask-neis-refresh --since today`;
`systemctl is-failed dask-neis-refresh.service`; the `last_success_at` inside
`/var/lib/dask/neis-cache/*.json` moves at each run (`UNCHANGED` still moves it).
A failed run needs no action unless it repeats: the previous snapshot keeps answering until the 7-day limit.

Rollback: `sudo systemctl disable --now dask-neis-refresh.timer`, remove the two unit files and
`sudo systemctl daemon-reload`; `/etc/dask/neis.env` and the snapshots can stay. `dask.service` is unaffected.

Not decided here: the first days of March (the academic-year window moves; if NEIS has nothing yet for the new
year, the run is refused as `EMPTY_REPLACEMENT_REFUSED` until it has), and an alert on a failed unit.

### Rolling back

**Which release is "the previous one".** The release running in production is **`e124beb`**
(`/opt/dask/current`). It serves exactly schema revision **`0002`**: its start-up check refuses any other revision. **The
production database was not contacted, so its actual revision is not verified; `0002` is a presumption** drawn from that
release. The series in this working tree sits on two revisions production has not been shown to have: `0003` (the usage
ledger, ADR-022, already on `main`) and `0004` (this guard). The way back from `0004` is therefore `0004 → 0003 → 0002`, and
it is the database that decides it, not the process.

Rehearsed with the real code of `e124beb` (`git archive`) against a disposable database, and — for the revision check
itself — in `tests_app/test_budget_rollback.py`:

| The database | `alembic downgrade 0002` | `e124beb` |
|---|---|---|
| presumed state today: `0002` | not needed | starts as before |
| upgraded to `0004`, **nothing recorded** | allowed; loses nothing; `upgrade head` returns the same schema | starts |
| upgraded, and **any** of: a registered price or exchange rate (`04_` / `05_register_*.sql`), a ledger row, a budget epoch, a reservation, an observation, an attested price row, a ledger row with its verification columns | **refused** (`cannot downgrade 0003 …` for prices, rates and ledger rows; `cannot downgrade 0004 …` for the guard's records); no option forces it | refuses the database |

The way closes at **the first** of those. Registering the price is a required step of the activation and comes before the
first start, so in practice **the way back closes at the first price registration**, earlier than the first provider call.
A release built for `0003` (what `main` is now) has the same rule one step earlier: it refuses a `0004` database, and a
`0003` database that already holds ledger, price or rate rows cannot go back to `0002`.

**Decision D-S11-4 (ADR-023): once `0004` holds records, do not roll back to the previous release.** The order of
preference is:

1. **A compatible fix release** — a release that requires the same revision `0004`, adds at most append-only schema
   changes, and is started on the existing data (it must derive the same state from the recorded epochs, reservations and
   observations; say in the release note where a rule that reads recorded rows changed).
2. **The levers of the failure runbook** (a price row, an observation, the budget) when the cause is data, not code.
3. **Limited operation** (below) while 1 or 2 is prepared.
4. **Restoring the backup taken before `alembic upgrade head`** — only on a **separate approval** by whoever owns the data:
   it loses every Conversation, ledger, reservation, price and observation row written since the backup.

Take that backup as a required step of the activation (gate check 3). The new release has no emergency "guard off":
production refuses `OFF`, and a guard that is not ready blocks calls on purpose. That is decided (D-S11-1), not an omission.

### Limited operation: stopping the LLM and keeping the rest (D-S11-1)

There is no switch that turns the guard off or lets calls through. When the model calls cannot be trusted and normal
recovery is not possible, **stop the LLM instead** and keep what needs no model:

**A. The guard starts (supported, rehearsed on a disposable database).** Set `DASK_BUDGET_MONTHLY_KRW=0` in the environment
file and restart. Every paid call is then refused with `503 BUDGET_BLOCKED` (nothing is sent to the provider, nothing is
reserved), while `/health`, the Document API, Conversation reads and deletes, a replay of a completed turn, and a question
the evidence cannot answer (`INSUFFICIENT_EVIDENCE`) keep working. To end it, restore the budget and restart; the change
appears in the guard's configuration history and never blocks by itself. This only ever tightens: do not use a larger value to
"let a few calls through" — that is a budget decision, not an emergency.

**B. The guard cannot start (not supported by this release).** A database that is not the one the guard requires (marker,
revision `0004`, runtime role) keeps the whole service down, including the parts that need no model. There is no supported way
to start a provider-less process by editing `ExecStart` (it is an untested half-process and the preflight refuses it). If this
case must be covered, it needs a design of its own — a deployment that has **no provider** (not a guard that is off), with its
own preflight, an approval record and a time limit (ADR-023 D-S11-1 B). Until then the answer is the fix release or the
backup, as above.

### Unsettled reservations: what the operator may and may not do (D-S11-2)

Never edit or delete a reservation (the schema refuses it, for the owner role too), and do not try to "correct" one with SQL.
What is possible today is **manual verification**: `budget_report.py` classifies each unsettled reservation by cause and
`--journal-callids FILE` counts how many have a logged write failure. Whether the first period of operation accepts this
manual check and the month-end holding of the amount (a reservation counts at its worst case until the month ends) is **an
open decision**, not assumed here. A dated, audited correction procedure is a follow-up design (ADR-023 D-S11-2).

### Machine check of the G-1/G-2 record (D-S11-3, design only)

Direction approved, **not implemented**. Until it exists, the gate check above is a person's checklist, and the preflight
cannot tell a real value from a test value. The requirements are R-D3-1..7 in ADR-023 §3.11.

### What to watch (D-S11-5)

A refused start still records an epoch (the epoch is written before the readiness decision), and so does any start that
fails **after** the guard is opened — the guard is opened before the embedding model is loaded and the corpus indexed, so a
model-load or GPU failure leaves one epoch per attempt. The unit restarts on failure every 15 seconds
(`Restart=on-failure`, `RestartSec=15s`) and its start-limit (5 starts in 10 seconds) never trips at that rate, so a
persistent failure after the guard opened is a loop that writes epochs without end. The preflight stops only what it can
see before the service starts (settings, database, price, socket), not those. Watch for an abnormal pile-up rather than the
epochs themselves: many starts in a short time, the same refusal repeated, or an epoch whose mode differs from the
environment file (`budget_report.py --epochs`). No threshold is set here; operating frequencies have not been measured.
A pile-up no longer slows a reservation: the guard reads **one** epoch of the history (the first of the current run, through
two index probes), measured at about 1 ms from one epoch to a million (before: 233 ms at 100,000, and a read that could not finish
within the statement timeout at a million). The epochs still accumulate — they are append-only — so a loop is still a thing to
notice and stop, only no longer a thing that stops the service (ADR-023 rev 17, review finding F-B, fixed).

### The preflight's database connection: conditions of the approval (D-S11-6)

With the guard on, the preflight opens one read-only connection with the **runtime role**. The approval is conditional on:
least privilege (the role the service uses; the owner and superuser are refused), bounded time (connect, statement, lock and
pool timeouts; **no overall limit yet**, review item C-9), the connection closed on every path, no secret, address, role or
database name in any output, fail-closed on any error, and the preflight running as the service user. The database role is
verified by code; the **operating-system service user** is only by procedure (run it as the service user with both
`EnvironmentFile`s) and is a partially met condition (review item C-10).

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
