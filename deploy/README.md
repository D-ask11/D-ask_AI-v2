# Host-native deployment

This is the canonical host-native runtime for one Ubuntu/NVIDIA host. M5-3-5
adds ADR-005/007/008 application controls, but the service is **not approved for
anonymous public traffic** until the actual Cloudflare ingress excludes
`/health`, production secret/origin values are injected, and server validation
passes.

## Host layout

```text
/opt/dask/
  python/                   shared uv-managed CPython 3.12 and 3.10 installs
  releases/<revision>/       code + release-local .venv (prepared off-line from service)
  current -> releases/<revision>
  previous -> releases/<previous-revision>
/etc/dask/dask.env           secrets and runtime configuration
/var/lib/dask/
  corpus/pilot-v0.1/         manifest.jsonl, corpus-scope.yaml, byte-preserved raw/
  huggingface/               shared frozen-model cache
  triton-cache/              writable Triton kernel cache (service-owned)
  parser/p0/.venv/           separate pinned pyhwp interpreter
```

Logs go to journald; there is no `/var/log/dask`. Conversation, message,
turn/idempotency, uploaded-document, and in-memory index state is process-local
and is lost on restart, deployment, or rollback. Corpus and model-cache storage
does not change that limitation.

The repository does not know the server account name. In the commands below,
`<service-user>` and `<service-group>` are installation inputs. Give that
account read/traverse access to releases, corpus, model cache, parser runtime,
and `/etc/dask/dask.env`; do not give it permission to edit releases or the
environment file.

## Runtime and environment contract

Provision the main CPython 3.12 and parser CPython 3.10 runtimes in the shared,
service-readable `/opt/dask/python` tree. With the repository's uv 0.12 command
contract, a privileged provisioning step is:

```bash
UV_PYTHON_INSTALL_DIR=/opt/dask/python uv python install --managed-python 3.12 3.10
```

Do not install either runtime under an operator's home or `/root`. Give the
service account read/traverse access to `/opt/dask/python`, but not write
access. Prepare each release without touching the live release, require the
already-provisioned managed CPython 3.12, and forbid an implicit download:

```bash
cd /opt/dask/releases/<revision>
UV_PYTHON_INSTALL_DIR=/opt/dask/python UV_MANAGED_PYTHON=1 \
  UV_PYTHON_DOWNLOADS=never uv sync --python 3.12 --frozen --no-dev \
  --extra runtime --extra embedding --extra generation-openai
```

`runtime` owns Uvicorn; the other two extras own the frozen embedding runtime
and OpenAI SDK. `--frozen` refuses lock drift. Dependency installation ends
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

| Class | Variables |
|---|---|
| `REQUIRED` | `OPENAI_API_KEY`, `DASK_GENERATION_MODEL`, `DASK_ADMIN_BEARER_SECRET` (ADR-007 shape; never print the value) |
| `REQUIRED_FOR_PILOT` | `DASK_RETRIEVAL_MODE=DENSE`, `DASK_EMBEDDING_CANDIDATE_ID=kanana-nano-2-1b-embedding`, `DASK_EMBEDDING_DEVICE=cuda`, `DASK_EMBEDDING_CACHE_DIR` / `HF_HOME` (same absolute path), `DASK_EMBEDDING_LOCAL_FILES_ONLY=true`, `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`, `TRITON_CACHE_DIR` (absolute, writable directory), `DASK_CORPUS_MANIFEST_PATH` (absolute), `DASK_PDFTOTEXT_PATH` (absolute), `DASK_HWP_PYTHON_PATH` (absolute), `DASK_PUBLIC_RATE_LIMIT_REQUESTS=60`, `DASK_PUBLIC_RATE_LIMIT_WINDOW_SECONDS=60`, `DASK_DOCUMENT_UPLOAD_MAX_BYTES=10485760`, non-empty canonical exact `DASK_CORS_ALLOW_ORIGINS` |
| `OPTIONAL_WITH_SAFE_DEFAULT` | generation timeout/output-token limits, log level/format |
| `OPTIONAL_OPERATIONAL` | none for the production Pilot; `DASK_ENVIRONMENT=production` and the actual frontend origin are deployment-required inputs |

The preflight reports `OPENAI_API_KEY: SET` and the admin secret as `VALID` only.
Neither the unit nor any tracked file contains a secret value. It also rejects
an empty/non-canonical production CORS origin or rate/upload values that differ
from ADR-008's Pilot contract.

## Provision shared inputs

The host must provide an NVIDIA driver usable by the locked PyTorch build and
exactly `pdftotext 22.02.0`. Installing a distro package is acceptable only if
its version probe matches; preflight refuses other versions.

Keep pyhwp separate from the application environment. Create it from the
already-provisioned shared managed CPython 3.10, without allowing uv to select
a system/home interpreter or download another runtime:

```bash
UV_PYTHON_INSTALL_DIR=/opt/dask/python UV_MANAGED_PYTHON=1 \
  UV_PYTHON_DOWNLOADS=never uv venv --python 3.10 --seed \
  /var/lib/dask/parser/p0/.venv
/var/lib/dask/parser/p0/.venv/bin/python -m pip install --require-hashes -r requirements-p0.lock
/var/lib/dask/parser/p0/.venv/bin/python -m pip check
```

`requirements-p0.lock` remains the CPython 3.10/Linux x86_64 lock and pins
pyhwp 0.1b15; do not regenerate it for 3.12. `DASK_HWP_PYTHON_PATH` must remain
`/var/lib/dask/parser/p0/.venv/bin/python`. Preflight rejects that environment
unless its interpreter reports CPython 3.10 and pyhwp 0.1b15.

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
3. Run preflight against B using the shared environment/corpus/cache/parser.
4. Set `previous` to the target currently referenced by `current`.
5. Atomically replace `current` with a symlink to B.
6. `systemctl restart dask`; wait for the expensive factory bootstrap.
7. Run `.venv/bin/python scripts/deploy/smoke.py` from `current`.

If startup or smoke fails, atomically replace `current` with the release named
by `previous`, restart, and rerun the health smoke. Do not modify shared raw
corpus to make a release pass. Both rollout and rollback restart the process and
therefore lose all process-local state.

`GET /health` returning HTTP 200 with `status=ok` proves process liveness only;
it is not continuous dependency readiness and does not exercise paid OpenAI
generation.

The public Cloudflare/reverse-proxy ingress must use an explicit route allowlist
and must not forward `/health` or a wildcard fallback to this listener. The
application intentionally leaves `/health` credential-free for the localhost
systemd smoke. M5-3-5 application tests therefore do not prove this network
gate; validate the actual tunnel routing on the production server before public
release.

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
