# macOS host notes (MacBook server, M12-0)

`deploy/README.md` is the canonical runtime for one Ubuntu/NVIDIA host and stays that way. This
directory holds only what a macOS host needs on top of it. The decision record is the ADR-006
addendum (M12-0, not yet written).

## `pdftotext 22.02.0`

The P0 parser refuses any other version (`P0-compatible parsing requires pdftotext 22.02.0`),
and Homebrew's poppler is newer (26.12.0 when this was written). Build the pinned version into a
user-owned prefix instead of replacing Homebrew's:

```sh
deploy/macos/build_poppler.sh                 # about 20 s on an Apple M5
~/.local/opt/poppler-22.02.0/bin/pdftotext -v # pdftotext version 22.02.0
```

Then point the service at it in the environment file:

```sh
DASK_PDFTOTEXT_PATH=/Users/<user>/.local/opt/poppler-22.02.0/bin/pdftotext
```

Set `DASK_POPPLER_PREFIX` to install somewhere else. The script verifies the installed version and
the source tarball's SHA-256. That SHA-256 was recorded from the first download on 2026-12-22; it
guards against the file changing, but it was not compared with an upstream-published checksum.

### What was checked

- Parsing the six Pilot PDFs with this build reproduces all 157 PDF chunks of
  `evaluation/chunked/pilot-v0.1/c0/chunks/common.json` byte for byte. The HWP document (2 chunks)
  was not part of that comparison.
- With this `pdftotext` first on `PATH`, `tests_app/test_active_selection.py`,
  `test_runtime_composition.py` and `test_document_api.py` pass (202 passed, 1 skipped); with
  Homebrew's 26.12.0 the last two failed on the version check.

### Local tests

To run the test suite on this Mac, put the build first on `PATH`:

```sh
PATH=$HOME/.local/opt/poppler-22.02.0/bin:$PATH .venv/bin/python -m pytest tests_app
```

## MPS retrieval quality against the recorded CUDA run (M12-0)

`scripts/mps_dense_check.py` runs the production Dense stack on a chosen device and compares it
with the recorded canonical run `evaluation/results/p2-final-dense-kanana-c0-ff55b9e0.json`
(RTX 4090). It is a diagnostic, not a benchmark run: the canonical runner refuses any host except
the ADR-001 §4.5 reference hardware, and this script has no manifest and no latency passes.

```sh
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
DASK_PDFTOTEXT_PATH=$HOME/.local/opt/poppler-22.02.0/bin/pdftotext \
.venv/bin/python -m scripts.mps_dense_check --device mps --cache-dir $HOME/.cache/huggingface/hub
```

Result on an Apple M5 (2026-12-23), `mps`, `pdftotext 22.02.0`:

| Compared with the CUDA run | Result |
|---|---|
| chunks vs the frozen C0 payload | 159 chunks, matches |
| full document ranking, 12 evaluable Golden items | 12/12 identical |
| representative chunk of every ranked row | 84/84 identical |
| largest score difference | 3.1e-07 |
| whole metrics block (MRR 0.9444, Sufficiency@1/3/5, Recall) | identical |

What this does not show: the 12 evaluable items are all of Golden v1 that this corpus can
answer, so it says nothing about questions outside them; latency, concurrent load and a larger
corpus are not covered (measured separately: query p50 about 130 ms on MPS against about 15 ms on
the 4090, ADR-001 §4.4).

## Host layout and start-up (M12-0)

The Ubuntu layout of `deploy/README.md` is kept, owned by the one user instead of a service
account, and launchd replaces systemd:

```text
/opt/dask/python/                 uv-managed CPython 3.12 (the preflight requires the base interpreter here)
/opt/dask/releases/<revision>/    code + release-local .venv
/opt/dask/current -> releases/<revision>
/opt/dask/dask.env                secrets and configuration, mode 0600, owned by you
~/Library/LaunchAgents/com.dask.service.plist
~/Library/Logs/dask/service.log
```

One-time provisioning (the first line needs your password):

```sh
sudo mkdir -p /opt/dask && sudo chown "$USER" /opt/dask
UV_PYTHON_INSTALL_DIR=/opt/dask/python uv python install --managed-python 3.12
```

Per release, as in `deploy/README.md` (Homebrew's uv was 0.14.0 when this was written; the
README speaks of uv 0.12, and nothing here depended on the difference):

```sh
REV=$(git rev-parse --short=12 main)
mkdir -p /opt/dask/releases/$REV && git archive main | tar -x -C /opt/dask/releases/$REV
cd /opt/dask/releases/$REV
UV_PYTHON_INSTALL_DIR=/opt/dask/python UV_MANAGED_PYTHON=1 UV_PYTHON_DOWNLOADS=never uv sync \
  --python 3.12 --frozen --no-dev --extra runtime --extra embedding --extra generation-openai \
  --extra hwp-parser --extra postgres
ln -sfn releases/$REV /opt/dask/current
```

Configuration and start:

```sh
cp deploy/macos/dask.env.example /opt/dask/dask.env && chmod 600 /opt/dask/dask.env   # then fill it in
mkdir -p /opt/dask/corpus && cp -R evaluation/corpus/pilot-v0.1 /opt/dask/corpus/
deploy/macos/install_launchagent.sh install      # also: uninstall | status
```

`run_service.sh` is what launchd runs: it reads the environment file, runs
`scripts/deploy/preflight.py` and starts one uvicorn worker on `127.0.0.1:8000` only if the
preflight is READY, under `caffeinate -i -s`. A failure is retried every 15 seconds.

### Sleep and what launchd cannot do

- `caffeinate` stops idle sleep, and system sleep while on AC power. It does **not** stop a closed
  lid from sleeping the Mac, and on battery the Mac can still sleep. Keep the lid open and the
  charger connected while it serves.
- A LaunchAgent runs only while you are logged in. After a reboot the service comes back only once
  you log in (turn on automatic login if the Mac must recover alone), and a LaunchDaemon, which
  does not need a login, needs root and was not set up.
- launchd does not rotate `service.log`; it grows until you truncate it.

### What was checked, and what was not

Checked with a throwaway root and a local (non-production) environment: the wrapper refuses a
missing file and a file that is not mode 0600; it refuses to start when the preflight is NOT READY;
the LaunchAgent loads, runs at load, restarts a failed run about every 15 seconds, writes the log
and uninstalls cleanly.

Not checked: a real start through launchd. The preflight demands `DASK_ENVIRONMENT=production`,
and in production it also demands a configured monthly budget guard (ADR-023, not approved for the
operating environment), so no environment this repository can offer without the owner's values
passes it yet.
