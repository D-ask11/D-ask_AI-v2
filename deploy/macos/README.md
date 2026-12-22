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
