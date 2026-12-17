# Local P0 PDF extraction on macOS and Linux

Run the application on the host as described in [ADR-006](../../docs/adr/ADR-006-runtime-packaging.md).
This optional image supplies only Poppler. Production keeps its host binary.

From the repository root, use Python 3, Bash (including macOS 3.2) and a running
Docker engine with access to the PDF directory. OrbStack works on Apple Silicon.

```bash
docker build --no-cache -t dask-pdftotext:22.02.0 scripts/pdftotext-22.02
export PATH="$PWD/scripts/pdftotext-22.02:$PATH"
pdftotext -v
python -m pytest -q tests_app/test_pdftotext_wrapper.py tests_app/test_parsing.py
```

The version probe runs the image binary. P0 still requires **22.02.0**.
Set `DASK_PDFTOTEXT_IMAGE` to test a separate image tag. The Dockerfile pins the
Ubuntu base digest and package revision. If that revision disappears from the
archive, review any replacement against the frozen outputs before updating it.

Use `pdftotext -layout "path to input.pdf" -`. The adapter resolves the host path
(including macOS /var aliases and file symlinks) and maps the PDF read-only to
a generated path inside the container. The parser reads stdout. File output
and host paths containing a colon are outside this adapter's scope. Each call
starts a container with networking disabled and a read-only root filesystem.
