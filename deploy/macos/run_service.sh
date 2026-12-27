#!/bin/sh
# launchd entrypoint for the MacBook host. It does what deploy/systemd/dask.service.in does:
#   EnvironmentFile  ->  ExecStartPre preflight  ->  ExecStart (one uvicorn worker on loopback)
# If the preflight is not READY the service does not start; there is no switch that skips it.
set -eu

DASK_ROOT="${DASK_ROOT:-/opt/dask}"
ENV_FILE="${DASK_ENV_FILE:-$DASK_ROOT/dask.env}"
RELEASE="$DASK_ROOT/current"
PYTHON="$RELEASE/.venv/bin/python"

fail() { echo "dask: $*" >&2; exit 78; }

[ -f "$ENV_FILE" ] || fail "environment file not found: $ENV_FILE"
[ "$(stat -f %Lp "$ENV_FILE")" = "600" ] || fail "$ENV_FILE must have mode 0600 (it holds secrets)"
[ -x "$PYTHON" ] || fail "no release venv at $RELEASE (is $DASK_ROOT/current linked?)"

# The file is read as shell: quote any value with spaces or shell characters.
set -a
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

cd "$RELEASE"
"$PYTHON" scripts/deploy/preflight.py || { echo "dask: preflight is not READY; not starting" >&2; exit 1; }

# caffeinate keeps the Mac from idle sleep (-i) and, on AC power, from system sleep (-s) for as long
# as the service runs. A closed lid can still sleep it; see deploy/macos/README.md.
exec /usr/bin/caffeinate -i -s "$PYTHON" -m uvicorn --factory dask.api.app:create_openai_app \
  --host 127.0.0.1 --port 8000 --workers 1
