#!/usr/bin/env bash
# Start a throwaway PostgreSQL cluster for the test suite and print how to reach it.
#
#   RUN_AS="/usr/sbin/runuser -u pgtest --" scripts/ci/start_test_postgres.sh DATA_DIR PORT
#
# Never an operating server: it creates a NEW cluster in DATA_DIR (only a missing or empty,
# inspectable directory is accepted; paths of an installed PostgreSQL are refused by name),
# listens on loopback only, refuses ports 5432/5433 (the Docker and operating services) and a
# port that already answers, and the only database it creates is `dask_test`. The suite then
# refuses any other target on its own (tests_app/pg_support.assert_disposable_target).
#
# RUN_AS is a command prefix for hosts where the suite runs as root (PostgreSQL will not);
# leave it unset to run as the current user. With GITHUB_ENV set, the variables the suite reads
# are appended to it; otherwise they are printed as `export` lines.
set -euo pipefail

DATA="${1:?usage: start_test_postgres.sh DATA_DIR PORT}"
PORT="${2:?usage: start_test_postgres.sh DATA_DIR PORT}"
case "$PORT" in
  5432 | 5433) echo "refusing port $PORT: it belongs to an operating PostgreSQL service" >&2; exit 2 ;;
  '' | *[!0-9]*) echo "refusing port '$PORT': not a number" >&2; exit 2 ;;
esac
# Only a path that does not exist, or an empty directory this user can read, may become a cluster.
# Anything else — a cluster, any content, a directory that cannot be inspected (the operating
# cluster's data directory is exactly that for an ordinary user) — is refused before initdb runs.
case "$(realpath -m "$DATA")" in
  /var/lib/postgresql | /var/lib/postgresql/* | /etc/postgresql | /etc/postgresql/* | / | /usr/*)
    echo "refusing $DATA: that location belongs to an installed PostgreSQL" >&2
    exit 2
    ;;
esac
if [ -e "$DATA" ]; then
  if [ ! -d "$DATA" ] || [ ! -r "$DATA" ] || [ ! -x "$DATA" ] || [ -n "$(ls -A "$DATA" 2>/dev/null)" ]; then
    echo "refusing $DATA: it is not an empty directory this user can inspect" >&2
    exit 2
  fi
fi
if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
  echo "refusing port $PORT: something already listens there" >&2
  exit 2
fi

BIN="${PG_BIN:-$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)}"
RUN_AS="${RUN_AS:-}"
LOG="$(dirname "$DATA")/postgres.log"
cd /

# shellcheck disable=SC2086  # RUN_AS is a command prefix and must split into words
$RUN_AS "$BIN/initdb" -D "$DATA" -U pgtest --auth=trust --encoding=UTF8 --locale=C.UTF-8 > /dev/null
# shellcheck disable=SC2086
$RUN_AS "$BIN/pg_ctl" -D "$DATA" -l "$LOG" -w \
  -o "-p $PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=''" start > /dev/null
# shellcheck disable=SC2086
$RUN_AS "$BIN/psql" -h 127.0.0.1 -p "$PORT" -U pgtest -d postgres -qc 'CREATE DATABASE dask_test'

URL="postgresql+psycopg://pgtest@127.0.0.1:$PORT/dask_test"
CTL="$RUN_AS $BIN/pg_ctl"
CTL="${CTL# }"
if [ -n "${GITHUB_ENV:-}" ]; then
  {
    echo "DASK_TEST_DATABASE_URL=$URL"
    echo "DASK_TEST_PG_DATA=$DATA"
    echo "DASK_TEST_PG_CTL=$CTL"
  } >> "$GITHUB_ENV"
else
  echo "export DASK_TEST_DATABASE_URL='$URL'"
  echo "export DASK_TEST_PG_DATA='$DATA'"
  echo "export DASK_TEST_PG_CTL='$CTL'"
fi
echo "disposable PostgreSQL ready on 127.0.0.1:$PORT (log: $LOG)" >&2
