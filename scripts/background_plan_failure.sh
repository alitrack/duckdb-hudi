#!/usr/bin/env bash
# A background plan that fails in one statement does not fail a later one, and
# a kept plan serves a later identical read without listing storage again.
#
# Copies a partitioned COW fixture and makes one partition unreadable, so
# planning a read of it fails. Runs a statement that plans in the background (a
# filtered read, which fails, and a PREPARE of an unfiltered read, which takes
# no plan), then makes the partition readable again from inside the same CLI
# session with `.shell` and runs the reads again. The later reads must succeed,
# as storage is healthy by then.
#
# Then runs a filtered read so the table cache keeps its plan, and takes read
# permission off its partition directory, which stops a listing but not the
# reading of a file whose path is known. The same filtered read, as a
# query and as the EXECUTE of a statement prepared before it, must succeed, as
# both read the kept plan, while a read of that partition under other filters,
# which plans afresh, must fail.
#
# Usage:
#   scripts/background_plan_failure.sh [duckdb-bin]
#
#   duckdb-bin: a DuckDB CLI with the extension linked in (default: build/release/duckdb)
#
# Exit 0 iff every read gives the expected result. Skipped as root, which file
# permissions do not stop.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DB="${1:-$ROOT/build/release/duckdb}"
[ -x "$DB" ] || { echo "FATAL: duckdb CLI not found: $DB" >&2; exit 2; }
if [ "$(id -u)" -eq 0 ]; then
  echo "skip: running as root, which file permissions do not stop"
  exit 0
fi

TMP="$(mktemp -d)"
trap 'chmod -R u+rwx "$TMP"; rm -rf "$TMP"' EXIT
TMP="$(cd "$TMP" && pwd -P)"
LOCKED="byteField=30/shortField=100"
for t in filtered prepared kept; do
  cp -R "$ROOT/test/fixture/cow_v6_complexkeygen_hivestyle" "$TMP/$t"
done

got="$("$DB" -csv -noheader 2>&1 <<SQL
.shell chmod 000 '$TMP/filtered/$LOCKED'
SELECT 'filtered', count(*) FROM read_hudi('$TMP/filtered') WHERE "byteField" = 30;
.shell chmod 755 '$TMP/filtered/$LOCKED'
SELECT 'filtered', count(*) FROM read_hudi('$TMP/filtered') WHERE "byteField" = 30;
.shell chmod 000 '$TMP/prepared/$LOCKED'
PREPARE whole AS SELECT 'prepared then all', count(*) FROM read_hudi('$TMP/prepared');
.shell chmod 755 '$TMP/prepared/$LOCKED'
SELECT 'prepared then all', count(*) FROM read_hudi('$TMP/prepared');
EXECUTE whole;
PREPARE kept AS SELECT 'prepared kept', count(*) FROM read_hudi('$TMP/kept') WHERE "byteField" = 30;
SELECT 'kept', count(*) FROM read_hudi('$TMP/kept') WHERE "byteField" = 30;
.shell chmod a-r '$TMP/kept/$LOCKED'
SELECT 'kept', count(*) FROM read_hudi('$TMP/kept') WHERE "byteField" = 30;
EXECUTE kept;
SELECT 'kept', count(*) FROM read_hudi('$TMP/kept') WHERE "byteField" = 30 AND "intField" > 0;
.shell chmod 755 '$TMP/kept/$LOCKED'
SQL
)" || true
# The path in a planning error differs per run, and some CLI builds print a
# usage hint after an error.
got="$(printf '%s\n' "$got" | sed -e 's/.*Permission denied.*/planning failed: permission denied/' -e '/^hint: /d')"

want="planning failed: permission denied
filtered,1
prepared then all,4
prepared then all,4
kept,1
kept,1
prepared kept,1
planning failed: permission denied"

if [ "$got" = "$want" ]; then
  echo "ok: a failed background plan does not fail a later statement, and a kept plan serves a later identical read and EXECUTE"
else
  echo "FAIL: background plan failure"
  echo "--- want"
  echo "$want"
  echo "--- got"
  echo "$got"
  exit 1
fi
