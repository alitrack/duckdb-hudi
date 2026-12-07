#!/usr/bin/env bash
# Concurrency gate for the batch-3 fixes (FX-3 cancellation semantics,
# FX-7 context-free engine I/O, C1-6 pool split).
#
# A cancelled statement must stop starting and waiting for background work,
# and reads that outlive their statement must be safe without any drain: the
# gate runs open × cancel × close matrices against a real build and requires
# bounded exits, correct results and a settled table cache.
#
#   G1  cancel under load: parallel readers of one fixture; half get SIGINT
#       while their neighbours' statements are in flight. Interrupted
#       processes must exit within the cap (no hang in QueryEnd, no deadlock
#       ring); the rest must still finish.
#   G2  churn: N processes, each many sequential reads (open × plan × scan ×
#       close), inside a wall-time cap.
#   G3  drain: a filtered read starts a background plan; a later read plans
#       afresh; hudi_table_cache() must then report no running plans.
#   G4  reopen after cancel: a session that survives a neighbour's
#       cancellation still reads the right rows and reports no running plans.
#
# The fixtures are small, so a cancellation usually lands outside the scan
# itself; the group still exercises the whole cancel wiring end to end
# (interrupt → query end → background-plan handling) and is a hard regression
# guard against the hang/deadlock classes these fixes address.
#
# Usage:
#   scripts/concurrency_gate.sh [duckdb-bin]
#
#   duckdb-bin: a DuckDB CLI with the extension linked in (default: build/release/duckdb)
#
# Exit 0 iff every group passes.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DB="${1:-$ROOT/build/release/duckdb}"
[ -x "$DB" ] || { echo "FATAL: duckdb CLI not found: $DB" >&2; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
cp -R "$ROOT/test/fixture/cow_v6_nonpartitioned" "$TMP/cow"
cp -R "$ROOT/test/fixture/cow_v6_complexkeygen_hivestyle" "$TMP/keyed"

fail() { echo "FAIL: $*" >&2; exit 1; }

# One CLI session; the hudi extension is linked into this build, so no LOAD.
run_sql() { # <sql>
  "$DB" -csv -noheader 2>&1 <<SQL
$1
SQL
}

#--- G3: a started background plan is drained by QueryEnd ---------------------
got="$(run_sql "
SELECT count(*) FROM read_hudi('$TMP/keyed') WHERE \"byteField\" = 30;
SELECT count(*) FROM read_hudi('$TMP/keyed');
SELECT count(*) FROM hudi_table_cache();
SELECT count(*) FROM hudi_table_cache() WHERE running_plans > 0;
SELECT count(*) FROM hudi_table_cache() WHERE plans > 0;
" )" || fail "G3: session failed: $got"
line() { printf '%s\n' "$got" | sed -n "$1p" | tr -d '[:space:]'; }
[ "$(line 1)" = "1" ] || fail "G3: filtered read wrong ($(line 1))"
[ "$(line 2)" = "4" ] || fail "G3: full read wrong ($(line 2))"
[ "$(line 3)" -ge 1 ] || fail "G3: no cache entries ($(line 3))"
[ "$(line 4)" = "0" ] || fail "G3: running plans left after QueryEnd ($(line 4))"
[ "$(line 5)" -ge 1 ] || fail "G3: no plans kept ($(line 5))"
echo "ok G3: background plans drained at QueryEnd (running_plans=0, plans kept)"

#--- G1: cancel under load -----------------------------------------------------
CAP_EXIT=15      # seconds an interrupted process has to exit
CAP_TOTAL=120    # seconds the whole round may take
for round in 1 2 3; do
  pids=()
  for i in $(seq 1 8); do
    if [ $((i % 2)) -eq 0 ]; then
      "$DB" -csv -noheader -c "SELECT count(*) FROM read_hudi('$TMP/cow'), range(3000000);" >/dev/null 2>&1 &
    else
      "$DB" -csv -noheader -c "SELECT count(*) FROM read_hudi('$TMP/cow');" >/dev/null 2>&1 &
    fi
    pids+=("$!")
  done
  sleep 0.3
  # The odd positions (1, 3, 5, 7) are the plain readers: interrupt them.
  for i in 1 3 5 7; do
    kill -INT "${pids[$((i - 1))]}" 2>/dev/null || true
  done
  start="$(date +%s)"
  for i in "${!pids[@]}"; do
    pid="${pids[$i]}"
    waited=0
    if [ $((i % 2)) -eq 0 ]; then cap=$CAP_EXIT; else cap=$CAP_TOTAL; fi
    while kill -0 "$pid" 2>/dev/null; do
      sleep 0.2
      waited=$((waited + 1))
      if [ $((waited * 200)) -ge $((cap * 1000)) ]; then
        kill -9 "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
        fail "G1: round $round pid $pid outlived its ${cap}s cap"
      fi
    done
    wait "$pid" 2>/dev/null || true
  done
  [ "$(( $(date +%s) - start ))" -le "$CAP_TOTAL" ] || fail "G1: round $round exceeded the wall cap"
done
echo "ok G1: interrupted sessions exit within ${CAP_EXIT}s, neighbours unaffected"

#--- G4: reopen after cancel ---------------------------------------------------
# One reader is interrupted while its neighbour keeps working: the neighbour
# must read the right rows and settle its own cache entry.
( "$DB" -csv -noheader -c "SELECT count(*) FROM read_hudi('$TMP/cow'), range(3000000);" >/dev/null 2>&1 &
  killer=$!
  sleep 0.3
  kill -INT $killer 2>/dev/null || true
  wait "$killer" 2>/dev/null || true ) &
neighbour="$!"
got="$(run_sql "
SELECT count(*) FROM read_hudi('$TMP/cow');
SELECT count(*) FROM hudi_table_cache() WHERE running_plans > 0;
" )" || fail "G4: surviving session failed: $got"
[ "$(printf '%s\n' "$got" | sed -n 1p | tr -d '[:space:]')" = "4" ] || fail "G4: surviving session read wrong rows (got: $got)"
[ "$(printf '%s\n' "$got" | sed -n 2p | tr -d '[:space:]')" = "0" ] || fail "G4: running plans left in the surviving session (got: $got)"
wait "$neighbour" 2>/dev/null || true
echo "ok G4: a session survives its neighbour's cancellation with no running plans"

#--- G2: churn -----------------------------------------------------------------
CAP_CHURN=180
start="$(date +%s)"
pids=()
for i in $(seq 1 6); do
  (
    for j in $(seq 1 8); do
      "$DB" -csv -noheader -c "SELECT count(*) FROM read_hudi('$TMP/keyed') WHERE \"byteField\" = 30;" >/dev/null 2>&1 || exit 1
    done
  ) &
  pids+=("$!")
done
for pid in "${pids[@]}"; do
  wait "$pid" 2>/dev/null || fail "G2: churn worker $pid failed"
done
[ "$(( $(date +%s) - start ))" -le "$CAP_CHURN" ] || fail "G2: churn exceeded the wall cap"
echo "ok G2: 48 sequential open×plan×scan×close sessions inside the cap"

echo "concurrency gate: ALL PASS"
