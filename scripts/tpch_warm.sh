#!/usr/bin/env bash
# Warm TPC-H runs: each query runs in a fresh DuckDB process, once and then
# <runs> more times in the same process, so the later runs find the table
# already open and DuckDB's caches filled. Every run is timed; the first goes to
# <out>.first and stays out of the median. As in tpch_cold.sh, the views are
# created before any timer starts.
#
# usage: tpch_warm.sh <table_root> <sf> <runs> <out> <label>=<extension|parquet>...
#
#   table_root  directory holding one Hudi table per TPC-H table, as for
#               tpch_cold.sh
#   sf          scale factor of those tables (sets the Q11 fraction)
#   runs        timed runs of each query per variant, after the first run
#   out         file to append "<label> <sf> <run> <query> <ms>" lines to, for
#               runs 1 to <runs>; the first run goes to <out>.first as run 0
#   variants    as for tpch_cold.sh
#
# For each query the variants alternate, in an order that rotates every query.
# A failed process records NaN, and its error goes to <out>.log. Summarize the
# median of the timed runs with tpch_summary.py.
#
# Environment and credentials: as for tpch_cold.sh.
set -euo pipefail

if [ $# -lt 5 ]; then
  sed -n '2,22p' "$0" >&2
  exit 2
fi
ROOT=$1; SF=$2; RUNS=$3; OUT=$4; shift 4
[[ $RUNS =~ ^[1-9][0-9]*$ ]] || { echo "runs must be a positive integer: $RUNS" >&2; exit 2; }
: "${TPCH_QUERIES:?set TPCH_QUERIES to the directory with q1.sql .. q22.sql}"
PY=${PYTHON:-python3}
HERE=$(cd "$(dirname "$0")" && pwd)

specs=("$@"); k=${#specs[@]}
for q in $(seq 1 22); do
  for i in $(seq 0 $((k - 1))); do
    spec=${specs[$(( (i + q) % k ))]}
    label=${spec%%=*}; ext=${spec#*=}
    times=$("$PY" "$HERE/tpch_query.py" "$ext" "$ROOT" "$SF" "$TPCH_QUERIES" "$q" $((RUNS + 1)) 2>>"$OUT.log") || times=
    n=0
    for ms in $times; do
      if [ $n -eq 0 ]; then echo "$label $SF 0 $q $ms" >> "$OUT.first"
      else echo "$label $SF $n $q $ms" >> "$OUT"; fi
      n=$((n + 1))
    done
    [ $n -eq $((RUNS + 1)) ] || echo "$label $SF $n $q NaN" >> "$OUT"
  done
done
